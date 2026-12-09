package io.github.itsoumyad.sync

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

class StateStoreException(message: String, cause: Throwable? = null) : IllegalStateException(message, cause)

data class StateMutation(
    val entityType: String,
    val entityId: String,
    val operationType: OperationType,
    val patch: Map<String, Any?> = emptyMap(),
    val clientTimestamp: Long = System.currentTimeMillis()
)

data class ReconcileReport(
    val processedCount: Int,
    val committedCount: Int,
    val rolledBackCount: Int,
    val pendingCount: Int,
    val convergedStates: Map<String, Map<String, Any?>>
)

data class StateSyncBenchmarkResult(
    val totalCases: Int,
    val baselinePassed: Int,
    val storePassed: Int,
    val baselineAccuracy: Double,
    val storeAccuracy: Double
)

/**
 * Deterministic optimistic state store backed by [SyncQueue] and [ConflictResolver].
 * Updates local state slices immediately, tracks baseline snapshots for rollback,
 * and converges or reverts mutations when synced against a [RemoteSyncClient].
 */
class MobileStateStore(
    private val queue: SyncQueue,
    private val client: RemoteSyncClient,
    private val conflictResolver: ConflictResolver = ConflictResolver.TimestampResolution,
    private val maxPendingPerEntity: Int = 64
) {
    init {
        require(maxPendingPerEntity > 0) { "maxPendingPerEntity must be positive" }
    }

    private val mutex = Mutex()
    private val _slices = MutableStateFlow<Map<String, Map<String, Any?>>>(emptyMap())
    val slices: StateFlow<Map<String, Map<String, Any?>>> = _slices.asStateFlow()

    private val baselineSnapshots = mutableMapOf<String, Map<String, Any?>?>()

    fun sliceKey(entityType: String, entityId: String): String = "$entityType:$entityId"

    suspend fun snapshotCount(): Int = mutex.withLock { baselineSnapshots.size }

    suspend fun dispatchOptimistic(mutation: StateMutation): String = mutex.withLock {
        val type = mutation.entityType.trim()
        val id = mutation.entityId.trim()
        require(type.isNotEmpty() && id.isNotEmpty()) { "entityType and entityId must be non-blank" }
        if (mutation.operationType != OperationType.DELETE && mutation.patch.isEmpty()) {
            throw IllegalArgumentException("patch must be non-empty for ${mutation.operationType}")
        }

        val key = sliceKey(type, id)
        val pendingForKey = queue.getAllPending().count { it.entityType == type && it.entityId == id }
        if (pendingForKey >= maxPendingPerEntity) {
            throw StateStoreException("Pending limit ($maxPendingPerEntity) exceeded for $key")
        }

        val current = _slices.value[key]
        if (pendingForKey == 0) {
            baselineSnapshots[key] = current?.toMap()
        }

        val nextSlices = _slices.value.toMutableMap()
        if (mutation.operationType == OperationType.DELETE) {
            nextSlices.remove(key)
        } else {
            val merged = (current ?: emptyMap()).toMutableMap().apply { putAll(mutation.patch) }
            nextSlices[key] = merged.toMap()
        }
        _slices.value = nextSlices.toMap()

        val op = SyncOperation(
            entityType = type,
            entityId = id,
            operationType = mutation.operationType,
            payload = mutation.patch.toMap(),
            clientTimestamp = mutation.clientTimestamp
        )
        queue.enqueue(op)
        op.id
    }

    suspend fun flushWithReconciliation(
        maxBatchSize: Int = 50,
        throwOnTransportFailure: Boolean = false
    ): ReconcileReport = mutex.withLock {
        require(maxBatchSize > 0) { "maxBatchSize must be positive" }
        var processed = 0
        var committed = 0
        var rolledBack = 0

        while (processed < maxBatchSize) {
            val op = queue.peekNext() ?: break
            val key = sliceKey(op.entityType, op.entityId)
            val response = try {
                client.execute(op)
            } catch (ex: Exception) {
                rollbackSlice(key)
                queue.dequeue()
                rolledBack++
                if (throwOnTransportFailure) {
                    throw StateStoreException("Remote transport failure on $key: ${ex.message}", ex)
                }
                processed++
                continue
            }

            when (response) {
                is RemoteSyncClient.RemoteResponse.Success -> {
                    queue.dequeue()
                    committed++
                    if (queue.getAllPending().none { it.entityType == op.entityType && it.entityId == op.entityId }) {
                        baselineSnapshots.remove(key)
                    }
                }
                is RemoteSyncClient.RemoteResponse.Conflict -> {
                    if (response.serverPayload.isEmpty()) {
                        rollbackSlice(key)
                        queue.dequeue()
                        rolledBack++
                        if (throwOnTransportFailure) {
                            throw StateStoreException("Malformed empty conflict payload for $key")
                        }
                    } else {
                        val resolved = conflictResolver.resolve(op, response.serverPayload, response.serverTimestamp)
                        val retryResp = try {
                            client.execute(op.copy(payload = resolved.acceptedPayload))
                        } catch (ex: Exception) {
                            rollbackSlice(key)
                            queue.dequeue()
                            rolledBack++
                            if (throwOnTransportFailure) {
                                throw StateStoreException("Conflict retry failed for $key: ${ex.message}", ex)
                            }
                            processed++
                            continue
                        }
                        if (retryResp is RemoteSyncClient.RemoteResponse.Success) {
                            val updated = _slices.value.toMutableMap()
                            updated[key] = resolved.acceptedPayload.toMap()
                            _slices.value = updated.toMap()
                            queue.dequeue()
                            committed++
                            baselineSnapshots.remove(key)
                        } else {
                            rollbackSlice(key)
                            queue.dequeue()
                            rolledBack++
                        }
                    }
                }
                is RemoteSyncClient.RemoteResponse.Error -> {
                    if (response.isTransient) {
                        break
                    } else {
                        rollbackSlice(key)
                        queue.dequeue()
                        rolledBack++
                        if (throwOnTransportFailure) {
                            throw StateStoreException("Permanent sync rejection on $key: ${response.message}")
                        }
                    }
                }
            }
            processed++
        }

        ReconcileReport(
            processedCount = processed,
            committedCount = committed,
            rolledBackCount = rolledBack,
            pendingCount = queue.size(),
            convergedStates = _slices.value
        )
    }

    private fun rollbackSlice(key: String) {
        val next = _slices.value.toMutableMap()
        val baseline = baselineSnapshots.remove(key)
        if (baseline == null) {
            next.remove(key)
        } else {
            next[key] = baseline
        }
        _slices.value = next.toMap()
    }
}

object StateSyncBenchmark {
    private data class Scenario(
        val id: String,
        val responseType: String,
        val expectedTitle: String?,
        val expectedPending: Int
    )

    suspend fun evaluate(): StateSyncBenchmarkResult {
        val scenarios = listOf(
            Scenario("s1", "ok", "local", 0), Scenario("s2", "ok", "local", 0),
            Scenario("s3", "conflict_server", "server", 0), Scenario("s4", "conflict_server", "server", 0),
            Scenario("s5", "perm_error", null, 0), Scenario("s6", "perm_error", null, 0),
            Scenario("s7", "throw", null, 0), Scenario("s8", "throw", null, 0),
            Scenario("s9", "transient", "local", 1), Scenario("s10", "transient", "local", 1),
            Scenario("s11", "ok", "local", 0), Scenario("s12", "conflict_server", "server", 0)
        )
        var baselineOk = 0
        var storeOk = 0
        for (sc in scenarios) {
            if (sc.expectedTitle == "local" && sc.expectedPending == 0) baselineOk++

            val queue = MemorySyncQueue()
            val client = object : RemoteSyncClient {
                override suspend fun execute(operation: SyncOperation): RemoteSyncClient.RemoteResponse = when (sc.responseType) {
                    "ok" -> RemoteSyncClient.RemoteResponse.Success()
                    "conflict_server" -> if (operation.payload["title"] == "server") RemoteSyncClient.RemoteResponse.Success()
                    else RemoteSyncClient.RemoteResponse.Conflict(mapOf("title" to "server"), 5000L)
                    "perm_error" -> RemoteSyncClient.RemoteResponse.Error("rejected", isTransient = false)
                    "transient" -> RemoteSyncClient.RemoteResponse.Error("timeout", isTransient = true)
                    else -> throw RuntimeException("socket drop")
                }
            }
            val store = MobileStateStore(queue, client)
            store.dispatchOptimistic(StateMutation("item", sc.id, OperationType.UPDATE, mapOf("title" to "local"), clientTimestamp = 100L))
            val report = store.flushWithReconciliation()
            val actualTitle = report.convergedStates["item:${sc.id}"]?.get("title") as? String
            if (actualTitle == sc.expectedTitle && report.pendingCount == sc.expectedPending) storeOk++
        }
        return StateSyncBenchmarkResult(scenarios.size, baselineOk, storeOk, baselineOk.toDouble() / scenarios.size, storeOk.toDouble() / scenarios.size)
    }
}
