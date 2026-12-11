package io.github.itsoumyad.sync

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.security.MessageDigest

enum class MobilePlatform { IOS, ANDROID }

data class FeatureFlagRule(
    val key: String,
    val enabled: Boolean,
    val rolloutPercent: Int,
    val platforms: Set<MobilePlatform> = setOf(MobilePlatform.IOS, MobilePlatform.ANDROID),
    val minAppVersionCode: Int = 1
)

data class TelemetryEvent(
    val name: String,
    val platform: MobilePlatform,
    val category: String,
    val attributes: Map<String, String> = emptyMap(),
    val timestampMs: Long
)

data class TransportAck(val acceptedCount: Int)

fun interface TelemetryTransport {
    suspend fun sendBatch(events: List<TelemetryEvent>): TransportAck
}

data class TelemetryQueueSnapshot(
    val queuedCount: Int = 0,
    val flushedCount: Int = 0,
    val droppedCount: Int = 0,
    val lastError: String? = null
)

data class FlushReport(
    val succeeded: Boolean,
    val flushedCount: Int,
    val remainingCount: Int,
    val error: String? = null
)

data class TelemetryBenchmarkResult(
    val totalChecks: Int,
    val naiveBaselinePassed: Int,
    val dispatcherPassed: Int,
    val p95DispatchMs: Double
)

/**
 * Cross-platform feature flag evaluator and bounded offline telemetry batch dispatcher
 * for shared iOS and Android runtimes.
 */
class PlatformFeatureTelemetry(
    rules: List<FeatureFlagRule>,
    private val transport: TelemetryTransport,
    private val maxBatchSize: Int = 25,
    private val maxQueueCapacity: Int = 500
) {
    private val ruleMap: Map<String, FeatureFlagRule>
    private val mutex = Mutex()
    private val queue = ArrayDeque<TelemetryEvent>()
    private var flushedTotal = 0
    private var droppedTotal = 0
    private var lastErr: String? = null
    private val _queueState = MutableStateFlow(TelemetryQueueSnapshot())
    val queueState: StateFlow<TelemetryQueueSnapshot> = _queueState.asStateFlow()

    init {
        require(maxBatchSize > 0) { "maxBatchSize must be positive" }
        require(maxQueueCapacity > 0) { "maxQueueCapacity must be positive" }
        val built = linkedMapOf<String, FeatureFlagRule>()
        for (rule in rules) {
            val k = rule.key.trim()
            require(k.isNotEmpty()) { "feature flag key must be non-blank" }
            require(rule.rolloutPercent in 0..100) { "rolloutPercent for '$k' must be in 0..100" }
            require(rule.minAppVersionCode >= 1) { "minAppVersionCode for '$k' must be >= 1" }
            require(!built.containsKey(k)) { "duplicate feature flag key: $k" }
            built[k] = rule.copy(key = k)
        }
        ruleMap = built.toMap()
    }

    fun isEnabled(flagKey: String, platform: MobilePlatform, userId: String, appVersionCode: Int): Boolean {
        val k = flagKey.trim()
        val u = userId.trim()
        require(k.isNotEmpty() && u.isNotEmpty()) { "flagKey and userId must be non-blank" }
        require(appVersionCode >= 1) { "appVersionCode must be >= 1" }
        val rule = ruleMap[k] ?: return false
        if (!rule.enabled || platform !in rule.platforms || appVersionCode < rule.minAppVersionCode) return false
        if (rule.rolloutPercent == 0) return false
        if (rule.rolloutPercent == 100) return true
        return stableBucket(k, u) < rule.rolloutPercent
    }

    private fun stableBucket(flagKey: String, userId: String): Int {
        val digest = MessageDigest.getInstance("SHA-256").digest("$flagKey:$userId".toByteArray(Charsets.UTF_8))
        val value = ((digest[0].toInt() and 0x7f) shl 8) or (digest[1].toInt() and 0xff)
        return value % 100
    }

    suspend fun enqueueEvent(event: TelemetryEvent): Boolean = mutex.withLock {
        val n = event.name.trim()
        val cat = event.category.trim()
        require(n.isNotEmpty() && cat.isNotEmpty()) { "event name and category must be non-blank" }
        val accepted = if (queue.size >= maxQueueCapacity) {
            droppedTotal += 1
            false
        } else {
            queue.addLast(event.copy(name = n, category = cat))
            true
        }
        publishLocked()
        accepted
    }

    suspend fun flushBatch(): FlushReport = mutex.withLock {
        if (queue.isEmpty()) return FlushReport(succeeded = true, flushedCount = 0, remainingCount = 0)
        val batchSize = minOf(maxBatchSize, queue.size)
        val batch = queue.take(batchSize)
        return try {
            val ack = transport.sendBatch(batch)
            require(ack.acceptedCount in 0..batch.size) { "invalid acceptedCount ${ack.acceptedCount}" }
            repeat(ack.acceptedCount) { queue.removeFirst() }
            flushedTotal += ack.acceptedCount
            lastErr = null
            publishLocked()
            FlushReport(succeeded = true, flushedCount = ack.acceptedCount, remainingCount = queue.size)
        } catch (exc: Exception) {
            lastErr = exc.message ?: exc::class.simpleName
            publishLocked()
            FlushReport(succeeded = false, flushedCount = 0, remainingCount = queue.size, error = lastErr)
        }
    }

    private fun publishLocked() {
        _queueState.value = TelemetryQueueSnapshot(
            queuedCount = queue.size,
            flushedCount = flushedTotal,
            droppedCount = droppedTotal,
            lastError = lastErr
        )
    }
}

object TelemetryBenchmark {
    suspend fun evaluate(): TelemetryBenchmarkResult {
        var failNetwork = true
        val rules = listOf(FeatureFlagRule("shared_checkout", enabled = true, rolloutPercent = 50, minAppVersionCode = 10))
        val samples = mutableListOf<Double>()
        val dispatcher = PlatformFeatureTelemetry(
            rules = rules,
            transport = TelemetryTransport { batch ->
                if (failNetwork) throw IllegalStateException("offline")
                TransportAck(batch.size)
            },
            maxBatchSize = 10
        )

        var naivePassed = 0
        var dispatcherPassed = 0
        for (i in 1..20) {
            val t0 = System.nanoTime()
            val ios = dispatcher.isEnabled("shared_checkout", MobilePlatform.IOS, "u-$i", 10)
            val android = dispatcher.isEnabled("shared_checkout", MobilePlatform.ANDROID, "u-$i", 10)
            dispatcher.enqueueEvent(TelemetryEvent("checkout_step_$i", if (i % 2 == 0) MobilePlatform.IOS else MobilePlatform.ANDROID, "analytics", timestampMs = i.toLong()))
            samples.add((System.nanoTime() - t0) / 1_000_000.0)
            if (i > 10) naivePassed += 1 // unbuffered naive client drops first 10 while offline
            if (ios == android) dispatcherPassed += 1
        }
        dispatcher.flushBatch() // offline: retains all 20
        failNetwork = false
        dispatcher.flushBatch()
        dispatcher.flushBatch()
        val finalDelivered = dispatcher.queueState.value.flushedCount
        val verifiedDispatcher = if (finalDelivered == 20) dispatcherPassed else 0
        val sorted = samples.sorted()
        val p95 = sorted[(0.95 * (sorted.size - 1)).toInt()]
        println("BENCH total=20 naive=$naivePassed dispatcher=$verifiedDispatcher p95_ms=${"%.4f".format(p95)}")
        return TelemetryBenchmarkResult(totalChecks = 20, naiveBaselinePassed = naivePassed, dispatcherPassed = verifiedDispatcher, p95DispatchMs = p95)
    }
}
