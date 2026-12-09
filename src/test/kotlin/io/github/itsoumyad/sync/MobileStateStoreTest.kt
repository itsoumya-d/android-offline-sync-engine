package io.github.itsoumyad.sync

import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class MobileStateStoreTest {

    @Test
    fun testNormalOptimisticDispatchAndServerConvergence() = runTest {
        val queue = MemorySyncQueue()
        val client = object : RemoteSyncClient {
            override suspend fun execute(operation: SyncOperation) = RemoteSyncClient.RemoteResponse.Success()
        }
        val store = MobileStateStore(queue, client)

        store.dispatchOptimistic(StateMutation("cart", "c1", OperationType.UPDATE, mapOf("qty" to 2)))
        assertEquals(2, store.slices.value["cart:c1"]?.get("qty"))

        val report = store.flushWithReconciliation()
        assertEquals(1, report.committedCount)
        assertEquals(0, report.rolledBackCount)
        assertEquals(0, report.pendingCount)
        assertEquals(2, report.convergedStates["cart:c1"]?.get("qty"))
    }

    @Test
    fun testEmptyInputsRejected() = runTest {
        val queue = MemorySyncQueue()
        val store = MobileStateStore(queue, object : RemoteSyncClient {
            override suspend fun execute(operation: SyncOperation) = RemoteSyncClient.RemoteResponse.Success()
        })

        assertFailsWith<IllegalArgumentException> {
            store.dispatchOptimistic(StateMutation("  ", "c1", OperationType.CREATE, mapOf("a" to 1)))
        }
        assertFailsWith<IllegalArgumentException> {
            store.dispatchOptimistic(StateMutation("cart", "c1", OperationType.UPDATE, emptyMap()))
        }
        assertFailsWith<IllegalArgumentException> {
            store.flushWithReconciliation(maxBatchSize = 0)
        }
    }

    @Test
    fun testMalformedConflictPayloadRollsBackWithError() = runTest {
        val queue = MemorySyncQueue()
        val client = object : RemoteSyncClient {
            override suspend fun execute(operation: SyncOperation) =
                RemoteSyncClient.RemoteResponse.Conflict(emptyMap(), serverTimestamp = 200L)
        }
        val store = MobileStateStore(queue, client)
        store.dispatchOptimistic(StateMutation("profile", "p1", OperationType.CREATE, mapOf("name" to "Alex")))

        assertFailsWith<StateStoreException> {
            store.flushWithReconciliation(throwOnTransportFailure = true)
        }
        assertNull(store.slices.value["profile:p1"])
    }

    @Test
    fun testBoundaryPendingLimitAndBatchSizeLimit() = runTest {
        val queue = MemorySyncQueue()
        val client = object : RemoteSyncClient {
            override suspend fun execute(operation: SyncOperation) = RemoteSyncClient.RemoteResponse.Success()
        }
        val store = MobileStateStore(queue, client, maxPendingPerEntity = 2)

        store.dispatchOptimistic(StateMutation("task", "t1", OperationType.CREATE, mapOf("v" to 1)))
        store.dispatchOptimistic(StateMutation("task", "t1", OperationType.UPDATE, mapOf("v" to 2)))
        assertFailsWith<StateStoreException> {
            store.dispatchOptimistic(StateMutation("task", "t1", OperationType.UPDATE, mapOf("v" to 3)))
        }

        val partial = store.flushWithReconciliation(maxBatchSize = 1)
        assertEquals(1, partial.committedCount)
        assertEquals(1, partial.pendingCount)
        val remainder = store.flushWithReconciliation(maxBatchSize = 5)
        assertEquals(0, remainder.pendingCount)
    }

    @Test
    fun testRemoteClientFailureRollsBackOptimisticState() = runTest {
        val queue = MemorySyncQueue()
        var failNext = false
        val client = object : RemoteSyncClient {
            override suspend fun execute(operation: SyncOperation): RemoteSyncClient.RemoteResponse {
                if (failNext) throw RuntimeException("upstream 503")
                return RemoteSyncClient.RemoteResponse.Success()
            }
        }
        val store = MobileStateStore(queue, client)
        store.dispatchOptimistic(StateMutation("doc", "d1", OperationType.CREATE, mapOf("status" to "published")))
        store.flushWithReconciliation()

        failNext = true
        store.dispatchOptimistic(StateMutation("doc", "d1", OperationType.UPDATE, mapOf("status" to "archived")))
        assertEquals("archived", store.slices.value["doc:d1"]?.get("status"))

        val ex = assertFailsWith<StateStoreException> {
            store.flushWithReconciliation(throwOnTransportFailure = true)
        }
        assertTrue(ex.message!!.contains("upstream 503"))
        assertEquals("published", store.slices.value["doc:d1"]?.get("status"))
    }

    @Test
    fun testStateInvariantAndBenchmark() = runTest {
        val result = StateSyncBenchmark.evaluate()
        assertEquals(12, result.totalCases)
        assertTrue(result.storePassed > result.baselinePassed)
        assertEquals(1.0, result.storeAccuracy)
        println("StateSyncBenchmark: baseline=${result.baselinePassed}/${result.totalCases} (${result.baselineAccuracy}) -> store=${result.storePassed}/${result.totalCases} (${result.storeAccuracy})")

        val queue = MemorySyncQueue()
        val store = MobileStateStore(queue, object : RemoteSyncClient {
            override suspend fun execute(operation: SyncOperation) = RemoteSyncClient.RemoteResponse.Success()
        })
        store.dispatchOptimistic(StateMutation("note", "n1", OperationType.CREATE, mapOf("body" to "hello")))
        val report = store.flushWithReconciliation()
        assertEquals(0, report.pendingCount)
        assertEquals(0, store.snapshotCount())
    }
}
