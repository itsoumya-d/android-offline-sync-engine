package io.github.itsoumyad.sync

import kotlinx.coroutines.test.runTest
import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class PlatformFeatureTelemetryTest {

    @Test
    fun `normal cross platform feature flag parity and batched telemetry flush`() = runTest {
        val sent = mutableListOf<List<TelemetryEvent>>()
        val transport = TelemetryTransport { batch ->
            sent.add(batch)
            TransportAck(acceptedCount = batch.size)
        }
        val dispatcher = PlatformFeatureTelemetry(
            rules = listOf(
                FeatureFlagRule("new_checkout_flow", enabled = true, rolloutPercent = 100, minAppVersionCode = 12),
                FeatureFlagRule("android_only_widget", enabled = true, rolloutPercent = 100, platforms = setOf(MobilePlatform.ANDROID))
            ),
            transport = transport,
            maxBatchSize = 2
        )

        assertTrue(dispatcher.isEnabled("new_checkout_flow", MobilePlatform.IOS, "user-42", appVersionCode = 12))
        assertTrue(dispatcher.isEnabled("new_checkout_flow", MobilePlatform.ANDROID, "user-42", appVersionCode = 12))
        assertFalse(dispatcher.isEnabled("android_only_widget", MobilePlatform.IOS, "user-42", appVersionCode = 12))

        dispatcher.enqueueEvent(TelemetryEvent("screen_view", MobilePlatform.IOS, "navigation", mapOf("route" to "home"), 1000L))
        dispatcher.enqueueEvent(TelemetryEvent("flag_evaluated", MobilePlatform.ANDROID, "analytics", mapOf("flag" to "new_checkout_flow"), 1001L))
        dispatcher.enqueueEvent(TelemetryEvent("anr_recovered", MobilePlatform.ANDROID, "crash", emptyMap(), 1002L))

        val firstFlush = dispatcher.flushBatch()
        assertEquals(2, firstFlush.flushedCount)
        assertEquals(1, dispatcher.queueState.value.queuedCount)
        val secondFlush = dispatcher.flushBatch()
        assertEquals(1, secondFlush.flushedCount)
        assertEquals(0, dispatcher.queueState.value.queuedCount)
        assertEquals(3, dispatcher.queueState.value.flushedCount)
        assertEquals(2, sent.size)
    }

    @Test
    fun `empty inputs rejected and empty queue flush is safe noop`() = runTest {
        val dispatcher = PlatformFeatureTelemetry(
            rules = emptyList(),
            transport = TelemetryTransport { TransportAck(it.size) }
        )
        assertFailsWith<IllegalArgumentException> {
            dispatcher.isEnabled("  ", MobilePlatform.IOS, "user-1", 10)
        }
        assertFailsWith<IllegalArgumentException> {
            dispatcher.isEnabled("flag_a", MobilePlatform.ANDROID, "", 10)
        }
        assertFailsWith<IllegalArgumentException> {
            dispatcher.enqueueEvent(TelemetryEvent("", MobilePlatform.IOS, "analytics", timestampMs = 1L))
        }
        val report = dispatcher.flushBatch()
        assertEquals(0, report.flushedCount)
        assertEquals(0, dispatcher.queueState.value.queuedCount)
    }

    @Test
    fun `malformed rules and configuration bounds rejected`() {
        val okTransport = TelemetryTransport { TransportAck(it.size) }
        assertFailsWith<IllegalArgumentException> {
            PlatformFeatureTelemetry(
                rules = listOf(FeatureFlagRule("bad_rollout", enabled = true, rolloutPercent = 105)),
                transport = okTransport
            )
        }
        assertFailsWith<IllegalArgumentException> {
            PlatformFeatureTelemetry(
                rules = listOf(
                    FeatureFlagRule("dup", enabled = true, rolloutPercent = 50),
                    FeatureFlagRule("dup", enabled = false, rolloutPercent = 0)
                ),
                transport = okTransport
            )
        }
        assertFailsWith<IllegalArgumentException> {
            PlatformFeatureTelemetry(rules = emptyList(), transport = okTransport, maxBatchSize = 0)
        }
    }

    @Test
    fun `boundary rollout percents version gate and queue capacity bounds`() = runTest {
        val dispatcher = PlatformFeatureTelemetry(
            rules = listOf(
                FeatureFlagRule("zero_rollout", enabled = true, rolloutPercent = 0),
                FeatureFlagRule("full_rollout", enabled = true, rolloutPercent = 100, minAppVersionCode = 20)
            ),
            transport = TelemetryTransport { TransportAck(it.size) },
            maxQueueCapacity = 2
        )
        assertFalse(dispatcher.isEnabled("zero_rollout", MobilePlatform.IOS, "u-1", appVersionCode = 50))
        assertFalse(dispatcher.isEnabled("full_rollout", MobilePlatform.ANDROID, "u-1", appVersionCode = 19))
        assertTrue(dispatcher.isEnabled("full_rollout", MobilePlatform.ANDROID, "u-1", appVersionCode = 20))

        assertTrue(dispatcher.enqueueEvent(TelemetryEvent("e1", MobilePlatform.IOS, "analytics", timestampMs = 1L)))
        assertTrue(dispatcher.enqueueEvent(TelemetryEvent("e2", MobilePlatform.IOS, "analytics", timestampMs = 2L)))
        assertFalse(dispatcher.enqueueEvent(TelemetryEvent("e3", MobilePlatform.IOS, "analytics", timestampMs = 3L)))
        assertEquals(2, dispatcher.queueState.value.queuedCount)
        assertEquals(1, dispatcher.queueState.value.droppedCount)
    }

    @Test
    fun `transport failure preserves queue until network recovers`() = runTest {
        var shouldFail = true
        val dispatcher = PlatformFeatureTelemetry(
            rules = emptyList(),
            transport = TelemetryTransport { batch ->
                if (shouldFail) throw IOException("socket timeout")
                TransportAck(batch.size)
            }
        )
        dispatcher.enqueueEvent(TelemetryEvent("crash_breadcrumb", MobilePlatform.ANDROID, "crash", timestampMs = 10L))
        val failedReport = dispatcher.flushBatch()
        assertFalse(failedReport.succeeded)
        assertEquals(0, failedReport.flushedCount)
        assertEquals(1, dispatcher.queueState.value.queuedCount)
        assertTrue(dispatcher.queueState.value.lastError!!.contains("socket timeout"))

        shouldFail = false
        val recovered = dispatcher.flushBatch()
        assertTrue(recovered.succeeded)
        assertEquals(1, recovered.flushedCount)
        assertEquals(0, dispatcher.queueState.value.queuedCount)
        assertEquals(null, dispatcher.queueState.value.lastError)
    }

    @Test
    fun `property cross platform flag bucketing parity and queue conservation invariant`() = runTest {
        val dispatcher = PlatformFeatureTelemetry(
            rules = listOf(FeatureFlagRule("search_v2", enabled = true, rolloutPercent = 50, minAppVersionCode = 5)),
            transport = TelemetryTransport { TransportAck(it.size) },
            maxBatchSize = 3,
            maxQueueCapacity = 10
        )
        for (i in 1..100) {
            val uid = "user-$i"
            val ios = dispatcher.isEnabled("search_v2", MobilePlatform.IOS, uid, appVersionCode = 10)
            val android = dispatcher.isEnabled("search_v2", MobilePlatform.ANDROID, uid, appVersionCode = 10)
            assertEquals(ios, android)
        }
        repeat(14) { idx ->
            dispatcher.enqueueEvent(TelemetryEvent("ev_$idx", if (idx % 2 == 0) MobilePlatform.IOS else MobilePlatform.ANDROID, "analytics", timestampMs = idx.toLong()))
        }
        dispatcher.flushBatch()
        val snap = dispatcher.queueState.value
        assertEquals(14, snap.flushedCount + snap.queuedCount + snap.droppedCount)
    }

    @Test
    fun `benchmark proves frame budget under 16ms and lossless recovery`() = runTest {
        val bench = TelemetryBenchmark.evaluate()
        assertEquals(20, bench.totalChecks)
        assertTrue(bench.naiveBaselinePassed < bench.dispatcherPassed)
        assertEquals(20, bench.dispatcherPassed)
        assertTrue(bench.p95DispatchMs < 16.0)
    }
}
