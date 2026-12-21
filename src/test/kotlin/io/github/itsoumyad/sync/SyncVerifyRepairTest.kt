package io.github.itsoumyad.sync

import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class SyncVerifyRepairTest {
    private val rubricPath: Path = Path.of("rubric.json")

    @Test
    fun loadsRubricAndRejectsMalformedWeights() {
        val rubric = SyncVerifyRepair.loadRubric(rubricPath)
        assertEquals(80, rubric.passThreshold)
        assertEquals(100, rubric.checks.sumOf { it.weight })

        val bad = Files.createTempFile("bad-rubric-", ".json")
        try {
            Files.writeString(
                bad,
                """{"version":"1.0","passThreshold":80,"maxRetries":5,"minTimestampMs":0,"maxTimestampMs":10,"checks":[{"id":"id_present","weight":20,"mechanical":true,"description":"bad"}]}"""
            )
            assertFailsWith<IllegalArgumentException> {
                SyncVerifyRepair.loadRubric(bad)
            }
        } finally {
            Files.deleteIfExists(bad)
        }
    }

    @Test
    fun mechanicalFaultsScoreLowThenRepairAndPassWithLedger() {
        val rubric = SyncVerifyRepair.loadRubric(rubricPath)
        val broken = SyncOperation(
            id = "  op-42  ",
            entityType = "  CART_ITEM  ",
            entityId = "item-99",
            operationType = OperationType.UPDATE,
            payload = mapOf("qty" to 2),
            clientTimestamp = -500L,
            retryCount = 99
        )

        val before = SyncVerifyRepair.verify(broken, rubric)
        assertEquals(20, before.score)
        assertFalse(before.passed)

        val ledger = Files.createTempFile("sync-repair-", ".jsonl")
        try {
            Files.deleteIfExists(ledger)
            val result = SyncVerifyRepair.verifyAndRepairLoop(
                op = broken,
                rubric = rubric,
                ledgerPath = ledger,
                fallbackTimestampMs = 1_760_000_000_000L
            )
            assertEquals(20, result.initialScore)
            assertEquals(100, result.finalScore)
            assertTrue(result.passed)
            assertEquals(1, result.roundsExecuted)
            assertEquals("op-42", result.operation.id)
            assertEquals("cart_item", result.operation.entityType)
            assertEquals(1_760_000_000_000L, result.operation.clientTimestamp)
            assertEquals(rubric.maxRetries, result.operation.retryCount)
            assertTrue(result.humanIssues.isEmpty())

            val lines = Files.readAllLines(ledger)
            assertEquals(1, lines.size)
            assertTrue(lines[0].contains("\"passed\":true"))
            println("SYNC_VERIFY_REPAIR: before=${result.initialScore} after=${result.finalScore} rounds=${result.roundsExecuted}")
        } finally {
            Files.deleteIfExists(ledger)
        }
    }

    @Test
    fun nonMechanicalFaultIsReportedAndLeftUntouched() {
        val rubric = SyncVerifyRepair.loadRubric(rubricPath)
        val missingData = SyncOperation(
            id = "op-human-1",
            entityType = "order",
            entityId = "",
            operationType = OperationType.CREATE,
            payload = emptyMap(),
            clientTimestamp = 1_760_000_000_000L,
            retryCount = 0
        )

        val result = SyncVerifyRepair.verifyAndRepairLoop(missingData, rubric)
        assertEquals(80, result.initialScore)
        assertEquals(80, result.finalScore)
        assertEquals(0, result.roundsExecuted)
        assertEquals("", result.operation.entityId)
        assertTrue(result.operation.payload.isEmpty())
        assertTrue(result.humanIssues.any { it.contains("entity_id_and_payload") })
    }

    @Test
    fun nonMechanicalWithStrictThresholdStaysFailedAndReportsHuman() {
        val rubric = SyncVerifyRepair.loadRubric(rubricPath).copy(passThreshold = 100)
        val missingPayload = SyncOperation(
            id = "  op-strict  ",
            entityType = "order",
            entityId = "ord-7",
            operationType = OperationType.UPDATE,
            payload = emptyMap(),
            clientTimestamp = 1_760_000_000_000L,
            retryCount = 0
        )
        val result = SyncVerifyRepair.verifyAndRepairLoop(missingPayload, rubric)
        assertFalse(result.passed)
        assertEquals("op-strict", result.operation.id)
        assertTrue(result.operation.payload.isEmpty())
        assertTrue(result.humanIssues.any { it.contains("empty payload") })
    }

    @Test
    fun missingRubricFileAndInvalidMaxRoundsFailClearly() {
        assertFailsWith<IllegalArgumentException> {
            SyncVerifyRepair.loadRubric(Path.of("does-not-exist.json"))
        }
        val rubric = SyncVerifyRepair.loadRubric(rubricPath)
        val op = SyncOperation(id = "ok", entityType = "item", entityId = "1", operationType = OperationType.DELETE)
        assertFailsWith<IllegalArgumentException> {
            SyncVerifyRepair.verifyAndRepairLoop(op, rubric, maxRounds = 4)
        }
    }
}
