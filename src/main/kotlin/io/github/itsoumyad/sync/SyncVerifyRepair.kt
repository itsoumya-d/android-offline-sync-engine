package io.github.itsoumyad.sync

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.UUID

data class RubricCheck(
    val id: String,
    val weight: Int,
    val mechanical: Boolean,
    val description: String
)

data class SyncRubric(
    val version: String,
    val passThreshold: Int,
    val maxRetries: Int,
    val minTimestampMs: Long,
    val maxTimestampMs: Long,
    val checks: List<RubricCheck>
)

data class CheckFinding(
    val id: String,
    val passed: Boolean,
    val weight: Int,
    val mechanical: Boolean,
    val detail: String
)

data class VerifyReport(
    val score: Int,
    val passed: Boolean,
    val findings: List<CheckFinding>,
    val humanIssues: List<String>
)

data class RepairLoopResult(
    val initialScore: Int,
    val finalScore: Int,
    val passed: Boolean,
    val roundsExecuted: Int,
    val operation: SyncOperation,
    val humanIssues: List<String>,
    val ledgerLines: List<String>
)

object SyncVerifyRepair {
    const val MAX_ROUNDS: Int = 3

    fun loadRubric(path: Path): SyncRubric {
        if (!Files.isRegularFile(path)) {
            throw IllegalArgumentException("rubric file not found: $path")
        }
        val raw = Files.readString(path)
        val version = extractString(raw, "version")
        val passThreshold = extractLong(raw, "passThreshold").toInt()
        val maxRetries = extractLong(raw, "maxRetries").toInt()
        val minTimestampMs = extractLong(raw, "minTimestampMs")
        val maxTimestampMs = extractLong(raw, "maxTimestampMs")
        val checksBlock = Regex(""""checks"\s*:\s*\[(.*)]""", RegexOption.DOT_MATCHES_ALL)
            .find(raw)?.groupValues?.get(1)
            ?: throw IllegalArgumentException("rubric missing checks array")
        val checkObjects = Regex("""\{([^{}]*)}""").findAll(checksBlock).map { it.groupValues[1] }.toList()
        if (checkObjects.isEmpty()) {
            throw IllegalArgumentException("rubric checks array must not be empty")
        }
        val checks = checkObjects.map { obj ->
            RubricCheck(
                id = extractString(obj, "id"),
                weight = extractLong(obj, "weight").toInt(),
                mechanical = extractBoolean(obj, "mechanical"),
                description = extractString(obj, "description")
            )
        }
        val totalWeight = checks.sumOf { it.weight }
        if (totalWeight != 100) {
            throw IllegalArgumentException("rubric check weights must sum to 100, got $totalWeight")
        }
        if (passThreshold !in 1..100) {
            throw IllegalArgumentException("passThreshold must be in 1..100, got $passThreshold")
        }
        return SyncRubric(version, passThreshold, maxRetries, minTimestampMs, maxTimestampMs, checks)
    }

    fun verify(op: SyncOperation, rubric: SyncRubric): VerifyReport {
        val findings = rubric.checks.map { check ->
            when (check.id) {
                "id_present" -> {
                    val ok = op.id.isNotBlank() && op.id == op.id.trim()
                    CheckFinding(check.id, ok, check.weight, check.mechanical, if (ok) "ok" else "id blank or untrimmed")
                }
                "entity_type_normalized" -> {
                    val trimmed = op.entityType.trim()
                    val ok = trimmed.isNotEmpty() && op.entityType == trimmed.lowercase()
                    CheckFinding(check.id, ok, check.weight, check.mechanical, if (ok) "ok" else "entityType must be trimmed lowercase")
                }
                "timestamp_in_range" -> {
                    val ok = op.clientTimestamp in rubric.minTimestampMs..rubric.maxTimestampMs
                    CheckFinding(check.id, ok, check.weight, check.mechanical, if (ok) "ok" else "clientTimestamp ${op.clientTimestamp} out of range")
                }
                "retry_in_range" -> {
                    val ok = op.retryCount in 0..rubric.maxRetries
                    CheckFinding(check.id, ok, check.weight, check.mechanical, if (ok) "ok" else "retryCount ${op.retryCount} outside 0..${rubric.maxRetries}")
                }
                "entity_id_and_payload" -> {
                    val needsPayload = op.operationType != OperationType.DELETE
                    val ok = op.entityId.isNotBlank() && (!needsPayload || op.payload.isNotEmpty())
                    val detail = when {
                        op.entityId.isBlank() -> "missing entityId (human input required)"
                        needsPayload && op.payload.isEmpty() -> "empty payload for ${op.operationType} (human input required)"
                        else -> "ok"
                    }
                    CheckFinding(check.id, ok, check.weight, check.mechanical, detail)
                }
                else -> throw IllegalArgumentException("unknown rubric check id: ${check.id}")
            }
        }
        val score = findings.filter { it.passed }.sumOf { it.weight }
        val humanIssues = findings.filter { !it.passed && !it.mechanical }.map { "${it.id}: ${it.detail}" }
        return VerifyReport(score = score, passed = score >= rubric.passThreshold, findings = findings, humanIssues = humanIssues)
    }

    /** Repairs only mechanical faults (format, blank id, out-of-range bounds); never invents entityId or payload. */
    fun repair(op: SyncOperation, rubric: SyncRubric, fallbackTimestampMs: Long): Pair<SyncOperation, List<String>> {
        var current = op
        val actions = mutableListOf<String>()

        if (current.id.isBlank()) {
            current = current.copy(id = UUID.randomUUID().toString())
            actions += "generated missing id"
        } else if (current.id != current.id.trim()) {
            current = current.copy(id = current.id.trim())
            actions += "trimmed id"
        }

        val normalizedType = current.entityType.trim().lowercase()
        if (normalizedType.isNotEmpty() && current.entityType != normalizedType) {
            current = current.copy(entityType = normalizedType)
            actions += "normalized entityType to '$normalizedType'"
        }

        if (current.clientTimestamp !in rubric.minTimestampMs..rubric.maxTimestampMs) {
            val clamped = fallbackTimestampMs.coerceIn(rubric.minTimestampMs, rubric.maxTimestampMs)
            current = current.copy(clientTimestamp = clamped)
            actions += "clamped clientTimestamp to $clamped"
        }

        if (current.retryCount !in 0..rubric.maxRetries) {
            val clampedRetry = current.retryCount.coerceIn(0, rubric.maxRetries)
            current = current.copy(retryCount = clampedRetry)
            actions += "clamped retryCount to $clampedRetry"
        }

        return current to actions
    }

    fun verifyAndRepairLoop(
        op: SyncOperation,
        rubric: SyncRubric,
        ledgerPath: Path? = null,
        maxRounds: Int = MAX_ROUNDS,
        fallbackTimestampMs: Long = 1_760_000_000_000L
    ): RepairLoopResult {
        require(maxRounds in 1..MAX_ROUNDS) { "maxRounds must be in 1..$MAX_ROUNDS, got $maxRounds" }
        var current = op
        val initial = verify(current, rubric)
        val ledgerLines = mutableListOf<String>()

        if (initial.passed) {
            val line = toLedgerJson(0, initial.score, true, emptyList(), initial.humanIssues)
            ledgerLines += line
            writeLedger(ledgerPath, ledgerLines)
            return RepairLoopResult(initial.score, initial.score, true, 0, current, initial.humanIssues, ledgerLines)
        }

        var rounds = 0
        var lastReport = initial
        for (round in 1..maxRounds) {
            val (repaired, actions) = repair(current, rubric, fallbackTimestampMs)
            if (actions.isEmpty()) {
                break
            }
            rounds = round
            current = repaired
            lastReport = verify(current, rubric)
            ledgerLines += toLedgerJson(round, lastReport.score, lastReport.passed, actions, lastReport.humanIssues)
            if (lastReport.passed) {
                break
            }
        }
        if (ledgerLines.isEmpty()) {
            ledgerLines += toLedgerJson(0, lastReport.score, lastReport.passed, emptyList(), lastReport.humanIssues)
        }
        writeLedger(ledgerPath, ledgerLines)
        return RepairLoopResult(
            initialScore = initial.score,
            finalScore = lastReport.score,
            passed = lastReport.passed,
            roundsExecuted = rounds,
            operation = current,
            humanIssues = lastReport.humanIssues,
            ledgerLines = ledgerLines
        )
    }

    private fun writeLedger(ledgerPath: Path?, lines: List<String>) {
        if (ledgerPath == null) return
        ledgerPath.parent?.let { Files.createDirectories(it) }
        val text = lines.joinToString("\n") + "\n"
        Files.writeString(ledgerPath, text, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
    }

    private fun escapeJson(s: String): String =
        s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")

    private fun toLedgerJson(
        round: Int,
        score: Int,
        passed: Boolean,
        actions: List<String>,
        humanIssues: List<String>
    ): String {
        val actJson = actions.joinToString(",") { "\"${escapeJson(it)}\"" }
        val humJson = humanIssues.joinToString(",") { "\"${escapeJson(it)}\"" }
        return """{"round":$round,"score":$score,"passed":$passed,"actions":[$actJson],"humanIssues":[$humJson]}"""
    }

    private fun extractString(json: String, key: String): String =
        Regex(""""$key"\s*:\s*"([^"]*)"""").find(json)?.groupValues?.get(1)
            ?: throw IllegalArgumentException("rubric missing string field '$key'")

    private fun extractLong(json: String, key: String): Long =
        Regex(""""$key"\s*:\s*(-?\d+)""").find(json)?.groupValues?.get(1)?.toLongOrNull()
            ?: throw IllegalArgumentException("rubric missing integer field '$key'")

    private fun extractBoolean(json: String, key: String): Boolean =
        Regex(""""$key"\s*:\s*(true|false)""").find(json)?.groupValues?.get(1)?.toBooleanStrictOrNull()
            ?: throw IllegalArgumentException("rubric missing boolean field '$key'")
}
