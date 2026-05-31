package demo

import scala.concurrent.duration.FiniteDuration

// ── Log levels ────────────────────────────────────────────────────────────────
sealed trait LogLevel
case object INFO  extends LogLevel
case object WARN  extends LogLevel
case object ERROR extends LogLevel

// ── Core domain types ─────────────────────────────────────────────────────────

/**
 * A single log entry produced by a server.
 * Typed: the compiler knows exactly what every field is.
 */
case class LogEntry(
  source:     String,       // which server emitted this
  level:      LogLevel,
  method:     String,
  path:       String,
  statusCode: Int,
  latencyMs:  Int,
  timestamp:  Long = System.currentTimeMillis()
)

/**
 * Aggregated statistics over a window of log entries.
 * Computed via a pure `scan` fold — no mutable state.
 */
case class Stats(
  total:        Int,
  errors:       Int,
  warnings:     Int,
  avgLatencyMs: Double
) {
  val errorRatePct: Double = if (total == 0) 0.0 else (errors.toDouble / total) * 100

  override def toString: String =
    f"requests=$total  errors=$errors  warnings=$warnings  " +
    f"avg_latency=${avgLatencyMs}%.1fms  error_rate=${errorRatePct}%.1f%%"
}

object Stats {
  val empty: Stats = Stats(0, 0, 0, 0.0)

  /** Pure fold: combine a new log entry into the running stats. */
  def update(acc: Stats, log: LogEntry): Stats = {
    val newTotal    = acc.total + 1
    val newErrors   = acc.errors   + (if (log.level == ERROR) 1 else 0)
    val newWarnings = acc.warnings + (if (log.level == WARN)  1 else 0)
    val newAvgMs    = ((acc.avgLatencyMs * acc.total) + log.latencyMs) / newTotal
    Stats(newTotal, newErrors, newWarnings, newAvgMs)
  }
}

/**
 * An alert raised when the pipeline detects an anomaly.
 */
case class Alert(source: String, kind: AlertKind, message: String)

sealed trait AlertKind
case object HighErrorRate  extends AlertKind
case object SlowResponse   extends AlertKind
case object ServerError    extends AlertKind
