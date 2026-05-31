package demo

import monix.eval.Task
import monix.execution.Scheduler.Implicits.global
import monix.reactive.Observable
import scala.concurrent.duration._

object Pipeline {

  private val RED    = "\u001b[31m"
  private val YELLOW = "\u001b[33m"
  private val GREEN  = "\u001b[32m"
  private val CYAN   = "\u001b[36m"
  private val BOLD   = "\u001b[1m"
  private val RESET  = "\u001b[0m"

  private def levelColor(level: LogLevel): String = level match {
    case ERROR => RED
    case WARN  => YELLOW
    case INFO  => GREEN
  }

  def printLog(log: LogEntry): Task[Unit] = Task {
    val col   = levelColor(log.level)
    val level = f"${log.level}%-5s"
    println(f"$col[$level]$RESET  ${log.source}  ${log.method}%-6s ${log.path}%-20s  ${log.statusCode}  ${log.latencyMs}%4dms")
  }

  // scan: pure running fold, no mutable state
  def runningStats(stream: Observable[LogEntry]): Observable[Stats] =
    stream.scan(Stats.empty)(Stats.update)

  // bufferTimed: backpressure — batch a fast producer into time windows
  def periodicStats(stream: Observable[LogEntry]): Observable[Stats] =
    stream
      .bufferTimed(2.seconds)
      .filter(_.nonEmpty)
      .map(batch => batch.foldLeft(Stats.empty)(Stats.update))

  def serverErrorAlerts(stream: Observable[LogEntry]): Observable[Alert] =
    stream
      .filter(_.level == ERROR)
      .map(log => Alert(log.source, ServerError, s"${log.method} ${log.path} → ${log.statusCode}"))

  def slowResponseAlerts(stream: Observable[LogEntry], thresholdMs: Int = 100): Observable[Alert] =
    stream
      .filter(_.latencyMs > thresholdMs)
      .map(log => Alert(log.source, SlowResponse, f"${log.method} ${log.path} took ${log.latencyMs}ms"))

  def errorRateAlerts(stream: Observable[LogEntry], windowSize: Int = 10, thresholdPct: Double = 30.0): Observable[Alert] =
    stream
      .bufferSliding(windowSize, 1)
      .filter(_.size == windowSize)
      .map(w => (w.last, w.count(_.level == ERROR).toDouble / windowSize * 100))
      .filter(_._2 >= thresholdPct)
      .map { case (last, rate) =>
        Alert(last.source, HighErrorRate, f"Error rate ${rate}%.1f%% over last $windowSize requests")
      }

  def printAlert(alert: Alert): Task[Unit] = Task {
    val kind = alert.kind match {
      case ServerError   => s"${RED}SERVER ERROR${RESET}"
      case SlowResponse  => s"${YELLOW}SLOW RESPONSE${RESET}"
      case HighErrorRate => s"${RED}HIGH ERROR RATE${RESET}"
    }
    println(s"  ${BOLD}⚠  ALERT${RESET} [${alert.source}] $kind — ${alert.message}")
  }

  def printStats(stats: Stats): Task[Unit] = Task {
    println(s"  ${CYAN}▶ STATS${RESET}  $stats")
  }

  def printBatchStats(stats: Stats, batchSize: Int): Task[Unit] = Task {
    println(s"  ${CYAN}▶ BATCH ($batchSize entries)${RESET}  $stats")
  }
}
