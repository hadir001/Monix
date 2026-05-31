package demo

import monix.eval.Task
import monix.execution.Scheduler.Implicits.global
import monix.reactive.Observable
import scala.concurrent.duration._

object Main extends App {

  private val BOLD  = "\u001b[1m"
  private val RESET = "\u001b[0m"
  private val LINE  = "─" * 65

  val header: Task[Unit] = Task {
    println(LINE)
    println(s"  ${BOLD}MONIX — Real-time Log Processing Pipeline${RESET}")
    println(LINE)
  }

  def section(title: String): Task[Unit] = Task {
    println(s"\n$LINE")
    println(s"  ${BOLD}$title${RESET}")
    println(LINE)
  }

  // ── PART 1 — Raw logs + running stats ────────────────────────────────────
  // publish/connect pattern: subscribe first, connect second
  val part1: Task[Unit] = for {
    stream     <- Task(LogGenerator.allServers.take(12).publish)
    printLogs   = stream.mapEval(Pipeline.printLog).completedL
    printStats  = Pipeline.runningStats(stream).filter(_.total % 4 == 0).mapEval(Pipeline.printStats).completedL
    // start both consumers as fibers BEFORE connecting
    f1         <- printLogs.start
    f2         <- printStats.start
    _          <- Task(stream.connect())   // now start the upstream
    _          <- f1.join
    _          <- f2.join
  } yield ()

  // ── PART 2 — Backpressure: bufferTimed ───────────────────────────────────
  val part2: Task[Unit] =
    Pipeline.periodicStats(LogGenerator.allServers.take(20))
      .take(3)
      .mapEval(s => Pipeline.printBatchStats(s, 20 / 3))
      .completedL

  // ── PART 3 — Full concurrent pipeline ────────────────────────────────────
  val part3: Task[Unit] = for {
    stream      <- Task(LogGenerator.allServers.take(30).publish)
    logBranch    = stream.mapEval(Pipeline.printLog).completedL
    statsBranch  = Pipeline.runningStats(stream).filter(_.total % 5 == 0).mapEval(Pipeline.printStats).completedL
    alertBranch  = Observable(
                     Pipeline.serverErrorAlerts(stream),
                     Pipeline.slowResponseAlerts(stream, thresholdMs = 80)
                   ).merge.mapEval(Pipeline.printAlert).completedL
    f1          <- logBranch.start
    f2          <- statsBranch.start
    f3          <- alertBranch.start
    _           <- Task(stream.connect())
    _           <- f1.join
    _           <- f2.join
    _           <- f3.join
  } yield ()

  // ── PART 4 — Cancellation ─────────────────────────────────────────────────
  val part4: Task[Unit] = for {
    fiber <- LogGenerator.allServers.mapEval(Pipeline.printLog).completedL.start
    _     <- Task.sleep(1.second)
    _     <- fiber.cancel
    _     <- Task(println("\n  ✓ Pipeline cancelled cleanly after 1s"))
  } yield ()

  // ── Run ───────────────────────────────────────────────────────────────────
  val program: Task[Unit] = for {
    _ <- header
    _ <- section("PART 1 — Raw logs + running stats (scan)")
    _ <- part1
    _ <- section("PART 2 — Backpressure: bufferTimed batching")
    _ <- part2
    _ <- section("PART 3 — Full concurrent pipeline (logs + stats + alerts)")
    _ <- part3
    _ <- section("PART 4 — Cancellation")
    _ <- part4
    _ <- Task(println(s"\n$LINE\n  Done.\n$LINE"))
  } yield ()

  program.runSyncUnsafe(120.seconds)
}
