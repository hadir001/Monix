package demo

import monix.eval.Task
import monix.execution.Scheduler.Implicits.global
import scala.concurrent.Future
import scala.concurrent.ExecutionContext.Implicits.{global => ec}
import scala.concurrent.duration._

/**
 * TaskVsFuture
 *
 * The core pitch of Monix in 3 points:
 *   1. Eager vs Lazy
 *   2. Reusability
 *   3. Cancellation
 *
 * Run this FIRST in the presentation — it sets up why Task exists at all.
 */
object TaskVsFuture extends App {

  println("─" * 55)
  println("  MONIX — Task vs Future")
  println("─" * 55)

  // ── 1. EAGER vs LAZY ────────────────────────────────────────────────────
  println("\n▶  1. Eager vs Lazy\n")

  // Future starts running the moment it is defined — side effect happens NOW
  val future = Future { println("  [Future] I run immediately on creation") }

  // Task is just a description — nothing happens yet
  val task = Task { println("  [Task]   I run only when explicitly called") }

  Thread.sleep(100) // let Future finish printing

  println("\n  task is defined but silent. Running it now:")
  task.runSyncUnsafe(5.seconds)

  // ── 2. REUSABILITY ───────────────────────────────────────────────────────
  println("\n▶  2. Reusability\n")

  // Future is memoized — reusing it doesn't re-run the computation
  val sharedFuture = Future { println("  [Future] computing..."); 42 }
  // whether you use sharedFuture once or ten times, it ran exactly once above

  // Task re-executes every time — it's a recipe, not a result
  val sharedTask = Task { println("  [Task]   computing..."); 42 }

  println("  Running sharedTask twice:")
  sharedTask.runSyncUnsafe(5.seconds)
  sharedTask.runSyncUnsafe(5.seconds)
  println("  → Task ran twice. Future would have run once (already done on definition).")

  // ── 3. CANCELLATION ──────────────────────────────────────────────────────
  println("\n▶  3. Cancellation\n")

  // Future: once started, you cannot stop it
  // Task: start returns a Fiber — cancel it any time

  val longRunning = Task.sleep(10.seconds) >> Task(println("  [Task] finished long job"))

  println("  Starting long Task as a fiber...")
  val fiber = longRunning.runAsync(_ => ())

  Thread.sleep(300)

  fiber.cancel()
  println("  [Task] fiber cancelled — job never completed")
  println("  → With Future this is impossible: no cancel(), no way to stop it.")

  println("\n" + "─" * 55)
  println("  Summary")
  println("─" * 55)
  println("""
  Future                        Task
  ──────────────────────────────────────────
  Eager  — runs on creation     Lazy  — runs when you say so
  Memoized — result cached      Pure  — re-executes each time
  No cancellation               Cancellable via Fiber
  Hard to compose safely        Composable with map/flatMap/parMap
  """)
}
