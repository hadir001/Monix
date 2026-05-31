package demo

import monix.reactive.Observable
import scala.concurrent.duration._
import scala.util.Random

object LogGenerator {

  private val endpoints = List(
    ("GET",    "/api/users",    200, 12),
    ("GET",    "/api/products", 200,  8),
    ("POST",   "/api/orders",   201, 35),
    ("GET",    "/api/orders",   429, 55),
    ("POST",   "/api/payment",  500, 120),
    ("GET",    "/api/health",   200,  3),
    ("DELETE", "/api/session",  204, 10),
    ("GET",    "/api/users",    503, 200),
  )

  private def randomEntry(source: String): LogEntry = {
    val (method, path, status, baseLatency) = endpoints(Random.nextInt(endpoints.size))
    val latency = math.max(1, baseLatency + Random.nextInt(20) - 10)
    val level   = status match {
      case s if s >= 500 => ERROR
      case s if s >= 400 => WARN
      case _             => INFO
    }
    LogEntry(source, level, method, path, status, latency)
  }

  def serverStream(name: String, interval: FiniteDuration): Observable[LogEntry] =
    Observable.interval(interval).map(_ => randomEntry(name))

  // New API: Observable(seq).merge instead of deprecated Observable.merge(...)
  val allServers: Observable[LogEntry] =
    Observable(
      serverStream("server-A", 300.millis),
      serverStream("server-B", 450.millis),
      serverStream("server-C", 380.millis)
    ).merge
}
