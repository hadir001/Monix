# Monix Demo — Real-time Log Processing Pipeline

A focused demo showing how Monix solves real problems with **FP, Typing, Streaming, and Concurrency**.

## The scenario

Three servers emit logs continuously. The pipeline:
- Displays every log entry as it arrives
- Computes running statistics (error rate, avg latency)
- Detects anomalies and raises typed alerts
- All three consumers run **concurrently** on the same stream

## Run

```bash
sbt run
```

## Project structure

```
src/main/scala/demo/
├── Domain.scala        # Typed model: LogEntry, Stats, Alert, LogLevel
├── LogGenerator.scala  # Observable streams simulating 3 live servers
├── Pipeline.scala      # Pure FP processing: scan, groupBy, alert rules
└── Main.scala          # Wires everything, demonstrates concurrency
```

## What each part demonstrates

### Part 1 — Raw logs + running stats
- `Observable.merge` combining 3 server streams
- `scan` for pure stateful aggregation (no mutable vars)
- `Task.parMap2` to run log printing and stats concurrently

### Part 2 — Backpressure
- `bufferTimed` batches a fast producer into time windows
- Consumer never gets overwhelmed regardless of producer speed

### Part 3 — Full concurrent pipeline
- `publish` multicasts one stream to 3 independent branches
- Logs, stats, and alerts processed simultaneously
- `Task.parMap3` — zero blocking

### Part 4 — Cancellation
- `task.start` launches a background fiber
- `fiber.cancel` stops it cleanly — impossible with Future

## Core concepts

| Problem | Monix solution |
|---|---|
| Eager Future, runs immediately | `Task` is lazy — runs only when you say so |
| Future not reusable | `Task` is a pure value, compose freely |
| No cancellation | `fiber.cancel` stops any Task cleanly |
| Memory blow-up on fast streams | `bufferTimed` + backpressure in Observable |
| Parallel boilerplate | `parMap`, `parSequence` — one line |
| Runtime type errors | `Observable[LogEntry]` → `Observable[Alert]` — compiler enforced |
