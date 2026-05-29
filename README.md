# batchlite

[![CI](https://github.com/marco6/batchlite/actions/workflows/ci.yml/badge.svg)](https://github.com/marco6/batchlite/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/marco6/batchlite.svg)](https://pkg.go.dev/github.com/marco6/batchlite)
[![Go Report Card](https://goreportcard.com/badge/github.com/marco6/batchlite)](https://goreportcard.com/report/github.com/marco6/batchlite)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**Transparent write-batching for SQLite in Go.** Drop it in between your driver and `sql.OpenDB` — no query changes needed.

SQLite serialises all writes on a single connection. Under concurrent load, each goroutine queues behind the previous writer's `COMMIT`, paying the full fsync cost every time. `batchlite` wraps many concurrent writes into a single `COMMIT`, slashing I/O overhead and delivering **up to 110× more throughput** in write-heavy workloads.

## How it works

`batchlite` holds one real connection with a `BEGIN` transaction permanently open. Every call to `sql.OpenDB` gets a lightweight *virtual connection* that shares this single real connection via a channel-based mutex. When the first write arrives, a commit timer fires after a configurable fraction of the estimated commit latency (EWMA). All writes that land before the timer fires are flushed together in one `COMMIT`. User-level transactions are nested using `SAVEPOINT`.

```
goroutine 1 ──► INSERT  ┐
goroutine 2 ──► INSERT  ├──► single COMMIT  ──► disk
goroutine 3 ──► BEGIN   ┘
```

## Installation

```bash
go get github.com/marco6/batchlite
```

## Usage

```go
import (
    "database/sql"
    "time"

    "github.com/marco6/batchlite"
    _ "modernc.org/sqlite"
)

// 1. Get a driver.Connector for your SQLite driver.
db, _ := sql.Open("sqlite", "app.db")
drv := db.Driver()
db.Close()
connector := myDSNConnector{dsn: "app.db", driver: drv} // implement driver.Connector

// 2. Wrap it with batchlite.
bc, err := batchlite.New(connector, batchlite.Config{
    TargetLatencyDrop: 0.25,          // wait 25% of estimated commit latency
    EWMAAlpha:         0.1,           // smoothing factor for latency estimator
    InitialLatency:    time.Millisecond,
})
if err != nil {
    log.Fatal(err)
}
defer bc.Close() // flushes any pending batch

// 3. Use it like any other *sql.DB — no API changes.
sqlDB := sql.OpenDB(bc)
sqlDB.SetMaxOpenConns(8) // virtual connections are cheap
```

## Configuration

| Field | Type | Description |
|---|---|---|
| `TargetLatencyDrop` | `float64` [0, 1) | Fraction of estimated commit latency to wait before flushing. `0` = flush ASAP; `0.5` = wait half the estimated commit time, batching more writes. |
| `EWMAAlpha` | `float64` (0, 1] | Smoothing factor for the commit-latency EWMA. Higher = more reactive to recent observations. |
| `InitialLatency` | `time.Duration` | Seed value for the latency estimator before any real commits are observed. |

## Benchmarks

Run on an Intel Core Ultra 9 275HX. Baseline is a plain `*sql.DB` with `MaxOpenConns(1)` (required for SQLite write safety).

```
BenchmarkSingleWriter/drop=0%           314    11,168 µs/op    ← ~1.3× overhead (no concurrency to batch)
BenchmarkSingleWriter_Baseline          412     8,576 µs/op

BenchmarkConcurrentWriters/drop=25%   7,827       477 µs/op    ← 9.6× faster
BenchmarkConcurrentWriters_Baseline   1,429     4,577 µs/op

BenchmarkReadWriteMix/drop=0%         4,671       862 µs/op    ← 2.6× faster (80% reads, 20% writes)
BenchmarkReadWriteMix_Baseline        1,627     2,279 µs/op

BenchmarkBatchedTransaction/drop=50% 30,360       102 µs/op    ← 110× faster (10-row transactions)
BenchmarkBatchedTransaction_Baseline    314    11,306 µs/op
```

> **Single-writer workloads see a small overhead** — `batchlite` shines when multiple goroutines write concurrently.

## Caveats

- **SQLite only** (or any driver that exposes a single-connection write path). `batchlite` is explicitly designed around SQLite's single-writer model.
- Reads issued outside a transaction may observe uncommitted writes from other goroutines. The `rows.Close()` call returns an error if the surrounding batch ultimately rolls back, so callers can detect this.
- `TargetLatencyDrop > 0` adds latency to individual writes in exchange for higher throughput. Tune it to your workload.
