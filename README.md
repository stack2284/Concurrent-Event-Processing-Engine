# Concurrent Event Processing Engine

A single-process, in-memory account-transfer event processing engine written in Go (standard library only, Go 1.24). Transfer events are validated, deduplicated, partitioned across worker goroutines, applied to an atomic ledger with compensating credits on simulated post-debit faults, retried on failure, and optionally persisted to a CRC32C-checked write-ahead log (WAL) for crash recovery.

---

## Project Layout

```text
cmd/engine/          CLI entrypoints: bench, suite, serve
internal/
├── bench/           Synthetic workload generator, runner, and ledger check
├── dedupe/          Open-addressing 64-bit deduplication set with tombstone compaction
├── engine/          Core pipeline: admission, routing, workers, DLQ, WAL recovery
├── event/           Event struct definition
├── hash/            SplitMix64 mixing and fast range reduction
├── ledger/          Cache-line padded atomic account balances
├── metrics/         Sharded ingest counters and log-linear latency histogram
├── retry/           Single-goroutine min-heap timer scheduler for backoff retries
├── ring/            Bounded lock-free MPSC ring queue with batch dequeue
├── server/          HTTP API and Prometheus-format metrics handler
├── trace/           Sampled in-memory execution span recorder
└── wal/             Append-only CRC32C write-ahead log with group commit and recovery
.github/workflows/   Offline CI workflow (vet, race tests, build)
Makefile             Build, test, race, vet, bench, suite, and clean targets
```

---

## How It Works

### Ingestion, Validation & Deduplication
- **Admission (`internal/engine`)**: Supports blocking (`Ingest`, `IngestBatch`) and non-blocking (`TryIngest`, `TryIngestBatch`) admission in chunks of up to 64 events. Each event is checked for `ID <= dedupe.MaxID`, `Amount > 0`, `From != To`, and valid account indices.
- **Deduplication (`internal/dedupe`)**: Fixed-capacity power-of-two open-addressing table using linear probing (`maxProbe = 1024`) and atomic `CompareAndSwapUint64` under a read-write lock. Removals write tombstones; when tombstones reach 25% of table size or a probe hits the limit while tombstones exist, the table compacts under an exclusive write lock so churn does not exhaust probes.
- **Backpressure**: In non-blocking mode (`TryIngest` / `TryIngestBatch`), events whose target worker queue is full are removed from the dedupe set, recorded as `KindVoid` in the WAL (and waited on for `Sync` in `ack` mode), and reported as throttled (`429 Too Many Requests` over HTTP).

### Partitioning & Worker Queues
- **Account Affinity**: Events are partitioned by `hash.Range(hash.Mix(uint64(from)), workers)`, serializing all debits for a given source account onto one worker goroutine.
- **Ring Queues (`internal/ring`)**: Per-worker bounded MPSC Vyukov ring queues. Workers pop batches of up to 64 events, spinning briefly before parking on a wake channel.

### Ledger, Retries & Dead-Letter Queue
- **Atomic Ledger (`internal/ledger`)**: Balances are stored as `atomic.Int64` padded to 64 bytes (`[56]byte`) to avoid false sharing.
- **Execution & Compensation**: A worker debits `From` via CAS (rejecting with `KindReject` on insufficient funds) and credits `To`. If a configured post-debit fault triggers (`CommitFaultRate`), the worker credits `From` back and schedules a retry.
- **Retries & DLQ (`internal/retry`, `internal/engine`)**: Failed events enter a single-goroutine binary min-heap timer with exponential backoff and random jitter. After `MaxAttempts`, events move to an in-memory dead-letter queue (logged as `KindDead`), which can be listed or replayed over HTTP.

### Durability & Recovery
- **Write-Ahead Log (`internal/wal`)**: Append-only binary log with Castagnoli CRC32C checksums on every accept and outcome record (`KindCommit`, `KindReject`, `KindDead`, `KindVoid`).
- **Sync Modes**:
  - `buffered`: Writes to the OS page cache without calling `Sync`.
  - `group`: Background flusher coalesces writes and calls `Sync` asynchronously.
  - `ack`: Admission (`AppendAccepts`) and backpressure voids (`KindVoid`) wait until `Sync` completes for the batch.
- **Crash Recovery**: On startup, `Recover` replays valid records from offset 0, truncates any torn or corrupt tail, restores dedupe keys, ledger balances, and DLQ entries, and re-enqueues accepted events that have no terminal outcome.
- **Error Propagation**: WAL write/sync errors do not advance the synced watermark and are surfaced via `WALError()`, `Drain()`, and ingestion calls (returning HTTP 500 on `/ingest`).

---

## Setup, Build & Test

### Prerequisites
- Go 1.24+ (no external module dependencies)

### Commands

```bash
# Build binary into git-ignored build/ directory
make build

# Run static analysis
make vet

# Run unit and integration tests
make test

# Run tests with Go race detector
make race

# Remove build artifacts
make clean
```

---

## Running the Server

```bash
./build/engine serve \
  -addr :8080 \
  -accounts 10000 \
  -balance 1000000 \
  -workers 8 \
  -queue 4096 \
  -wal-path ./engine.wal \
  -wal-mode group
```

The server traps `SIGINT` and `SIGTERM`, applies HTTP read/write/idle timeouts, shuts down the HTTP listener, drains pending engine work, and closes the WAL before exiting.

### HTTP API

| Method | Path | Description |
|---|---|---|
| `POST` | `/ingest` | Ingest a JSON array of transfer events (max 8 MiB). Returns `202` on accept, `429` if any event is throttled, `400` on malformed JSON, `503` if dedupe capacity is full, `500` on internal/WAL error |
| `GET` | `/balance/{account}` | Return current balance for an account ID |
| `GET` | `/metrics` | Prometheus-compatible plain-text metrics |
| `GET` | `/traces` | Return sampled execution traces (`?limit=N`, default 20) |
| `GET` | `/deadletters` | List dead-lettered events |
| `POST` | `/deadletters/replay` | Re-enqueue all dead-lettered events |
| `GET` | `/healthz` | Liveness check (`200 OK`) |

Example request:

```bash
curl -X POST http://localhost:8080/ingest \
  -H "Content-Type: application/json" \
  -d '[
    {"id": 1001, "from": 12, "to": 45, "amount": 250},
    {"id": 1002, "from": 45, "to": 90, "amount": 100}
  ]'
```

Example response (`202 Accepted`):

```json
{
  "accepted": 2,
  "duplicates": 0,
  "invalid": 0,
  "throttled": 0
}
```

---

## Benchmarks

The CLI includes a synthetic workload generator and ledger conservation verifier (`internal/bench`). Note that the reported `events/s` column divides total offered events (including rejected duplicates) by wall time.

```bash
# Run a single synthetic scenario
./build/engine bench -events 1000000 -dup 0.1 -fault 0.02 -wal group

# Run the full scenario matrix
make suite
```

### Measured results

Command: `make suite`, run 3 times on 2026-12-27. Machine: Apple M4 Pro, 14 cores, macOS. Synthetic in-memory load, no network. Events/s counts offered events, including duplicates.

| Scenario | Workers | Events offered | Events/s, median (min to max) | p99, median run | Ledger consistent |
|---|---:|---:|---:|---:|---|
| baseline | 14 | 2,000,000 | 15.43M (15.35M to 21.03M) | 82µs | yes |
| dup10 | 14 | 2,200,000 | 21.52M (20.16M to 23.29M) | 4.194ms | yes |
| dup10+fault2 | 14 | 2,200,000 | 21.52M (21.38M to 22.19M) | 25.166ms | yes |
| dup10+fault20 | 14 | 2,200,000 | 1.76M (1.75M to 1.76M) | 1.20796s | yes |
| skew50 | 14 | 2,200,000 | 19.96M (19.73M to 20.45M) | 983µs | yes |
| paced300k | 14 | 2,200,000 | 300.0k (300.0k to 300.0k) | 393µs | yes |
| wal=buffered | 14 | 2,200,000 | 9.50M (9.10M to 9.67M) | 655µs | yes |
| wal=group | 14 | 2,200,000 | 9.99M (9.97M to 10.05M) | 590µs | yes |
| wal=ack | 14 | 220,000 | 32.3k (32.2k to 32.4k) | 9.437ms | yes |
| workers=1 | 1 | 2,200,000 | 4.74M (4.53M to 4.85M) | 786µs | yes |
| workers=2 | 2 | 2,200,000 | 8.46M (8.34M to 8.75M) | 295µs | yes |
| workers=4 | 4 | 2,200,000 | 13.30M (13.21M to 13.48M) | 295µs | yes |
| workers=8 | 8 | 2,200,000 | 19.11M (19.11M to 19.42M) | 360µs | yes |
| workers=14 | 14 | 2,200,000 | 21.93M (21.80M to 22.34M) | 11.534ms | yes |

Throughput varies between runs, so read these as a range. The version before the latest fixes, run alternately on the same machine, was in the same range (for example `workers=14` 20.9M before and 21.9M after).

### Earlier results (from an older README)

The tables below are preserved from an earlier version of this README (reported as Apple Silicon 14-core, Go 1.24, 2,000,000 unique events, 100,000 accounts, 4 producers submitting batches of 128). The raw output of those runs was not saved. The table above is the current measurement; the old baseline and `none` figures are higher than its medians.

| Scenario | Workers | Offered Events | Throughput (ev/s) | Latency p50 | Latency p99 | Duplicates | Retries | Comp | DLQ | Ledger Consistent |
|---|---|---|---|---|---|---|---|---|---|---|
| Baseline | 14 | 2,000,000 | ~21.2M | 15 µs | 3.4 ms | 0 | 0 | 0 | 0 | Yes |
| 10% Duplicates | 14 | 2,200,000 | ~21.0M | 13 µs | 82 µs | 200,000 | 0 | 0 | 0 | Yes |
| 10% Dups, 2% Faults | 14 | 2,200,000 | ~24.3M | 20 µs | 9.4 ms | 200,000 | ~82k | ~41k | 0 | Yes |
| 10% Dups, 20% Faults | 14 | 2,200,000 | ~2.0M | 9.4 ms | 1.0 s | 200,000 | ~1.12M | ~499k | 4,398 | Yes |
| Skewed (50% on 10 accounts) | 14 | 2,200,000 | ~21.5M | 18 µs | 590 µs | 200,000 | ~82k | ~41k | 0 | Yes |
| Paced (300k target/s) | 14 | 2,200,000 | 300,000 | 25 µs | 426 µs | 200,000 | ~82k | ~41k | 0 | Yes |

Durability modes (10% duplicates, 2% faults):

| Mode | Throughput | Latency p99 | Recovery Behavior |
|---|---|---|---|
| `none` (in-memory) | ~24.3M ev/s | 9.4 ms | Non-durable |
| `buffered` | ~11.4M ev/s | 492 µs | OS page-cache dependent |
| `group` | ~12.4M ev/s | 426 µs | Asynchronous group `Sync` |
| `ack` (200k events) | ~31.7k ev/s | 14.7 ms | Synchronous `Sync` per batch |

---

## Known Limits

- **Single process**: No distributed consensus, clustering, or cross-node replication.
- **No WAL compaction or checkpointing**: The WAL grows monotonically and full startup replay scales with total log size.
- **Async outcome logging**: Even in `ack` mode, worker outcome records (`KindCommit`, `KindReject`, `KindDead`) are appended asynchronously; an unclean crash before a commit outcome flushes can re-execute that accepted transfer on recovery.
- **Fixed deduplication capacity**: The dedupe table is sized at startup (`-dedupe`). Tombstone churn is compacted, but exceeding live-key capacity returns `dedupe.ErrFull` (HTTP 503).
- **Event ID ceiling**: `uint64` IDs reserve internal sentinel values; the maximum valid ID is `math.MaxUint64 - 2`.
- **In-memory DLQ replay**: Replaying dead letters re-enqueues them in memory without rewriting WAL outcome records.
