# Keel

A durable job queue and workflow engine, written from scratch in Go, with a TypeScript SDK and a live control room.

Keel writes every step of your work to its own log on disk before doing it, so a crash never loses a job and a workflow resumes from the exact step where it stopped.

Keel is a learning project. It is not meant for production use. See [docs/LIMITS.md](docs/LIMITS.md).

## Status

| Stage | What | State |
|---|---|---|
| 1 | Write-ahead log and crash recovery | Done |
| 2 | Queue: leases, retries, dead letter, idempotency keys | Next |
| 3 | Workflows | Planned |
| 4 | Control room | Planned |
| 5 | Three-node cluster with Raft | Planned |
| 6 | Chaos run, checker, benchmarks | Planned |

Full plan: [docs/PRD.md](docs/PRD.md). How stage 1 works: [docs/tour/01-log-and-recovery.md](docs/tour/01-log-and-recovery.md).

## Try stage 1

Needs Go 1.27 or newer.

```sh
cd engine
go test ./...                                   # includes the crash test
go run ./cmd/keelctl bench ../data/demo -n 200000 -writers 64
go run ./cmd/keelctl log dump ../data/demo | head
```

## Measured so far

Laptop: Intel Core i5-11260H, NVMe SSD, Windows 11, Go 1.27.4. Measured 2026-12-11 with `keelctl bench`. Every job is synced to disk before it is acknowledged unless marked otherwise.

| Writers | Jobs | Jobs per second |
|---|---|---|
| 1 | 20,000 | 3,750 |
| 8 | 20,000 | 15,500 |
| 64 | 200,000 | 92,000 – 97,000 |
| 64, no sync (not durable) | 200,000 | 69,000 – 71,000 |

One writer is limited by one disk sync per job. Many writers share each sync (group commit), so throughput grows with them. The no-sync run is slower because its batches stay small; see the reading guide.

Crash test: 10 rounds of killing the process at a random moment while 8 goroutines commit jobs. Over 31,000 acknowledged jobs, 0 lost.
