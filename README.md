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

Results on this laptop swing 2–3× between runs minutes apart (the same build measured 3,750 and 1,031 jobs/s with one writer), so ranges are shown. Treat them as rough.

| Writers | Jobs | Jobs per second (low – high seen) |
|---|---|---|
| 1 | 20,000 | 1,000 – 3,750 |
| 8 | 20,000 | 3,600 – 15,500 |
| 64 | 200,000 | 17,600 – 97,000 |
| 64, no sync (not durable) | 200,000 | 37,000 – 71,000 |

One writer is limited by one disk sync per job. Many writers share each sync (group commit), so throughput grows with them. When the disk was fast, the no-sync run was oddly *slower* than the synced one; when the disk was slow it was faster, as expected. Not yet profiled; see the reading guide.

Crash test: 10 rounds of killing the process at a random moment while 8 goroutines commit jobs. Runs so far acknowledged between 9,000 and 31,000 jobs each, with 0 lost in every run.
