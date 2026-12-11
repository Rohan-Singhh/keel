# Keel

A durable job queue and workflow engine, written from scratch in Go, with a TypeScript SDK and a live control room.

Keel writes every step of your work to its own log on disk before doing it, so a crash never loses a job and a workflow resumes from the exact step where it stopped.

Keel is a learning project. It is not meant for production use. See [docs/LIMITS.md](docs/LIMITS.md).

## Status

| Stage | What | State |
|---|---|---|
| 1 | Write-ahead log and crash recovery | Done |
| 2 | Queue: leases, retries, dead letter, idempotency keys; HTTP API; TypeScript SDK | Done |
| 3 | Workflows | Next |
| 4 | Control room | Planned |
| 5 | Three-node cluster with Raft | Planned |
| 6 | Chaos run, checker, benchmarks | Planned |

Full plan: [docs/PRD.md](docs/PRD.md). Reading guides: [stage 1, the log](docs/tour/01-log-and-recovery.md), [stage 2, the queue](docs/tour/02-queue.md). What Keel does not do: [docs/LIMITS.md](docs/LIMITS.md).

Delivery is **at-least-once**. A job can run twice if a worker dies after doing the work but before acking it. Every delivery carries an idempotency key; a handler that uses it makes the effect happen once (at-least-once + idempotency = effectively-once).

## Run a node

Needs Go 1.27 or newer.

```sh
cd engine
go test ./...                                   # 83 tests, includes the crash test
go run ./cmd/keeld -data ../data/node1          # prints: keeld listening on http://127.0.0.1:7070
```

In another terminal:

```sh
cd engine
go run ./cmd/keelctl submit -key welcome-1 email '{"to":"a@example.com"}'
go run ./cmd/keelctl status                     # job counts per queue and status
go run ./cmd/keelctl status <job-id>            # one job
curl -N http://127.0.0.1:7070/v1/events         # every applied event, live
go run ./cmd/keelctl log dump ../data/node1     # the log itself, one JSON event per line
```

The HTTP API (PRD 5.5) is described in [docs/design/02-queue.md](docs/design/02-queue.md): `POST /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/queues/{queue}/lease` (long poll with `wait_ms`), `POST /v1/jobs/{id}/ack|nack|heartbeat|requeue`, `GET /v1/queues/{queue}/dead`, `GET /v1/stats`, `GET /v1/events`, `GET /v1/cluster`. Errors are `{"error": "...", "code": "..."}`.

`keeld` flags: `-addr` (default `127.0.0.1:7070`; port `0` picks a free one), `-data`, `-id`, `-retry-base` (1s), `-retry-cap` (5m), `-nosync` (tests only, not durable).

## Use the TypeScript SDK

Needs Node 24. The SDK lives in `sdk-ts/` as an npm workspace (`@keel/sdk`); it is not published to npm and has no runtime dependencies.

```sh
npm install
npm test -w sdk-ts        # builds keeld with go build, runs it on a free port, 11 tests
```

```ts
import { KeelClient, Worker } from "@keel/sdk";

const client = new KeelClient({ urls: ["http://127.0.0.1:7070"] });

// A second submit with the same key returns the first job instead of a new one.
await client.submit("charge", { orderId: 42, amount: 4999 }, { idempotencyKey: "order-42", maxAttempts: 5 });

const worker = new Worker<{ orderId: number; amount: number }>(client, { queue: "charge", concurrency: 4, leaseMs: 30_000 });
worker.handle(async ({ payload, attempt, idempotencyKey }) => {
  // Pass the key on (here to a payment provider), so a redelivered job cannot charge twice.
  const charge = await payments.charge(payload.amount, { idempotencyKey });
  return { chargeId: charge.id }; // stored as the job's result; throwing nacks and retries with backoff
});
worker.start();
// later: await worker.stop();  // finishes running jobs first
```

The worker leases jobs (long poll), heartbeats every `leaseMs / 3`, acks what the handler returns and nacks what it throws. After `maxAttempts` failures the job moves to the dead-letter list (`client.dead(queue)`, `client.requeue(id)`).

## Measured so far (stage 1: the log)

Reproduce with `cd engine && go run ./cmd/keelctl bench ../data/bench -n 200000 -writers 64` (add `-nosync` for the unsynced row). These numbers were taken at the end of stage 1. Stage 2 changed `State.Apply` and added a subscriber hand-off to every commit; the table has not been re-measured since.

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
