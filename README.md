# Keel

A durable job queue and workflow engine, written from scratch in Go, with a TypeScript SDK and a live control room.

Keel writes every step of your work to its own log on disk before doing it, so a crash never loses a job and a workflow resumes from the exact step where it stopped.

Keel is a learning project. It is not meant for production use. See [docs/LIMITS.md](docs/LIMITS.md).

## Status

| Stage | What | State |
|---|---|---|
| 1 | Write-ahead log and crash recovery | Done |
| 2 | Queue: leases, retries, dead letter, idempotency keys; HTTP API; TypeScript SDK | Done |
| 3 | Workflows: declared steps, durable timers, compensation; order demo app with a checker | Done |
| 4 | Control room: one live page for one node | Done |
| 5 | Three-node cluster with Raft | Next |
| 6 | Chaos run, checker, benchmarks | Planned |

Full plan: [docs/PRD.md](docs/PRD.md). Reading guides: [stage 1, the log](docs/tour/01-log-and-recovery.md), [stage 2, the queue](docs/tour/02-queue.md), [stage 3, workflows](docs/tour/03-workflows.md), [stage 4, the control room](docs/tour/04-control-room.md). What Keel does not do: [docs/LIMITS.md](docs/LIMITS.md).

Delivery is **at-least-once**. A job can run twice if a worker dies after doing the work but before acking it. Every delivery carries an idempotency key; a handler that uses it makes the effect happen once (at-least-once + idempotency = effectively-once).

## Run a node

Needs Go 1.27 or newer.

```sh
cd engine
go test ./...                                   # 120 tests, includes the crash test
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

The HTTP API (PRD 5.5) is described in [docs/design/02-queue.md](docs/design/02-queue.md): `POST /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/queues/{queue}/lease` (long poll with `wait_ms`), `POST /v1/jobs/{id}/ack|nack|heartbeat|requeue`, `GET /v1/queues/{queue}/dead`, `GET /v1/stats`, `GET /v1/events`, `GET /v1/cluster`. Workflows ([docs/design/03-workflows.md](docs/design/03-workflows.md)): `POST /v1/workflows`, `GET /v1/workflows/{id}`. Errors are `{"error": "...", "code": "..."}`.

`keeld` flags: `-addr` (default `127.0.0.1:7070`; port `0` picks a free one), `-data`, `-id`, `-retry-base` (1s), `-retry-cap` (5m), `-timer-tick` (100ms: how late a sleep may fire), `-nosync` (tests only, not durable).

## Use the TypeScript SDK

Needs Node 24. The SDK lives in `sdk-ts/` as an npm workspace (`@keel/sdk`); it is not published to npm and has no runtime dependencies.

```sh
npm install
npm test -w sdk-ts        # builds keeld with go build, runs it on a free port, 24 tests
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

### Workflows

A workflow is a declared list of steps. Each `task` step runs as an ordinary job in its queue; a `sleep` step is a timer that survives restarts. Each step receives the workflow input merged with every earlier step's result. If a step fails for good, the undo jobs of earlier steps, and of the failed step itself (it may have done its effect before losing its lease), run newest first. An undo handler must therefore accept that there may be nothing to undo.

```ts
import { defineWorkflow } from "@keel/sdk";

const order = defineWorkflow("order", [
  { kind: "task", name: "charge", queue: "order.charge", compensateQueue: "order.refund" },
  { kind: "sleep", ms: 60_000 },
  { kind: "task", name: "email", queue: "order.email" },
]);

const { workflow } = await client.startWorkflow(order, { orderId: "o-42" }, { idempotencyKey: "o-42" });
const now = await client.getWorkflow(workflow.id); // status, steps, full history
```

Workers need nothing new: a step's job is a job, and its `idempotencyKey` is `<workflow id>:<step index>`.

## Run the order demo

`examples/order-flow` is a small shop: one **Place order** button, and each order runs charge, reserve stock, email, book courier as a Keel workflow (the charge is refunded if reserving fails). Workers record every side effect in an append-only effects file keyed by idempotency key; a checker compares orders, workflows and effects.

```sh
npm install
npm run build -w @keel/order-flow                     # builds the SDK and the app
cd engine && go run ./cmd/keeld -data ../data/node1   # terminal 1
npm run app -w @keel/order-flow                       # terminal 2: http://127.0.0.1:3000
npm run workers -w @keel/order-flow                   # terminal 3
```

Open http://127.0.0.1:3000 and place orders (tick "Simulate out of stock" to see a refund). Kill the workers (Ctrl-C) mid-order and start them again: orders carry on from their current step. The load API, which the control room calls:

```sh
curl -X POST localhost:3000/load/start -d '{"total":200,"perSecond":20}'
curl localhost:3000/load                              # running, submitted, failed
curl -X POST localhost:3000/load/stop
curl -X POST localhost:3000/load/verify -d '{"waitMs":30000}'
# {"submitted":200,"completed":200,"compensated":0,"lost":0,"duplicated":0,...}
```

Settings are environment variables: `KEEL_URL` (default `http://127.0.0.1:7070`), `PORT` (3000), `DATA_DIR` (`data/order-flow` inside `examples/order-flow` when started with `npm run`; holds `orders.jsonl` and `effects.jsonl`), and for the workers `WORK_MS` (200), `CONCURRENCY` (8), `LEASE_MS` (5000). `npm test -w @keel/order-flow` runs 19 tests, including an end-to-end run that kills and restarts the worker process mid-load and requires lost 0, duplicated 0.

## Run the control room

One command builds and starts everything for one node:

```sh
npm install
npm run demo:one        # needs Go and Node 24; Ctrl-C stops all four programs
```

| Program | Address |
|---|---|
| keeld | http://127.0.0.1:7070 (data in `data/demo-one/`) |
| order app: shop page and load API | http://127.0.0.1:3000 |
| order workers | no port |
| control room (Vite dev server) | http://127.0.0.1:5173 |

Ports move with `KEEL_PORT`, `SHOP_PORT` and `DASHBOARD_PORT`. To run the page on its own against a node you started yourself: `npm run dev -w @keel/dashboard`, with `KEEL_URL` and `SHOP_URL` if they are not on the default ports.

What you see at http://127.0.0.1:5173, top to bottom:

- **A status line**: a blue dot and "Healthy", with "One node; n1 is the leader of term 0." If keeld is down it turns red and reads "Node unreachable". A small pill at the top right says whether the live event stream is up ("Live", "Catching up", "Reconnecting").
- **Load controls**: an orders-per-second picker (2, 10 or 50), the amber **Start load** button, **Stop load** and **Verify**, and a line saying what the load generator is doing ("Placing 2 orders a second. 132 orders so far.").
- **Four counters**: Submitted and Completed, live from the node; Lost and Duplicated, which show a dash until you press Verify and then the checker's answer, with the time it ran and how many orders it checked.
- **Orders**: the ten newest, each a row of four bars (charge, reserve, email, courier) with the step's state under each. A running step is amber, a done step blue, a failed one red, an undone one a hollow red outline. A retry shows as "try 2". Click an order and its full history opens beside the list: every attempt, which worker ran it, every failure and undo, with times.
- **Node**: the node's id and Leader badge, its term, commit index and applied index, which climb as you watch. Kill, Restart and Cut network are drawn dashed and disabled, with "Needs the 3-node lab (stage 5)".
- **Events**: every change the node applies, newest first, in words ("charge done, o-mxjh…", "reserve failed (out of stock), will retry"), each with its time and log index.

A demo run: pick 2 a second and press Start load to watch single orders walk through their steps; switch to 50 to load the node; place an order with "Simulate out of stock" in the shop to watch a refund (the order's charge bar turns to a red outline); press Stop load, then Verify, and Lost and Duplicated read 0. The shop page at port 3000 uses the same design.

`npm test -w @keel/dashboard` runs 28 tests: the SSE parser, the HTTP and lab clients, the reducer, the feed wording, the cluster status, and a smoke test against a real keeld. How the page works: [docs/design/04-control-room.md](docs/design/04-control-room.md) and [the tour](docs/tour/04-control-room.md).

## Measured so far (stage 1: the log)

Reproduce with `cd engine && go run ./cmd/keelctl bench ../data/bench -n 200000 -writers 64` (add `-nosync` for the unsynced row). These numbers were taken at the end of stage 1. Stages 2 and 3 changed `State.Apply` and stage 2 added a subscriber hand-off to every commit; the table has not been re-measured since.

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
