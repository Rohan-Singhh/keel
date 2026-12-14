# Keel

A durable job queue and workflow engine, written from scratch in Go, with its own Raft, a TypeScript SDK and a live control room.

https://github.com/user-attachments/assets/f942f9cb-0716-4bdf-9bd8-19f3934f50bc

A two-minute walkthrough: one order through the shop, the leader killed under load, then Verify counts what was lost (nothing) and what ran twice (nothing).

Apps hand Keel work ("charge this card, then reserve stock, then send the email"). Keel writes every step to its own log on disk before doing it, replicates the log to three nodes, hands the work to workers, retries failures, and resumes from the exact step where it stopped after a crash or a lost leader. It exists to learn how systems like Kafka (the log), SQS (the queue), Temporal (the workflows) and etcd (the replication) keep their promises, by building a small one and then trying to break it: 70,000 orders through six chaos runs that kill and cut nodes and kill workers, with no order lost and no side effect done twice. Delivery is at-least-once; with the idempotency key every job carries, a handler makes each effect happen once (at-least-once + idempotency = effectively-once).

Keel is a learning project, not meant for production use. What it does not do: [docs/LIMITS.md](docs/LIMITS.md).

## The 90-second demo

Needs Go 1.27+ and Node 24.

```sh
npm install
npm run demo            # builds everything; starts 3 nodes, the shop, its workers and the control room
```

Open http://127.0.0.1:5173 (the control room) and, beside it, http://127.0.0.1:3000 (the shop).

1. **Three nodes.** The Nodes panel shows n1, n2, n3; one is marked Leader. The status line reads Healthy.
2. **Start load** (2 a second). Orders appear, each a row of four bars: charge, reserve stock, email, book courier. Submitted and Completed climb.
3. **Kill** the leader's card. It turns red; a follower asks for votes; within about a second another node is Leader, the term goes up, and the status line says how long the cluster had no leader. Orders keep completing.
4. **Restart** the old leader. It rejoins as a follower and its applied index catches up.
5. **Cut network** on a follower, then **Heal**. Same result; when healed it forces one extra election (no pre-vote).
6. In the shop, tick "Simulate out of stock" and **Place order**: the charge is refunded (its bar turns to a red outline).
7. **Stop load**, then **Verify**. The checker compares the shop's orders, the cluster's workflows and the workers' effects: Lost 0, Duplicated 0.

Ctrl-C stops everything. `npm run demo -- -fresh` starts from empty data.

## Measured

One laptop (i5-11260H, NVMe SSD, Windows 11), fsync on, 2026-12-12; every process on the same machine and disk. Each number is a range over several runs, because this laptop swings 2 to 3 times between runs. Every command and every run: [docs/results/](docs/results/README.md).

| What | Measured | PRD target |
|---|---|---|
| Chaos runs: 6 runs, 70,000 orders, 54 leader kills, 10 majority losses, 56 node cuts, 198 worker kills | **lost 0, duplicated 0** in every run; one in-stock order refunded after a step ran out of attempts ([chaos.md](docs/results/chaos.md)) | 0 and 0 |
| Leader killed until a new leader acknowledged a write | 468 to 815 ms, median 604.5 ms (20 runs) | under 2 s |
| Submit over HTTP, one node, 8 clients (64 clients) | 8,600 to 12,100 jobs/s (23,000 to 40,900) | 5,000+ jobs/s |
| Submit over HTTP, three nodes with Raft, 8 clients | 1,400 to 1,600 jobs/s | none set |
| Order workflows end to end (shop, workers, 3 nodes), no faults | 162 to 224 orders/s | none set |
| Replay of a 1,000,000-record log (136 MB) | 2.5 to 2.6 s | under 5 s |

Three nodes are much slower than one: each write is synced on two nodes sharing one SSD, and append messages go to each follower one at a time (see [benchmarks.md](docs/results/benchmarks.md), "What is still slow"). The benchmarks also found a real cost: reading recent Raft entries back from disk opened a file per read; keeping them in memory made the cluster about ten times faster.

## How it fits together

```
 shop (Node) ── SDK ──► leader keeld ──► Raft: on two of three disks ──► applied on every node
                           │
 workers (Node) ◄── lease / ack ── queue + workflow state ──► control room (live event stream)
```

The full picture, and where each guarantee comes from: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). The product plan: [docs/PRD.md](docs/PRD.md).

## What it does not do (summary)

No snapshots (restart replays the whole log), no membership changes, reads can be stale for up to an election timeout, no pre-vote, no authentication or TLS, nothing is ever deleted, workflows are declared step lists (no code, branches or signals). Every test kills processes on one machine: no power-loss test, no independent disks, no soak longer than minutes. A damaged log stops a node and is repaired by hand. The whole list, stage by stage, with what would fix each: [docs/LIMITS.md](docs/LIMITS.md).

## Run the tests

```sh
cd engine && go vet ./... && go test ./... -count=1     # 227 Go tests: wal crash test, Raft simulation (400 schedules), real-process failover
cd .. && npm install && npm test --workspaces --if-present   # SDK 37, order app 47, control room 72 (they build and start real keeld)
npm run build -w dashboard
```

## Reading guide

Each stage has a design note (what and why, decided before the code) and a tour (file map, reading order, interview questions, two exercises).

| Stage | What | Design | Tour |
|---|---|---|---|
| 1 | Write-ahead log and crash recovery | [design](docs/design/01-log-and-recovery.md) | [tour](docs/tour/01-log-and-recovery.md) |
| 2 | Queue: leases, retries, dead letter, idempotency keys; HTTP API; SDK | [design](docs/design/02-queue.md) | [tour](docs/tour/02-queue.md) |
| 3 | Workflows: steps, durable timers, compensation; the order demo and its checker | [design](docs/design/03-workflows.md) | [tour](docs/tour/03-workflows.md) |
| 4 | Control room | [design](docs/design/04-control-room.md) | [tour](docs/tour/04-control-room.md) |
| 5 | Three nodes with our own Raft; the lab | [design](docs/design/05-cluster.md) | [tour](docs/tour/05-cluster.md) |
| 6 | Proof: chaos run, checker, benchmarks | [design](docs/design/06-proof.md) | [tour](docs/tour/06-proof.md) |

Decisions that cut across stages: [docs/design/00-cross-stage-decisions.md](docs/design/00-cross-stage-decisions.md).

## Run a node

Needs Go 1.27 or newer.

```sh
cd engine
go test ./...                                   # 227 tests, includes the crash test and the Raft simulation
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

`keeld` flags: `-addr` (default `127.0.0.1:7070`; port `0` picks a free one), `-data`, `-id`, `-retry-base` (1s), `-retry-cap` (5m), `-timer-tick` (100ms: how late a sleep may fire), `-nosync` (tests only, not durable). Cluster flags: `-peers n1=http://127.0.0.1:7070,n2=...,n3=...` (every node, this one included; an odd number, at least 3; empty runs a single node), `-raft-tick` (50ms), `-election-ticks` (10: each election timeout is drawn from 10 to 20 ticks, so 500 to 1000 ms), `-lab` (serve the chaos endpoints under `/lab/`), `-block` (with `-lab`: start already cut off from these peers), `-parent-pid` (exit when that process exits).

## Use the TypeScript SDK

Needs Node 24. The SDK lives in `sdk-ts/` as an npm workspace (`@keel/sdk`); it is not published to npm and has no runtime dependencies.

```sh
npm install
npm test -w sdk-ts        # builds keeld with go build, runs it on free ports, 37 tests
```

```ts
import { KeelClient, Worker } from "@keel/sdk";

// Give every node of a cluster: the client follows the leader (421), moves on when there is none (503)
// or a node is down, and retries for up to retryForMs (10 s).
const client = new KeelClient({ urls: ["http://127.0.0.1:7070", "http://127.0.0.1:7071", "http://127.0.0.1:7072"] });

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

The worker leases jobs (long poll), heartbeats every `leaseMs / 3`, acks what the handler returns and nacks what it throws. After `maxAttempts` failures the job moves to the dead-letter list (`client.dead(queue)`, `client.requeue(id, job.attempt)`: with the attempt it died at, a repeated requeue changes nothing).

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

Settings are environment variables: `KEEL_URLS` (comma separated, every node of a cluster) or `KEEL_URL` (default `http://127.0.0.1:7070`), `PORT` (3000), `DATA_DIR` (`data/order-flow` inside `examples/order-flow` when started with `npm run`; holds `orders.jsonl` and `effects.jsonl`), and for the workers `WORK_MS` (200), `CONCURRENCY` (8), `LEASE_MS` (5000). `LOAD_MAX_SECONDS` and `LOAD_MAX_RATE` cap each load run (unset: no cap; the public mode below sets them). `npm test -w @keel/order-flow` runs 47 tests, including an end-to-end run that kills and restarts the worker process mid-load and requires lost 0, duplicated 0.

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

What you see at http://127.0.0.1:5173, top to bottom. The top of the page is a navy band (the cluster and its controls); below it, on a light ground, the orders and the log:

- **A top bar** with links to the cluster page and the shop, what is running ("Single node", or "3-node lab on this machine") and a pill saying whether the live event stream is up ("Live", "Catching up", "Reconnecting").
- **The status**, in one big word with a coloured dot: "Healthy" (green dot), with "One node; n1 is the leader of term 0." If keeld is down the dot turns red and it reads "Node unreachable".
- **Load controls** beside it: an orders-per-second picker (2, 10 or 50), the amber **Start load** button (it reads **Stop load** while load runs), **Verify**, and a line saying what the load generator is doing ("Placing 2 orders a second. 132 orders so far.").
- **The node card**, on the band: the node's id and address, its Leader badge, its term, committed and applied index, which climb as you watch, and a bar for how far its log has come. Kill, Restart and Cut network are disabled here, with "Start the 3-node lab to use these: npm run demo."
- **The totals**, one strip of four: Submitted and Completed, live from the node; Lost and Duplicated, which show a dash until you press Verify and then the checker's answer, with the time it ran and how many orders it checked.
- **Orders**: the ten newest, each with its start time, a status chip and a row of four bars (charge, reserve, email, courier) with the step's state under each. A running step is amber, a done step navy, a failed one red, an undone one grey. A retry shows as "try 2". Click an order and its full history opens beside the list: every attempt, which worker ran it, every failure and undo, with times.
- **Log**: every change the node commits, newest first, in words ("charge done, o-mxjh…", "reserve failed (out of stock), will retry"), each with a coloured dot (amber started, navy done, red failed), its time and log index.

A demo run: pick 2 a second and press Start load to watch single orders walk through their steps; switch to 50 to load the node; place an order with "Simulate out of stock" in the shop to watch a refund (the order's charge bar turns grey: undone); press Stop load, then Verify, and Lost and Duplicated read 0. The shop page at port 3000 uses the same design.

`npm test -w @keel/dashboard` runs 72 tests: the SSE parser, the HTTP and lab clients, the reducer, the feed wording, the cluster and lab status, the leader story, the links between the pages, and a smoke test against a real keeld. How the page works: [docs/design/04-control-room.md](docs/design/04-control-room.md) and [the tour](docs/tour/04-control-room.md).

## Run the three-node lab

```sh
npm install
npm run demo            # needs Go and Node 24; Ctrl-C stops everything
```

`npm run demo` builds `keellab` and runs `keellab demo`: it builds keeld, the SDK, the order app and the control room, starts three keeld nodes (n1, n2, n3 on ports 7070 to 7072, data in `data/lab/`), waits for a leader, starts the order app and workers with all three URLs, and serves the control room at http://127.0.0.1:5173. `keellab demo -fresh` starts from empty data. Every child process exits when keellab does, even if keellab is killed outright.

The page is the stage 4 control room in lab mode. The navy band shows three node cards side by side, each with the node's role (Leader, Follower, Candidate, Down, Cut off, Not answering, Starting), term, committed and applied index, and its working buttons: **Kill** (a hard process kill) or **Restart** (same data), and **Cut network** (drops all traffic to and from the node) or **Heal**. The leader's card has an amber edge and top line; on a failover the new leader's card takes it with a short glow. The status word reads Healthy, Electing, No majority or Lab unreachable, and a line under it tells the last change of leader with the measured time, for example "n2 went down. n1 won term 2 after 0.7 s without a leader."

A demo run: Start load at 2 a second, then Kill the leader. Its card goes dark with a red Down badge, a follower asks for votes, a new leader is serving within about a second, and the orders keep moving (the workers follow the new leader). Restart the old leader and watch it catch up. Kill a second node: "No majority", and writes are refused until a node comes back. Cut a node's network instead of killing it: it keeps raising its term while alone, and when healed it makes the leader step down once (Keel has no pre-vote). Press Verify at the end: lost 0, duplicated 0.

Measure failover yourself:

```sh
bin/keellab failover -runs 10    # after one npm run demo has built bin/; kills the leader 10 times and prints
                                 # the time until a new leader acknowledges a write (stop the demo first: same ports)
```

Measured on one laptop over 20 runs (2026-12-12): 468 to 815 ms, median 604.5 ms ([benchmarks.md](docs/results/benchmarks.md)). Most of it is the election timeout (500 to 1000 ms). How it works: [docs/design/05-cluster.md](docs/design/05-cluster.md) and [the tour](docs/tour/05-cluster.md).

### Public mode

To let other people press the buttons (a shared demo, a Codespace with a forwarded port), start the lab with `-public`:

```sh
npm run demo -- -public          # add -addr 0.0.0.0:5173 if the port must be reachable from outside the machine
```

Only keellab's port needs to be reachable: the nodes and the order app stay on 127.0.0.1, behind keellab's `/v1` and `/shop` proxies, and the control room links to the shop at `/shop/`. Public mode is meant to keep the demo working for the next visitor, not to make Keel safe on the internet (it still has no authentication or TLS):

- `/v1` is read-only: only GET and HEAD reach the cluster; anything else gets 403 `read_only`. The control room only reads; orders come in through the shop.
- The node buttons take one press every 2 s, for everyone together; the shop's writes 5 at once, then 2 a second; Verify one every 5 s. Over the limit: 429 `rate_limited`, shown under the button.
- A node killed or cut for 60 s is restarted or healed by keellab itself.
- A load run stops after 60 s, and a rate above 50 orders a second is lowered to 50.

`keellab demo` also takes `-base-port` (7070) and `-app-port` (3000), and `keellab build -root .` runs only the build step.

### Hosted on GitHub Codespaces

The repository has a dev container (`.devcontainer/`) with Go and Node 24, so the demo runs in a codespace and its control room port can be shared as a public link. A codespace shuts down after its idle timeout, and visitors on the forwarded port do not keep it awake, so bring it back with one command from your own machine (needs the GitHub CLI with the `codespace` scope):

```sh
npm run wake
```

It starts the codespace, pulls `main`, starts the demo in public mode if it is not running (`scripts/codespace-demo.sh`), makes port 5173 public and waits until the link answers.
