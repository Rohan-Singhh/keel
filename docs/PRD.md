# Keel — product requirements

## 1. What Keel is

Keel is a small job queue and workflow engine written from scratch. Apps hand it work ("charge this card, then reserve stock, then send the email"). Keel writes every step to its own log on disk, hands work to workers, retries failures, and resumes exactly where it stopped after a crash. Three Keel nodes run together; if the leader dies, another takes over within about two seconds and no acknowledged work is lost. A live dashboard lets anyone kill a node and watch that happen.

It is a learning-grade cousin of Kafka (the log), SQS (the queue), Temporal (the workflows) and etcd (the replication). It is **not** meant for production use.

## 2. One order, front to back

1. Customer clicks **Place order** on the demo shop page.
2. The order app (Node) calls `startWorkflow("order", {...})` through the SDK.
3. The Keel leader appends "order started" to its log, copies it to the two other nodes, and only then answers "accepted".
4. Keel puts step 1 (charge) on a queue. A worker leases it, runs it, acks. Keel logs "charge done" and queues step 2. Same for reserve, email, courier.
5. A failed step is retried with growing delay. A crashed worker's lease expires and another worker takes the step.
6. If the leader dies, another node becomes leader in about two seconds and continues from the log.
7. The control room shows all of it live from Keel's event stream.

## 3. Goals, non-goals, anti-goals

**Goals**
1. No acknowledged job is ever lost, including across `kill -9` and leader failure.
2. No side effect runs twice when the worker uses the idempotency key. Stated precisely: *at-least-once delivery + idempotency = effectively-once*.
3. Workflows survive crashes mid-step and continue from the right step.
4. Failover is automatic and visible.
5. The code is easy to read: one job per package, a reading guide per stage.

**Non-goals**
- Production readiness, security hardening, authentication, multi-tenant use.
- Raft membership changes, more than three nodes, cross-region.
- Partitions/sharding, consumer groups, ordering guarantees across queues.
- Temporal-style replay of arbitrary code. Workflows are a declared list of steps.
- Cloud deployment, Docker, Kubernetes.
- SDKs other than TypeScript.

**Anti-goals** (would make the project a failure even if it runs)
- Claiming "exactly-once" or "production-grade".
- Using a Raft or queue library for the core.
- A fancy dashboard hiding a thin engine.

## 4. The demo

90 seconds, one command plus the dashboard:

1. `scripts/demo` starts three nodes, two workers and the order app. Dashboard shows three nodes, one marked leader.
2. Press **Start load**: orders flow; each runs charge → reserve stock → email → book courier. Counters climb.
3. Press **Kill node** on the leader. Its card turns red. Within ~2 s another node shows **Leader**, the term number goes up, orders keep completing.
4. Press **Restart node**. It rejoins as follower and its log index catches up.
5. Press **Cut network** on one node, then **Heal**. Same result.
6. Press **Stop load** then **Verify**. Checker reports: submitted N, completed N, lost 0, duplicated side effects 0.

## 5. Requirements

Priority: **P0** = must ship, **P1** = should ship, **P2** = only if time.

### 5.1 Log and recovery
- P0 Every state change is appended to a log file before it is acknowledged.
- P0 Records carry length and checksum; a torn or corrupt tail is detected and cut on restart.
- P0 On start, state is rebuilt by replaying the log. Same log always gives same state.
- P0 Writes are synced to disk in small batches (group commit); a caller is only told "ok" after its batch is synced.
- P1 Log is split into segment files; snapshots allow old segments to be deleted.

### 5.2 Queue
- P0 Submit a job to a named queue with a payload and optional idempotency key, delay, and max attempts.
- P0 Submitting twice with the same idempotency key returns the first job, does not create a second.
- P0 Workers lease jobs for a time window; an un-acked lease expires and the job becomes available again.
- P0 Ack, fail (nack) and heartbeat (extend lease).
- P0 Retry with exponential backoff and jitter; after max attempts the job moves to a dead-letter list.
- P1 Requeue from dead letter. Per-queue stats.
- P2 Priorities, rate limits.

### 5.3 Workflows
- P0 A workflow is a named, ordered list of steps declared in TypeScript. Each step runs as a job.
- P0 The engine records an event for every step start, success, failure and retry. Workflow state is derived from that history.
- P0 After any crash, a running workflow continues from the first unfinished step.
- P0 `sleep` step: a timer that survives restarts and failover.
- P1 Compensation: if a step fails for good, earlier steps' undo handlers run in reverse (refund the charge).
- P2 Parallel steps, signals from outside.

### 5.4 Cluster
- P0 Three nodes. Leader election with randomized timeouts and terms.
- P0 Leader replicates log entries; an entry counts as committed once two of three nodes have it on disk.
- P0 Clients sent to a follower are told who the leader is; the SDK follows automatically.
- P0 A restarted or lagging follower catches up from the leader.
- P0 With only one node alive, writes are refused (no majority) rather than risked.
- P1 Follower catch-up from snapshot when its log is too far behind.
- Out: membership changes, read-only followers, linearizable reads beyond "read from leader".

### 5.5 API (HTTP + JSON)

| Method and path | Purpose |
|---|---|
| `POST /v1/jobs` | Submit job |
| `GET /v1/jobs/{id}` | Job state and attempts |
| `POST /v1/queues/{queue}/lease` | Worker asks for jobs |
| `POST /v1/jobs/{id}/ack` · `/nack` · `/heartbeat` | Worker reports |
| `POST /v1/workflows` | Start workflow |
| `GET /v1/workflows/{id}` | State plus full step history |
| `GET /v1/cluster` | Nodes, roles, term, log indexes |
| `GET /v1/events` | Live event stream (Server-Sent Events) |
| `POST /lab/...` | Kill, restart, cut network, heal. Only in lab mode |

### 5.6 TypeScript SDK
- P0 `client.submit()`, `client.startWorkflow()`, `client.get()`.
- P0 `worker.handle(queue, fn)` with lease, heartbeat, ack/nack handled for the user; the handler receives the idempotency key.
- P0 `defineWorkflow(name, steps)`.
- P0 Leader redirect and retry on failover built in.

### 5.7 Control room (one screen)
- P0 Three node cards: role (leader / follower / down), term, log index, **Kill / Restart** button.
- P0 Cluster status line: healthy, electing, or no majority.
- P0 Four counters: submitted, done, lost, duplicated.
- P0 Workflow list: each order with its four steps and current state, including retries.
- P0 Event feed, newest first.
- P0 **Start load / Stop load / Verify** controls.
- P1 **Cut network / Heal** per node. Click a workflow to see its full history.
- P1 Replication view: a bar per node showing how far its log is.
- Rules: simplest UI that reads well, mobile-first, accessible contrast and focus states, CSS variables for tokens, no UI library, motion only where it explains something.

### 5.8 Lab tooling
- P0 `keellab`: a small supervisor that starts the three nodes as local processes and can kill, restart and cut network between them. (A node cannot restart itself.)
- P0 Load generator and **checker**: submits N orders, records every side effect, reports lost and duplicated counts.
- P0 `scripts/demo` one-command start.

## 6. Quality targets

Targets, not claims. Measured numbers replace them in the README.

| Property | Target |
|---|---|
| Lost acknowledged jobs under chaos run (10,000+ jobs, random kills) | 0 |
| Duplicated side effects with idempotent workers | 0 |
| Failover time (leader killed → new leader serving) | under 2 s |
| Single-node submit throughput with synced writes | 5,000+ jobs/s |
| Restart recovery of a 1,000,000-record log | under 5 s |
| `go test ./...` | green at every stage |

## 7. Shape of the system

**Engine (Go)** — five layers in one process, each a package with one job; dependencies only point down:

```
api        HTTP handlers, event stream
workflow   steps, history, timers, compensation
queue      lease, ack, retry, dead letter, idempotency keys
store      in-memory state, rebuilt from log; snapshots
raft + wal election, replication, commit; segment files, checksums, group commit
```

**Around it (TypeScript)** — SDK, control room (React + Vite), order-flow demo app.

```
keel/
  engine/                      Go module
    cmd/keeld/                 one node (flags and wiring only)
    cmd/keellab/               supervisor: start, kill, restart, cut network
    cmd/keelctl/               CLI: submit, status
    internal/wal/  store/  queue/  workflow/  raft/  api/  chaos/
  sdk-ts/                      client + worker library
  dashboard/                   control room
  examples/order-flow/         demo app + load generator + checker
  docs/
    PRD.md                     this document
    ARCHITECTURE.md            one page
    design/                    technical design per stage
    tour/                      reading guide per stage
    LIMITS.md                  what Keel does not do
  scripts/                     demo, chaos-run, bench
```

Every Go package has a `doc.go` stating what it does and what it must never do, and tests beside the code.

## 8. Stages

| # | Stage | Ships |
|---|---|---|
| 1 | Log and recovery | `wal`, `store`, crash tests |
| 2 | Queue | `queue`, `api`, `sdk-ts` |
| 3 | Workflows | `workflow`, order-flow app |
| 4 | Control room | `dashboard` on one node |
| 5 | Cluster | `raft`, `keellab`, `chaos` |
| 6 | Proof | checker, chaos run, benchmarks, README, demo recording |

Each stage ends with working software, tests, and a reading guide in `docs/tour/`.

## 9. Verification

- Unit tests and `go vet` at every stage; race detector where the toolchain allows.
- Crash tests: a harness starts a node, submits jobs, kills it at random points, restarts, and checks every acknowledged write is present.
- Raft: simulated cluster with fake clock and network covering leader loss, split network, lagging follower.
- SDK: vitest against a real local node.
- End to end: chaos run of 10,000+ orders with random kills; checker must report lost 0, duplicated 0.
- Control room: opened in a browser at desktop and mobile width; every demo button clicked; no console errors.
