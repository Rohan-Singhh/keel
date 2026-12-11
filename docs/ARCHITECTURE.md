# Architecture

This page grows one stage at a time. It shows what exists today.

## Today (stage 4): one node, a queue, workflows, an HTTP API, a TypeScript SDK, the order demo, the control room

```
   dashboard: the control room (React, Vite dev server on 5173)
     │  same origin; Vite proxies /v1 → keeld, /shop → order app
     │  GET /v1/events (SSE) for changes; /v1/stats, /v1/cluster each second;
     │  the order app's /orders and /load/* for rows, load and the checker
     ▼
   examples/order-flow: shop page + load API + checker (app)   workers (one per queue)
   sdk-ts: KeelClient, Worker, defineWorkflow
            │  HTTP + JSON  (SSE for /v1/events)
            ▼
 ┌────────────────────────────┐
 │ api        cmd/keeld       │   routes, JSON errors with codes,
 │                            │   long-poll and event-stream plumbing
 └──────┬──────────────┬──────┘
        │ Start, Get   │ Submit, Lease, Ack, Nack, Heartbeat, Requeue
        ▼              ▼
 ┌─────────────┐ ┌────────────────┐
 │ workflow    │ │ queue          │   service layers: validate; add time,
 │ + ticker    │ │ + long poll    │   ids, retry jitter; build event →
 └──────┬──────┘ └───────┬────────┘   store.Commit. No job or workflow state
        │ timers_fire    │
        ▼                ▼                      ▲ Subscribe: applied changes
 ┌────────────────────────────┐                 │ (wake long polls, SSE)
 │ store                      │─────────────────┘
 │  State.Apply(event)        │   pure: no disk, no clock, no randomness
 │  queue rules: picks jobs,  │   applied strictly in log order
 │  checks lease tokens       │
 │  workflow rules: ack of a  │
 │  step creates the next     │
 │  step's job; timers in     │
 │  state; undo newest first  │
 └─────────────┬──────────────┘
               │  wal.Append(bytes)       wal.Replay(fn) on startup
               ▼
 ┌────────────────────────────┐
 │ wal                        │   one writer goroutine
 │  batches → write → sync    │   one sync per batch (group commit)
 └─────────────┬──────────────┘
               ▼
   data/node1/wal/00000000000000000001.wal ...
```

Dependencies point down only (`workflow` uses `queue` for shared validation and error values). `api` never decides what happens to a job or workflow; `queue` and `workflow` never hold state; `store` never reads a clock.

## Where each guarantee comes from

| Guarantee | Where |
|---|---|
| Acknowledged means on disk | `wal.Append` returns only after `commit` synced its batch (`internal/wal/writer.go`) |
| Crash mid-write is harmless | length + CRC-32C per record; `wal.Open` cuts a torn tail (`internal/wal/log.go`) |
| Restart gives the same state | `State.Apply` is pure; `Store.Commit` applies in log order; `Store.Open` replays (`internal/store/`) |
| Real corruption is not hidden | a bad record before the last segment stops `wal.Open` with `ErrCorrupt` |
| No two live leases on one job | jobs are picked inside `(*State).lease`, one event at a time (`internal/store/state_queue.go`) |
| A stale worker cannot finish a re-leased job | `holder` checks attempt (the lease token) and `lease_until > e.At`; requeue never lowers `attempt` |
| A crashed worker's job comes back | an expired lease is available to the next lease request; on its last attempt it goes dead |
| Same idempotency key, one job | `(*State).submit` looks the key up per queue before creating anything |
| Replay hands out the same jobs | selection order is ready time then id; time and jitter come from the event |
| A slow event-stream reader cannot stall commits | `publish` never blocks; overflow becomes one `resync` (`internal/store/subscribe.go`) |
| Idle workers cost no log writes | `queue.Lease` commits only when `NextReady` says a job may be ready |
| A workflow never stalls between two steps | the ack of a step and the next step's job are one log record: `onAcked` → `enterStep` (`internal/store/state_workflow.go`) |
| A workflow continues after a crash from its first unfinished step | its state and its current job are rebuilt by replay; an unacked job is redelivered |
| A sleep survives restarts | `fire_at` is state (`internal/store/state_timer.go`); the ticker commits `timers_fire` once due |
| A failed order is refunded | `onDead` → `compensateNext`: undo jobs for done steps and the failed step, newest first; the refund refunds only a charge that happened |
| Same order key, one workflow | `startWorkflow` looks the key up per workflow name |
| The control room never shows a state the node never had | the page opens the stream, then reads a snapshot, then applies only frames above the snapshot's index; frames carry state and are deduped by log index; after `resync` or a reconnect it reads a new snapshot (`dashboard/src/state/reducer.ts`, `useEventStream.ts`) |
| Lost and duplicated on screen are real | they come only from the order app's checker, when Verify is pressed (`dashboard/src/components/Counters.tsx`) |
| The order demo applies each effect once | handlers skip keys already in the effects file; the checker counts each effect per order, whatever its key, and requires exactly the effects the order's final status allows (`examples/order-flow/src/verify.ts`) |

## Coming next

- Stage 5: `raft` sits between `store` and `wal`: `Commit` goes through the leader and is applied once two of three nodes hold it. Only the leader runs the timer ticker. The SDK follows the leader. `keellab` runs three nodes, serves the control room and fills in its lab client (`dashboard/src/api/lab.ts`), so Kill, Restart and Cut network work.
