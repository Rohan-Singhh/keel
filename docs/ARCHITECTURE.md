# Architecture

This page grows one stage at a time. It shows what exists today.

## Today (stage 2): one node, a queue, an HTTP API, a TypeScript SDK

```
   your app / worker (TypeScript)
   sdk-ts: KeelClient, Worker
            │  HTTP + JSON  (SSE for /v1/events)
            ▼
 ┌────────────────────────────┐
 │ api        cmd/keeld       │   routes, JSON errors with codes,
 │                            │   long-poll and event-stream plumbing
 └─────────────┬──────────────┘
               │  Submit, Lease, Ack, Nack, Heartbeat, Requeue
               ▼
 ┌────────────────────────────┐
 │ queue  (service layer)     │   validate; add time, ids, retry jitter;
 │                            │   build event → store.Commit; no job state
 └─────────────┬──────────────┘
               │  store.Commit(event)          ▲ Subscribe: applied changes
               ▼                               │ (wake long polls, SSE)
 ┌────────────────────────────┐                │
 │ store                      │────────────────┘
 │  State.Apply(event)        │   pure: no disk, no clock, no randomness
 │  picks jobs for leases,    │   applied strictly in log order
 │  checks lease tokens       │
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

Dependencies point down only. `api` never decides what happens to a job; `queue` never holds job state; `store` never reads a clock.

## Where each guarantee comes from

| Guarantee | Where |
|---|---|
| Acknowledged means on disk | `wal.Append` returns only after `commit` synced its batch (`internal/wal/writer.go`) |
| Crash mid-write is harmless | length + CRC-32C per record; `wal.Open` cuts a torn tail (`internal/wal/log.go`) |
| Restart gives the same state | `State.Apply` is pure; `Store.Commit` applies in log order; `Store.Open` replays (`internal/store/`) |
| Real corruption is not hidden | a bad record before the last segment stops `wal.Open` with `ErrCorrupt` |
| No two live leases on one job | jobs are picked inside `(*State).lease`, one event at a time (`internal/store/state_queue.go`) |
| A stale worker cannot finish a re-leased job | `holder` checks attempt (the lease token) and `lease_until > e.At` |
| A crashed worker's job comes back | an expired lease is available to the next lease request; on its last attempt it goes dead |
| Same idempotency key, one job | `(*State).submit` looks the key up per queue before creating anything |
| Replay hands out the same jobs | selection order is ready time then id; time and jitter come from the event |
| A slow event-stream reader cannot stall commits | `publish` never blocks; overflow becomes one `resync` (`internal/store/subscribe.go`) |
| Idle workers cost no log writes | `queue.Lease` commits only when `NextReady` says a job may be ready |

## Coming next

- Stage 3: `workflow` package. A workflow is a declared list of steps; acking a step's job advances the workflow inside the same Apply.
- Stage 5: `raft` sits between `store` and `wal`: `Commit` goes through the leader and is applied once two of three nodes hold it. The SDK follows the leader.
