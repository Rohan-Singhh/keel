# Architecture

This page shows what exists after all six stages. Measured numbers: [docs/results/](results/README.md). What is not done: [LIMITS.md](LIMITS.md).

## Three nodes with Raft, a queue, workflows, an HTTP API, a TypeScript SDK, the order demo, the control room and the lab

```
   keellab (one process, port 5173)
     ├─ supervises keeld n1, n2, n3 (7070-7072), the order app (3000) and its workers
     ├─ GET /lab/cluster: polls every node's /raft/status each 250 ms; health and the leader story
     ├─ POST /lab/nodes/{id}/kill|restart|cut|heal  (cut: /lab/partition on every node; restart cut: keeld -block)
     ├─ /v1/* proxied to the serving leader (503 no_leader when there is none); /shop/* to the order app
     ├─ -public: /v1 read-only, buttons and shop writes rate limited, nodes mended after 60 s (public.go)
     └─ serves dashboard/dist: the control room, with three node cards in lab mode
   examples/order-flow (app + workers) and sdk-ts: KeelClient({urls: [n1, n2, n3]}) follows the leader
            │  HTTP + JSON  (SSE for /v1/events)
            ▼
 ┌──────────────────────────────────────┐
 │ api        cmd/keeld                 │  leaderOnly: a follower answers 421 + leader URL,
 │                                      │  no serving leader: 503. /v1/cluster, /v1/stats,
 │                                      │  /v1/events are served by every node
 └──────┬──────────────┬────────────────┘
        ▼              ▼
   workflow (+ ticker, leader only)   queue (+ long poll)       service layers, unchanged
        │                │
        ▼                ▼
 ┌────────────────────────────┐   Commit: encode → Replicator.Propose ─┐
 │ store                      │                                         │
 │  State.Apply(event)        │◀── ApplyEntry(index, bytes): committed  │
 │  (unchanged rules)         │    entries, in log order, every node    │
 └────────────────────────────┘                                         ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ raft.Host: mutex, ticker (50 ms), proposal batcher, apply loop, futures  │
 │   raft.Node: elections, replication, commit rule; no clock, no I/O       │
 │   HTTPTransport: POST /raft/message one way to peers (chaos: blocked)    │
 │   WALStorage: entries in a wal (term + bytes); state.json: term and vote │
 └─────────────┬────────────────────────────────────────────────────────────┘
               ▼
   data/lab/n1/raft/wal/... and data/lab/n1/raft/state.json
```

Without `-peers`, `keeld` runs the stage 1 to 4 path: `store.Commit` appends to its own wal and applies; no `raft` package is involved.

Dependencies point down only (`workflow` uses `queue` for shared validation and error values; `store` sees the cluster only through its `Replicator` interface, and `raft` knows nothing about jobs). `api` never decides what happens to a job or workflow; `queue` and `workflow` never hold state; `store` never reads a clock.

## Where each guarantee comes from

| Guarantee | Where |
|---|---|
| Acknowledged means on disk | `wal.Append` returns only after `commit` synced its batch (`internal/wal/writer.go`) |
| Crash mid-write is harmless | length + CRC-32C per record; `wal.Open` cuts a torn tail (`internal/wal/log.go`) |
| Restart gives the same state | `State.Apply` is pure; `Store.Commit` applies in log order; `Store.Open` replays (`internal/store/`) |
| Real corruption is not hidden | a bad record with more data after it, in any segment, stops `wal.Open` with `ErrCorrupt`; only a file that ends inside a bad record is cut (`tornAt`, `internal/wal/segment.go`) |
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
| An acknowledged write survives losing any one node | the leader answers only after the entry is on a majority's disk and applied (`raft.(*Node).maybeCommit`, `(*Host).applyBatch`) |
| A new leader holds every acknowledged write | a vote goes only to a candidate whose log is at least as up to date, and the vote is on disk before it is sent (`raft.(*Node).handleVote`) |
| Every node applies the same entries in the same order | the follower's consistency check and truncation at the first real conflict (`raft.(*Node).handleAppend`); only current-term entries commit by counting (`maybeCommit`) |
| A leader never serves state behind what was acknowledged | it serves only after applying its own term's no-op (`raft.(*Cluster).Route`, `HostStatus.Serving`) |
| A cut-off leader stops acting as leader | check quorum: no majority heard for an election timeout, step down (`raft.(*Node).tickLeader`) |
| A write with an unknown outcome is not reported as failed | `ErrLeadershipLost` and `ErrTimeout` become `500 commit_failed`; the SDK repeats only safe requests, submits only with a key (`sdk-ts/src/client.ts`) |
| Clients find the leader | `421 not_leader` with its URL, `503 no_leader` during elections; the SDK follows and backs off |
| An order the shop accepted is never forgotten, even if the cluster's answer is | the shop writes the order's intent before the first start attempt and retries for 15 s; an order still unconfirmed is looked up by its idempotency key (`GET /v1/workflows?name=&idempotency_key=`) by the checker (`examples/order-flow/src/shop.ts`, `orders.ts`, `verify.ts`) |
| The claims hold under faults, on real processes | `keellab chaos`: 10,000+ orders while leaders and followers are killed and cut, the majority is lost and workers are killed; the checker reports lost 0, duplicated 0 in every recorded run ([docs/results/chaos.md](results/chaos.md)) |

## The proof tools (stage 6)

```
 keellab chaos   3 × keeld (7170-7172) + order app (3170) + 2 worker processes
                 seed → fault plan → kill / cut / restart / heal while orders are placed
                 settle → POST /load/verify → report (+ one JSON line)
 keellab bench   1 keeld (no -peers) or 3 (Raft) on 7270+; N HTTP clients submit; jobs/s, p50, p99
 keellab failover  kill the leader, time until a new leader acknowledges a write
 keelctl recover   time store.Open on a data directory: records replayed, MB, seconds
```

Design: [docs/design/06-proof.md](design/06-proof.md). Reading guide: [docs/tour/06-proof.md](tour/06-proof.md).
