# Tour 2: the queue

Stage 2 answers one question: **how do many workers share jobs so that every job gets done, none is done by two workers at the same time, and a crashed worker's job is not stuck forever?**

Answer in one line: a worker's request for jobs is itself an event in the log, so the choice of *who gets what* is made at one position in the log by `State.Apply`; each hand-out is a time-limited lease numbered by `attempt`, and only the holder of the current number may finish it.

Everything else is plumbing around that: retries with backoff, a dead-letter list, idempotency keys, an HTTP API, and a TypeScript worker that does the lease, heartbeat, ack and nack for you.

## The layers

```
sdk-ts/            KeelClient, Worker              (TypeScript, talks HTTP)
   │  HTTP + JSON
engine/
  cmd/keeld/       flags and wiring only
  internal/api/    HTTP handlers, error codes, event stream
  internal/queue/  validate, add time/ids/jitter, build events, long poll
  internal/store/  State.Apply decides everything; Subscribe hook
  internal/wal/    bytes on disk (stage 1, unchanged)
```

Arrows only point down. `queue` holds no job state; `api` makes no queue decisions.

## File map

| File | Why it exists |
|---|---|
| `store/event.go` | The six event types and the `Event` struct. Read the field comments: each event uses a few fields. |
| `store/state.go` | `Job`, `Result`, the errors, `Apply`'s dispatch, and read-only views (`NextReady`, `QueueCounts`, `DeadJobs`). |
| `store/state_queue.go` | **The rules.** One function per event: `submit`, `lease`, `ack`, `nack`, `heartbeat`, `requeue`. |
| `store/subscribe.go` | `Subscribe`, and `publish`, which never blocks Apply. |
| `store/store.go` | `Commit` now also calls `publish` after applying. |
| `queue/doc.go` | What the service layer may and may not do. |
| `queue/service.go` | `Submit`, `Ack`, `Nack`, `Heartbeat`, `Requeue`, `Dead`, `Stats`: validate, stamp, commit. |
| `queue/lease.go` | `Lease` and its long-poll loop. |
| `queue/backoff.go` | The retry delay formula, as a plain function. |
| `queue/wake.go` | Wake-up channels for waiting lease requests, fed by the subscribe hook. |
| `queue/validate.go` | Limits, defaults, `ErrInvalid`, `ErrCommit`. |
| `api/server.go` | The route table: every endpoint on one screen. |
| `api/errors.go` | Error → HTTP status and code; strict JSON body reading. |
| `api/jobs.go`, `api/queues.go`, `api/info.go` | Handlers. Each is decode → one service call → encode. |
| `api/events.go` | `GET /v1/events` as Server-Sent Events. |
| `api/view.go` | The JSON shapes the API shows. |
| `cmd/keeld/main.go` | Opens the store, starts the service and the HTTP server, shuts them down in order. |
| `cmd/keelctl/node.go` | `submit` and `status` against a running node. |
| `sdk-ts/src/client.ts` | `KeelClient`: one method per endpoint, `KeelError`. |
| `sdk-ts/src/worker.ts` | `Worker`: the lease loop, heartbeats, ack/nack. |
| `sdk-ts/test/keeld.ts` | Starts a real `keeld` on a free port for the tests. |

## Reading order

1. **`store/state_queue.go` → `lease`**. Notice there is no "expired" status and no timer: a leased job is available again when `readyAt(j) <= e.At`. Notice the sort by ready time, then id: Go's map order is random, and without a total order two replays could hand out different jobs. Notice the `outOfAttempts` branch: a job whose last lease expired goes dead instead of looping forever.
2. **`store/state_queue.go` → `holder`**. Three checks, one error: the job is leased, the attempt matches, the lease has not run out at `e.At`. This is a *fencing token*: a worker that paused (GC, network) and comes back with attempt 1 after the job was re-leased as attempt 2 cannot touch it.
3. **`ack`'s first lines.** A repeated ack of a done job with the same attempt succeeds and changes nothing. Ask yourself why that is safe (only the holder of that attempt could have acked) and why it is useful (the client can retry an ack whose reply was lost).
4. **`queue/service.go` → `Nack`**. The service computes `retry_at` with jitter and writes it into the event; Apply decides whether there is a retry at all. Randomness outside, decisions inside.
5. **`queue/lease.go` → `Lease`**. Notice `s.wake.channel(...)` is taken *before* `NextReady` is read. Swap those two lines and a job submitted in between would not wake the waiter (a lost wake-up). Notice nothing is committed when nothing is ready: an idle worker costs no log writes.
6. **`store/subscribe.go` → `publish`**. It runs under the store's mutex, inside every `Commit`. A full channel is drained and given one `Resync`, never waited on.
7. **`api/server.go`**, then any one handler. They are short on purpose.
8. **`sdk-ts/src/worker.ts` → `process`**. Heartbeat every `leaseMs / 3`, then ack or nack. Notice the handler gets `idempotencyKey` even when the submitter gave none.

## One request, end to end

A worker is long-polling an empty queue `email` (`POST /v1/queues/email/lease` with `wait_ms: 10000`). A moment later someone submits a job.

**The worker's request arrives:**

1. `api.(*server).lease` decodes the body with `readJSON` (unknown fields rejected) and calls `queue.(*Service).Lease` with the request's context.
2. `Lease` validates, fills defaults (`max` 1, `lease_ms` 30 000) and starts a real-time timer for the 10 s wait.
3. Loop: `s.wake.channel("email")` gets a channel that will be closed at the next wake-up. Then `s.store.NextReady("email")` (`store.(*Store).NextReady` → `State.NextReady`) reports the queue has no open jobs.
4. Nothing is ready, so nothing is committed. `sleep` blocks on: the wake channel, the next-ready timer (none: no open jobs), the end of the wait, or the request context.

**The submit arrives** (`POST /v1/jobs`):

5. `api.(*server).submit` → `queue.(*Service).Submit` validates, takes `now` from the clock, makes an id with `store.NewID`, and builds a `job_submitted` event with `AvailableAt = now`.
6. `store.(*Store).Commit`: `Encode` → `DecodeEvent` (apply exactly what the log holds) → `wal.(*Log).Append` (group commit, synced) → wait for its turn → `State.Apply` → `(*State).submit` adds the job to `jobs` and to the `open["email"]` index.
7. Still holding the store mutex, `Commit` calls `publish`. The queue service's subscription receives the `Change`.
8. `waker.follow` sees a successful `job_submitted` and calls `wake("email")`, which closes the channel from step 3.

**The worker's request wakes up:**

9. `sleep` returns; the loop takes a fresh wake channel and reads `NextReady` again: the job is ready at or before now.
10. `Lease` commits a `lease_requested` event (`queue: email`, `worker`, `max: 1`, `lease_ms: 30000`, `at: now`).
11. `State.Apply` → `(*State).lease` collects open jobs with `readyAt <= e.At`, sorts them, sets the first to `leased`, `Attempt` 1, `LeaseUntil = at + 30000`, and returns it in `Result.Jobs`. If another worker's lease event had landed first, `Result.Jobs` would be empty and the loop would go round again.
12. Back in the handler: `viewJobs` → `writeJSON` → `{"jobs": [{"id": ..., "attempt": 1, "lease_until": ...}]}`.

The worker later sends `POST /v1/jobs/{id}/ack` with `{"attempt": 1}` → `Service.Ack` → `job_acked` → `(*State).ack` → `holder` checks the lease → `done`.

On restart, replay applies the same `job_submitted`, `lease_requested` and `job_acked` records in the same order: the same job goes to the same worker with the same attempt, and ends `done`.

## What the tests show

- **83 Go tests** (`go test ./... -count=1`, about 4 s on the dev laptop; most of it is stage 1's crash test). The determinism test applies 3,000 random events of every kind twice and compares every result and the full state; it fails if the mix never reaches done, dead, a successful ack and a successful nack, so it cannot quietly test nothing.
- `TestConcurrentWorkersNeverShareAJob`: 8 goroutines, 300 jobs, every job handed out exactly once.
- `TestEmptyLeaseWritesNothing`: leasing an empty queue (with and without waiting) adds zero log records.
- **11 SDK tests** against a real `keeld` process (about 3–5 s). The heartbeat test was checked by breaking heartbeats on purpose: it then fails, as it should.
- No throughput numbers for the HTTP path yet. Stage 6 measures them.

## Interview questions

**1. How do you make sure two workers never get the same job?**
The pick is made inside `State.Apply` while handling a `lease_requested` event. Apply runs one event at a time, in log order, so two lease requests are never decided at the same moment: the second sees the job already leased. Then the lease is checked on every ack, nack and heartbeat by attempt number. Precisely: no two workers hold a *live* lease on the same job. After a lease expires, the old worker may still be running the handler while a new one starts; that is why delivery is at-least-once.

**2. Why is the lease request an event? Isn't that a disk write per poll?**
If the service layer picked jobs by reading state and then logged "job X to worker W", two requests could read the same state and pick the same job. Making the request an event puts the decision at one log position, and replay makes the same decision. The cost is a write per lease. To avoid paying it while idle, `Lease` first reads `NextReady` (a hint, not a decision) and commits only when something may be ready. An empty queue costs no writes; a lost race costs one wasted write.

**3. How does a lease expire if no event says "expired"?**
`lease_until <= e.At` of the event being applied. A lease request at time T sees the job as available; an ack at time T is refused. The answer depends only on what is in the log, so replay agrees. The cost: until some event looks, an expired job still *shows* as `leased` in stats.

**4. Why is the token the attempt number and not a random string?**
It has to change on every hand-out, and `attempt` already does. It is also meaningful to humans ("attempt 3 of 5"). A random token would need randomness from outside Apply anyway. This is the same idea as a fencing token in distributed locks.

**5. Is this exactly-once?**
No. A worker can do the work, then crash (or lose its lease) before the ack lands, and the job runs again. Keel guarantees at-least-once delivery. If the handler records the idempotency key together with its side effect and skips keys it has seen, the *effect* happens once. Stated precisely: at-least-once delivery + idempotency = effectively-once. Keel cannot do the second half for you.

**6. Why does the service compute `retry_at`, not Apply?**
The jitter is random. Apply must give the same answer on every replay, so the random number is drawn once, before the append, and stored in the event. Whether there is a retry at all (attempts left?) depends on state, so Apply decides that.

**7. Why jitter at all?**
If a database goes down, a hundred jobs fail in the same second. Without jitter they all retry at the same instant, hammer the database together, and fail together again. Jitter (here up to half the delay) spreads them out.

**8. What happens if a worker crashes holding the job on its last attempt?**
The lease expires. At the next lease request on that queue, Apply sees an expired lease on the job's last attempt and moves the job to dead with `last_error: "lease expired"`, instead of handing it out as attempt `max + 1`. If no one leases that queue again, the job stays `leased` with a past `lease_until`. That laziness is a known limit.

**9. Two clients submit with the same idempotency key at the same time. What happens?**
Both events reach the log, in some order. Apply handles the first as a new job and the second as a duplicate (`duplicate: true`, same job returned). No locking is needed because Apply is the only place that decides. Also: if a submit fails with `commit_failed`, the outcome is unknown (the record may be on disk), and retrying with the same key is safe.

**10. What does the long poll do to avoid a lost wake-up?**
It takes the queue's wake channel *before* reading the store. A submit that lands after the read still closes that channel, so the waiter wakes. Taking it after the read leaves a gap where the wake-up goes to nobody and the worker sleeps through a ready job until its wait ends.

**11. What if an event-stream client reads slowly?**
`publish` runs inside every `Commit` under the store mutex. Blocking there would stall every commit on one slow browser tab. An unbounded buffer would let one tab eat memory. So each subscriber has a fixed buffer; when it is full, the store throws the backlog away and leaves one `resync` frame: "you missed events, re-read state". The dashboard (stage 4) must handle it.

**12. Why heartbeat at a third of the lease?**
So two heartbeats can be lost or late before the lease runs out. Honest weakness: a handler that hangs forever keeps heartbeating while its process lives, so it keeps the job forever. A per-job deadline would fix it; there is none yet.

**13. `at` comes from the clock of whoever commits. What can go wrong?**
Two commits read the clock, then race to the log, so records are not in `at` order. That is safe because Apply only compares times within one event. With one node, all times come from one clock. In stage 5, a new leader's clock may differ from the old one's. A clock ahead ends leases early (an extra redelivery: at-least-once already allows it); a clock behind ends them late (a crashed worker's job waits longer). Neither lets a stale worker ack: the attempt check does not depend on the clock.

## Exercises (you write these)

1. **`keelctl requeue-dead <queue>`**: list the queue's dead jobs (`GET /v1/queues/{queue}/dead`), requeue each, print how many. About 40 lines in `cmd/keelctl/node.go`, plus a test like `TestSubmitThenStatus`. Then answer: what happens to a dead job that someone else requeues between your list and your requeue? (Look at what `requeue` returns for a job that is not dead.)
2. **Replace the scan in `lease` with a heap.** Today `(*State).lease` and `NextReady` look at every open job in the queue. Keep a min-heap per queue keyed by (ready time, id), updated on submit, lease, nack, heartbeat and requeue. `TestApplyDeterministic` and `TestReopenEqualsLive` must stay green. Measure: submit 100,000 jobs, then time 1,000 leases before and after. Write down both numbers and one sentence on what the heap costs you (hint: heartbeats change a key in the middle of the heap).

**3. Break the fence on purpose.** In `(*State).requeue`, set `j.Attempt = 0` instead of raising `AttemptBase` (this is what stage 2 first shipped). Run `go test ./internal/store`. Which test fails, and what exact sequence of events lets a stale worker ack someone else's run? Put the fix back.

When you can explain "One request, end to end" from memory, and say exactly what "effectively-once" does and does not promise, stage 2 is yours.
