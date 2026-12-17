# Stage 2 design: the queue

Scope: one node. Jobs go in through HTTP, workers lease them, report back, and failed jobs are retried or parked in a dead-letter list. Covers PRD sections 5.2 (queue), 5.5 (API, minus workflows and lab) and 5.6 (SDK, minus workflows and leader following). Binding rules come from [00-cross-stage-decisions.md](00-cross-stage-decisions.md), sections 1–4 and 8.

## What stage 2 must prove

1. A job that a worker leased but never finished (crash, hang) is handed out again once its lease runs out.
2. A failed job is retried with growing, jittered delays, and after `max_attempts` it stops and lands in the dead-letter list.
3. Submitting twice with the same idempotency key creates one job.
4. A worker that lost its lease cannot ack, nack or extend it: the job is someone else's now.
5. All of the above is decided inside `State.Apply`, so replaying the log rebuilds the same queue, including which worker got which job.

## Approaches considered

| Approach | Trade-off | Verdict |
|---|---|---|
| Service layer picks jobs, then logs "job X leased to W" | Simple events | Rejected: two workers can pick the same job between the read and the append. The pick must happen at one position in the log |
| **Lease request is an event; Apply picks the jobs** | Every non-empty lease costs a log write | **Chosen** (decisions doc, section 1) |
| A timer goroutine logs "lease expired" events | Explicit history | Rejected: one event per expiry, and the timer is a second writer to reason about. Expiry is instead judged against `e.At` of the next event that cares |
| Separate lease token (random string) | Opaque to workers | Rejected: `attempt` already changes on every lease, so it is the token for free |
| Workers poll in a loop | No server-side waiting | Rejected: every empty poll would be a log write. Long poll (`wait_ms`) plus a read-only "anything ready?" check instead |

## Job lifecycle

```
            submit (delay → available_at)
                │
                ▼
   ┌──────► pending ──── lease (attempt+1) ───► leased ──── ack ───► done
   │           ▲                                 │  │
   │           │ nack, attempt < max             │  │ heartbeat: lease_until moves on
   │           └─────────────────────────────────┘  │
   │                                                │ nack, attempt >= max
   │           lease expired: leasable again        │ or lease expired on the last attempt
   │           (attempt bumps on the next lease)    ▼
   └────────── requeue (attempt_base = attempt) ── dead
```

"attempt < max" is shorthand for "attempts used since the last requeue (`attempt - attempt_base`) < `max_attempts`".

A leased job whose `lease_until <= now` is **still stored as `leased`**. Nothing writes "expired". The next lease request on that queue treats it as available. This is the "expiry needs no event" rule: the answer depends only on the log, so replay agrees.

## Events (stage 2)

Every event carries `t` (type), `id` and `at` (Unix ms, set by the caller). Stored as JSON. Field names below are the JSON names.

| Event | Fields | Apply does |
|---|---|---|
| `job_submitted` | id, queue, payload, key, max_attempts, available_at | If `key` is already used in `queue`: return that job with `Duplicate`. Else add a `pending` job |
| `lease_requested` | id (request id), queue, worker, max, lease_ms | Pick up to `max` available jobs (order: ready time, then id), set `leased`, `attempt+1`, `lease_until = at + lease_ms`. Expired jobs already on their last attempt go `dead` instead |
| `job_acked` | id, attempt, result | Lease check, then `done` and store `result` |
| `job_nacked` | id, attempt, error, retry_at | Lease check, then `pending` at `retry_at`, or `dead` if out of attempts (`attempt - attempt_base >= max_attempts`) |
| `job_heartbeat` | id, attempt, lease_ms | Lease check, then `lease_until = at + lease_ms` (0 means the lease's original length) |
| `job_requeued` | id | `dead` → `pending`, `attempt_base = attempt` (a fresh budget of `max_attempts`; `attempt` itself never goes down), available now |

**Why requeue never lowers `attempt`.** The first version reset it to 0. Then the next lease was attempt 1 again, and a worker that had hung on the *old* attempt 1 could ack the new run: the token was reused, so the fence failed. Found in the stage 2 review; fixed with `attempt_base`. `TestRequeueNeverReusesALeaseToken` is the regression test.

**Why requeue names an attempt.** A requeue whose answer is lost must be safe to send again, but the job may have run and died again in between; a plain repeat would then requeue it a second time, with a second fresh budget. So `job_requeued` may carry `attempt`, the attempt the job died at (its `attempt` in the dead list): if the job was already requeued at or after it (`attempt_base >= attempt`) the event changes nothing and answers with the job; if the job is not dead at that attempt it is `409 not_dead`. Without `attempt` it acts on the current death, as before, and the SDK does not repeat it. (Changed after the code review of 2026-12-14; `TestRequeueOfAnAttemptHappensOnce`.)

**Lease check** (ack, nack, heartbeat): the job exists (`not found`), is `leased`, its `attempt` equals the event's `attempt`, and `lease_until > at`. Anything else is `lease lost`. One exception keeps client retries safe: acking a job that is already `done` with the same attempt returns the job unchanged instead of an error (the first ack landed, the reply was lost).

**Ready time** of an open job: `available_at` if `pending`, `lease_until` if `leased`. A job is available when its ready time `<= at`. Sorting by ready time then id is a total order (ids are unique), so Go's random map order cannot leak into the result.

**Migration from stage 1.** Stage 1 had `job_completed` (mark done, no lease). It is removed: `job_acked` replaces it, and a completion that skips the lease check would undo the point of leases. No data was released, so no old logs need reading. `job_submitted` keeps its shape and gains optional fields; a submit with `max_attempts` 0 gets the default, 5, inside Apply (a constant, so still deterministic).

## Where each value comes from

| Value | Made by | Why there |
|---|---|---|
| `at` | queue service clock | Apply must not read the clock |
| job id, lease request id | queue service (`store.NewID`) | Randomness stays out of Apply |
| `available_at` = at + delay | queue service | Plain arithmetic, but keeps Apply a copier |
| `retry_at` = at + backoff + jitter | queue service | Jitter is random |
| which jobs a lease gets | **Apply** | Must be decided at one position in the log |
| retry or dead | **Apply** | Depends on `max_attempts` in state |
| lease expired or not | **Apply**, against `e.At` | Same log, same answer |

**Backoff:** `d = min(cap, base · 2^(attempt-1))`, then `retry_at = at + d + jitter`, jitter uniform in `[0, d/2)`. Defaults: base 1 s, cap 5 min, configurable per node (`keeld -retry-base -retry-cap`) so tests run fast. Jitter spreads out jobs that failed together, so they do not all retry in the same millisecond and fail together again.

## Package `queue` (service layer)

**Job:** turn a request into an event, commit it, turn the `Result` into an answer. Holds no job state.

- `Submit`, `Get`, `Lease`, `Ack`, `Nack`, `Heartbeat`, `Requeue`, `Dead`, `Stats`.
- Validation: queue names `[A-Za-z0-9._-]{1,128}`, payload is JSON up to 1 MiB, key up to 256 bytes, `max_attempts` 1–100, `delay_ms` 0–30 days, lease `max` 1–100, `lease_ms` 10 ms–15 min, `wait_ms` 0–30 s.
- Clock, random source and id maker are injected (`Options.Now`, `Options.Rand`, `Options.NewID`), so tests control time.

### Long poll

`Lease` with `wait_ms` loops until it gets jobs or the wait ends:

1. Ask the store, read-only: what is the earliest ready time in this queue (`NextReady`)?
2. If something is ready now, commit a `lease_requested` event. Apply decides what is really available. Another worker may have taken it in between; an empty result just goes round the loop.
3. Otherwise sleep until the earliest of: the next ready time, the end of the wait, or a wake-up.

Wake-ups come from the store's subscribe hook: the service watches applied events and wakes waiters of a queue when a job in it becomes pending (submit, nack with retry, requeue). The read in step 1 is only a hint for *when to try*; it never decides who gets a job.

Benefit: an idle worker costs no log writes. Cost: one extra read per try, which scans the queue's open jobs (see limits).

## Store additions

- `Subscribe(buffer)` returns a channel of `Change{Index, Event, Result}`. It is fed inside `Commit` right after Apply, with a non-blocking send. **If a subscriber's channel is full, the store empties it and puts one `Resync` change in.** The subscriber then knows it missed events and must re-read state. Apply never waits on a slow reader.
- `NextReady(queue)`, `Stats()`, `Dead(queue, limit)`: read-only views.
- State keeps two indexes beside the job map: open (pending or leased) jobs per queue, and idempotency keys per queue. Both are rebuilt by replay like everything else.

## HTTP API (package `api`)

Standard library `net/http` with Go 1.22 method patterns. JSON in and out; unknown JSON fields are rejected (catches typos). Bodies are capped at 2 MiB.

| Method and path | Body | Answer |
|---|---|---|
| `POST /v1/jobs` | `queue, payload, idempotency_key?, max_attempts?, delay_ms?` | `201 {job, duplicate:false}` or `200 {job, duplicate:true}` |
| `GET /v1/jobs/{id}` | | `{job}` |
| `POST /v1/queues/{queue}/lease` | `worker, max?, lease_ms?, wait_ms?` | `{jobs: [...]}` (may be empty) |
| `POST /v1/jobs/{id}/ack` | `attempt, result?` | `{job}` |
| `POST /v1/jobs/{id}/nack` | `attempt, error?` | `{job}` |
| `POST /v1/jobs/{id}/heartbeat` | `attempt, lease_ms?` | `{job}` |
| `POST /v1/jobs/{id}/requeue` | `{attempt?}` | `{job}` (addition, P1) |
| `GET /v1/queues/{queue}/dead` | | `{jobs: [...]}` up to 100 (addition, P1) |
| `GET /v1/stats` | | counts per queue and status, dead total, log indexes |
| `GET /v1/events` | | Server-Sent Events, one `data:` line per applied event; `event: resync` after drops |
| `GET /v1/cluster` | | single-node answer: this node, role `leader`, term 0, indexes |

Errors are `{"error": "...", "code": "..."}`:

| Code | Status | When |
|---|---|---|
| `bad_request` | 400 | Invalid JSON or field |
| `not_found` | 404 | Unknown job id or route |
| `lease_lost` | 409 | Wrong attempt, expired lease, or job not leased |
| `not_dead` | 409 | Requeue of a job that is not dead |
| `commit_failed` | 500 | The log write failed. The outcome is **unknown**: retry with an idempotency key |
| `unavailable` | 503 | A long poll ended because the node is shutting down (added after the stage 2 review; before, it answered an empty 200) |

The server has no write timeout (long polls and event streams stay open); a base context cancelled at shutdown ends them.

## Binaries

- `cmd/keeld`: flags `-addr` (default `127.0.0.1:7070`; port 0 picks one), `-data`, `-retry-base`, `-retry-cap`, `-nosync`. Prints `keeld listening on http://...` once the port is open. Wiring only.
- `keelctl submit` and `keelctl status`: small HTTP clients for a running node.

## TypeScript SDK (`sdk-ts`)

Per decisions section 4. `KeelClient` wraps every endpoint and throws `KeelError` with `status` and `code`. `Worker` long-polls for up to `concurrency` jobs, runs the handler, heartbeats every `leaseMs / 3`, acks the return value or nacks the thrown error's message. The handler gets `{ id, payload, attempt, idempotencyKey }`; when the job was submitted without a key, `idempotencyKey` is the job id, which is just as stable across redeliveries. Stage 2 talks to the first URL only.

## Tests

| Test | Proves |
|---|---|
| State: each event's happy path and every lease-check failure | Lifecycle table above |
| State: lease picks by ready time then id; expired lease re-leased with attempt+1; expired on last attempt goes dead | Selection and expiry are Apply's |
| State: random mix of all events applied twice | Determinism, including lease selection |
| Store: random mix committed, reopened, compared | Live equals replay |
| Store: slow subscriber gets `Resync`, Commit never blocks | Subscribe hook |
| Queue: backoff growth, cap, jitter range | Backoff |
| Queue: fake clock; lease, advance past expiry, re-lease | Expiry via `e.At` |
| Queue: long poll returns when a job is submitted; empty wait writes nothing to the log | Long poll |
| API: each endpoint with `httptest`; error codes; SSE frames | HTTP contract |
| SDK (vitest, real `keeld`): submit → handle → ack; retry → dead; idempotency; lease expiry redelivery | End to end |

## Known limits (also in `docs/LIMITS.md`)

- **At-least-once.** A worker can finish the work and crash before acking; the job runs again. Idempotency keys make the effect happen once if the handler checks them. Keel cannot.
- **Lease requests scan.** Picking jobs and `NextReady` look at every open job in the queue: O(open jobs). A heap keyed by ready time would fix it.
- **`Stats` and `Dead` scan all jobs.** Fine for thousands, slow for millions.
- **Idempotency keys never expire**, and neither do finished jobs: memory grows with every job ever submitted until snapshots and retention exist.
- **Expired jobs on their last attempt go dead lazily**, at the next lease request on their queue. Until then they show as `leased` with a past `lease_until`.
- **`at` is only nearly monotonic across the log.** Two commits read the clock, then race to the log; the later record can carry a slightly earlier time. Apply compares an event's time with times earlier events wrote, so a commit is never stamped earlier than the latest time already applied (`Store.stamp`, after the review of 2026-12-15; this line used to say Apply only compares within one event, which was wrong).
- **No attempt history.** A job keeps its current attempt and last error; earlier attempts are only in the log (`keelctl log dump`).
- **No authentication.** Anyone who can reach the port can submit, ack or requeue.
