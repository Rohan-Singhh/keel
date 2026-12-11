# Cross-stage decisions (stages 2–6)

These decisions connect the stages. Each stage's own design doc (`docs/design/0N-*.md`) fills in the detail and must not contradict this page. If a stage finds one of these wrong, it changes this page in the same commit and says why.

## 1. One deterministic state machine

All state lives in `internal/store`, built only by `State.Apply(event)`. Rules from stage 1 stay: Apply decides, Apply in log order, no clock or randomness inside Apply.

- New event kinds go in `store/event.go`. State logic is split by topic into files: `state.go` (dispatch, shared), `state_queue.go`, `state_workflow.go`, `state_timer.go`.
- **Time comes from events.** Every event carries `At` (Unix ms), set by the caller. Apply compares against `e.At`, never `time.Now()`.
- **Randomness comes from events.** Retry jitter, ids: computed by the caller and stored in the event.
- **Expiry needs no event.** A lease is expired when `lease_until <= e.At` of whatever event is being applied. Same log, same answer.
- **Selection happens in Apply.** A worker's lease request is itself an event (`jobs_leased_requested` style); Apply picks which jobs, in a fixed order (`available_at`, then `id`), and returns them in `Result`. Replay picks the same jobs.
- `internal/queue` and `internal/workflow` are the **service layer**: they validate input, add clock time, ids and jitter, build events, call `store.Commit`, and translate `Result` into API answers. They hold no state of their own.

## 2. Queue semantics (stage 2)

- Job fields: `id`, `queue`, `payload`, `idempotency_key` (optional), `max_attempts` (default 5), `available_at`, `status` (`pending`, `leased`, `done`, `dead`), `attempt`, `lease_until`, `worker`, `last_error`, `result`.
- Submit with an idempotency key already seen in that queue returns the **existing** job (no new job, `duplicate: true` in the API answer).
- Lease: `queue`, `worker`, `max` jobs, `lease_ms`. Each lease bumps `attempt`. The **lease token is `attempt`**: ack, nack and heartbeat must carry the job id and the attempt they were given; a mismatch or an expired lease is rejected with `lease lost` (409).
- Nack: either retry at `retry_at` (computed by the service layer: exponential backoff `base·2^(attempt-1)` capped, plus jitter) or, when the job is out of attempts (`attempt - attempt_base >= max_attempts`), status `dead` (dead-letter list).
- Requeue from dead letter (P1): status back to `pending` with a fresh budget of `max_attempts`. `attempt` is **never lowered**: the job keeps an `attempt_base` (the attempt at the last requeue) and the attempts left are `max_attempts - (attempt - attempt_base)`. (Changed after the stage 2 review: resetting `attempt` to 0 reused lease tokens, so a stale worker holding attempt 1 could ack a later run that was also attempt 1.)
- A lease that expires on the last attempt (out of attempts, as above) counts as a failure: the next lease request on that queue moves the job to `dead` instead of leasing it again. (Added in stage 2: without it a crashing worker could push `attempt` past `max_attempts` forever.)
- Workers get the idempotency key in every delivery. Guarantee stated as **at-least-once delivery + idempotency = effectively-once**.

## 3. HTTP API

Standard library `net/http` only (Go 1.22+ method patterns). JSON in and out. Errors: `{"error": "...", "code": "lease_lost"}` with a fitting status code.

Endpoints are exactly PRD section 5.5. Additions:
- `POST /v1/queues/{queue}/lease` takes `wait_ms` (long poll, max 30 s): the server waits until a job may be available or the wait ends.
- `GET /v1/events` is Server-Sent Events: one `data:` line of JSON per applied event, plus a `cluster` event when roles change (stage 5). `store` exposes a subscribe hook called after each apply; it never blocks Apply (slow subscribers drop events and get a `resync` message). (Changed in stage 5: there is no `cluster` event. The node that loses leadership is usually the one that died, so its stream cannot announce it; role changes are polled from `/v1/cluster` or keellab's `/lab/cluster`.)
- `GET /v1/stats`: counts per queue and status, dead-letter count.
- `POST /v1/jobs/{id}/requeue` and `GET /v1/queues/{queue}/dead`: requeue from and list the dead-letter list (PRD 5.2 P1). (Added in stage 2: PRD 5.5 has no path for them.)
- `/lab/*` endpoints exist only when the node starts with `-lab`.

## 4. TypeScript (stages 2–4, 6)

- Node 24, ES modules, TypeScript strict. **No runtime dependencies** in `sdk-ts` (uses built-in `fetch`). Dev dependencies: `typescript`, `vitest`.
- npm workspaces at the repo root: `sdk-ts`, `dashboard`, `examples/order-flow`.
- SDK surface: `new KeelClient({ urls: string[] })`; `client.submit(queue, payload, opts)`, `client.get(id)`, `client.startWorkflow(def, input, opts)`, `client.getWorkflow(id)`; `defineWorkflow(name, steps)`; `new Worker(client, { queue, concurrency, leaseMs })` with `worker.handle(fn)`, `worker.start()`, `worker.stop()`. Handler receives `{ id, payload, attempt, idempotencyKey }` (the job id when the job was submitted without a key), returns a result or throws. The worker heartbeats at a third of `leaseMs`.
- Leader following (stage 5): on `421 not leader` with `{"leader": "http://..."}`, `503 no_leader`, or a network error, the client tries the leader / the next URL, with backoff. After an unknown outcome (network error once sent, `commit_failed`) it repeats only requests that are safe to repeat (see 05-cluster.md).

## 5. Workflows (stage 3)

- A workflow is a **declared list of steps** sent with `POST /v1/workflows` (no code replay). Step kinds: `task` (`name`, `queue`, `max_attempts`, optional `compensate_queue`) and `sleep` (`ms`).
- Each `task` step runs as a normal job in its queue. Its idempotency key is `<workflow_id>:<step_index>`.
- **Advancing happens inside Apply.** When the ack of a step's job is applied, the same Apply marks the step done, stores the step result, and creates the next step's job (input = the previous step's input merged with its result, so the workflow input and every earlier result are carried along). Replay does exactly the same. (Changed in stage 3 from "previous result merged with workflow input": with that rule a step could not see results from two steps back, and an undo job could not see what it undoes.)
- **Durable timers:** a `sleep` step creates a timer with `fire_at`. Each leader runs a ticker that commits a `timers_fire {at}` event when a timer is due; Apply fires every timer with `fire_at <= at`. Timers survive restart and failover because they live in state.
- A step that goes `dead` fails the workflow. If completed steps, **or the step that failed**, have `compensate_queue`, compensation jobs are created in reverse order (P1), one at a time: the next older one when the previous is acked. If an undo job itself dies, the workflow is `failed` and compensation stops. (Changed after the stage 3 review: a step that fails for good may still have done its effect, e.g. charged and then lost every lease before acking, so its own undo runs first. Undo handlers must accept "nothing to undo".)
- Workflow statuses: `running`, `completed`, `failed`, `compensating`, `compensated`.

## 6. Cluster (stage 5)

- Own Raft: leader election, log replication, commit index, follower catch-up. No membership changes, no snapshots shipped (P1). 3 nodes, fixed peer list from flags (as built, `keeld` accepts any odd count of at least 3; the lab and every test use 3; an even count adds a node without adding a failure it can survive). Plus check quorum: a leader that cannot hear a majority steps down. (Added in stage 5: without it a cut-off leader stays "leader" forever and accepts writes that can never commit. See [05-cluster.md](05-cluster.md).)
- Raft log stored with `wal` (each record = term + event bytes). `wal` gains: read record N, delete everything after index N (needed when a follower's log conflicts). Term and vote stored in a small file written atomically (write temp, sync, rename).
- **`store.Commit` goes through Raft on a cluster** (`keeld -peers`): propose → replicate → committed on a majority → applied on every node in log order. A follower refuses client writes, and the reads clients act on (`GET` job, workflow, dead list), with `421` and the leader's address; with no serving leader every node answers `503 no_leader`. `/v1/cluster`, `/v1/stats` and `/v1/events` are node-local views served by every node. Without `-peers`, `keeld` keeps the single-node path (stage 1–4 behaviour unchanged). (Changed in stage 5: "goes through Raft" everywhere would have changed every earlier stage's timing for nothing; and a follower answering reads from its own state could show a job as missing that the leader already acknowledged.)
- Node-to-node transport: HTTP+JSON on the same port, under `/raft/*`: one-way messages (`POST /raft/message`; a reply is a message the other way) and `GET /raft/status`. (Changed in stage 5 from request/reply RPCs: one-way messages make drop, delay and partition one rule each, in the simulation and over HTTP.)
- `internal/chaos`: switches checked by the transport (drop messages to or from given peers) and by the node (slow disk). Turned on through `/lab/*`.
- `cmd/keellab`: starts 3 `keeld` processes, can kill (process kill), restart, cut network and heal (via each node's `/lab/partition`). Serves the dashboard's built files and a small lab API the dashboard calls.
- Tests: deterministic simulation (fake clock, fake network, seeded random) for election, replication, partition, lagging follower; plus a real 3-process test.

## 7. Demo, load and proof (stages 3, 6)

- `examples/order-flow`: workflow `order` = `charge` → `reserve` → `email` → `courier`, with `charge` compensated by `refund`. Workers record every side effect in an append-only effects file keyed by idempotency key. Effects are applied idempotently (the worker checks the key first); the **checker** counts lost (submitted order never completed) and duplicated effects (an effect an order should not have: the same effect twice for one order under any key, or one its final status rules out). (Changed after the stage 3 review: counting only repeated keys could never see a second charge under a different key.)
- The order app serves a tiny shop page (one "Place order" button) and a load API (`start`, `stop`, `verify`) the dashboard calls.
- `keellab demo` is the one-command demo on every OS: build, start 3 nodes, workers, order app, dashboard, print the URL.

## 8. Engineering rules (all stages)

- Test first, watch it fail, then code. Every package keeps `doc.go`.
- Go standard library only in the engine.
- `go vet ./...` and `go test ./... -count=1` green before every commit. (`-race` needs a C compiler not present on the dev machine.)
- Each stage ends with `docs/design/0N-*.md` (written first), `docs/tour/0N-*.md` (file map, reading order, one request traced, interview questions with honest answers, two exercises), and updates to `ARCHITECTURE.md`, `LIMITS.md`, `README.md`.
- Commits small, conventional, straight to `main`, ending with the co-author line. Never push.
