# Stage 3 design: workflows

Scope: one node. A workflow is a declared list of steps; each `task` step runs as an ordinary job, each `sleep` step is a durable timer. Covers PRD section 5.3 (workflows, including P1 compensation), the workflow rows of 5.5 (API) and 5.6 (SDK), and the order demo app of section 4 and 5.8 (load generator and a first checker; the full chaos checker is stage 6). Binding rules come from [00-cross-stage-decisions.md](00-cross-stage-decisions.md), sections 1, 3, 4, 5, 7 and 8.

## What stage 3 must prove

1. A workflow moves to its next step exactly when its current step's job is acked, and the log alone decides this: replay rebuilds the same workflow, the same step jobs and the same history.
2. After a crash, a running workflow continues from the first unfinished step. Nothing has to "resume" it: its state and its current job are in the log.
3. A `sleep` step survives a restart: the timer lives in state, not in a goroutine.
4. A step that fails for good fails the workflow, and the undo jobs of earlier steps, and of the failed step itself, run in reverse order (refund the charge).
5. With workers that use the idempotency key, an order run under worker kills ends with no lost and no duplicated side effects (measured by the demo's checker).

## Approaches considered

| Approach | Trade-off | Verdict |
|---|---|---|
| Replay workflow code (Temporal style) | Any code is a workflow | Rejected by the PRD: a non-goal. Needs determinism rules for user code |
| Service layer watches acks (subscribe hook) and submits the next step | Apply stays queue-only | Rejected: the "next step" submit is a second event, written after the ack. A crash between the two leaves a workflow stuck with nobody to push it; a restart would have to find and repair such workflows |
| **Advance inside Apply** | Apply knows about workflows; `ack` grows a hook | **Chosen** (decisions section 5). The ack and the next step's job are one log record, so there is no in-between state to crash in |
| A goroutine per sleeping workflow | Simple to write | Rejected: dies with the process. Timers must be state |
| **Timer in state; a ticker commits `timers_fire {at}`** | Timers fire up to one tick late; one log write per tick that has due timers | **Chosen** (decisions section 5). Idle ticks write nothing |
| Run all compensations at once | Faster undo | Rejected: undo order matters (refund before releasing the hold that the refund may depend on). One at a time, newest first |

## The model

```
workflow "order" (id W)
  step 0  task  charge   queue order.charge   compensate_queue order.refund
  step 1  task  reserve  queue order.reserve
  step 2  task  email    queue order.email
  step 3  task  courier  queue order.courier
```

A workflow holds its declared steps, the runtime state of each step, a `current` step index, a status and a history. Step definitions are sent with every start (`POST /v1/workflows`); there is no workflow registry on the node. The SDK's `defineWorkflow` only packages name and steps.

**Workflow statuses:** `running` → `completed`; or `running` → `failed`; or `running` → `compensating` → `compensated` (or → `failed` if an undo job itself dies).

**Step statuses:** `pending` (not reached), `running` (its job exists), `sleeping` (its timer is set), `done`, `failed` (its job went dead), and for undo: `compensating`, `compensated`, `compensation_failed`.

### Step jobs

A `task` step runs as a normal job in its queue, created inside Apply:

| Field | Value | Why |
|---|---|---|
| job id | `<workflow_id>-s<index>` | Derived, not random: Apply may not make ids. Unique because workflow ids are unique (checked at start) and `NewID` ids are 32 hex characters with no `-` |
| idempotency key | `<workflow_id>:<index>` | Decisions section 5. The worker uses it to make the side effect happen once |
| max attempts | the step's `max_attempts` (default 5) | |
| payload | see "What a step receives" | |

Undo jobs: id `<workflow_id>-c<index>`, key `<workflow_id>:<index>:compensate`, in the step's `compensate_queue`, same `max_attempts` as the step.

A step job is an ordinary job: lease, heartbeat, ack, nack, retry with backoff, dead letter all work as in stage 2. The job records which workflow and step it belongs to (`workflow_id`, `step`, `compensation`), and Apply's queue functions call a workflow hook when such a job is leased, acked, nacked or goes dead.

### What a step receives

The first step receives the workflow input (a JSON object). Each later step receives **the previous step's payload merged with the previous step's result** (a shallow merge of JSON objects; on a clash the result wins; a result that is not an object adds nothing). So every step sees the workflow input plus the results of every earlier step: the courier step can read the reservation id and the refund can read the charge id.

This is a small change to decisions section 5, which said "previous result merged with workflow input". With that rule the email step could not see the charge result, and an undo job could not see what it is undoing. The new rule includes the old one (the workflow input is always in the payload), and is changed on the decisions page in the same commit.

An undo job receives the payload its step received merged with its step's result (for the refund: the order plus `chargeId`). When the workflow completes, its `output` is the last step's payload merged with its result.

The merge runs inside Apply. It is deterministic: `encoding/json` writes map keys in sorted order.

## Events (stage 3)

| Event | Fields | Apply does |
|---|---|---|
| `workflow_started` | id (workflow id), name, steps, payload (input), key | If `key` is already used for this workflow name: return that workflow with `Duplicate`. Else create the workflow and enter step 0 |
| `timers_fire` | id (an id for this event), at | Fire every timer with `fire_at <= at`, in order of (`fire_at`, workflow id) |

Plus hooks in the stage 2 events, all inside the same Apply:

| Queue event on a step job | Workflow effect |
|---|---|
| `lease_requested` hands it out | history `attempt_started` (attempt, worker); if the previous lease had expired, `lease_expired` first |
| `lease_requested` buries it (expired on its last attempt) | same as "goes dead" below |
| `job_acked` | step `done`, result stored, next step entered (or workflow `completed`) |
| `job_nacked`, retry left | history `attempt_failed` (attempt, error) |
| `job_nacked`, no retry left (dead) | step `failed`; start compensating or fail the workflow |
| undo job acked | step `compensated`; next undo, or workflow `compensated` |
| undo job dead | step `compensation_failed`, workflow `failed`; no further undo |

**Entering step i** (at time `at` of the event being applied): if `i` is past the last step, the workflow is `completed`. A `task` step gets its job created (pending, available at `at`). A `sleep` step gets a timer `fire_at = at + ms`. Either way the step records its payload and `started_at`.

**Firing a timer:** the sleep step is `done` and the next step is entered with the same payload (a sleep has no result).

**A step job going dead:** the workflow fails with `error = "step <i> (<name>) failed: <last error>"`. If any `done` step, or the step that just failed, has a `compensate_queue`, the workflow goes `compensating` and the undo job of the **newest** such step is created. Each undo ack creates the next older one. When none is left, the workflow is `compensated`.

The failed step is included because `failed` only means its job was never acked, not that its effect never happened: a charge handler can charge, then lose every lease (worker stalled or killed) until the job goes dead. Its undo job therefore runs first and must accept that there may be nothing to undo; the order demo's refund handler looks for the charge's effect and refunds nothing if there is none. (Changed after the stage 3 review: the first version undid only `done` steps, so such a charge stayed charged.)

**Acks the workflow is not waiting for** change the job (it is done) but not the workflow; history records `ignored`. This happens only when someone requeues a dead step job after its workflow already failed: requeue does not revive a failed workflow (limit, below).

Result gains `Workflow` (the workflow a `workflow_started` named), `Workflows` (every workflow the event changed, after the change) and `Created` (jobs the event created). The queue's long-poll waker watches `Created`, so a worker waiting on `order.reserve` wakes when the charge ack creates the reserve job.

### History

Each workflow keeps a list of entries `{at, kind, step, attempt, worker, error}`, appended by Apply: `workflow_started`, `step_started`, `attempt_started`, `lease_expired`, `attempt_failed`, `step_done`, `step_failed`, `timer_set`, `timer_fired`, `compensation_started`, `compensation_done`, `compensation_failed`, `ignored`, `workflow_completed`, `workflow_failed`, `workflow_compensated`. This is the "event for every step start, success, failure and retry" of PRD 5.3. Honest framing: the log is the source of truth and holds queue events; the history is derived from it by Apply, like everything else in state. It is not a second log.

### Timers

State keeps `timers: workflow id → fire_at` (a workflow has at most one timer: steps run one at a time). `NextTimer()` is a read-only view: the earliest `fire_at`.

The workflow service runs a ticker (default every 100 ms, `keeld -timer-tick`). On each tick it reads `NextTimer()`; if that time is `<= now`, it commits `timers_fire {at: now}`. Apply fires every due timer. Like `NextReady` in stage 2, the read only says *when to try*; Apply decides which timers fire. Idle ticks write nothing.

A timer fires up to one tick after `fire_at` (plus commit time). After a restart, a timer whose `fire_at` passed while the node was down fires on the first tick. In stage 5 only the leader runs the ticker.

## Where each value comes from

| Value | Made by | Why there |
|---|---|---|
| workflow id, `timers_fire` id, `at` | workflow service | Apply must not read the clock or make random ids |
| step and undo job ids, keys | **Apply**, derived from the workflow id | Deterministic from logged data |
| next step's payload | **Apply** (JSON merge) | Depends on the result in the ack being applied |
| `fire_at` | **Apply**: `at + ms` of the event that entered the sleep | The entering event is an ack, which knows nothing about sleeps |
| which timers fire | **Apply**, against the event's `at` | Same log, same answer |
| advance, fail, compensate | **Apply** | Must sit at one log position with the ack or dead that causes it |

## Package `workflow` (service layer)

**Job:** validate a start request, add id and time, commit `workflow_started`; read workflows; run the timer ticker. Holds no workflow state.

- `Start(StartRequest) (store.Workflow, duplicate bool, error)`, `Get(id)`, `FireDue() (fired int, error)` (one tick, used by the ticker and by tests), `Close()`.
- `Options`: `Now` (clock), `NewID`, `TickEvery`. Tests use a fake clock and call `FireDue`, or run the real ticker against a fake clock.
- Validation: name `[A-Za-z0-9._-]{1,128}`; 1–50 steps; `task`: name 1–128 characters, valid `queue`, optional valid `compensate_queue`, `max_attempts` 0–100, no `ms`; `sleep`: `ms` 1 ms–30 days, no queue fields; input a JSON object (or absent: `{}`) up to 1 MiB; key up to 256 bytes. Errors reuse `queue.ErrInvalid` and `queue.ErrCommit`, so the API maps them the same way.

## HTTP API additions

| Method and path | Body | Answer |
|---|---|---|
| `POST /v1/workflows` | `name, steps, input?, idempotency_key?` | `201 {workflow, duplicate:false}` or `200 {workflow, duplicate:true}` |
| `GET /v1/workflows/{id}` | | `{workflow}` with steps and full history |

A step in JSON: `{"kind":"task","name":"charge","queue":"order.charge","max_attempts":5,"compensate_queue":"order.refund"}` or `{"kind":"sleep","ms":1000}`.

`GET /v1/events` frames gain `workflows` (each changed workflow, without history and without step inputs and results: those can be large and would be repeated on every change; `GET /v1/workflows/{id}` has them. After the stage 4 review frames also leave out the workflow's input and output and every job's payload and result, for the same reason) and `created` (jobs the event created). `GET /v1/stats` gains `workflows`: counts per status. Unknown workflow id: 404 `not_found`. Job views gain `workflow_id`, `step` and `compensation` for step jobs.

## SDK additions (`sdk-ts`)

```ts
const order = defineWorkflow("order", [
  { kind: "task", name: "charge", queue: "order.charge", compensateQueue: "order.refund" },
  { kind: "sleep", ms: 1000 },
  { kind: "task", name: "email", queue: "order.email" },
]);
const { workflow } = await client.startWorkflow(order, { orderId: "o-1" }, { idempotencyKey: "o-1" });
const now = await client.getWorkflow(workflow.id); // status, steps, history
```

`defineWorkflow` checks the shape at once (non-empty name, at least one step, each step well formed) so a typo fails at definition, not at the first order. Workers need nothing new: a step job is a job, and the handler's `idempotencyKey` is `<workflow_id>:<index>`.

## The order demo (`examples/order-flow`)

An npm workspace with two programs, written in TypeScript and compiled with `tsc`:

- **`app`**: an HTTP server (Node `http` module, no framework) that serves the shop page, the orders API and the load API, and starts workflows through the SDK.
- **`workers`**: one process running a `Worker` for each of `order.charge`, `order.reserve`, `order.email`, `order.courier` and `order.refund`.

Workflow `order`: `charge` (compensated by `refund`) → `reserve` → `email` → `courier`. Input: `{orderId, item, amount, outOfStock?}`. The reserve worker throws `out of stock` when asked to, with `max_attempts` 3, so the charge is refunded: this is how the shop shows compensation.

**Effects file.** Every side effect (charge, reserve, email, courier, refund) is one line appended to `effects.jsonl`: `{key, effect, orderId, at}`, keyed by the delivery's idempotency key. Before appending, a worker reads any lines appended since it last looked and skips the effect if the key is already there. Within one process the check and the append are synchronous, so they cannot interleave. Across processes they are not atomic: two deliveries of the same key at the same instant in two processes could both append. That needs a live lease to expire while its handler still runs; the checker would report it as a duplicate. Being able to see that is the point of the checker, so the file is not made "impossible to duplicate" by construction.

**Orders file.** The app appends `{orderId, workflowId, at}` to `orders.jsonl` after `startWorkflow` succeeds: these are the *submitted* orders. Each order is started with `idempotencyKey: orderId`, so a retried start cannot create a second workflow.

**Shop page** (`GET /`): one product, a "Simulate out of stock" checkbox, one **Place order** button, and the list of recent orders with each step's state, refreshed every second. Plain HTML, CSS and JS served from the app; CSS variables for tokens; mobile first; real labels, visible focus, AA contrast.

**HTTP routes of the app:**

| Route | Does |
|---|---|
| `GET /` | the shop page |
| `POST /orders` `{outOfStock?}` | start one order workflow |
| `GET /orders` | the 20 newest orders with workflow status and step states |
| `POST /load/start` `{total?, perSecond?}` | place orders in the background |
| `POST /load/stop` | stop placing orders |
| `GET /load` | is load running, how many submitted |
| `POST /load/verify` `{waitMs?}` | wait up to `waitMs` for running orders to finish, then report |

**Verify report:** `submitted` (lines in the orders file), `completed` (workflow `completed` and exactly the four effects, once each), `compensated` (workflow `compensated` and exactly charge and refund once each, or neither when the charge never happened; reserve, email and courier at most once each, because those steps have no undo and one that did its effect and then lost every lease ends the order compensated with its effect recorded. Changed after the stage 4 review: requiring none of them was a false alarm), `lost` (submitted orders that are neither: still running after the wait, failed, unknown to the node, or missing an effect), `duplicated` (effect lines an order should not have: the same effect twice for one order **under any key**, or an effect its final status rules out, such as a refund on a completed order), `extraEffects` (finished orders that have every expected effect plus extra ones: counted in `duplicated`, neither completed nor lost), `strayEffects` (effects for an order id the orders file does not have), plus the counts behind `lost`. (Changed after the stage 3 review: the first version counted only keys seen twice, which the ledger already prevents, so it could not see a second charge under a different key.) Stage 4's dashboard calls these routes; stage 6 replaces this with the full checker under a chaos run.

## Tests

| Test | Proves |
|---|---|
| State: start creates step 0's job with derived id, key, payload | Step jobs |
| State: ack advances, merges payload, last ack completes with output | Advancing inside Apply |
| State: sleep sets `fire_at = at + ms`; `timers_fire` fires due timers only, in order | Durable timers |
| State: dead step fails the workflow; with undo queues, undo jobs run newest first; undo dead → failed | Compensation |
| State: nack and lease expiry appear in history; requeued step job's ack is ignored | History, limits |
| State: workflow idempotency key returns the first workflow | Duplicate starts |
| State: the random determinism mix includes workflows and timers | Replay agrees |
| Store: reopen equals live with workflows in the mix | Live equals replay |
| Queue: a long poll wakes when an ack creates the next step's job | Waker sees `Created` |
| Workflow service: validation; fake clock: timer fires only once due; the ticker fires it | Service layer |
| API: start, duplicate, get, 404, bad request; event frames carry workflows | HTTP contract |
| keeld: a sleeping workflow finishes after an in-process restart | Wiring |
| SDK (vitest, real keeld): defineWorkflow checks; full order with workers; compensation; **keeld killed mid-step and mid-sleep, restarted on the same data dir, workflow completes** | End to end, crash |
| order-flow: effects file skips repeated keys and counts duplicates; verify arithmetic; **e2e: keeld + app + workers, N orders, kill and restart the workers mid-run, verify lost 0 duplicated 0** | The demo's promise |

## Known limits (also in `docs/LIMITS.md`)

- **Requeue does not revive a failed workflow.** Requeueing a dead step job runs the job again, but its ack is ignored by the (already failed or compensating) workflow.
- **An undo job that dies stops compensation.** The workflow is `failed`; older steps are not undone. A real saga would retry undo forever or page a human.
- **A step whose queue nobody leases never ends.** No step deadline exists, and a last-attempt lease that expired is only turned into `dead` by the next lease request on that queue (stage 2 rule). With no worker left on the queue, the workflow stays `running` and compensation never starts. Documented, not fixed: burying expired leases from the ticker would add a second writer path for queue state; stage 5 may revisit. (Found in the stage 3 review.)
- **Steps run one at a time.** No parallel steps, no signals (PRD P2).
- **Timers fire up to one tick late** (100 ms by default), and `NextTimer` scans all timers.
- **Workflows and their history are never deleted**, like jobs.
- **Every step's payload carries all earlier results**, so payloads grow along the workflow. Apply caps the merged payload at 1 MiB (`store.MaxPayload`, the same limit as a job payload): a result that would push the next step's payload past it fails that step, and the workflow compensates or fails. (Added after the stage 3 review: without the cap, 50 steps with 1 MiB results built a 50 MiB payload, copied on every lease and ack.)
- **The effects file is a demo, not a ledger.** Its dedupe check is atomic within a worker process, not across processes.
- **Definitions are not versioned.** Each start carries its own steps; changing a definition affects only new workflows, which is simple and also means nothing checks that two "order" workflows have the same steps.
