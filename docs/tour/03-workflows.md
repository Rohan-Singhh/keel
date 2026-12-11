# Tour 3: workflows

Stage 3 answers one question: **how does a multi-step job (charge, reserve, email, courier) keep going after a crash, from the right step, without anyone having to "resume" it?**

Answer in one line: the step that finishes and the step that starts next are written as **one** log record. When the ack of a step's job is applied, the same `State.Apply` marks the step done and creates the next step's job, so there is no moment, on disk or in memory, where a workflow sits between two steps waiting for someone to push it.

Everything else follows from stages 1 and 2: a step's job is an ordinary job (leases, retries, dead letter), a `sleep` step is a timer stored in state, and a step that dies starts undo jobs, newest first.

## The layers

```
examples/order-flow/   shop page, load API, checker, workers  (TypeScript)
sdk-ts/                defineWorkflow, startWorkflow, getWorkflow
   │  HTTP + JSON
engine/
  cmd/keeld/           wiring; -timer-tick
  internal/api/        POST/GET /v1/workflows; workflows on /v1/events
  internal/workflow/   validate, add id and time, the timer ticker
  internal/queue/      unchanged, except: wake long polls for created jobs
  internal/store/      State.Apply: workflow rules, timers, hooks in ack/nack/lease
  internal/wal/        unchanged
```

`workflow` holds no workflow state and never advances a workflow. All of that is in `store`.

## File map

| File | Why it exists |
|---|---|
| `store/state_workflow.go` | **The rules.** Types (`StepDef`, `Workflow`, `Step`, `HistoryEntry`), `startWorkflow`, `enterStep`, the four hooks (`onLeased`, `onRetry`, `onAcked`, `onDead`), `compensateNext`, `mergeJSON`. |
| `store/state_timer.go` | `fireTimers` and `NextTimer`. Short on purpose. |
| `store/state_queue.go` | Stage 2's rules, now calling the hooks; `addJob` shared by submit and step creation. |
| `store/event.go` | `workflow_started`, `timers_fire`, and `checkSteps` (shape check at encode and decode). |
| `store/state.go` | `Result` gains `Workflow`, `Workflows`, `Created`; `Job` gains `Workflow`, `Step`, `Compensation`. |
| `workflow/service.go` | `Start` (validation), `Get`, `FireDue` (one tick), the ticker goroutine. |
| `queue/wake.go` | `follow` also wakes the queue of every job in `Result.Created`. |
| `api/workflows.go` | The two handlers and the workflow JSON shapes. |
| `cmd/keeld/main.go` | Starts the workflow service; `-timer-tick`. |
| `sdk-ts/src/workflow.ts` | `defineWorkflow`: shape check, freeze. |
| `sdk-ts/src/client.ts` | `startWorkflow`, `getWorkflow`. |
| `sdk-ts/test/workflow-crash.test.ts` | keeld killed mid-step and mid-sleep, restarted on the same data. |
| `examples/order-flow/src/order.ts` | The order workflow definition. |
| `examples/order-flow/src/handlers.ts` | What each step does; effect first, then the simulated work. |
| `examples/order-flow/src/effects.ts` | The effects file: skip keys already applied; read back for the checker. |
| `examples/order-flow/src/verify.ts` | `tally` (pure arithmetic) and `verify` (wait, fetch, tally). |
| `examples/order-flow/src/server.ts` | The app's routes: shop page, `/orders`, `/load/*`. |
| `examples/order-flow/test/e2e.test.ts` | keeld + app + worker process; kill the workers mid-run; lost 0, duplicated 0. |

## Reading order

1. **`store/state_queue.go` → `ack`**, last lines. After `finish`, `s.onAcked(j, e.At, &r)`. That one call is the whole idea of the stage. Notice the repeat-ack early return above it: a client retrying an ack whose reply was lost cannot advance a workflow twice.
2. **`store/state_workflow.go` → `onAcked` → `enterStep`**. Follow a step job from done to the next job's creation. Notice `stepJobID` and `stepKey`: the new job's id and key are derived from the workflow id, because Apply may not make random ids. Notice `waitingFor`: an ack the workflow is not waiting for (a requeued job of a failed step) changes nothing but the history.
3. **`mergeJSON`**. Why is it safe to marshal a Go map inside Apply, when map order is random? (`encoding/json` sorts map keys.)
4. **`onDead` → `compensateNext`**. Newest step with a compensate queue first, counting the step that just failed (it may have charged before losing its lease); one undo job at a time; an undo that dies stops everything and marks the workflow `failed`. Then read the refund handler in `handlers.ts`: it refunds only if the charge's effect is there.
5. **`store/state_timer.go`**. The timer is a number in a map. Nothing watches the clock inside the store. Compare with stage 2's lease expiry: both are "time comes from the event".
6. **`workflow/service.go` → `FireDue`**. Read `NextTimer`, commit only if due. The read is a hint; Apply decides which timers fire. Same pattern as `queue.Lease` reading `NextReady`.
7. **`queue/wake.go` → `follow`**. Why did this need to change? (The next step's job is not announced by a `job_submitted` event.)
8. **`examples/order-flow/src/handlers.ts` and `effects.ts`**. The effect is recorded, then the handler "works", then returns. Read the comment on `workMs` to see why that order matters for the test.

## One request, end to end

An order workflow is at step 0 (`charge`, queue `order.charge`). A worker in the workers process holds the charge job `W-s0` as attempt 1. Another worker is long-polling `order.reserve`, which is empty.

**The charge worker finishes:**

1. The SDK's `Worker.process` called the handler. `handlers.ts` checked nothing (charge has no check), `EffectsLedger.apply` read new lines of the effects file, did not find key `W:0`, appended `{"key":"W:0","effect":"charge",...}`, and the handler returned `{chargeId: "ch_o-1"}` after its simulated work.
2. The worker sends `POST /v1/jobs/W-s0/ack` with `{"attempt": 1, "result": {"chargeId": "ch_o-1"}}`.
3. `api.(*server).ack` → `queue.(*Service).Ack` validates and builds a `job_acked` event with `at = now`.
4. `store.(*Store).Commit`: encode, decode, `wal.(*Log).Append` (synced), wait for its turn, `State.Apply`.
5. `(*State).ack`: `holder` checks the lease (leased, attempt 1, not expired). The job becomes `done` with its result. Then `onAcked`:
   - `workflowOf` finds workflow `W`; `waitingFor` confirms `W` is `running`, at step 0, waiting for `W-s0`.
   - Step 0 becomes `done`, its result stored, history `step_done`.
   - `mergeJSON(step0.Input, result)` gives `{"amount":1800,"chargeId":"ch_o-1","item":"Keel mug","orderId":"o-1"}`.
   - `enterStep(W, 1, ...)`: step 1 is a task, so `addJob` creates `W-s1` in `order.reserve` with key `W:1`, pending, available at `at`. It goes into `Result.Created`. History `step_started`.
   - `touched` puts a summary of `W` in `Result.Workflows`: status and step states, without its input and output, step payloads, results or history, which can be large and would ride on every event-stream frame.
6. Still under the store mutex, `publish` hands the change to subscribers: the queue service's waker and any `/v1/events` stream (which shows the ack, the workflow and the created job in one frame).
7. `waker.follow` sees `W-s1` in `Created` and wakes `order.reserve`.

**The reserve worker wakes:**

8. Its `queue.(*Service).leaseOnce` was sleeping on the wake channel. It wakes, reads `NextReady("order.reserve")`, finds `W-s1` ready, and commits `lease_requested`.
9. `(*State).lease` picks `W-s1`, sets attempt 1, then `onLeased` adds `attempt_started` (with the worker's name) to `W`'s history.
10. The SDK worker runs the reserve handler with payload including `chargeId`, and the same thing repeats.

**If the node had been killed** right after step 4's append returned: on restart, `Store.Open` replays the log; the replayed `job_acked` runs the same `onAcked`, creating the same `W-s1` with the same id, key and payload. If it was killed *before* the append finished: the ack is not in the log, `W-s0` is still leased as attempt 1, its lease expires, and it is redelivered as attempt 2. The handler finds `W:0` in the effects file, skips the charge, returns the same result, and the workflow moves on. Either way: one charge.

## What the tests show

- **114 Go tests** (`go test ./... -count=1`, about 7 s on the dev laptop; most of it is stage 1's crash test). 16 of the store tests cover workflows and timers. `TestApplyDeterministic` now mixes workflows (random tasks, sleeps, undo queues, keys) and timer firings into its 3,000 random events, and fails unless the mix completed, failed and compensated at least one workflow.
- `TestWorkflowContinuesAfterReopen` (store) and `TestSleepingWorkflowFinishesAfterRestart` (keeld): state rebuilt by replay carries on; a timer survives a clean restart.
- **24 SDK tests** against real `keeld` processes (about 4 s), including the two crash tests: keeld is killed (process kill, not a clean stop) with a step leased but not acked, and with a sleep timer pending; restarted on the same data, the workflow completes, the finished step is not run again, and the timer fires no earlier than `fire_at`.
- **8 order-flow tests** (about 5 s). The end-to-end test places 81 orders (one out of stock) through real keeld, app and worker processes, kills the worker process after 25 orders and starts a new one. Typical run: `submitted 81, completed 80, compensated 1, lost 0, duplicated 0, redeliveries 12-14`. The test requires at least one redelivery, so the kill really cut work off mid-step.
- **The checker was checked.** With the "skip keys already applied" line removed from `effects.ts`, the same test reports `duplicated 12` and fails. An earlier version of the handlers did the simulated work *before* recording the effect; then kills almost never landed between effect and ack, and even the broken ledger showed 0 duplicates. The order of the two lines in `handlers.ts` is what makes the test meaningful.
- No throughput numbers for workflows yet. Stage 6 measures them.

## Interview questions

**1. How does a workflow resume after a crash?**
It does not need to. The ack of a step and the creation of the next step's job are one log record, applied by one `Apply`. After a restart, replay rebuilds the workflow and its current step's job exactly as they were. If the current job was leased, its lease expires and a worker gets it again. "Resume" is just stage 2's redelivery.

**2. Why advance inside Apply instead of in a service that watches acks?**
A watcher would write a second event ("start step 2") after the ack. A crash between the two leaves a workflow whose step is done but whose next step does not exist, and someone has to find and repair those. Inside Apply there is no gap. The cost: `State.Apply` knows about workflows, and the queue rules call hooks.

**3. Apply may not make ids. Where do step job ids come from?**
They are derived: `<workflow id>-s<index>`, key `<workflow id>:<index>`. The workflow id was made by the service layer and is in the log, so replay derives the same ids. They cannot collide with service-made ids, which are 32 hex characters with no dash.

**4. Is this Temporal?**
No. Temporal replays your workflow *code* and needs it to be deterministic. Keel workflows are a declared list of steps, sent with each start; only the engine's own `Apply` must be deterministic. That is far less powerful (no loops, no branches, no parallel steps) and far easier to get right.

**5. How do durable timers work?**
A sleep step stores `fire_at = at + ms` in state, where `at` is the time of the event that entered the step. The workflow service ticks every 100 ms: if the earliest `fire_at` has passed, it commits `timers_fire {at: now}`, and Apply fires every timer due at that `at`. The timer survives restart because it is state rebuilt from the log. It fires up to one tick late, and if the node was down past `fire_at`, it fires on the first tick after restart.

**6. Why not fire timers with `time.AfterFunc`?**
A goroutine dies with the process. And it would be a second writer deciding things outside Apply. The ticker only says "now is a good time to look"; Apply decides.

**7. What does the step receive as input?**
The previous step's input merged with its result, so the workflow input plus every earlier result. I changed this from the original plan ("previous result merged with workflow input") because the refund needs the charge id and the courier step may need the reservation id. The merge is shallow and the result wins on a clash.

**8. How does compensation work, and what are its gaps?**
When a step's job goes dead, the workflow looks for steps with a `compensate_queue` that may have done their effect (done steps, and the step that just failed), newest first, and creates one undo job at a time. The failed step counts because "failed" means "never acked": a charge can go through and then every lease expire. So undo handlers must accept that there may be nothing to undo; the demo's refund checks for the charge first. Each undo ack creates the next. If an undo itself dies, the workflow is `failed` and older steps are not undone: a real saga would retry undo forever or alert a human. Undo jobs are normal jobs with their own idempotency key, so a refund is applied once even if redelivered.

**9. Two clicks on "Place order" for the same order: two workflows?**
No, if the app passes an idempotency key: `startWorkflow` with a key already used for that workflow name returns the first workflow (`duplicate: true`). The order app uses the order id as the key and retries starts with the same key.

**10. Is the order demo exactly-once?**
No. Delivery is at-least-once: a worker killed after the effect and before the ack runs the step again. The effects file makes the *effect* happen once per key within one worker process, because the check and the append are synchronous there. Across processes the check and the append are not atomic. The checker exists to catch that: it counts each effect per order, whatever key it was recorded under, and flags any effect the order's final status does not allow.

**11. How do you know your end-to-end test can fail?**
I broke the idempotency check on purpose and ran it: it reported 12 duplicated effects. Before that, the same experiment passed with 0 duplicates, because the simulated work ran before the effect, so kills almost never hit the effect-to-ack window. Moving the work after the effect fixed the test, and now the test also requires at least one redelivery.

**12. What happens if someone requeues a dead step job?**
The job runs again, but the workflow has already failed or compensated, so `waitingFor` says no and the ack only adds an `ignored` history entry. Requeue does not revive workflows. That is a deliberate limit: reviving would mean un-compensating.

**13. What is the history, honestly?**
A list of entries Apply appends as it applies queue and workflow events: started, attempt started, attempt failed, lease expired, done, timer set and fired, compensation. It is derived state, rebuilt by replay like everything else. The log is the record; the history is a readable view of it.

## Exercises (you write these)

1. **Cancel a workflow.** Add `POST /v1/workflows/{id}/cancel`: a `workflow_cancelled` event whose Apply marks the current step failed with error `cancelled` and starts compensation (reuse `compensateNext`). Decide what happens to the current step's job if a worker holds it right now (hint: look at `waitingFor`, and at what its ack should do). Tests: state test for a running and a sleeping workflow (what about its timer?), plus the random mix in `randomEvents`.
2. **Make the effects file safe across processes.** Today two worker processes could both apply the same key in the same instant. Make the check-and-append atomic across processes (one approach: create `<key>` with `O_CREAT|O_EXCL` before appending). Then list every crash point in your version and say for each one whether the checker would see a lost effect, a duplicate, or nothing. Which of those is the honest price of not having a transaction between "record the key" and "do the effect"?

When you can trace "One request, end to end" from memory, including both crash cases at the end, stage 3 is yours.
