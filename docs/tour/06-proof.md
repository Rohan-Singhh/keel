# Tour 6: proof

Stage 6 answers one question: **do the claims of stages 1 to 5 hold on real processes, and how fast is Keel, measured rather than assumed?**

Answer in one line: a chaos run places 10,000 orders through the real shop while it kills and cuts nodes and kills workers, then a checker compares what the shop placed with what the cluster ran and what the workers did; and every number in the README comes from a command in [docs/results/](../results/README.md) that anyone can rerun, reported as a range.

Stage 6 adds no new guarantee. It adds two measuring tools, one inspection command, and two fixes found on the way: the shop's unknown-outcome bug and a slow read path in the Raft storage (both below).

## The layers

```
docs/results/       what was measured, when, on what, and the command to rerun it
engine/cmd/keellab/
  chaos.go          the chaos run: fault plan, injector, settle, checker call, report
  bench.go          submit throughput over HTTP, 1 or 3 nodes, 1/8/64 clients
  failover.go       (stage 5) leader kill to next acknowledged write
engine/cmd/keelctl/ recover: time a node's replay of its log
examples/order-flow/
  src/shop.ts       place an order: record it, start the workflow, retry for 15 s
  src/orders.ts     the orders log: intent first, confirmation (workflow id) after
  src/verify.ts     the checker: orders vs workflows vs effects
  src/load.ts       the load generator; every nth order out of stock
```

## File map

| File | Why it exists |
|---|---|
| `docs/design/06-proof.md` | **Read first.** What stage 6 must prove, the fault weights, what each counter means, and what a clean run does not prove. |
| `keellab/chaos.go` | `planFaults(seed, n, every)`: the fault plan as a pure function of the seed. `chaosRun`: starts three keeld, the app and two worker processes on their own ports (7170-7172, 3170), injects faults while orders are placed, settles, calls the checker, prints the report. |
| `keellab/chaos_test.go` | The plan is a function of the seed, stays in its ranges, and never overlaps two node faults; election counting. |
| `keellab/bench.go` | `benchSubmit`: N goroutines share one counter and submit until n jobs are acknowledged; every request's latency is kept for p50 and p99 (`percentile`, nearest rank). Follows a 421 to the leader. |
| `keelctl/main.go` (`recover`) | Opens a data directory the way keeld does and times it: records replayed, log size, seconds. |
| `order-flow/src/shop.ts` | `placeOrder`: `orders.intend` before the first attempt, retries for 15 s on 5xx, 421 and network errors, then `UnconfirmedOrderError`. |
| `order-flow/src/verify.ts` | `tally`: every order the shop recorded must have finished (completed or compensated) with exactly the effects its outcome needs; `resolveUnconfirmed` looks up orders without a workflow id by idempotency key. |
| `engine/internal/api/workflows.go` | `GET /v1/workflows?name=&idempotency_key=`: the lookup the checker needs. |
| `docs/results/chaos.md`, `benchmarks.md` | The numbers. |

## Reading order

1. `docs/design/06-proof.md`, sections "What stage 6 must prove" and "What the report counts".
2. `order-flow/src/shop.ts` and `orders.ts`: what "placed" means now.
3. `order-flow/src/verify.ts`: what "lost" and "duplicated" mean.
4. `keellab/chaos.go`, from `runChaos` down: plan, inject, settle, check.
5. `docs/results/chaos.md`: the runs.
6. `keellab/bench.go`, then `docs/results/benchmarks.md`.

## The bug the chaos design found first

Stage 5's live demo ended with "8 effects for orders this shop never placed". The shop recorded an order only after the cluster answered. When the leader died mid-request the shop retried for 10 s, gave up, and recorded nothing; but the first attempt had already committed, so the workflow ran and its charge, email and courier landed in the effects file with no order to match. Nothing was lost or duplicated, but the shop had told the customer "failed" for an order that went through.

The fix (test-first, `test/shop.test.ts`, with a fake node that commits a workflow and then fails the answer):

- the shop writes the order's **intent** to its log before the first attempt;
- it retries for 15 s, long enough to cover an election plus the SDK's own retries;
- if it still has no answer it says so (`503 unconfirmed`), and the page shows "Order saved, not confirmed yet" rather than "failed";
- the checker looks every unconfirmed order up by its idempotency key (`GET /v1/workflows?name=order&idempotency_key=…`), so an order that did start is checked like any other, and one that did not is counted as a **failed submit**, reported apart from lost.

## What the benchmarks found

The first three-node bench gave about 9 ms per write and a ceiling near 180 writes/s, with fsync on or off. Turning off fsync changing nothing said the disk was not the cost. An in-process test with three hosts over real HTTP then split it: 0.2 ms per write on memory storage, 11 ms on the wal storage. `WALStorage.Entries` read every entry back from the wal, opening the segment file each time, and the leader reads each new entry to send it while every node reads it again to apply it. On this Windows machine an open cost milliseconds. The fix (7d66425, test first) keeps the newest 4,096 entries in memory (`raft/walstorage.go`, `tail`); throughput went up about ten times. The lesson for an interview: measure, then cut the system in half until the cost has one place to hide.

## How the chaos run works

```
seed ──► planFaults ──► [gap, kind, hold, pick] × n
                              │
keellab chaos ─ spawn n1 n2 n3 (7170-7172), app (3170), w0 w1
            ─ POST /load/start {total, perSecond, outOfStockEvery}
            ─ injector: wait gap; pick target by role at that moment; kill/cut; hold; restart/heal
            ─ when every order is placed: stop faults, heal all, restart all, wait until settled
            ─ POST /load/verify {waitMs: 120000}
            ─ print report; append one JSON line with -json
```

The seed fixes the plan, not the timing: which node leads when a fault fires depends on the machine. So a seed replays the same kind of run, not the same run. That is why a clean result needs several seeds.

**Settled** means: every node running and reachable, nothing cut, and every node has applied the leader's commit index. Then the checker waits up to 120 s for orders still running.

## What each number proves

| Number | Proves | Does not prove |
|---|---|---|
| Chaos: lost 0, duplicated 0 over 10,000 orders, several seeds | Under these faults (process kills, network cuts, loss of majority, worker kills), every order the shop recorded finished with the right effects, each exactly once. | Power loss, disk loss, clock jumps, message reordering at the network level, or long partitions. One machine, one disk. A clean run is evidence, not a proof. |
| Chaos: redeliveries > 0 | Faults did hit work in flight: jobs ran again and idempotency keys absorbed them. Without this, lost 0 would be an empty claim. | |
| Chaos: elections observed | Leadership really moved many times during the run. | That every interleaving was hit. |
| Submit throughput, 1 node vs 3 | What replication costs on one disk: every write is synced on two of three nodes before the answer. | Throughput on three machines; there the disks are independent but the network is slower. |
| End-to-end orders/s | Four steps, eight-plus jobs and their acks per order through HTTP, fsync on, workers in Node. | A tuned ceiling; the app, workers and nodes share one laptop. |
| Recovery time of 1,000,000 records | Restart cost without snapshots: it grows with the log, linearly. | Recovery of a damaged log (refused, by design). |
| Failover range | Mostly the election timeout (500 to 1000 ms). | Failover on a loaded or remote cluster. |

## Interview questions

**1. How do you test a distributed system you wrote yourself?**
In layers. A deterministic simulation (`raft/sim_test.go`, `random_test.go`) drives the pure Raft node through 400 random schedules and checks the safety properties after every step; real-process tests kill keeld and check a write survives; the chaos run puts the whole stack (SDK, app, workers, three nodes) under random faults and checks an end-to-end invariant. Each layer catches what the one below cannot: the simulation cannot find a bug in the HTTP retry path; the chaos run cannot reproduce a schedule exactly.

**2. What exactly is "lost" and "duplicated"?**
Lost: an order the shop recorded that did not finish (still running, failed, unknown to the cluster) or finished without an effect its outcome needs (a completed order with no courier booking; a compensated one charged without a refund). Duplicated: any effect recorded twice for the same idempotency key. Both come from comparing three independent records: the shop's orders log, the cluster's workflows, and the workers' effects file.

**3. Why is "redeliveries" in the report?**
To show the faults mattered. If no job had run twice, duplicated 0 would say nothing about idempotency. A few hundred redeliveries per run means workers really died mid-job and the key really absorbed the repeat.

**4. Why does the seed not make the run reproducible?**
Because timing is not under our control: elections race, the OS schedules processes, the disk varies. The seed fixes what faults happen and when, roughly; the Raft simulation is the place where a seed reproduces a schedule exactly. If a chaos run fails, the log in `chaos.log` and the JSON line are the evidence, and the fix starts with a test that reproduces the cause, not the run.

**5. What is the difference between a failed submit and a lost order?**
A failed submit is an order the shop never got started: the cluster had no leader for the whole 15 s, and the lookup by key confirms no workflow exists. The customer was told "not confirmed" and nothing ran, so nothing is owed. A lost order is one the cluster accepted (or the shop told the customer was placed) that did not finish correctly. Conflating them would hide real losses or invent fake ones.

**6. Why measure throughput on one node and on three?**
The difference is the price of replication. On one laptop all three nodes share one disk, so a write costs two syncs on the same device instead of one; on real hardware the cost is a network round trip instead. The number is honest only with that caveat.

**7. Why report ranges, not the best run?**
This laptop swings 2 to 3 times between runs minutes apart (power state, background work, the SSD's own cache). A single number would be whichever run we liked. Low to high over several runs, with the command, lets a reader check.

**8. What would you add to trust it more?**
Power-loss testing in a VM, a long soak (hours, not minutes), a Jepsen-style history checker for linearizability of reads, faults inside the network (delay, reorder, duplicate) rather than only cut, and running the three nodes on three machines.

## Exercises (you write these)

1. **Slow disk as a fault.** The chaos package already has a slow-disk switch (`POST /lab/slow-disk`). Add a `slow-disk` fault kind to `planFaults` with its own weight (keep the plan test passing: no overlapping node faults), make the injector turn it on for the hold time, and run three seeds. Does the leader lose its lease to check quorum? Write down what you see in `docs/results/chaos.md`.
2. **A history checker.** Record every `submit` and `getJob` the load generator makes, with start and end times and the answer, then check that no read returns a state older than one already returned to a call that ended before it began. Run it under the chaos faults. Stage 5's limits say reads can be stale for up to an election timeout; your checker should find it. Write the test first.

When you can explain what the checker counts as lost without reading `verify.ts`, and why one clean seed is not enough, stage 6 is yours.
