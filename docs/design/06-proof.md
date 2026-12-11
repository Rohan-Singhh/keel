# Stage 6 design: proof

Scope: turn the claims of stages 1 to 5 into numbers measured on real processes, written down with the machine, the date, the command and the range seen. Covers PRD section 6 (quality targets), section 8 stage 6 ("checker, chaos run, benchmarks, README") and section 9 (verification: "chaos run of 10,000+ orders with random kills; checker must report lost 0, duplicated 0"). Binding rules come from [00-cross-stage-decisions.md](00-cross-stage-decisions.md), sections 7 and 8.

Nothing here is a new guarantee. Stage 6 builds two measuring tools (`keellab chaos`, `keellab bench`), one small inspection command (`keelctl recover`), and writes results to `docs/results/`.

## What stage 6 must prove

1. **No acknowledged order is lost and no side effect happens twice** while nodes are killed, restarted and cut off and worker processes are killed, over 10,000+ orders, in several runs with recorded seeds.
2. **Every number in the README was measured here**, with a command anyone can rerun and a range, not a single best run.
3. **Each number says what it does not prove.** A clean chaos run on one laptop is evidence, not a proof of correctness.

## The machine

All numbers: one laptop, Intel Core i5-11260H (6 cores, 12 threads), NVMe SSD, Windows 11, Go 1.27.4, Node 24. All three nodes, the workers, the order app and the measuring tool share that one machine and one disk. Results on this laptop swing 2 to 3 times between runs minutes apart (stage 1 saw 1,031 and 3,750 jobs/s for the same build), so every benchmark is run several times and reported as low to high.

## The chaos run: `keellab chaos`

```
keellab chaos [-seed N] [-orders 10000] [-rate 50] [-workers 2] [-faults=true]
              [-fault-every 4s] [-work-ms 50] [-root .] [-base-port 7170] [-app-port 3170] [-json FILE]
```

### What runs

| Process | How many | Started with |
|---|---|---|
| `keeld` | 3 (n1-n3, ports 7170-7172) | the same flags as the lab, fsync on, fresh data in a temp directory |
| order app (`examples/order-flow/dist/app.js`) | 1 (port 3170) | `KEEL_URLS` = all three nodes |
| order workers (`dist/workers.js`) | 2 processes, each with every queue | `WORK_MS=50`, `LEASE_MS=5000`, `CONCURRENCY=8` |

Ports differ from the demo's (7070-7072, 3000, 5173), so a chaos run never collides with a running demo.

### What it does

1. Starts everything, waits for a serving leader.
2. Asks the order app to place `-orders` orders at `-rate` a second (`POST /load/start`). Each order goes through the real shop path: written to the orders log, `startWorkflow` with the order id as idempotency key, retried for up to 15 s.
3. **Faults**, until every order is placed. After a random gap (`-fault-every`, times 0.5 to 1.5), it picks one fault by weight:

| Fault | Weight | Held for | Then |
|---|---|---|---|
| kill the leader (process kill) | 25 | 1-5 s | restart it |
| kill a follower | 10 | 1-5 s | restart it |
| cut the leader's network | 15 | 1-5 s | heal |
| cut a follower's network | 10 | 1-5 s | heal |
| lose the majority: kill the leader and a follower | 5 | 1-4 s | restart both |
| kill a worker process | 35 | 0.5-3 s | start a new one |

   At most one node fault is active at a time (the majority fault counts as one); a node fault picked while another is active becomes a worker fault. Worker faults may overlap node faults.
4. Stops faulting, heals every cut, restarts every node and worker, and waits until a leader serves and every node has applied the leader's commit index (**settle**).
5. Runs the checker (`POST /load/verify`, waiting up to 120 s for running orders to finish).
6. Prints one report and, with `-json`, appends it as one JSON line.

### The seed

`-seed` fixes the **fault plan**: the gaps, which fault, how long it is held, and which candidate is picked (as a number in [0,1) applied to the nodes that hold a role at that moment). It does not fix timing: which node is leader when a fault fires, how many orders are in flight, and how Raft elections race all depend on the machine. So a seed replays the same kind of run, not the same run. The plan is a pure function (`planFaults(seed, n)`) with a unit test.

### What the report counts

| Counter | Source | Meaning |
|---|---|---|
| placed | orders log | orders written down (each before its first start attempt) |
| submitted | checker | placed orders whose workflow exists on the cluster |
| failed submits | checker | placed orders whose start never reached the log (no workflow under their key after settle). Not lost: nothing ran. |
| completed / compensated | checker | finished with exactly the effects their status allows |
| **lost** | checker | submitted orders that did not finish properly: still running, failed, unknown to the cluster, or missing an effect. **Target 0.** |
| **duplicated** | checker | effect lines beyond what the order should have (same effect twice under any key, or one its status rules out). **Target 0.** |
| stray effects | checker | effects for an order not in the orders log, or for a failed submit. Target 0. |
| bad lines | checker | effects-file lines that are not a whole effect (a worker killed mid-write). |
| redeliveries | checker | leases that expired before their worker acked (a worker was killed or stalled): at-least-once delivery at work |
| placement failures | load generator | placements with no answer within 15 s (each is still on record; the checker classifies it) |
| kills, cuts, worker kills | chaos | faults injected |
| elections observed | lab poll (every 50 ms) | distinct terms in which a serving leader was seen, minus the first |
| run time | chaos | first order placed until the checker finished |

### What a clean run proves, and what it does not

Proves, for that run: every order the shop placed either finished with exactly its effects or provably never started; no effect ran twice; acknowledged writes survived every leader kill, cut and restart the plan produced.

Does not prove:
- **Correctness in general.** It is one sample of interleavings. Raft's safety argument rests on the simulation (400 random schedules with invariant checks every step) and on the paper's proofs, not on this run.
- **Power loss.** Every kill is a process kill; the operating system keeps data the process wrote even without a sync. A power cut is not tested (LIMITS.md).
- **Independent failures.** Three nodes share one disk and one clock.
- **Exactly-once.** The effects ledger skips keys it already holds; the guarantee is at-least-once delivery plus an idempotent handler.

## Benchmarks

### Submit throughput: `keellab bench`

```
keellab bench [-nodes 1|3] [-clients 1,8,64] [-n 20000] [-runs 3] [-base-port 7270]
```

Starts one `keeld` (no `-peers`: the stage 1-4 single-node path) or three (Raft), fsync on, fresh data. For each client count, `-n` jobs are submitted by that many concurrent HTTP clients (`POST /v1/jobs`, keep-alive connections, each job with its own idempotency key, following `421` to the leader). Reports jobs/s and per-request latency (p50, p99) for each run.

Proves: how many synced, acknowledged submits per second one HTTP node or one Raft cluster takes on this laptop, end to end through HTTP, JSON, the service layer, Apply and fsync. Does not prove: anything about another machine; throughput with leases and acks mixed in (the order workflow numbers cover that); behaviour with payloads larger than ~40 bytes.

### Order workflows per second: `keellab chaos -faults=false`

The chaos run without faults, at a rate above what the cluster can take (`-rate 500`), with `WORK_MS=0`. Run time is from the first order placed until every workflow finished; orders/s = submitted / run time. Each order is one start plus four steps (lease, ack each), about 10 committed log entries.

Proves: what the whole demo stack sustains (SDK, order app, workers, three nodes). Does not prove: engine limits alone (the Node workers and app share the CPU with the nodes).

### Recovery time: `keelctl recover`

```
keelctl bench <dir> -n 1000000 -writers 64 -nosync     # build a 1,000,000-record log
keelctl recover <dir>                                  # time store.Open: read, check and apply every record
```

`-nosync` only makes building the log faster; the bytes on disk are the same. `recover` prints records, log size and seconds. Run several times; the first run after building may be served from the OS file cache, so cold and warm runs are reported separately when they differ.

Proves: how long a single node takes to rebuild its state from a log of that size (no snapshots). Does not prove: Raft restart time (a cluster node rebuilds the same way, but only after a leader tells it the commit index).

### Failover: `keellab failover`

Already built in stage 5. Re-run once (`-runs 20`) to confirm the stage 5 range (0.48 to 1.14 s over 30 runs).

## Results

`docs/results/`:

| File | Holds |
|---|---|
| `README.md` | machine, how to reproduce everything, index |
| `chaos.md` | every chaos run: date, seed, orders, faults, every counter; failures and their root cause if any |
| `benchmarks.md` | each benchmark: command, date, every run, range |

A run that fails is reported, investigated and fixed with a test first; the run is never tuned until it passes.

## Tests

| Test | Proves |
|---|---|
| `planFaults`: same seed, same plan; different seeds differ; weights roughly respected; durations in range; at most one node fault at a time | the seed means what the docs say |
| chaos report parsing and summing (pure) | the printed numbers come from the checker |
| bench: percentiles of a known list | latency columns are computed right |
| `keelctl recover` on a small log | reports the right record count |

The tools themselves are exercised by running them; their output is what `docs/results/` records.

## Not done

- **No power-loss test.** It needs a VM whose power can be cut.
- **No long soak.** Runs are minutes long, not days.
- **No Jepsen-style history checker.** The checker counts effects per order; it does not check linearizability of reads.
- **No demo recording.** PRD section 8 lists one; the README's 90-second script replaces it.
