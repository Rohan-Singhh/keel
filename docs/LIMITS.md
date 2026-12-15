# What Keel does not do (yet)

Keel is a learning project. These limits are known and deliberate. Each says what would fix it.

## Stage 1: log and recovery

- **Process kill is not power loss.** The crash test kills the process. Data already handed to the operating system survives that even without a sync, so the test cannot prove the sync path. The sync path is covered by code review and the torn-tail tests, not by pulling the plug. *Fix:* run the crash test inside a VM and cut its power.
- **A damaged log stops the node, and repair is by hand.** Since stage 6 a bad record with more data after it is reported (`ErrCorrupt`) and `keeld` refuses to start, on one node and on a cluster alike (before, it was cut like a torn tail, which silently dropped acknowledged records and, on a cluster, broke Raft's leader completeness). On a cluster the repair is: stop the node, delete its data directory, start it again; it catches up from the leader entry by entry (no snapshots). On a single node there is no copy to catch up from: the records after the damage are gone unless you restore a backup. *Fix:* a node that found damage could rejoin without voting until a leader has caught it up.
- **Damage inside the very last record's payload looks like a torn write and is cut.** Only the last record of the file can be confused this way, and only through its payload: its header has its own checksum. If it was acknowledged (synced) and then damaged, it is dropped. One record, not a run. (Until format `KEELWAL2`, a damaged length anywhere near the end of the last segment read as torn and cut every record after it; a `KEELWAL2` log refuses to open on a `KEELWAL1` segment, so old data directories must start empty.)
- **A power cut mid-batch can stop a node from starting.** A batch is one write followed by one sync. If power fails during that write, the disk may have stored a later part of the batch but not an earlier one (disks and file systems do not promise order within an unsynced write). Then a bad record has more data after it, and the node refuses to start even though nothing acknowledged was lost (the batch was never synced, so never acknowledged). Repair as above. Process kills, which every test here uses, never cause this: the operating system keeps the whole write.
- **No snapshots.** Restart replays the whole log, so restart time grows with log size and old segments are never deleted. *Fix:* snapshots (planned, P1).
- **New segment files are not made durable in their directory on Windows.** On Linux and macOS the directory is synced after a segment is created; Windows offers no way to do this.
- **One process per data directory, not enforced.** Two processes opening the same directory will corrupt it. *Fix:* a lock file.
- **A failed sync stops the log for good.** By design (see `internal/wal/doc.go`): the process must restart and recover.
- **An append that returns an error may still be in the log.** A caller that got an error must treat the job as "unknown", never as "absent". The API says so (`commit_failed`), and resubmitting with the same idempotency key is safe.
- **Benchmarks are from one laptop.** Every number in the README and [docs/results/](results/README.md) is from one machine with an NVMe SSD, run several times and reported as a range; a slower disk changes them a lot.
- **The race detector has run once, on Linux, not on every commit.** `go test -race -count=1 ./...` passed with no races reported (Go 1.27, linux/amd64, 2026-12-17). The Windows dev machine has no C compiler, so `-race` is not part of the per-commit check. *Fix:* run it in CI on Linux.

## Stage 2: queue, API, SDK

- **At-least-once, not exactly-once.** A worker can finish the work and die, or lose its lease, before its ack lands; the job then runs again. The handler must use the idempotency key to make the effect happen once. Keel cannot do that part.
- **A hung handler keeps its job forever.** The SDK worker heartbeats while the handler runs, so a handler that never returns holds the lease for as long as its process lives. *Fix:* a per-job deadline after which heartbeats are refused.
- **Expired jobs on their last attempt go dead lazily**, at the next lease request on their queue. Until then they show as `leased` with a `lease_until` in the past, and stats count them as leased.
- **Lease requests scan the queue.** Picking jobs and `NextReady` look at every open job in the queue: O(open jobs) per lease. *Fix:* a heap keyed by ready time (tour 2, exercise 2).
- **Stats and the dead-letter list scan every job.** Fine for thousands, slow for millions.
- **Nothing is ever forgotten.** Finished jobs and idempotency keys stay in memory and in the log forever; memory grows with every job submitted. *Fix:* snapshots plus a retention rule.
- **No attempt history.** A job keeps its current attempt and last error only. Earlier attempts are in the log (`keelctl log dump`), not in the API.
- **`at` is only nearly monotonic across the log.** Apply does compare an event's time with times earlier events wrote (`lease_until`, `available_at`, `fire_at`), often on another leader's clock. (Until the review of 2026-12-15 this entry said Apply compares times only within one event; that was wrong.) So a commit is never stamped earlier than the latest time applied or stamped on its node, and a clock that is behind cannot pull time back (`Store.stamp`). Commits in flight together can still reach the log a few milliseconds out of order. A clock that is *ahead* is used as it is: see stage 5.
- **A lease request cut off mid-flight can lease jobs nobody sees.** If the client disconnects (or `worker.stop()` aborts the long poll) after the node committed the lease, those jobs wait for their lease to expire.
- **The SDK does not retry a keyless submit or a lease after an unknown outcome** (stage 5 added retries for everything else). The caller gets the error and must decide.
- **Nack messages are cut to 4 KiB.**
- **No authentication or TLS.** Anyone who can reach the port can submit, ack or requeue. `keeld` listens on `127.0.0.1` by default for that reason.

## Stage 3: workflows and the order demo

- **Workflows are declared step lists, not code.** No branches, loops, parallel steps or signals (PRD P2). Each start carries its own steps; nothing checks that two workflows with the same name have the same steps, and there is no versioning.
- **A workflow can stay `running` forever when nobody leases its step's queue.** A step job that is never leased (no worker for that queue) waits forever; nothing times a step out. And a job whose last lease expired goes dead only at the next lease request on its queue (stage 2 limit), so if the last worker for that queue is gone, the step never fails and compensation never starts. *Fix:* the timer ticker could also bury expired last-attempt leases, or steps could get a deadline; stage 5 may revisit.
- **Requeue does not revive a failed workflow.** Requeueing a dead step job runs the job again, but the workflow (already failed or compensating) ignores its ack; the history records `ignored`.
- **The failed step's undo can run while that step's handler is still running.** A step whose leases all expired goes dead and its undo job starts, but a stalled worker may still be inside the handler. If it charges after the refund looked for the charge, the charge stays; the checker reports it (a compensated order with a charge and no refund counts as lost). *Fix:* fencing: the effect store must refuse writes from a lease that is no longer current.
- **An undo job that dies stops compensation.** The workflow is `failed` and older steps are not undone. *Fix:* retry undo without a limit, or park the workflow for a human.
- **Timers fire up to one tick late** (100 ms by default, `keeld -timer-tick`), plus commit time. A timer whose time passed while the node was down fires on the first tick after restart.
- **`NextTimer` scans every timer**, and `timers_fire` scans them again. Fine for thousands. *Fix:* a heap keyed by `fire_at`.
- **Payloads grow along the workflow, up to 1 MiB.** Each step's payload carries the input plus every earlier result (shallow merge, later results win). Apply fails a step whose result would push the next payload past 1 MiB (`store.MaxPayload`); the workflow then compensates or fails. A long workflow can therefore fail on size alone. *Fix:* steps that pick which earlier results they need. Event-stream frames carry workflows without their input, output, step payloads, results or history, and jobs without payload or result, so a frame stays small whatever the payloads (changed after the stage 4 review: until then frames still carried the workflow input and output and every job's payload and result, up to 1 MiB each).
- **Workflows and their history are never deleted**, like jobs. History grows by a few entries per attempt.
- **No workflow list endpoint.** `GET /v1/workflows/{id}` only; the order app keeps its own list of order ids.
- **The effects file is a demo, not a ledger.** Its check-and-append is atomic within one worker process, not across processes: two processes applying the same key at the same instant could both append (the checker would count it). The e2e test runs one worker process at a time.
- **The checker counts effects per order; it does not check reads.** `POST /load/verify` compares the orders log, the workflows on the cluster and the effects file. It says nothing about whether a read returned stale data (stage 5 limit) or about the order in which things happened. *Fix:* a history checker (tour 6, exercise 2).

## Stage 4: the control room

- **The order list starts from the shop's 20 newest orders.** The node has no workflow list endpoint, so a workflow started by something other than the shop appears only once it changes.
- **Lost and duplicated are only as fresh as the last Verify.** They are the checker's numbers, not live ones; the page shows a dash until Verify runs.
- **Submitted counts every workflow on the node.** It equals orders placed only while the shop is the only thing starting workflows there (true in the demo).
- **Counters, the node card and load status are polled** once a second, not derived from the stream.
- **Under heavy load the feed is a sample, not a log.** It keeps 40 rows, and a tab that falls 256 changes behind gets `resync` and skips ahead (the rows and counters are re-read and stay right).
- **Kill, Restart and Cut network work only in the lab** (`npm run demo`); against one keeld they are disabled.
- **Light theme only.** No dark theme yet.
- **Checked by hand, not by browser tests.** Reducer, parser, clients and a smoke test against a real keeld are automated; the rendered pages (control room and shop) were checked in a browser at desktop and 375 px width. *Fix:* a Playwright run.
- **`npm run demo:one` notices a killed parent within a second**, not at once (Windows sends no signal when a parent process is killed outright). Ctrl-C in a terminal stops everything at once.
- **No authentication**, like the rest of Keel. Anyone who can open the page can start load.

## Stage 5: the cluster

- **No snapshots or log compaction** (Raft §7). The log grows forever; a restarted node replays all of it, and a follower far behind catches up entry by entry. Restart time and disk use grow with history.
- **No membership changes** (§6). The peer list is a flag; adding or replacing a node means restarting every node with a new list, by hand.
- **Reads can be stale for a moment** (§8, no read index or leader lease). The leader answers reads from its applied state without checking it is still leader. A deposed leader that does not know it yet (at most about one election timeout, thanks to check quorum) can serve a stale read. Writes are not affected: it cannot commit.
- **No pre-vote.** A node cut off from the others keeps starting elections and raising its term; when it comes back, its term makes the leader step down, and the cluster holds one extra election (visible in the lab as "stepped down, then won").
- **A write whose leader dies has an unknown outcome.** The client gets a network error or `commit_failed`. It is applied once only if the client retries with the same idempotency key; a keyless submit retried by hand can create two jobs.
- **Failover numbers are from one laptop.** `keellab failover` on Windows with fsync on: a new leader acknowledged a write 0.48 to 1.14 s after the old one was killed over 30 runs in stage 5 (median about 0.65 s), and 0.47 to 0.82 s over 20 runs in stage 6 (median 0.60 s; the stage 5 median was taken as the upper of the two middle runs, so it reads slightly high). Another machine, or a slower disk, gives other numbers.
- **Killing a process is not losing a machine.** Every test kills processes on one computer; nothing cuts power or loses a disk, and all three nodes share one disk, so they are not independent failures.
- **The race detector has run once, and not on the spawned nodes.** `go test -race -count=1 ./...` passed on Linux with no races reported (2026-12-17), covering the host, transport, store and API in-process tests. The process tests (`cmd/keeld`, `cmd/keellab`) start a keeld built without `-race`, so the three-node runs are not instrumented, and one run cannot show a race is impossible. The Raft node is single-threaded and covered by deterministic simulation (400 random schedules); the host's lock discipline is written in `internal/raft/doc.go`. *Fix:* run `-race` in CI on Linux, and build the spawned keeld with `-race` there.
- **Messages between nodes are JSON over HTTP, one entry batch at a time**, with no flow control beyond a 64-message queue per peer (a full queue drops, and Raft resends). Fine for three nodes on one machine; not tuned.
- **The lab is local only.** keellab runs all three nodes on 127.0.0.1. There is no authentication on `/lab/*` or `/raft/*`: anyone who can reach a node can cut it off or send it Raft messages. `/lab/*` exists only with `keeld -lab`.
- **The control room's counters pause while there is no leader.** Stats and the event stream go through keellab to the leader; during an election they get `503 no_leader` and retry (the browser console logs each 503). The node cards keep updating, from keellab's own polling.
- **`/v1/cluster` is one node's view.** A cut-off node shows both others as unreachable. keellab's `/lab/cluster` combines all three views with the process state, so the cards are closer to the truth.

## Stage 6: proof

- **A clean chaos run is evidence, not proof.** Each run is one sample of interleavings on one machine. Raft's safety rests on the simulation (400 random schedules checked every step) and on the paper; the chaos run checks the whole stack end to end under the faults it knows.
- **The chaos run knows five faults.** Process kills (leader, follower, both at once, a worker) and full network cuts of one node. It does not delay, reorder or duplicate messages, slow the disk, skew clocks, fill the disk, or cut power. *Fix:* add them as fault kinds (tour 6, exercise 1 starts with the slow disk).
- **A seed fixes the fault plan, not the run.** Which node leads when a fault fires, and how elections race, depend on timing. A failing seed may not fail again; the evidence is its `chaos.log` and JSON line.
- **Runs are minutes long.** About four minutes and 10,000 orders each. No soak of hours or days, so slow leaks (memory grows with every job, stage 2) are not exercised.
- **Three nodes top out near 1,500 writes/s on this laptop, whatever the number of clients.** Each proposal batch becomes one append message per follower, and messages to a follower go one HTTP POST at a time; a follower queue that fills (64 messages) drops and the leader resends on the next heartbeat. More clients add latency, not throughput. *Fix:* merge queued appends into one message, or keep a window of appends in flight as etcd does.
- **All three nodes share one disk and one CPU.** Benchmarks on three nodes measure two syncs on the same SSD per write, not a network round trip between machines.
- **An order whose placement timed out stays "Waiting for the cluster" on the shop page.** The shop gives up after 15 s and does not look the order up again; the checker does (by idempotency key), the page does not. *Fix:* the order list could look up unconfirmed orders by key, as the checker does.
- **The effects file is still one process's ledger.** The chaos run kills and starts worker processes, but at most two run at once and each checks-then-appends under its own lock; two processes applying the same key at the same instant could both append. The checker would count it as duplicated, and no run has seen it.
