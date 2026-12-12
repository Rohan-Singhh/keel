# Tour 5: the cluster

Stage 5 answers one question: **when the node that holds the queue dies, how do the other two carry on without losing a single acknowledged job?**

Answer in one line: a write is acknowledged only after two of three nodes have it on disk, and a node can become leader only if its log holds everything that was acknowledged. Raft (the extended paper, Figure 2) is the set of rules that makes both true at once. Everything else here (the HTTP transport, the lab, leader following in the SDK, the node cards) is plumbing around those rules.

The Raft code is our own, written for this stage, in `engine/internal/raft`. No library.

## The layers

```
dashboard/        three node cards, status line, leader story   (polls keellab's /lab/cluster)
sdk-ts/           KeelClient({urls}) follows the leader; Worker survives failover
   │  HTTP + JSON, through keellab's proxy (/v1 → current leader) or straight to the nodes
engine/
  cmd/keellab/    supervisor for 3 keeld processes; kill, restart, cut, heal; lab API; failover measurement
  cmd/keeld/      -peers, -lab, -block, -raft-tick, -election-ticks, -parent-pid
  internal/api/   leaderOnly: 421 not_leader / 503 no_leader; /v1/cluster
  internal/chaos/ switches: blocked peers, slow disk; /lab/* handlers
  internal/store/ Commit → Replicator.Propose on a cluster; ApplyEntry applies committed entries
  internal/raft/  Node (the rules), Host (a process around it), HTTPTransport, WALStorage
  internal/wal/   unchanged format; gains Read(lo, hi) and TruncateAfter
```

`raft` knows nothing about jobs: entries are bytes. `store` knows nothing about terms or votes: it proposes bytes and is handed committed bytes, in order.

## File map

| File | Why it exists |
|---|---|
| `raft/doc.go` | **Read first.** The invariants, the lock discipline (store before raft, never call across while holding your own lock), and what the package must never do. |
| `raft/types.go` | `Message`, `Entry`, `Role`, `Config`, `Storage`. One `Message` type for all four kinds (vote, vote reply, append, append reply). |
| `raft/node.go` | `Node`: single-threaded, no clock, no goroutines, no sockets. `Tick`, `Step`, `Propose`, `Status`. `Step` applies the "higher term: become follower" rule (§5.1) before dispatching. |
| `raft/election.go` | `tickElection`, `campaign`, `handleVote` (the up-to-date check, §5.4.1), `becomeLeader` (appends the no-op, §8), `tickLeader` and `quorumActive` (check quorum, dissertation §6.2). |
| `raft/replicate.go` | The leader's side: `sendAppend`, `handleAppendReply` (optimistic `next`, the hint), `maybeCommit` (counts only current-term entries, §5.4.2). |
| `raft/follow.go` | The follower's side: `handleAppend`, the AppendEntries receiver rules 1 to 5 of Figure 2. |
| `raft/storage.go` | `MemStorage` and `checkAppend`. The simulation runs on it. |
| `raft/walstorage.go` | `WALStorage`: one wal record per entry (8-byte term + data); terms kept in memory; `DiskDelay` hook for the slow-disk switch. |
| `raft/hardstate.go` | Term and vote in `state.json`: temp file, sync, rename, sync directory. A damaged file is an error, never "term 0". |
| `raft/host.go` | `Host`: the mutex, the ticker, the proposal batcher, the apply loop, and futures keyed by (index, term). `Propose(ctx, data)` is what `store` calls. |
| `raft/future.go` | `ErrLeadershipLost`, `ErrTimeout`, `ErrClosed`: the "outcome unknown" errors. |
| `raft/transport.go` | `HTTPTransport`: `POST /raft/message` one way, a 64-message queue per peer, never blocks; `GET /raft/status`. |
| `raft/cluster.go` | `Cluster.Route` (serve, or who the leader is), `Nodes` for `/v1/cluster`. |
| `raft/sim_test.go`, `scenario_test.go`, `random_test.go` | The deterministic simulation: a fake network with drop, delay and partitions, crash and restart, a seeded random source, invariant checks after every step. |
| `store/replicated.go` | `NewReplicated`, `Replicate`, `commitReplicated`, `ApplyEntry`. The only place `store` touches the cluster. |
| `api/route.go` | `leaderOnly` and `refuse`: 421 with the leader's URL, or 503. |
| `chaos/chaos.go`, `chaos/handler.go` | Blocked peers and disk delay; `/lab/partition`, `/lab/heal`, `/lab/slow-disk`. Nil-safe: without `-lab` there are no switches. |
| `procwatch/` | Exit when the parent process disappears (Windows: wait on its handle; elsewhere: poll). Shared by keeld and keellab. |
| `cmd/keeld/cluster.go` | `parsePeers` (odd count, at least 3, includes self), `openCluster`. |
| `cmd/keellab/supervisor.go` | Spawn, kill, restart, cut, heal; `Close` loops until no child runs. |
| `cmd/keellab/lab.go` | Polls every node every 250 ms; works out health and the leader story (`LeaderChange`). |
| `cmd/keellab/server.go` | `/lab/*`, `/v1/*` proxied to the serving leader, `/shop/*` to the app, the built dashboard. |
| `cmd/keellab/failover.go` | `keellab failover`: kill the leader N times, time until a new leader acknowledges a write. |
| `sdk-ts/src/client.ts` | `request`: follow 421, move on after 503 or a network error, retry only what is safe after an unknown outcome. |
| `dashboard/src/state/lab.ts` | Pure functions: `labStatus`, `leaderStory`, `cardState`. |
| `dashboard/src/components/LabNodeCards.tsx` | The three cards on the navy band, the buttons, and the amber edge that marks the leader's card (it glows briefly when a new leader takes over). |

## Reading order

1. **`raft/doc.go`**. Five invariants and one lock order. Everything below is there to keep them.
2. **`raft/node.go` → `Step`**. The term rule comes first for every message: a higher term makes us a follower (and forgets our vote); a lower one is answered or ignored. Then a switch on the message type. Notice there is no I/O except `cfg.Storage` and `cfg.Send`.
3. **`raft/election.go`**: `tickElection` → `campaign` → `handleVote` → `handleVoteReply` → `becomeLeader`. In `handleVote`, find the two conditions for a vote: not voted for someone else this term, and the candidate's log is at least as up to date (last term, then last index). Then `saveHardState` *before* the reply goes out. Why must the vote be on disk first? (A node that votes, crashes and forgets could vote again in the same term: two leaders.)
4. **`becomeLeader`**: `next` = our last index + 1 for every peer (optimistic), `match` = 0, and a no-op entry appended at once. Hold that thought until step 6.
5. **`raft/follow.go` → `handleAppend`**. The heart of replication. Rule 2 (do we have the previous entry, with that term?), then rules 3 and 4 (skip what we have, truncate only at a real conflict, never because we are merely longer), then rule 5 (commit only as far as this append vouched for). The comment on "a late, shorter duplicate append" is a bug the simulation found.
6. **`raft/replicate.go` → `maybeCommit`**. Walk down from the last index; stop at the first entry from an earlier term. This is Figure 8 of the paper: an old-term entry can sit on a majority and still be overwritten. The no-op from step 4 is a current-term entry, so committing it commits everything before it.
7. **`raft/election.go` → `tickLeader` / `quorumActive`**. Check quorum: a leader that has not heard from a majority for one election timeout steps down. Without it, a cut-off leader would show as leader forever.
8. **`raft/host.go`**: `Propose` → `batchLoop` → `proposeBatch` → `after` → `applyLoop` / `applyBatch`. Notice that futures are registered under the same lock as the append, and resolved only if the applied entry's term equals the future's term.
9. **`store/replicated.go`** then **`api/route.go`**. How a job submit becomes a Raft proposal, and who is allowed to answer.
10. **`raft/random_test.go`**. Read `runRandomSchedule` and the invariant checks it calls. This is how we know the rest is right.

## One write, end to end

Three nodes; `n2` leads term 4. A worker's SDK sends `POST /v1/jobs` (queue `email`, idempotency key `o-7:email`) to `n1`.

**n1, a follower, refuses:**

1. `api.(*server).leaderOnly` asks `raft.(*Cluster).Route()`. `n1` is a follower that knows the leader, so `refuse` answers `421 {"code": "not_leader", "leader": "http://127.0.0.1:7071"}`. Nothing was proposed.
2. The SDK's `request` switches to that URL and sends again at once (the first redirect does not wait).

**n2, the leader, proposes:**

3. `leaderOnly` → `Route()` says serve (n2 is leader *and* has applied its own term's no-op). The handler calls `queue.(*Service).Submit`, which validates, adds an id and a time, and calls `store.(*Store).Commit`.
4. `Commit` encodes the event, decodes it back (so every node applies exactly the logged bytes), and since `s.rep` is set calls `commitReplicated` → `raft.(*Host).Propose(ctx, payload)`.
5. `Propose` puts the proposal on `h.proposals` and waits on its future. `batchLoop` drains up to a batch of waiting proposals and calls `proposeBatch`.
6. `proposeBatch` takes the host lock and calls `raft.(*Node).Propose`. The node checks it is leader, builds entry 812 with term 4, `appendLocal` writes it to `WALStorage` (one wal record, synced), and `broadcastAppend` → `sendAppend` builds an append for each peer: previous index 811 and its term, entry 812, the leader's commit index. `cfg.Send` is `HTTPTransport.Send`: it puts the message on the peer's queue and returns. Still under the lock, the future is registered as (812, term 4).

**n1 and n3, followers, store it:**

7. Each peer's sender goroutine posts the message to `/raft/message`. The receiving `Handler` answers 204 at once and calls `Host.Step` → `Node.Step` → `handleAppend`.
8. `handleAppend` resets the election timer, checks rule 2 (has entry 811 with the same term: yes), appends 812 with `appendLocal` (synced: the reply will count toward a majority), and sends `MsgAppendReply{Success: true, MatchIndex: 812}` back as its own one-way message.

**n2 commits and applies:**

9. The first reply to arrive, say n3's, reaches `handleAppendReply`: `match[n3] = 812`, then `maybeCommit`: entry 812 is term 4 (current), held by n2 and n3, which is 2 of 3. `commit = 812`.
10. `Host.after` sees commit > applied and wakes `applyLoop`. `applyBatch` reads the committed entries, releases the host lock, and calls `cfg.Apply(812, data)`, which is `store.(*Store).ApplyEntry`: decode, `State.Apply`, publish to the event stream, return the `Result`.
11. Back under the lock, the future for 812 has term 4 and so has the entry: `resolve(result)`. `Propose` returns it to `commitReplicated`, `Commit` returns it to `Submit`, and the API answers `201` with the job.
12. On the next heartbeat (at most 100 ms later) n1 and n3 learn `LeaderCommit = 812` and apply the same bytes, in the same order, from their own logs.

**If n2 had been killed** after step 6 but before step 9: entry 812 is on n2's disk only, or on n2 and one follower. In the first case the next leader never saw it and its entries overwrite it when n2 comes back; in the second, the follower holding it is the only one that can win the election (the up-to-date check), and its no-op commits 812. The client cannot tell which happened: it got a network error, so the SDK retries **with the same idempotency key**, and the new leader either returns the first job (`duplicate: true`) or creates it. Either way there is one job.

## What the tests show

- **198 Go tests** in the engine, 36 of them in `internal/raft`. `go vet ./...` and `go test ./... -count=1` are clean; raft takes about 16 s of that.
- **The simulation.** `TestRandomSchedules` runs 400 seeds. Each schedule mixes message loss (about 13% on average), random delay, partitions, crashes and restarts, with proposals throughout, and checks election safety, leader completeness and state machine safety after every step. At the end it heals everything and requires every node to have applied the same entries, including every proposal a leader acknowledged. A typical seed sees about 12 terms with a leader (up to 19), about 267 proposals, about 207 acknowledged and about 246 entries applied. `TestRandomSchedulesOnWALStorage` runs 5 seeds on the real on-disk storage.
- **Scenarios** by name: exactly one leader; election safety over many seeds; a new leader after leader loss; a lagging follower catching up; conflicting entries overwritten; a partitioned old leader that cannot commit and steps down on a higher term; check quorum; no majority, no commit; a lone node that never leads.
- **The tests can fail.** Each of these mutations was made by hand and made the suite fail: counting old-term entries toward commit, dropping the up-to-date check, letting a follower commit past what the append vouched for, truncating on matching terms, not persisting the vote, no leader no-op, a candidate voting twice. Removing the guard in `handleAppendReply` that ignores stale rejects is *not* caught: it only saves wasted round trips.
- **Real processes.** `cmd/keeld/process_test.go` starts three keeld processes, hard-kills the leader, and requires a write to be acknowledged by a new leader and the restarted node to catch up. The SDK's `failover.test.ts` runs a worker against three real nodes while the leader is killed: all 40 jobs end `done`.
- **Measured failover**, `keellab failover` on one Windows laptop, fsync on, keeld defaults (election timeout 500–1000 ms): over 30 runs, a new leader acknowledged its first write **0.48 to 1.14 s** after the old leader was killed, median about 0.65 s. Most of that is the election timeout; the rest is the vote, the no-op commit and the client's retry.

## Interview questions

**1. Why your own Raft instead of etcd/raft or hashicorp/raft?**
To be able to explain every line. The cost is that it does less (see question 15). The structure copies etcd's good idea: the `Node` is a pure state machine with no clock or I/O, so a test can drive it step by step.

**2. Why is `Node` single-threaded with no clock?**
So the simulation is deterministic: a seed reproduces a failure exactly. Time is `Tick()`, the network is `Step(msg)` and `cfg.Send`, the disk is `Storage`. `Host` adds the real clock, goroutines and the mutex around it.

**3. How does an election work?**
A follower that hears nothing from a leader for its election timeout (random in [500, 1000) ms) becomes a candidate: term + 1, votes for itself, saves both, asks everyone. A node grants its vote once per term, and only to a candidate whose log is at least as up to date as its own (§5.4.1). A majority of votes makes a leader; it appends a no-op and sends heartbeats every 100 ms.

**4. Why randomized timeouts?**
If two followers time out together they split the vote and both time out again. Random timeouts make one usually start first. We found a real bug here: hosts created in the same instant seeded their random source from the same clock reading, drew the same timeouts, and split every vote. The fix and its regression test are in `host_test.go`.

**5. When is an entry committed?**
When the leader has it stored on a majority *and* it is from the leader's current term. Older-term entries are committed only indirectly, by a current-term entry after them (§5.4.2, Figure 8). That is why a new leader appends a no-op at once (§8).

**6. Why can't a stale node become leader and erase acknowledged writes?**
An acknowledged entry is on a majority. Winning needs a majority of votes. The two majorities share a node, and that node refuses to vote for a candidate whose log is behind its own. So every leader holds every committed entry (leader completeness).

**7. What does a follower do with a conflicting log?**
The leader sends the previous index and term with each append. If the follower does not have that entry with that term, it rejects, with a hint (the start of its conflicting term) so the leader backs up a whole term per round trip. At the first index where terms differ, the follower deletes that entry and everything after it, then appends the leader's. It never deletes just because it is longer, and it never deletes a committed entry (it stops the node instead: that would mean safety is broken).

**8. What happens to a write in flight when the leader dies?**
The client gets a network error, or `500 commit_failed` if the leader stepped down but is alive. Both mean *unknown*: the entry may be on a majority (the next leader commits it) or not (it is overwritten). The SDK retries only requests that are safe to repeat, and a submit only with an idempotency key, which turns "maybe twice" into "once".

**9. How does a client find the leader?**
Any node answers `421 not_leader` with the leader's URL if it knows it, or `503 no_leader` during an election. The SDK follows the 421 at once the first time, and backs off on repeats or on 503 (50 ms doubling to 1 s, with jitter), trying the next URL, for up to 10 s.

**10. Why does a new leader answer 503 until its no-op is applied?**
It holds every committed entry, but does not know which of its entries are committed until an entry of its own term commits. Before that, a job the old leader just acknowledged could read as "not found" or "pending". Serving only after the no-op applies closes that gap.

**11. What is check quorum and why add it?**
The paper's minimum: a leader steps down only when it sees a higher term. A leader cut off from both peers never does, so it would show as leader on the dashboard forever and accept writes that time out. With check quorum (dissertation §6.2) it steps down after one election timeout without hearing from a majority.

**12. Why one-way messages over HTTP instead of request/reply RPCs?**
Raft only needs messages that may be lost, delayed or reordered. One-way messages make drop, delay and partition trivial to simulate and to inject (`internal/chaos`), and a slow peer cannot block the leader: each peer has a 64-message queue, and a full queue drops, which Raft tolerates like any lost packet.

**13. Your test has no race detector. How do you trust the concurrency?**
The tricky logic has none: `Node` is single-threaded and covered by deterministic simulation. `Host` follows one rule, written in `doc.go`: one mutex around the node; the apply callback runs *without* it; store and raft never call each other while holding their own lock (store locks first). The futures are registered under the same lock as the append, so a commit cannot overtake its registration.

**14. What does a cut network look like, and how did you make the lab's cut reliable?**
Both sides drop traffic: the cut node blocks its peers and each peer blocks it, so it cannot be heard *or* hear. A restarted cut node used to be re-cut after start, leaving a window where it could start an election; now keellab starts it with `keeld -block`, so it is cut before its first message. While cut, it keeps raising its term (no pre-vote), and when healed that higher term makes the leader step down for one election: you can watch it in the lab ("n3 stepped down, then won term 17").

**15. What does your Raft not do?**
No snapshots or log compaction (§7): the log grows forever and a restarted node replays all of it. No membership changes (§6): the peer list is a flag. No read index or leader leases (§8): reads come from the leader's applied state, so a deposed leader that does not know it yet can serve a stale read for up to about one election timeout (writes are unaffected). No pre-vote, so a healed node disrupts the leader once. No exactly-once: a write with an unknown outcome relies on the client's idempotency key. Tested on one machine, with processes killed, not with power cut.

## Exercises (you write these)

1. **Pre-vote** (dissertation §9.6). Before becoming a candidate, a node asks "would you vote for me at term + 1?" without changing anyone's term; it campaigns only if a majority says yes. Add a `MsgPreVote` and its reply, keep the term rule from treating it as a higher term, and add a scenario test: cut a follower for 5 seconds, heal it, and require the leader to keep its term. Then run `TestRandomSchedules` and explain any seed that fails.
2. **Read index** (§8). Make `GET /v1/jobs/{id}` linearizable: the leader records its commit index, confirms it is still leader with one round of heartbeats acknowledged by a majority, waits until it has applied that index, then reads. Write the test first: partition the leader, write through the new leader, and show that the old one serves a stale read today and refuses (or blocks) with your change.

When you can trace "One write, end to end" from memory, including the crash case at the end, and answer question 6 without notes, stage 5 is yours.
