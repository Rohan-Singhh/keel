# Stage 5 design: the cluster

Scope: three nodes that agree on one log with our own Raft. A write is acknowledged only once two of the three nodes hold it on disk; if the leader dies, the other two elect a new one and carry on from the same log. Plus the lab around it: `keellab` starts, kills, restarts and cuts the network of three local `keeld` processes, and the control room drives it. Covers PRD sections 4 (the demo), 5.4 (cluster, P0), 5.6 (leader following in the SDK), 5.7 (Kill / Restart / Cut network / Heal, cluster status) and 5.8 (`keellab`). Binding rules come from [00-cross-stage-decisions.md](00-cross-stage-decisions.md), sections 1, 3, 4, 6 and 8; this stage changes section 6 in a few places, listed at the end.

Raft is described in Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014. Section numbers below (§5.2 and so on) are that paper's. Figure 2 of the paper is the specification this code follows.

## What stage 5 must prove

1. **Election safety:** at most one leader per term (§5.2).
2. **No acknowledged write is lost** when the leader dies: a write is answered only after a majority holds it durably, and only a node holding every committed entry can win an election (§5.4.1).
3. **All nodes apply the same entries in the same order** (state machine safety, §5.4.3), so the store's `State` is the same on every node at the same log index.
4. **A lagging or restarted follower catches up** from the leader without any operator step.
5. **Without a majority, writes are refused,** not risked: a node that cannot reach a majority does not answer "ok".
6. **Failover is automatic** and takes about a second, measured with real processes and reported as a range.

## Approaches considered

| Approach | Trade-off | Verdict |
|---|---|---|
| Use `etcd/raft` or `hashicorp/raft` | Proven | Rejected by the PRD (anti-goal) and by the engine's standard-library-only rule |
| Raft core that owns goroutines, timers and sockets | Familiar shape | Rejected: cannot be tested deterministically; bugs that need one rare interleaving would hide |
| **A single-threaded `raft.Node` (no goroutines, no clock, no sockets) driven by `Tick()`, `Step(msg)` and `Propose(data)`, plus a `raft.Host` that runs it in a real process** | Two types to learn | **Chosen.** The simulation drives `Node` directly with a fake network and a seeded random source; the same `Node` code runs in `keeld` |
| RPC transport (request, wait for reply) | Closer to the paper's wording | Rejected: a reply is just a message the other way. One-way messages make "drop", "delay" and "partition" one rule each in both the simulation and the real transport |
| Leader steps down only when it sees a higher term (the paper's minimum) | Less code | Rejected: a leader cut off from the others would stay "leader" forever, accept writes that can never commit and show as leader on the dashboard. **Check quorum** (Raft dissertation §6.2, also in etcd): a leader that has not heard from a majority for one election timeout steps down |
| Single-node mode also through Raft (a one-node cluster) | One code path | Rejected for now: it would change every stage 1–4 test's timing and throughput for no gain. With no `-peers`, `keeld` keeps the stage 1 path (`Store.Commit` appends to its own `wal`). With `-peers`, `Commit` goes through Raft |
| Persist the commit index | A restarted node could apply at once | Rejected: the paper keeps it volatile, and a restarted node learns it from the leader within one heartbeat. Less state, one less thing to get wrong |

## Shape

```
          client (SDK, dashboard through keellab)
             │ POST /v1/jobs  (leader only; followers answer 421 + leader URL)
             ▼
 api ─► queue / workflow service ─► store.Commit(event)
                                        │ encode, then Replicator.Propose(bytes)
                                        ▼
                        raft.Host  (mutex, ticker, apply loop, batcher, transport)
                           │ lock; Node.Propose(batch); unlock
                           ▼
                        raft.Node  (Figure 2; single-threaded)
                           │ Storage.Append (wal, synced)      Transport.Send(append) ─► peers
                           │                                       peers: Storage.Append, reply
                           │ ◄── append replies; majority match ─► commitIndex moves
                           ▼
                        apply loop: for each newly committed entry, in order:
                           store.ApplyEntry(index, data) → State.Apply → Result
                           → the proposer's future resolves → store.Commit returns
                           → service answers the client
```

On followers the same apply loop runs when an append (or heartbeat) tells them the leader's commit index, so every node's `State` is built by the same `Apply` over the same entries.

## Package `raft`

### Files

```
internal/raft/
  doc.go          invariants, lock discipline, what it must never do
  types.go        Entry, Message, Role, Status, errors
  node.go         Node: Config, NewNode, Tick, Step (dispatch), Propose, Status
  election.go     becomeFollower/Candidate/Leader, vote requests and replies, check quorum
  replicate.go    leader side: sendAppend, append replies, nextIndex/matchIndex, commit rule
  follow.go       follower side: the AppendEntries consistency check, truncation, commit
  storage.go      Storage interface; MemStorage (tests and simulation)
  walstorage.go   WALStorage: the log in a wal (record = term + data), hard state file
  hardstate.go    term + votedFor in a small file: temp, sync, rename
  host.go         Host: runs a Node in a process (mutex, ticker, apply loop, batcher)
  future.go       pending proposals: resolve on apply, fail on lost leadership or timeout
  transport.go    HTTP transport: POST /raft/message, GET /raft/status; per-peer senders
  sim_test.go     the simulation: fake network (drop, delay, partition), crashes, seeded rand
  *_test.go       scenario tests, random schedules, storage tests
```

### Roles, terms and votes (§5.1, §5.2)

Each node is a **follower**, a **candidate** or a **leader**. Time is divided into **terms** numbered 1, 2, 3...; each term starts with an election and has at most one leader. Every message carries the sender's term:

- A message with a **higher term** makes the receiver adopt that term and become a follower (§5.1). This is how a deposed leader learns it was replaced.
- A message with a **lower term** is stale. A vote request or append from an old term is answered "no" with the receiver's term (so the sender steps down); a stale reply is ignored.

**Votes.** A node grants its vote for term T to the first candidate that asks (one vote per term, `votedFor`), and only if the candidate's log is **at least as up to date** as its own: the candidate's last entry has a higher term, or the same term and an index at least as high (§5.4.1). This is the rule that makes a committed entry survive leader loss: a committed entry is on a majority, any winning candidate needs votes from a majority, the two majorities share a node, and that node refuses a candidate missing the entry.

**Persistent state** (Figure 2): `currentTerm`, `votedFor` and the log. Term and vote are written together, durably, **before** the node sends any message that depends on them (a vote, a vote request). Otherwise a node could crash after voting, forget, and vote twice in one term.

### Election timeouts and heartbeats (§5.2)

`Node` has no clock. The host calls `Tick()` every `TickInterval` (50 ms in `keeld`). Counts are in ticks:

| Setting | Ticks | Real time in keeld |
|---|---|---|
| Heartbeat | 2 | 100 ms |
| Election timeout | random in [10, 20) | 500–1000 ms |
| Check quorum window | 10 | 500 ms |

- A follower or candidate that hears nothing from a current leader (and grants no vote) for its election timeout **campaigns**: term + 1, vote for itself, persist both, ask every peer. A fresh random timeout is picked each time the timer is reset, so two nodes rarely campaign at the same moment, and a split vote is followed by a new election with new random timeouts.
- A candidate becomes leader when a majority (2 of 3, itself included) grants its vote in its term. It becomes a follower if it receives an append from a leader of its term or higher.
- A leader sends an append (empty if there is nothing new: a **heartbeat**) to every peer every heartbeat interval. Followers reset their election timer on any append from the current leader.
- The election timer is reset only on appends from the current leader and on **granting** a vote, not on every message (§5.2; otherwise a stream of hopeless candidates could keep a node from ever campaigning).
- **Check quorum** (dissertation §6.2): a leader counts peers it heard from during the last window; if itself plus those are fewer than a majority, it becomes a follower in the same term. So a leader cut off from the others stops answering writes within about half a second to a second.

The randomness comes from `Config.Rand`. `keeld` seeds it from the clock; the simulation passes a seeded source, so a run is reproducible from its seed.

### Log replication (§5.3)

An entry is `{Index, Term, Data}`. Index 1 is the first entry; index 0 with term 0 stands for "before the log".

The leader keeps, per follower, `nextIndex` (the next entry to send) and `matchIndex` (highest entry known to be on that follower). An **append** message carries `PrevLogIndex`, `PrevLogTerm`, some entries and `LeaderCommit`.

**Consistency check (follower).** The follower accepts the append only if its log has an entry at `PrevLogIndex` with term `PrevLogTerm`. If not, it answers "reject" with a hint: its last index. By induction this gives the **log matching property**: if two logs have an entry with the same index and term, the logs are identical up to there (§5.3).

**Conflict truncation (follower).** For each entry in an accepted append: if the follower already has an entry at that index with the **same term**, skip it (it is the same entry; this is what makes a duplicated or reordered append harmless). If the term **differs**, delete that entry and everything after it, then append the rest. An entry is never deleted just because the follower has more entries than the append carries: a late, shorter append must not cut entries a newer append already added (Figure 2, receiver rule 3 says "conflicts", not "longer").

**Durable before reply.** The follower writes the entries (and the truncation) to disk and syncs **before** it answers "success". A success reply is a promise that the entries survive a crash, and the leader counts it toward a majority.

**Leader bookkeeping.** On success, `matchIndex = reply.MatchIndex` (never lowered) and `nextIndex = matchIndex + 1`. After sending entries, the leader moves `nextIndex` past them at once (optimistic), so heartbeats do not resend entries already in flight. On reject, `nextIndex` goes back to `min(PrevLogIndex, hint + 1)` (never at or below `matchIndex`) and the leader sends again at once. A reject for a `PrevLogIndex` at or below `matchIndex` is stale (the follower already matched further) and is ignored. A lost message is repaired by the next heartbeat: its `PrevLogIndex` is past the follower's end, the follower rejects with its last index, and the leader rewinds.

An append carries at most 256 entries and at most 4 MiB of entry data (always at least one entry). A follower that is far behind gets batch after batch: each success reply triggers the next send.

### Commit rule (§5.3, §5.4.2)

The leader moves `commitIndex` to the highest N such that:

1. a majority of nodes (the leader's own log counts) have `matchIndex >= N`, **and**
2. the entry at N has the **leader's current term**.

Rule 2 is the subtle one (§5.4.2, Figure 8): an entry from an earlier term can be on a majority and still be overwritten by a later leader. Entries from earlier terms are committed only **indirectly**, when an entry of the current term after them is committed. That is why each new leader appends a **no-op entry** (empty data) as soon as it is elected (§8): it commits everything before it as soon as a majority has it.

Followers set `commitIndex = min(LeaderCommit, index of the last entry this append covered)`. Not their own last index: entries past what the leader vouched for in this message may be stale leftovers from an old term.

### The apply loop

The host's apply goroutine waits until `commitIndex > lastApplied`, reads the entries `lastApplied+1 .. commitIndex` from storage, and calls `store.ApplyEntry(index, data)` for each, in order, outside the node lock. A no-op entry is passed with empty data; the store only advances its applied index. `lastApplied` is volatile: after a restart a node applies from index 1 again, as soon as it learns the commit index. Since `State` is rebuilt only from committed entries, a restarted node never applies an entry that could later be truncated.

### Persistent state on disk

```
<data>/raft/state.json          {"term": 7, "vote": "n2"}
<data>/raft/log/000...001.wal   the Raft log: one wal record per entry
```

- **Term and vote** are one small JSON file, replaced atomically: write `state.json.tmp`, sync it, rename it over `state.json`, sync the directory (skipped on Windows, which offers no way to; see LIMITS). A crash at any point leaves either the old or the new file, never a mix. Written only when term or vote change.
- **The log** is a `wal` (stage 1) whose record N is entry N: `8 bytes term (little endian) + data`. The wal's index is the Raft index. Records keep their length and CRC-32C. A torn tail (the file ends inside the last record, or only zeros follow it) is cut on open; those entries were never acknowledged, because a follower replies only after the sync. A bad record with more data after it is damage, not a crash: `wal.Open` returns `ErrCorrupt` and the node refuses to start. (Changed after the stage 5 review: the first version cut at any bad record in the last segment, so one flipped byte could make a node silently forget entries it had acknowledged, and help elect a leader that lacks a committed entry. `TestDamagedLogRefusesToOpenInsteadOfForgettingCommittedEntries` is that scenario.) A damaged node is repaired by hand: wipe its data directory and let it catch up from the leader (LIMITS.md).
- `WALStorage` keeps every entry's **term in memory** (8 bytes per entry), because the consistency check, votes and the commit rule ask for terms all the time; entry data is read back from the wal only when the leader sends entries to a follower or the apply loop applies them.
- Single-node data (`<data>/wal`) and cluster data (`<data>/raft/`) live in different places, so one is never read as the other.

### `wal` additions

- `Read(lo, hi uint64) ([][]byte, error)`: records lo..hi. Open and every append record each record's segment and offset in memory (16 bytes per record), so a read is one positioned read per record, with no scan.
- `AppendBatch(payloads [][]byte) (first uint64, err error)`: several records, contiguous, one sync. A follower appends a whole append message with one sync, and the leader's batcher appends a whole batch of proposals with one sync (group commit, as in stage 1).
- `TruncateAfter(n uint64) error`: delete every record after index n. It goes through the writer goroutine (the only code that touches files), in an order that is safe to crash in at any point:
  1. delete the segments that start after n, **newest first**, so a crash leaves a contiguous prefix of segments;
  2. cut the segment that holds n just after record n, and sync it;
  3. continue appending in that segment.
  A crash between the steps leaves a log that still ends after n (the truncation did not happen yet), never a log with a gap. That is safe for Raft: the follower had not replied, and the leader will find the conflict again. `TruncateAfter(0)` empties the log.

### Lock discipline (no race detector on the dev machine)

- `raft.Node` is **not** safe for concurrent use and starts no goroutines. In the simulation one goroutine drives everything.
- `raft.Host` guards its `Node` with **one mutex**. `Tick`, `Step` and `Propose` all run under it, including the disk syncs they do. Simple and clearly correct; the cost is that a slow disk delays heartbeats (measured with `chaos` slow disk).
- `Transport.Send` is called under the node lock, so it must never block: the HTTP transport puts the message on a per-peer queue (64 messages; when full, the message is dropped, which Raft tolerates like any lost message) and one goroutine per peer posts them.
- The apply loop reads entries under the lock and calls `store.ApplyEntry` **without** it. Lock order is store → raft (the store may ask raft for status while holding its own lock), never raft → store. So `store.ApplyEntry` never runs with the raft lock held.
- Futures (pending proposals) are only touched under the host lock.

### The client path

`store.Commit(event)` on a cluster:

1. Encode the event (as in stage 1, the bytes that are logged are the bytes that are applied).
2. `Host.Propose(bytes)`: hand the bytes to the **batcher** goroutine, which drains every proposal waiting, takes the lock, calls `Node.Propose(batch)` (one `AppendBatch`, one sync), registers one **future** per entry under `(index, term)`, and sends appends to the followers at once.
3. Followers append durably and reply. When a majority (the leader plus one follower) has entry N and N is from the current term, `commitIndex` reaches N.
4. The apply loop applies N on the leader and resolves the future for N with the `Result` that `State.Apply` returned, **if** the applied entry's term equals the future's term.
5. `store.Commit` returns the `Result`; the service layer answers the client. Followers apply N within a heartbeat, when they hear the new commit index.

The client is answered once a majority holds the entry durably and the leader has applied it. It is not told when the followers apply it; they will, in the same order.

### Losing leadership with a write in flight

A proposal is waiting for commit when the leader is deposed (a higher term arrives, check quorum fires, or the process dies). The entry may already be on a majority (then the next leader will commit it), or only on the old leader (then it will be overwritten). The old leader **cannot know which**. So:

- When the host sees its node stop being leader of the term a future belongs to, it fails every pending future with `ErrLeadershipLost`. If the entry at that index is later applied with a different term, its future (if still waiting) fails the same way. A wait longer than `CommitTimeout` (5 s) fails with `ErrTimeout`.
- `ErrNotLeader` from `Propose` itself (the node stopped being leader between the routing check and the append) means nothing was appended, so it is answered like any refusal: `421 not_leader` or `503 no_leader`. (Added while building: it is the one error with a known outcome, so it must not be reported as unknown.)
- The service layer maps all three to the stage 1 answer `500 commit_failed`: **"the outcome is unknown"**. Not "it failed". The client retries **with the same idempotency key**: if the first attempt was committed, the node returns the first job (`duplicate: true`); if not, the retry creates it. The SDK does this retry by itself only for requests that are safe to repeat (see the SDK section).

### Writes and reads: who answers

| Request | Leader | Follower | No leader known / leader not ready |
|---|---|---|---|
| Writes (`POST /v1/...`) | serves | `421 not_leader` + leader URL | `503 no_leader` |
| Reads a client acts on (`GET /v1/jobs/{id}`, `/v1/workflows/{id}`, `/v1/queues/{q}/dead`) | serves from its applied state | `421 not_leader` | `503 no_leader` |
| `GET /v1/cluster`, `/v1/stats`, `/v1/events` | serves: its own view | serves: its own view | serves |

```json
421 {"error": "not the leader; the leader is n2", "code": "not_leader", "leader": "http://127.0.0.1:7071"}
503 {"error": "no leader: an election is running or no majority is reachable", "code": "no_leader"}
```

**Leader readiness.** A newly elected leader has every committed entry in its log (§5.4.1), but it does not know which ones are committed until its no-op commits. Before that its applied state can be behind what the old leader acknowledged (a job just acked could read as "not found"). So a leader serves only once it has **applied an entry of its own term** (its no-op). Until then it answers `503 no_leader`, and clients retry.

**Reads are served from the leader's applied state, without a read index or lease (§8, not implemented).** A leader that has just been deposed but does not know it yet (cut off, before check quorum fires, at most one election timeout) can answer a read with stale data. Writes are never affected: a deposed leader cannot commit.

**No majority refuses writes.** With one node alive: it cannot win an election (needs 2 votes), so there is no leader, and every write gets `503 no_leader`. A leader that loses its majority steps down within one check quorum window; writes waiting at that moment get `commit_failed` (outcome unknown), later writes get `503`.

### Ticker-driven events run only on the leader

Workflow timers (stage 3) are fired by a ticker that commits `timers_fire {at}`. Every node runs the ticker goroutine, but `FireDue` first asks `IsLeader()` and does nothing on a follower. Timers are state, replicated like everything else, so after a failover the new leader's ticker fires every due timer. If two leaders' terms overlap for a moment (the old one does not know yet), the old one's commit cannot succeed, and `timers_fire` is harmless twice anyway (Apply fires only timers that are still due).

The queue's long-poll waker runs on every node but only matters on the leader: followers refuse lease requests before they wait.

## HTTP transport and `/raft/*`

- `POST /raft/message`: body is one `Message` as JSON. The receiver steps its node and answers `204` at once; any reply travels as a separate `POST /raft/message` to the sender. A message from a peer the chaos switches block is dropped (still `204`: a cut network does not answer).
- `GET /raft/status`: this node's role, term, leader, last/commit/applied index. Used by `/v1/cluster` to show peers, and by `keellab`.
- Peers come from a fixed flag: `-id n1 -peers n1=http://127.0.0.1:7070,n2=http://127.0.0.1:7071,n3=http://127.0.0.1:7072`. No membership changes. `keeld` requires an odd number of nodes, at least 3, including its own `-id`.
- Entry data is the event's JSON bytes; in the message JSON it is base64 (Go's default for `[]byte`). Simple, and readable enough with a decoder.

`GET /v1/cluster` on a cluster node:

```json
{
  "mode": "raft", "self": "n1", "leader": "n2", "term": 7,
  "nodes": [
    {"id": "n1", "url": "http://127.0.0.1:7070", "role": "follower", "term": 7,
     "last_index": 5231, "commit_index": 5231, "applied_index": 5231, "reachable": true},
    {"id": "n2", ..., "role": "leader"},
    {"id": "n3", ..., "role": "unreachable", "reachable": false}
  ]
}
```

Peers are asked for `/raft/status` with a 300 ms timeout; one that does not answer (killed, or cut off by chaos) shows as `unreachable`. It is this node's view, not the truth: a partitioned node sees both others as unreachable.

## Package `chaos`

Switches, safe for concurrent use, all off by default:

- **Blocked peers.** The transport checks `Blocked(peer)` before sending a message to a peer and on receiving one from it; both directions are dropped. `/v1/cluster`'s peer queries are blocked too, so a cut node really sees nobody.
- **Slow disk.** `WALStorage` sleeps `DiskDelay()` before each append and each hard state write: a slow fsync, to watch heartbeats stall and elections fire.

`/lab/*` exists only when `keeld` starts with `-lab`:

| Endpoint | Does |
|---|---|
| `GET /lab/chaos` | current switches |
| `POST /lab/partition {"peers": ["n2","n3"]}` | drop all traffic to and from those peers |
| `POST /lab/heal` | clear blocked peers |
| `POST /lab/slow-disk {"ms": 200}` | delay every disk write by ms (0 turns it off) |

Cutting the network only cuts **node-to-node** traffic. Clients can still reach a cut node; it answers `421` or `503` like any follower.

## `cmd/keellab`

A supervisor for three local `keeld` processes, plus the server the control room runs on.

```
keellab start [-bin bin/keeld] [-data data/lab] [-base-port 7070] [-addr 127.0.0.1:5173] [-dashboard dashboard/dist] [-shop http://127.0.0.1:3000]
keellab demo  [-root .] [-fresh] # build everything, start 3 nodes, workers, order app, dashboard; print the URL
keellab failover [-runs 10]      # measure leader killed → new leader serving writes, print the range
```

- **Nodes:** `n1`, `n2`, `n3` on ports 7070–7072, data in `data/lab/n1..n3`, each started with the same `-peers` list, `-lab`, and `-parent-pid` (keeld exits if keellab disappears, even when keellab is killed outright and could not clean up).
- **Kill** is a process kill (`TerminateProcess` on Windows, `SIGKILL` elsewhere): no clean shutdown, like a crash. **Restart** starts the process again on the same data directory.
- **Cut network / Heal** call `/lab/partition` on the target node (blocking both peers) **and** on each other node (blocking the target), so the cut holds even if the target restarts. keellab remembers cuts, and a cut node that is restarted starts with `keeld -block n2,n3` (only with `-lab`): its peers are blocked before its Raft host starts, so it cannot send one message before the cut is back. (Changed while building: re-applying the cut through `/lab/partition` after the restart left a window in which the restarted node could start an election.)
- **Serves** `dashboard/dist` (built with Vite) and proxies: `/v1/*` to the **current leader** (keellab polls every node's `/raft/status` every 250 ms; with no serving leader, `503 no_leader`), `/shop/*` to the order app, and its own lab API:

| Endpoint | Does |
|---|---|
| `GET /lab/cluster` | `{nodes, leader, term, health, last_change, now}`. Each node: `id`, `url`, `process` (`running`, `stopped`, `starting`), `cut`, `reachable` and `status` (its `/raft/status`: role, term, leader, indexes, `serving`). `health` is `healthy`, `electing` or `no_majority`. `last_change` is `{from, to, term, reason, lost_at, elected_at, election_ms}`, `reason` one of `killed`, `cut`, `lost` |
| `POST /lab/nodes/{id}/kill`, `/restart`, `/cut`, `/heal` | the four buttons |

- **Children are cleaned up on every exit path:** Ctrl-C, SIGTERM, a child the demo needs exiting, and the parent disappearing (scripts/demo-one.mjs's lesson: on Windows a killed parent sends no signal; keellab waits on the parent's process handle there, and polls `getppid` elsewhere). Node children (order app, workers) get `PARENT_PID` and exit when keellab does.
- `keellab demo`: `go build` keeld, `tsc` the SDK and order app, `vite build` the dashboard, start the three nodes, wait for a leader, start the order app and workers with all three URLs, serve the dashboard on 5173, print the URL. `npm run demo` at the repo root runs it.

## SDK: leader following

`new KeelClient({ urls: [...] })` uses every URL now. Each request:

1. goes to the **current** URL (first, until something moves it);
2. on `421 not_leader` with a `leader` URL: switch to that URL and retry (the request was not run: a follower never proposes). The first redirect goes at once; repeated redirects back off like item 3, so two nodes that briefly name each other cannot make the client spin;
3. on `503 no_leader`, or a network error: try the **next** URL after a backoff (50 ms doubling to 1 s, with jitter);
4. gives up after `retryForMs` (default 10 s) and throws the last error.

**Which requests are retried after an unknown outcome.** A `421` or `503` means the node did not run the request, so everything is retried. A network error after the request was sent, or `500 commit_failed`, means "maybe it ran". Then the client retries only requests that are **safe to repeat**: reads, `submit` and `startWorkflow` **with** an idempotency key, `ack`, `nack`, `heartbeat`, `requeue` (a repeat is answered with a lease or state error, never a second effect). `submit` or `startWorkflow` without a key, and `lease`, are not retried after an unknown outcome: a repeat could create a second job or hand out jobs nobody sees. The worker's loop already retries leases.

The **worker survives failover**: lease, heartbeat, ack and nack go through the client, which follows the leader. A lease cut off by the leader dying is retried by the worker loop against the new leader. A job whose ack could not land before its lease expired runs again (at-least-once), and the idempotency key keeps the effect single.

## Dashboard

- `src/api/lab.ts` becomes a real client of keellab's lab API: `cluster()`, `kill(id)`, `restart(id)`, `cut(id)`, `heal(id)`. `available` is decided at run time: if `/lab/cluster` answers, the lab is there. Under plain Vite (`npm run dev`) against one keeld it is not, and the buttons are disabled with the hint "Start the 3-node lab to use these: npm run demo."
- **Three node cards** from `/lab/cluster` (polled every 250 ms): role badge, term, last / commit / applied index with a small bar showing how far each node's log is, and the buttons. Kill and Restart swap with the process state; Cut network and Heal swap with the cut state.
- **Designed states** for each card: leader, follower, candidate ("asking for votes"), down (process stopped), cut off (network cut; shows the role it believes it has), unreachable (running but not answering), starting.
- **Cluster status line:** Healthy (names leader and term), Electing (no leader; says since when), No majority (fewer than 2 of 3 up or reachable; writes refused), Lab unreachable.
- **Leader change, animated to explain it:** when the leader changes, the status line tells the story with measured times ("n1 went down. n3 won term 5 after 0.9 s without a leader."; with no majority the sentence says no leader can be elected until a majority is back), the old leader's card shows why it lost, a candidate's card pulses while it asks for votes, and the leader badge moves from the old card to the new one. All motion is off under `prefers-reduced-motion`; the words carry the story without it.
- The event stream and stats go to `/v1/*`, which keellab proxies to the current leader. When the leader dies the stream ends, the page reconnects (to the new leader, through keellab) and reads a new snapshot, exactly as stage 4 designed. Log indexes are the same on every node, so dedupe by index still holds.

## Tests

| Test | Proves |
|---|---|
| wal: `Read` of one record and ranges, across segments and after reopen | Read record N |
| wal: `AppendBatch` indexes, one sync per batch | Batched appends |
| wal: `TruncateAfter` mid-segment, at a segment boundary, to 0; append after; reopen | Truncation |
| wal: truncation **crash points**: copy the directory at every step of a truncation, reopen each copy; each is either the old log or the new one, never a gap | Crash safety of truncation |
| raft storage: MemStorage and WALStorage pass the same checks; WALStorage reopens to the same terms, entries, term and vote; hard state survives a crash mid-write | Persistent state |
| sim: **election safety** over many seeds (at most one leader per term, ever) | §5.2 |
| sim: leader killed → new leader in a higher term | Failover |
| sim: **log matching** checked after every step | §5.3 |
| sim: a follower down for many entries comes back and catches up | Catch-up |
| sim: a follower with conflicting entries from an old term has them overwritten | Truncation in Raft |
| sim: an old leader partitioned with a minority cannot commit, and steps down when it sees the higher term (check quorum off); with check quorum on it steps down by itself | §5.1, §6.2 |
| sim: no majority → no commit, ever; heal → commits | Refuses without a majority |
| sim: the Figure 8 scenario: an old-term entry on a majority is not committed by counting | §5.4.2 |
| sim: **400 random schedules** (fixed seed list): random drops, delays, partitions, crashes and restarts, proposals throughout; then heal and settle. Checked: one leader per term, log matching, every node applied the same sequence, and every proposal a leader acknowledged is applied on every node | Committed entries are never lost |
| host: propose → future resolves with the apply result; lost leadership fails it; timeout | The client path |
| store: `Commit` through a replicator; applies come in log order; single-node mode unchanged (all stage 1–4 tests) | Integration |
| api: follower answers 421 with the leader URL; no leader → 503; `/v1/cluster` shows three nodes | Routing |
| **real processes:** 3 keeld, submit jobs, kill the leader, new leader elected, every acknowledged job still there, old leader restarted catches up | End to end |
| SDK: follows 421, moves on after a network error, backs off on 503, does not repeat an unsafe request after an unknown outcome; a worker against 3 real nodes keeps finishing jobs while the leader is killed | Leader following |
| dashboard: lab client paths; cluster status for every state; leader-change story | UI logic |

The rendered page is checked in a browser at desktop and 375 px width for every node state: Kill, Restart, Cut network, Heal clicked; no console errors.

## What is NOT implemented, and what that means

| Not implemented | Consequence |
|---|---|
| **Membership changes** (§6) | The three nodes and their addresses are fixed by flags. Replacing a dead machine means stopping everything and editing flags. |
| **Snapshots and log compaction** (§7) | The log grows forever and a restarted node replays it all (from the leader's commit index). A follower that is far behind catches up entry by entry, never from a snapshot. Restart time and disk use grow with history. |
| **Pre-vote** (dissertation §9.6) | A node that was cut off keeps campaigning and raising its term. When it reconnects, its higher term forces the healthy leader to step down and causes one needless election (writes pause for about a second). Visible in the demo after Heal. |
| **Read index / leader leases** (§8) | Reads come from the leader's applied state without checking it is still the leader. A deposed leader that does not know yet (at most about one election timeout, thanks to check quorum) can serve a stale read. Writes are unaffected. |
| **Leadership transfer, witness nodes, more than 3 nodes** | Out of scope (PRD non-goals). The code takes any peer list, but only 3 is tested. |
| **Pipelining disk and network** | The leader syncs its own log before sending, and a node does disk writes under its lock. Simple and correct; slower than etcd. |
| **Persisted commit index** | After a restart a node applies nothing until a leader tells it the commit index (within a heartbeat if a leader exists; never, while there is no majority). |
| **Exactly-once across failover** | A write whose leader dies mid-commit has an unknown outcome; correctness relies on the client retrying with an idempotency key. |

## Changes to the cross-stage decisions (section 6 and 3)

- `store.Commit` goes through Raft **on a cluster** (`keeld -peers`). Without peers, `keeld` keeps the single-node path, so stage 1–4 behaviour and numbers are unchanged.
- Transport is one-way messages (`POST /raft/message`) plus `GET /raft/status`, not request/reply RPCs.
- Check quorum added: a leader without a majority steps down.
- Followers also answer `421` for the reads clients act on; `/v1/cluster`, `/v1/stats` and `/v1/events` are node-local views served by every node. `503 no_leader` is new.
- No `cluster` event on `/v1/events` (decision 3 promised one): the node that loses leadership is usually the one that died, so its stream cannot announce it. Role changes are polled (`/lab/cluster`, `/v1/cluster`).
