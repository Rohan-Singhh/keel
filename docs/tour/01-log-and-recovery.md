# Tour 1: the log and crash recovery

Stage 1 answers one question: **when Keel says "ok, I have your job", how do we know the job survives a crash?**

Answer in one line: we write the job to a file and force it onto the disk *before* saying ok, and on restart we rebuild everything by reading that file from the start.

Everything else in this stage is making that fast (group commit) and safe when a crash cuts a write in half (checksums, torn-tail recovery).

## The two packages

```
engine/internal/
  wal/     stores byte records on disk, in order. Knows nothing about jobs.
  store/   turns records into jobs. Knows nothing about files.
```

`store` uses `wal`. `wal` never imports `store`. That one-way arrow is on purpose: the log is reusable plumbing, and the meaning lives in one place.

## File map

| File | Why it exists |
|---|---|
| `wal/doc.go` | The contract: what the log promises and what it must never do. Read first. |
| `wal/record.go` | Turns one payload into bytes on disk (length + checksum + payload), and back. |
| `wal/segment.go` | A segment is one log file. Names, header, and reading a whole file record by record. |
| `wal/log.go` | `Open` (with recovery), `Replay`, `LastIndex`, `Close`. |
| `wal/writer.go` | `Append` and the single writer goroutine that batches, writes and syncs. |
| `store/doc.go` | The contract for state, including the two rules that make replay correct. |
| `store/event.go` | `Event` (one state change, stored as JSON) and `NewID`. |
| `store/state.go` | `State.Apply`: the only code that changes jobs. Pure, no disk, no clock. |
| `store/store.go` | `Store`: glue. `Commit` = append to log, then apply. `Open` = replay. |
| `store/crash_test.go` | Kills a real process mid-work and checks nothing acknowledged was lost. |
| `cmd/keelctl/main.go` | `log dump` to read the log, `bench` to measure it. |

Each `_test.go` file sits beside the file it tests.

## Reading order

1. **`wal/record.go`** — notice `appendRecord` and `readRecord`. The checksum is CRC-32C over the payload. Notice `readRecord` checks the length is sane *before* allocating memory, so a garbage length cannot make us allocate 4 GB. Notice the four outcomes: a good record, `io.EOF` (clean end), `errTorn` (bytes stop mid-record), `errCorrupt` (complete but wrong). Notice `shortRead`: running out of bytes means torn, but a disk read error is passed up unchanged, because a failed read says nothing about the data and must never make recovery cut the log.
2. **`wal/segment.go`** — notice a record's index is never stored: it is the segment's first index (in the file name and header) plus the record's position. Notice `scanSegment` reports a bad record in `scanResult.err` and keeps `validSize`, the byte offset where good data ends. Recovery needs that number.
3. **`wal/log.go` → `Open`** — the recovery rules, in order. The key decision: a bad record in the *last* segment is a crash mid-write, so cut it off (`truncateFile`). A bad record in an *earlier* segment cannot be explained by a crash, so refuse to start (`ErrCorrupt`).
4. **`wal/writer.go`** — the heart of the stage. `Append` puts a request on a channel and waits. `run` is the only goroutine that touches the file: it takes one request, then grabs every other waiting request, and `commit`s them as one batch with one `sync`. Notice `l.last.Store(...)` happens *before* callers are answered.
5. **`store/event.go` and `store/state.go`** — notice `Apply` takes the time from the event (`e.At`), never from the clock. Notice `ErrNotFound` and `ErrDuplicateID` are *results*, not failures: the event is in the log, it just changed nothing.
6. **`store/store.go`** — notice the `for s.applied != index-1 { s.turn.Wait() }` loop in `Commit`. That is rule 2, "apply in log order".
7. **`store/crash_test.go`** — notice the child prints an id only *after* `Commit` returns. A printed id is a promise. The parent checks every promise was kept.

## One `Commit`, end to end

A caller runs `store.Commit(Event{Type: "job_submitted", ID: "j1", ...})`:

1. `Commit` (store.go) calls `e.Encode()` → JSON bytes.
2. `Commit` calls `log.Append(payload)` (writer.go). `Append` checks the size, then sends a `request` on `l.requests` and blocks on its own `done` channel.
3. The writer goroutine (`run`) receives it. It also drains any other waiting requests into the same `batch`.
4. `commit` → `writeBatch` encodes every record with `appendRecord` into one buffer. If the segment is full, `flush` + `roll` starts a new file first.
5. `flush` writes the buffer with one `f.Write` (two if the batch crossed into a new segment). `sync` calls `f.Sync()` once: the operating system must put the bytes on the physical disk before this returns.
6. `commit` sets `l.last` to the batch's last index, then sends each caller its index on its `done` channel.
7. Back in `Commit`: take `s.mu`, wait until every earlier index has been applied, call `s.state.Apply(logged)`, set `s.applied`, `Broadcast` to wake waiters. `logged` is the event decoded back from the exact bytes written to the log (step 1), not the caller's original: JSON encoding can change payload bytes, and replay will see the log's bytes, so live state must too.
8. Return the `Result`. Only now may anyone be told "ok".

On restart, `store.Open` → `wal.Open` (recovery) → `log.Replay` → `DecodeEvent` + `state.Apply` for every record, in index order. Same events, same order, same state.

## What the measurements say

From the README, on this laptop:

Numbers on a laptop swing 2–3× between runs (the README shows ranges). The *shape* is what matters: compare runs made back to back, never across days.

- **1 writer: 1,000–3,750 jobs/s.** Each job waits for its own disk sync, roughly 0.3–1 ms.
- **64 writers: 17,600–97,000 jobs/s, still synced.** In back-to-back comparisons, roughly 16–35× the single writer. While one batch is syncing, the next 60-odd requests pile up and share the next sync. That is group commit: no timer, no tuning, batches grow on their own under load.
- **64 writers without sync: 37,000–71,000 jobs/s.** When the disk was fast, this was *slower* than the synced run (about 70,000 against 92,000–97,000, twice); when the disk was slow, it was faster, as you would expect. The fast-disk result is surprising and **not yet explained**: the cause has not been profiled. One suspect: every apply in `Store.Commit` calls `Broadcast`, which wakes every goroutine waiting for its turn, and most go straight back to sleep. That cost happens with sync on too, though, so it cannot be the whole story. Exercise 2 is how you find out. In an interview, "I measured something surprising and here is how I'd find the cause" is a stronger answer than a confident guess.
- **Crash test: 0 lost in every run.** In one run, 31,132 jobs were acknowledged over 10 kills, and the store held 47 *more* jobs than were acknowledged: they reached the disk, but the process died before telling anyone. That is normal and is why the guarantee is "nothing acknowledged is lost", not "nothing extra appears". Stage 2's idempotency keys deal with the extras.

## Interview questions

**1. What is a torn write and how do you handle it?**
A crash in the middle of writing a record leaves only part of it on disk. Each record starts with its length and a checksum. On restart, `Open` reads records until one is short or fails its checksum. If the file *ends* inside that record (or only zeros follow it), it is the write the crash interrupted: the file is cut back to the last good record. That record was never acknowledged (its sync had not finished), so dropping it breaks no promise.

Follow-up you will get: "what if it was a flipped bit in the middle, not a crash?" Then there is more data after the bad record, and a crash cannot explain that: a synced batch is never cut short later. `Open` refuses with `ErrCorrupt` and leaves the file alone. (Until stage 6 it cut there too, silently dropping acknowledged records; the stage 5 Raft review showed that on a cluster this lets a node forget entries it promised the leader, which can elect a leader missing a committed entry.) A disk *read error* never triggers a cut either. Damage inside the very last record still looks like a torn write; see `docs/LIMITS.md`.

**2. Why a checksum if you already store the length?**
The length tells you where a record should end, not whether the bytes are right. A crash can leave a full-length record whose payload is zeros or old data. CRC-32C catches that. CRC-32C specifically because modern CPUs compute it in hardware.

**3. How does group commit work without a timer?**
One goroutine owns the file. It takes whatever requests are already waiting, writes them all, syncs once. During that sync, new requests queue up and become the next batch. Under light load a batch is one request (lowest latency); under heavy load batches grow (highest throughput). Measured: 3,200 appends from 64 goroutines took about 100 syncs.

**4. Why does `Apply` decide whether an event works, instead of checking before appending?**
A check before the append can be stale by the time the record lands, because other commits can land in between. Replay only sees the log, so the decision has to come from the state at that exact position in the log. Otherwise live state and replayed state can disagree.

**5. Why must events be applied in log order if appends can return in any order?**
Two goroutines' appends can return in either order. If each applied immediately, live state would be built in a different order than replay builds it, and the two could differ. `Commit` waits until index N-1 is applied before applying N.

**6. What does killing the process prove, and what does it not?**
It proves the recovery logic and that we never acknowledge before writing. It does not prove the sync: after a process kill, data the OS already accepted still reaches disk. Only power loss tests that. Listed in `docs/LIMITS.md`.

**7. Why not retry a failed sync?**
On Linux, after `fsync` fails the kernel may drop the dirty pages and report success on the next `fsync` (PostgreSQL lost data this way in 2018). A retry would "succeed" while the data is gone. So the first failure latches (`failErr`), every later append fails, and the process must restart and recover from what is actually on disk.

**8. Why are empty payloads forbidden?**
So a length of zero is never valid. Files can end up with runs of zero bytes (pre-allocation, a crash after extending the file). If zero were a valid length, zeros would parse as an endless stream of empty records.

**9. What breaks if two processes open the same directory?**
Both would append at the same offsets and overwrite each other. Not enforced yet; the fix is a lock file. Listed in `LIMITS.md`.

**10. Why JSON events? What does it cost?**
Readability: `keelctl log dump` shows exactly what happened, which matters while learning and debugging. Cost: bigger records and slower encode/decode than a binary format. It is isolated in `Event.Encode`/`DecodeEvent`, so swapping later touches two functions.

**11. How does Raft fit in later?**
Today `Commit` appends to the local log. In stage 5, `Commit` hands the event to Raft; the leader appends it, copies it to followers, and once two of three have it on disk it is "committed", and only then is it applied. `State.Apply` does not change at all: that is why it is pure.

**12. What happens to restart time as the log grows?**
It grows linearly: `Open` reads every record. Fix is snapshots: save the state at index N, delete segments before N, replay only after N. Planned.

## Exercises (you write these)

1. **`keelctl log stat <dir>`**: print each segment file's name, its first index, its record count and its size, and the totals. Use `listSegments` and `scanSegment`; it should be about 40 lines. Check it against `keelctl log dump <dir> | wc -l`.
2. **Find the `Broadcast` cost.** In `store.Commit`, every apply wakes every waiter. Measure `keelctl bench -writers 64 -nosync` before and after a change where each committer waits on its own channel instead (a map from index to channel, closed when that index's turn comes). Write down both numbers and explain the difference in two sentences.

When you can explain the "One `Commit`, end to end" section from memory, stage 1 is yours.
