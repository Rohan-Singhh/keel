# Stage 1 design: log and recovery

Scope: one node, no network. Two packages, `wal` and `store`, plus a small CLI to look at the log and measure it. Covers PRD section 5.1.

## What stage 1 must prove

1. A job the engine said "ok" to is still there after the process is killed at any moment.
2. A half-written record at the end of the log is detected and removed on restart.
3. Replaying the same log always produces the same state.
4. Many writers share one disk sync (group commit), so durability does not mean one sync per job.

## Approaches considered

| Approach | Trade-off | Verdict |
|---|---|---|
| Use SQLite or bbolt as the storage | Fast to build, proven durable | Rejected: hides the exact thing this project exists to show |
| One sync per append, behind a mutex | Simplest code | Rejected: ~100–500 appends/s on a laptop disk; cannot meet the throughput target |
| **Append-only log, single writer goroutine, group commit** | A little more code; one clear place where bytes reach disk | **Chosen** |
| Memory-mapped log | Fast reads | Rejected: durability rules for mmap are subtle and differ per OS |

## Package `wal`

**Job:** store byte records durably, in order, and give them back in the same order. Knows nothing about jobs or queues.

### On-disk layout

A log is a directory of segment files. A segment is named after the index of its first record, zero-padded so names sort correctly:

```
data/wal/
  00000000000000000001.wal
  00000000000000014381.wal
```

Segment file:

```
header   8 bytes  magic "KEELWAL2"
         8 bytes  index of first record (uint64, little endian)
records  repeated:
         4 bytes  payload length N (uint32, little endian), 1 <= N <= 16 MiB
         4 bytes  CRC-32C of the payload
         4 bytes  CRC-32C of the 8 bytes above
         N bytes  payload
```

The header has its own checksum because recovery reads the length to tell a torn write from damage. (Changed after the code review of 2026-12-13: format `KEELWAL1` had no header checksum, so a damaged length that pointed past the end of the file read as a torn tail, and `Open` cut every acknowledged record after it. A `KEELWAL1` segment is now refused with a message that says so.)

A record's index is not stored; it is the segment's first index plus the record's position. Indexes start at 1 and have no gaps.

Empty payloads are forbidden. A length of zero is therefore never a valid record, so a run of zero bytes cannot be mistaken for data.

### API

```go
func Open(dir string, opts Options) (*Log, error)
func (l *Log) Append(payload []byte) (index uint64, err error) // returns after the record is on disk
func (l *Log) Replay(fn func(index uint64, payload []byte) error) error
func (l *Log) LastIndex() uint64
func (l *Log) Close() error
```

`Options`: `SegmentBytes` (roll to a new segment past this size, default 64 MiB), `NoSync` (skip disk sync; tests and benchmarks only).

### Group commit

One goroutine, the writer, owns the file. `Append` puts a request on a channel and waits.

```
writer loop:
  take one request (block)
  take every other request already waiting (do not block)
  write all of them to the file
  sync the file once
  wake every caller in the batch with its index
```

While the disk is busy syncing batch 1, new requests pile up and become batch 2. Batches grow by themselves under load; no timers, no tuning.

### Recovery on `Open`

1. List segments, check they are contiguous.
2. Read every record of every segment, checking length and CRC.
3. A bad or incomplete record at the very **end** of the last segment is a torn tail: cut the file at the start of that record and continue. "At the end" means the file ends inside the record (or at its claimed end), or only zeros follow it. (Changed in stage 6 after the stage 5 review: any bad record in the last segment used to be cut, which drops acknowledged records when the cause is damage, not a crash. A bad record with more data after it now refuses to open, like rule 4.)
4. A bad record in an **earlier** segment is corruption: refuse to open.

### Failure rule

If a write or sync ever fails, the log marks itself failed and every later `Append` returns the same error. It never retries a sync: after a failed sync the operating system may have dropped the data while reporting success next time.

## Package `store`

**Job:** hold the current state in memory, and guarantee it always equals "replay of the log".

Two types:

- `State` — pure data and one method, `Apply(event) Result`. No disk, no clock, no randomness. Same events in, same state out.
- `Store` — owns a `wal.Log` and a `State`. `Open` replays the log into the state. `Commit(event)` appends the event to the log, then applies it.

### Events (stage 1)

Stored as JSON so the log can be read by a human with `keelctl log dump`.

| Event | Fields | Effect |
|---|---|---|
| `job_submitted` | id, queue, payload, at | Adds a job in state `pending` |
| `job_completed` | id, at | Marks the job `done`; `not found` result if the id is unknown |

Stage 2 adds leases, failures, retries and idempotency keys as new event types. (Stage 2 also removed `job_completed`: `job_acked` replaced it, because a completion without a lease check defeats leases. See [02-queue.md](02-queue.md).)

### Two rules that make replay correct

1. **Apply decides.** Whether an event "works" (is the job known?) is decided inside `Apply`, from the state at that point in the log, never before the append. A check made before the append can be stale by the time the record lands.
2. **Apply in log order.** Callers commit concurrently, and their appends may return in any order. `Commit` waits until every earlier index has been applied before applying its own. So live state and replayed state are built in the same order.

Anything that varies (time, ids) is put into the event by the caller before the append. `Apply` only copies it.

## CLI `keelctl` (stage 1 commands)

- `keelctl log dump <dir>` — print every record: index and JSON.
- `keelctl bench <dir> -n 20000 -writers 64 [-nosync]` — commit N jobs from W goroutines, print jobs per second.

## Tests

| Test | Proves |
|---|---|
| Record round trip; bad CRC; bad length | Record format |
| Append, close, reopen, replay | Basic durability path |
| Cut the file at **every byte offset** of the last record, reopen | Torn tail always detected; earlier records always survive |
| Flip a byte in an earlier segment | Corruption refuses to open |
| Small segment size, many appends | Rolling keeps indexes contiguous |
| 64 goroutines appending | Indexes unique, gap-free, all replayed |
| State: same events twice give equal state | Determinism |
| Store: commit, reopen, compare | Live state equals replayed state |
| **Crash test:** child process commits jobs and prints each acknowledged id; parent kills it at a random moment, reopens, checks every acknowledged id is present; repeated on the same directory | No acknowledged job lost across `kill -9` |

## Known limits of stage 1 (also in `docs/LIMITS.md`)

- Killing a process does not test power loss: data already handed to the operating system survives a process kill even without a sync. The sync path is covered by code review and the torn-tail tests, not by pulling the plug.
- A damaged record in the middle of the last segment is reported as corruption (since stage 6), so the node refuses to start and needs repair by hand. Damage inside the very last record looks exactly like a torn write and is still cut.
- No snapshots yet: restart time grows with log size.
- Directory entries for new segment files are synced on Linux and macOS; Windows offers no way to do this.

## What changes in later stages

- Stage 2: more event types; `queue` package builds events and calls `Store.Commit`.
- Stage 5: `Commit` hands the event to Raft instead of appending directly; Raft appends, replicates, and calls `Apply` once a majority has it. `wal` gains "read one record" and "cut everything after index N".
