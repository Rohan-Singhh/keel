# What Keel does not do (yet)

Keel is a learning project. These limits are known and deliberate. Each says what would fix it.

## Stage 1: log and recovery

- **Process kill is not power loss.** The crash test kills the process. Data already handed to the operating system survives that even without a sync, so the test cannot prove the sync path. The sync path is covered by code review and the torn-tail tests, not by pulling the plug. *Fix:* run the crash test inside a VM and cut its power.
- **Damage in the middle of the last segment looks like a torn tail.** Recovery cuts the file at the first bad record, so records after a damaged one are dropped instead of reported. A single node cannot tell "crash mid-write" from "disk flipped a bit". *Fix:* stage 5 replication, where a follower can supply the missing records.
- **No snapshots.** Restart replays the whole log, so restart time grows with log size and old segments are never deleted. *Fix:* snapshots (planned, P1).
- **New segment files are not made durable in their directory on Windows.** On Linux and macOS the directory is synced after a segment is created; Windows offers no way to do this.
- **One process per data directory, not enforced.** Two processes opening the same directory will corrupt it. *Fix:* a lock file.
- **A failed sync stops the log for good.** By design (see `internal/wal/doc.go`): the process must restart and recover.
- **An append that returns an error may still be in the log.** A caller that got an error must treat the job as "unknown", never as "absent". Stage 2's idempotency keys make retrying safe.
- **Benchmarks are from one laptop.** Numbers in the README are from one machine with an NVMe SSD; a slower disk changes them a lot.
- **No race detector run yet.** `go test -race` needs a C compiler on Windows, which the dev machine lacks.
