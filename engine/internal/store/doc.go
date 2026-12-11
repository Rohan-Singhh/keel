// Package store holds Keel's current state in memory and keeps it equal to
// "replay of the log".
//
// Two types:
//   - State is pure data plus Apply(event). No disk, no clock, no
//     randomness: the same events in the same order always give the same
//     state.
//   - Store owns a wal.Log and a State. Open replays the log into the state.
//     Commit appends an event to the log, then applies it.
//
// On a cluster (stage 5) the log is replicated instead: NewReplicated makes
// a Store with no wal, Commit proposes the event to the Raft host, and the
// host calls ApplyEntry for every committed entry, in index order, on every
// node. Commit returns when its entry is applied here. A leader's no-op
// entry moves the applied index and is not an event. The store never calls
// the host while holding its lock (lock order store -> raft).
//
// Two rules make replay correct:
//  1. Apply decides. Whether an event has an effect (is the job known? is
//     the lease still valid? which jobs does this worker get?) is decided
//     inside Apply, from the state at that point in the log, never before
//     the append.
//  2. Apply in log order. Commits run concurrently and their appends can
//     return in any order, so Commit waits until every earlier index has
//     been applied before applying its own.
//
// The queue rules (state_queue.go): a lease request is itself an event, and
// Apply picks the jobs. A lease is expired when lease_until <= At of the
// event being applied; no event ever says "expired". The lease token is the
// job's attempt number.
//
// The workflow rules (state_workflow.go, state_timer.go): a workflow is a
// declared list of steps. Apply creates each task step's job, and when that
// job is acked the same Apply enters the next step, so the ack and the next
// step are one log record. A sleep step is a timer kept in state; a
// timers_fire event (committed by the workflow service's ticker) fires the
// due ones. A step job going dead fails the workflow and starts undo jobs,
// newest first.
//
// Subscribe lets other code watch applied events (the HTTP event stream, the
// long-poll wake-ups). Delivery never blocks Apply: a subscriber that falls
// behind loses its backlog and gets one Resync change instead.
//
// What it must never do:
//   - Change state for an event that is not in the log.
//   - Put time, ids or anything random inside Apply. The caller puts them
//     in the event before the append; Apply only copies and compares them.
//   - Wait on a subscriber while applying.
package store
