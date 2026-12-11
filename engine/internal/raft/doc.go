// Package raft is Keel's own implementation of Raft: leader election, log
// replication and the commit rule, so three nodes agree on one log.
//
// It follows Figure 2 of Ongaro and Ousterhout, "In Search of an
// Understandable Consensus Algorithm (Extended Version)", 2014. Comments
// cite its sections (§5.2 and so on). The design is
// docs/design/05-cluster.md; the reading guide is docs/tour/05-cluster.md.
//
// Two types:
//   - Node is the algorithm and nothing else. No goroutines, no clock, no
//     sockets: time is Tick(), the network is Config.Send and Step(), disk
//     is Config.Storage. The simulation tests drive it from one goroutine
//     with a fake network and a seeded random source, so every run is
//     reproducible. Not safe for concurrent use.
//   - Host runs a Node in a real process: one mutex around it, a ticker,
//     an apply loop that hands committed entries to the store, a batcher
//     for proposals, and futures that tell a proposer how its entry ended.
//
// Invariants (Raft paper, Figure 3), checked by the simulation on every
// step:
//   - Election safety: at most one leader per term.
//   - Leader append-only: a leader never overwrites or deletes its log.
//   - Log matching: two logs with an entry of the same index and term are
//     identical up to it.
//   - Leader completeness: a committed entry is in every later leader's log.
//   - State machine safety: no two nodes apply different entries at one
//     index.
//
// Rules this package relies on, and must never break:
//   - Persist before you promise. Term and vote are saved before a vote is
//     granted or requested; entries are synced before "success" is sent.
//   - Commit by counting only entries of the current term (§5.4.2); a new
//     leader appends a no-op so earlier entries commit with it.
//   - Truncate a follower's log only at a real conflict (same index,
//     different term), never because it is longer.
//   - Never apply past the commit index, and apply in index order.
//
// Lock discipline (the race detector cannot run on the dev machine, so
// this is kept simple enough to check by reading):
//   - Host.mu guards the Node, the futures and the host's role bookkeeping.
//     Tick, Step and Propose run under it, including their disk syncs.
//   - Config.Send is called under Host.mu, so it never blocks: the HTTP
//     transport drops a message when a peer's queue is full.
//   - The apply loop reads entries under Host.mu and calls the store's
//     apply function without it. Lock order is store -> raft, never
//     raft -> store: the store may ask the host for status while holding
//     its own lock, and the host never calls the store while holding mu.
//
// Not implemented (see docs/design/05-cluster.md): membership changes,
// snapshots and log compaction, pre-vote, read index and leader leases.
package raft
