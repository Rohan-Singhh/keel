package raft

import "fmt"

// The follower's side of log replication: the AppendEntries receiver
// rules of Figure 2.

// handleAppend handles an append from the leader of our term (Step has
// moved us to its term if it was newer).
func (n *Node) handleAppend(m Message) {
	// An append of our term can only come from that term's one leader. A
	// candidate of the same term has lost; follow.
	if n.role != Follower {
		n.becomeFollower(n.term, m.From)
	}
	n.leader = m.From
	n.electionElapsed = 0 // the leader is alive; no election

	reject := func(hint uint64) {
		n.send(Message{Type: MsgAppendReply, To: m.From, Success: false, PrevLogIndex: m.PrevLogIndex, Hint: hint})
	}

	// Rule 2: we must have the entry before the new ones, with the same
	// term. Otherwise reject, with a hint where to retry from.
	last := n.lastIndex()
	if m.PrevLogIndex > last {
		reject(last) // we are shorter: start from our end
		return
	}
	if t := n.termAt(m.PrevLogIndex); t != m.PrevLogTerm {
		// We hold an entry of another term there. Our entries of that term
		// may all be stale, so suggest retrying from before the first one:
		// one round trip per term instead of one per entry.
		i := m.PrevLogIndex
		for i > n.commit && i > 0 && n.termAt(i-1) == t {
			i--
		}
		reject(i - 1)
		return
	}

	// Rules 3 and 4: skip entries we already have (same index and term);
	// at the first conflict (same index, other term) delete it and all that
	// follow, then append the rest. Never delete because we are merely
	// longer: a late, shorter duplicate append must not cut entries a newer
	// append already added.
	for k, e := range m.Entries {
		if e.Index <= last {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			if e.Index <= n.commit {
				// Can only happen if Raft's safety is broken somewhere.
				n.fail(fmt.Errorf("raft: leader %s would overwrite committed entry %d", m.From, e.Index))
				return
			}
			if err := n.cfg.Storage.TruncateAfter(e.Index - 1); err != nil {
				n.fail(err)
				return
			}
		}
		// Durable before we say "success": the leader counts our reply
		// toward a majority, so the entries must survive a crash.
		if !n.appendLocal(m.Entries[k:]) {
			return
		}
		break
	}

	// Rule 5: commit up to what the leader committed, but only as far as
	// this append vouched for. Entries past it may be stale leftovers.
	match := m.PrevLogIndex + uint64(len(m.Entries))
	if c := min(m.LeaderCommit, match); c > n.commit {
		n.commit = c
	}
	n.send(Message{Type: MsgAppendReply, To: m.From, Success: true, MatchIndex: match})
}
