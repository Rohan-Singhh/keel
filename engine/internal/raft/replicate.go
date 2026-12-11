package raft

// The leader's side of log replication (§5.3) and the commit rule (§5.4.2).

// broadcastAppend sends every follower an append from its nextIndex: new
// entries if it is missing some, else an empty heartbeat.
func (n *Node) broadcastAppend() {
	for _, p := range n.cfg.Peers {
		n.sendAppend(p)
	}
}

// sendAppend sends one append to peer: the entry before nextIndex (for the
// consistency check), up to MaxAppendEntries / MaxAppendBytes entries from
// nextIndex, and our commit index.
//
// nextIndex moves past the sent entries at once (optimistic): a heartbeat
// does not resend entries already in flight. If they were lost, the next
// append's consistency check fails, the follower rejects, and nextIndex
// goes back (handleAppendReply).
func (n *Node) sendAppend(peer string) {
	pr := n.prs[peer]
	prev := pr.next - 1
	m := Message{Type: MsgAppend, To: peer, PrevLogIndex: prev, PrevLogTerm: n.termAt(prev), LeaderCommit: n.commit}
	if last := n.lastIndex(); pr.next <= last {
		hi := min(last, pr.next+uint64(n.cfg.MaxAppendEntries)-1)
		entries, err := n.cfg.Storage.Entries(pr.next, hi)
		if err != nil {
			n.fail(err)
			return
		}
		size := 0
		for k, e := range entries {
			size += len(e.Data)
			if k > 0 && size > n.cfg.MaxAppendBytes {
				entries = entries[:k]
				break
			}
		}
		m.Entries = entries
		pr.next = entries[len(entries)-1].Index + 1
	}
	if n.err == nil {
		n.send(m)
	}
}

// handleAppendReply updates what we know about a follower (Step has
// checked the reply is from our current term).
func (n *Node) handleAppendReply(m Message) {
	pr := n.prs[m.From]
	if pr == nil {
		return
	}
	pr.active = true
	if m.Success {
		// MatchIndex never goes down: replies can arrive out of order, and
		// within one term a follower's log only grows past what we sent.
		if m.MatchIndex > pr.match {
			pr.match = m.MatchIndex
		}
		if pr.next < pr.match+1 {
			pr.next = pr.match + 1
		}
		n.maybeCommit()
		if pr.next <= n.lastIndex() {
			n.sendAppend(m.From) // catching up: send the next batch now
		}
		return
	}
	// A reject for an index at or below what the follower already matched
	// is old news (it matched further since); ignore it.
	if m.PrevLogIndex <= pr.match {
		return
	}
	// Go back: to the follower's hint, but never past the rejected index,
	// and never at or below what is known to match.
	pr.next = max(pr.match+1, min(m.PrevLogIndex, m.Hint+1))
	n.sendAppend(m.From)
}

// maybeCommit moves commitIndex to the highest N that a majority holds
// (our own log counts) AND that is from the current term. Entries from
// earlier terms are never committed by counting (§5.4.2, Figure 8): they
// are committed together with a later entry of this term.
func (n *Node) maybeCommit() {
	for i := n.lastIndex(); i > n.commit; i-- {
		t := n.termAt(i)
		if t < n.term {
			break // terms only grow along the log: nothing lower is ours
		}
		count := 1
		for _, pr := range n.prs {
			if pr.match >= i {
				count++
			}
		}
		if count >= n.quorum {
			n.commit = i
			return
		}
	}
}
