package raft

// Elections (§5.2) and the role changes around them.

// tickElection: a follower or candidate that hears nothing from a leader
// (and grants no vote) for its election timeout starts an election.
func (n *Node) tickElection() {
	n.electionElapsed++
	if n.electionElapsed >= n.timeout {
		n.campaign()
	}
}

// campaign starts an election: new term, vote for ourselves, persist both,
// then ask everyone. The order matters: the request carries the new term,
// and our own vote must be on disk before anyone can see it.
func (n *Node) campaign() {
	if !n.saveHardState(n.term+1, n.cfg.ID) {
		return
	}
	n.role = Candidate
	n.leader = ""
	n.votes = map[string]bool{n.cfg.ID: true}
	n.prs = nil
	n.resetElectionTimer() // a split vote ends with a fresh random timeout
	if len(n.votes) >= n.quorum {
		n.becomeLeader() // a one-node cluster
		return
	}
	for _, p := range n.cfg.Peers {
		n.send(Message{Type: MsgVote, To: p, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm()})
	}
}

// becomeFollower moves to term (forgetting the vote if the term is new)
// and follows leader ("" if not known yet).
func (n *Node) becomeFollower(term uint64, leader string) {
	if term != n.term {
		if !n.saveHardState(term, "") {
			return
		}
	}
	n.role = Follower
	n.leader = leader
	n.votes, n.prs, n.termStart = nil, nil, 0
	n.resetElectionTimer()
}

// becomeLeader takes over the term we just won. It appends a no-op entry
// of its own term at once (§8): entries from earlier terms are committed
// only together with one from the current term (§5.4.2), so the no-op
// lets the leader commit, and so learn, everything before it right away.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.cfg.ID
	n.votes = nil
	n.heartbeatElapsed, n.electionElapsed = 0, 0
	last := n.lastIndex()
	n.prs = map[string]*progress{}
	for _, p := range n.cfg.Peers {
		n.prs[p] = &progress{next: last + 1}
	}
	n.termStart = last + 1
	if !n.appendLocal([]Entry{{Index: last + 1, Term: n.term}}) {
		return
	}
	n.broadcastAppend()
	n.maybeCommit()
}

// handleVote answers a RequestVote from a candidate of our term (Step has
// already moved us to its term if it was newer).
//
// Grant only if we have not voted for someone else this term, and the
// candidate's log is at least as up to date as ours (§5.4.1): a higher last
// term, or the same last term and an index at least as high. That second
// rule is what keeps committed entries alive across elections.
func (n *Node) handleVote(m Message) {
	canVote := n.vote == "" || n.vote == m.From
	myTerm, myIndex := n.lastTerm(), n.lastIndex()
	upToDate := m.LastLogTerm > myTerm || (m.LastLogTerm == myTerm && m.LastLogIndex >= myIndex)
	if !canVote || !upToDate || n.role == Leader {
		n.send(Message{Type: MsgVoteReply, To: m.From, Granted: false})
		return
	}
	if !n.saveHardState(n.term, m.From) {
		return
	}
	// Reset the timer only when granting (§5.2): we just helped someone
	// become leader, so give them time to say so.
	n.resetElectionTimer()
	n.send(Message{Type: MsgVoteReply, To: m.From, Granted: true})
}

// handleVoteReply counts votes; a majority makes us leader of this term.
func (n *Node) handleVoteReply(m Message) {
	if n.role != Candidate || !m.Granted {
		return
	}
	n.votes[m.From] = true
	if len(n.votes) >= n.quorum {
		n.becomeLeader()
	}
}

// tickLeader: heartbeats, and the check-quorum window.
func (n *Node) tickLeader() {
	n.heartbeatElapsed++
	n.electionElapsed++
	if n.cfg.CheckQuorum && n.electionElapsed >= n.cfg.ElectionTicks {
		n.electionElapsed = 0
		if !n.quorumActive() {
			// We cannot hear a majority. Another leader may already exist
			// on the other side; stop accepting writes that cannot commit.
			n.becomeFollower(n.term, "")
			return
		}
		for _, pr := range n.prs {
			pr.active = false
		}
	}
	if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
		n.heartbeatElapsed = 0
		n.broadcastAppend()
	}
}

// quorumActive: we plus the followers heard from this window are a majority.
func (n *Node) quorumActive() bool {
	count := 1
	for _, pr := range n.prs {
		if pr.active {
			count++
		}
	}
	return count >= n.quorum
}
