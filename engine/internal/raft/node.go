package raft

import (
	"errors"
	"math/rand/v2"
)

// Config sets up a Node.
type Config struct {
	ID    string
	Peers []string // the other nodes' ids (not this one)

	// ElectionTicks is the base election timeout. Each time the timer is
	// reset a new timeout is drawn from [ElectionTicks, 2*ElectionTicks)
	// (§5.2). Default 10.
	ElectionTicks int
	// HeartbeatTicks: a leader sends appends this often. Default 2. Must be
	// well below ElectionTicks.
	HeartbeatTicks int
	// CheckQuorum: a leader that has not heard from a majority within
	// ElectionTicks steps down (Raft dissertation §6.2).
	CheckQuorum bool
	// MaxAppendEntries and MaxAppendBytes cap one append message; it always
	// carries at least one entry if there is one to send. Defaults 256 and
	// 4 MiB.
	MaxAppendEntries int
	MaxAppendBytes   int

	Storage Storage
	// Send hands a message to the network. It is called with the host's
	// lock held, so it must not block; losing the message is fine.
	Send func(Message)
	// Rand draws election timeouts. Seed it in tests for reproducible runs.
	Rand *rand.Rand
}

// progress is what a leader knows about one follower (Figure 2).
type progress struct {
	next   uint64 // next entry to send
	match  uint64 // highest entry known to be on the follower
	active bool   // heard from it during the current check-quorum window
}

// Node is one Raft participant: the algorithm of Figure 2 and nothing else.
//
// It has no goroutines, no clock and no sockets. Time is Tick(), the
// network is Config.Send and Step(), disk is Config.Storage. That is what
// lets the simulation run it deterministically. It is not safe for
// concurrent use: the caller (Host, or a test) serialises every call.
type Node struct {
	cfg    Config
	quorum int // votes or replicas needed: a majority of all nodes

	role   Role
	term   uint64 // mirrors Storage's term
	vote   string // mirrors Storage's vote
	leader string // who we believe leads this term ("" = unknown)
	commit uint64 // highest index known committed (volatile)

	electionElapsed  int // ticks since the timer was last reset
	timeout          int // the current randomized election timeout
	heartbeatElapsed int

	votes     map[string]bool      // candidate: who granted us their vote this term
	prs       map[string]*progress // leader: per follower
	termStart uint64               // leader: index of this term's no-op

	err error // a storage error: the node refuses all further work
}

// NewNode creates a node on storage that may already hold a log and a
// hard state (a restart). It starts as a follower with commit index 0.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ID == "" || cfg.Storage == nil || cfg.Send == nil || cfg.Rand == nil {
		return nil, errors.New("raft: Config needs ID, Storage, Send and Rand")
	}
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 2
	}
	if cfg.HeartbeatTicks >= cfg.ElectionTicks {
		return nil, errors.New("raft: HeartbeatTicks must be below ElectionTicks")
	}
	if cfg.MaxAppendEntries <= 0 {
		cfg.MaxAppendEntries = 256
	}
	if cfg.MaxAppendBytes <= 0 {
		cfg.MaxAppendBytes = 4 << 20
	}
	n := &Node{cfg: cfg, quorum: (len(cfg.Peers)+1)/2 + 1}
	n.term, n.vote = cfg.Storage.HardState()
	n.role = Follower
	n.resetElectionTimer()
	return n, nil
}

// Tick advances the node's clock by one tick. The host calls it at a
// fixed interval (50 ms in keeld).
func (n *Node) Tick() error {
	if n.err != nil {
		return n.err
	}
	if n.role == Leader {
		n.tickLeader()
	} else {
		n.tickElection()
	}
	return n.err
}

// Step handles one message from another node.
func (n *Node) Step(m Message) error {
	if n.err != nil {
		return n.err
	}
	switch {
	case m.Term > n.term:
		// Any message from a newer term: we are behind. Adopt the term and
		// follow (§5.1). If it is an append, its sender is the leader.
		leader := ""
		if m.Type == MsgAppend {
			leader = m.From
		}
		n.becomeFollower(m.Term, leader)
	case m.Term < n.term:
		// A stale sender. Tell old leaders and candidates our term so they
		// step down; ignore stale replies.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteReply, To: m.From, Granted: false})
		case MsgAppend:
			n.send(Message{Type: MsgAppendReply, To: m.From, Success: false, PrevLogIndex: m.PrevLogIndex})
		}
		return n.err
	}
	if n.err != nil {
		return n.err
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteReply:
		n.handleVoteReply(m)
	case MsgAppend:
		n.handleAppend(m)
	case MsgAppendReply:
		if n.role == Leader {
			n.handleAppendReply(m)
		}
	}
	return n.err
}

// Propose appends data as new entries, if this node is the leader, and
// starts replicating them. It returns the index of the first and the term
// they were proposed in. That they are committed is learned later, from
// Status().Commit; until then they may still be lost (see 05-cluster.md,
// "Losing leadership with a write in flight").
func (n *Node) Propose(data [][]byte) (first, term uint64, err error) {
	if n.err != nil {
		return 0, 0, n.err
	}
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	first = n.lastIndex() + 1
	entries := make([]Entry, len(data))
	for i, d := range data {
		entries[i] = Entry{Index: first + uint64(i), Term: n.term, Data: d}
	}
	if !n.appendLocal(entries) {
		return 0, 0, n.err
	}
	n.broadcastAppend()
	n.maybeCommit() // a one-node cluster commits at once
	return first, n.term, n.err
}

// Status reports the node's state.
func (n *Node) Status() Status {
	return Status{
		ID: n.cfg.ID, Role: n.role, Term: n.term, Vote: n.vote, Leader: n.leader,
		LastIndex: n.lastIndex(), LastTerm: n.lastTerm(), Commit: n.commit, TermStart: n.termStart,
	}
}

// Entries returns committed or uncommitted entries lo..hi from storage; the
// host uses it to apply committed ones.
func (n *Node) Entries(lo, hi uint64) ([]Entry, error) { return n.cfg.Storage.Entries(lo, hi) }

// --- small helpers -------------------------------------------------------

func (n *Node) lastIndex() uint64 { return n.cfg.Storage.LastIndex() }

func (n *Node) lastTerm() uint64 { return n.termAt(n.lastIndex()) }

// termAt is the term of entry i. A failure is a storage failure: it stops
// the node.
func (n *Node) termAt(i uint64) uint64 {
	t, err := n.cfg.Storage.Term(i)
	if err != nil {
		n.fail(err)
	}
	return t
}

// send stamps a message with our id and term and hands it to the network.
func (n *Node) send(m Message) {
	m.From, m.Term = n.cfg.ID, n.term
	n.cfg.Send(m)
}

// saveHardState persists term and vote. It must succeed before we act on
// them: a vote or a campaign that is not on disk could be repeated after a
// crash, and then one node could vote twice in a term.
func (n *Node) saveHardState(term uint64, vote string) bool {
	if err := n.cfg.Storage.SetHardState(term, vote); err != nil {
		n.fail(err)
		return false
	}
	n.term, n.vote = term, vote
	return true
}

func (n *Node) appendLocal(entries []Entry) bool {
	if err := n.cfg.Storage.Append(entries); err != nil {
		n.fail(err)
		return false
	}
	return true
}

// fail stops the node for good. A disk error means we can no longer keep
// our promises; the only safe thing is to stop and be restarted.
func (n *Node) fail(err error) {
	if n.err == nil {
		n.err = errors.Join(ErrStopped, err)
	}
}

func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}
