package raft

import "errors"

// Role is what a node is doing in its current term (§5.1).
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// Entry is one log entry. Index 1 is the first; index 0 with term 0 stands
// for "before the log". Empty Data is a leader's no-op (§8).
type Entry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data,omitempty"`
}

// MsgType says what a Message is. A reply is a message the other way, not a
// return value, so the same rules (loss, delay, partition) apply to both.
type MsgType string

const (
	MsgVote        MsgType = "vote"         // RequestVote (§5.2)
	MsgVoteReply   MsgType = "vote_reply"   // its answer
	MsgAppend      MsgType = "append"       // AppendEntries (§5.3); empty = heartbeat
	MsgAppendReply MsgType = "append_reply" // its answer
)

// Message is everything one node tells another. Each type uses some of the
// fields; the rest stay empty and are left out of the JSON.
type Message struct {
	Type MsgType `json:"type"`
	From string  `json:"from"`
	To   string  `json:"to"`
	Term uint64  `json:"term"` // the sender's current term, on every message (§5.1)

	// vote: the candidate's last log entry, for the up-to-date check (§5.4.1)
	LastLogIndex uint64 `json:"last_log_index,omitempty"`
	LastLogTerm  uint64 `json:"last_log_term,omitempty"`
	// vote_reply
	Granted bool `json:"granted,omitempty"`

	// append: the entry just before Entries, which the follower must have
	PrevLogIndex uint64  `json:"prev_log_index,omitempty"` // also echoed in a rejecting append_reply
	PrevLogTerm  uint64  `json:"prev_log_term,omitempty"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit,omitempty"`
	// append_reply
	Success    bool   `json:"success,omitempty"`
	MatchIndex uint64 `json:"match_index,omitempty"` // success: the follower's log matches the leader's up to here
	Hint       uint64 `json:"hint,omitempty"`        // reject: retry from Hint+1 (the follower's guess)
}

// Status is a snapshot of a node's state, for the host, the API and tests.
type Status struct {
	ID        string
	Role      Role
	Term      uint64
	Vote      string
	Leader    string // "" if unknown
	LastIndex uint64
	LastTerm  uint64
	Commit    uint64
	// TermStart is, on a leader, the index of the no-op it appended when
	// elected. Once that is applied, the leader's state holds every
	// committed entry and it may serve (05-cluster.md, "Leader readiness").
	TermStart uint64
}

var (
	// ErrNotLeader: Propose on a node that is not the leader.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrStopped: a storage error stopped this node earlier; it must be
	// restarted.
	ErrStopped = errors.New("raft: node stopped after a storage error")
)
