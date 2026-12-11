package raft

// Unit tests that drive one Node by hand: feed it exact messages and look
// at exactly what it sends back. Each pins one rule of Figure 2.

import (
	"math/rand/v2"
	"testing"
)

// harness is one node with a recording transport.
type harness struct {
	t    *testing.T
	n    *Node
	disk *MemStorage
	sent []Message
}

func newHarness(t *testing.T, id string, peers []string, disk *MemStorage, mutate func(*Config)) *harness {
	h := &harness{t: t, disk: disk}
	c := Config{
		ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2,
		Storage: disk, Rand: rand.New(rand.NewPCG(1, 2)),
		Send: func(m Message) { h.sent = append(h.sent, m) },
	}
	if mutate != nil {
		mutate(&c)
	}
	n, err := NewNode(c)
	if err != nil {
		t.Fatal(err)
	}
	h.n = n
	return h
}

func (h *harness) step(m Message) {
	h.t.Helper()
	if err := h.n.Step(m); err != nil {
		h.t.Fatalf("Step(%+v): %v", m, err)
	}
}

// take returns and clears what the node sent.
func (h *harness) take() []Message {
	out := h.sent
	h.sent = nil
	return out
}

func (h *harness) only(typ MsgType) Message {
	h.t.Helper()
	msgs := h.take()
	if len(msgs) != 1 || msgs[0].Type != typ {
		h.t.Fatalf("sent %+v, want one %s", msgs, typ)
	}
	return msgs[0]
}

// diskWith is a storage holding entries with the given terms, at term
// term, with no vote.
func diskWith(term uint64, terms ...uint64) *MemStorage {
	d := NewMemStorage()
	var es []Entry
	for i, t := range terms {
		es = append(es, Entry{Index: uint64(i + 1), Term: t, Data: []byte{byte('a' + i)}})
	}
	if len(es) > 0 {
		d.Append(es)
	}
	d.SetHardState(term, "")
	return d
}

func termsOf(d *MemStorage) []uint64 {
	var out []uint64
	for i := uint64(1); i <= d.LastIndex(); i++ {
		t, _ := d.Term(i)
		out = append(out, t)
	}
	return out
}

// §5.4.1: a vote goes only to a candidate whose log is at least as up to
// date: higher last term, or same last term and at least as long.
func TestVoteRequiresUpToDateLog(t *testing.T) {
	cases := []struct {
		name            string
		lastIdx, lastTm uint64
		grant           bool
	}{
		{"shorter log, same last term", 2, 2, false},
		{"same log", 3, 2, true},
		{"longer log", 5, 2, true},
		{"lower last term, longer", 9, 1, false},
		{"higher last term, shorter", 1, 3, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "n1", []string{"n2", "n3"}, diskWith(2, 1, 2, 2), nil)
			h.step(Message{Type: MsgVote, From: "n2", To: "n1", Term: 3, LastLogIndex: c.lastIdx, LastLogTerm: c.lastTm})
			r := h.only(MsgVoteReply)
			if r.Granted != c.grant || r.Term != 3 {
				t.Fatalf("reply %+v, want granted=%v in term 3", r, c.grant)
			}
		})
	}
}

// One vote per term, and the vote is on disk before the reply is sent.
func TestOneVotePerTermAndVotePersisted(t *testing.T) {
	d := diskWith(1)
	h := newHarness(t, "n1", []string{"n2", "n3"}, d, nil)
	h.step(Message{Type: MsgVote, From: "n2", To: "n1", Term: 2})
	if !h.only(MsgVoteReply).Granted {
		t.Fatal("first candidate should get the vote")
	}
	if term, vote := d.HardState(); term != 2 || vote != "n2" {
		t.Fatalf("hard state %d %q, want 2 n2", term, vote)
	}
	h.step(Message{Type: MsgVote, From: "n3", To: "n1", Term: 2})
	if h.only(MsgVoteReply).Granted {
		t.Fatal("second candidate in the same term got a vote too")
	}
	h.step(Message{Type: MsgVote, From: "n2", To: "n1", Term: 2})
	if !h.only(MsgVoteReply).Granted {
		t.Fatal("asking again (a lost reply) must get the same answer")
	}

	// A restart keeps the vote.
	h2 := newHarness(t, "n1", []string{"n2", "n3"}, d, nil)
	h2.step(Message{Type: MsgVote, From: "n3", To: "n1", Term: 2})
	if h2.only(MsgVoteReply).Granted {
		t.Fatal("after a restart the node voted twice in term 2")
	}
}

func TestStaleTermIsRefusedWithCurrentTerm(t *testing.T) {
	h := newHarness(t, "n1", []string{"n2", "n3"}, diskWith(5), nil)
	h.step(Message{Type: MsgAppend, From: "n2", To: "n1", Term: 4})
	if r := h.only(MsgAppendReply); r.Success || r.Term != 5 {
		t.Fatalf("append from an old term: %+v, want refused with term 5", r)
	}
	h.step(Message{Type: MsgVote, From: "n2", To: "n1", Term: 4, LastLogIndex: 9, LastLogTerm: 4})
	if r := h.only(MsgVoteReply); r.Granted || r.Term != 5 {
		t.Fatalf("vote from an old term: %+v", r)
	}
}

// Consistency check: no entry at PrevLogIndex, or a different term there,
// means reject (with a hint), and nothing changes.
func TestAppendConsistencyCheck(t *testing.T) {
	d := diskWith(2, 1, 1, 2)
	h := newHarness(t, "n1", []string{"n2", "n3"}, d, nil)

	h.step(Message{Type: MsgAppend, From: "n2", To: "n1", Term: 2, PrevLogIndex: 7, PrevLogTerm: 2})
	r := h.only(MsgAppendReply)
	if r.Success || r.Hint != 3 || r.PrevLogIndex != 7 {
		t.Fatalf("missing prev: %+v, want reject with hint 3 (my last index)", r)
	}
	h.step(Message{Type: MsgAppend, From: "n2", To: "n1", Term: 2, PrevLogIndex: 3, PrevLogTerm: 1})
	r = h.only(MsgAppendReply)
	if r.Success || r.Hint != 2 {
		t.Fatalf("wrong prev term: %+v, want reject with hint 2 (before my term-2 entries)", r)
	}
	if got := termsOf(d); len(got) != 3 {
		t.Fatalf("a rejected append changed the log: %v", got)
	}
}

// Conflict truncation: an entry with a different term at the same index
// is deleted along with everything after it; then the leader's entries
// are appended.
func TestAppendTruncatesConflicts(t *testing.T) {
	d := diskWith(3, 1, 1, 2, 2, 2)
	h := newHarness(t, "n1", []string{"n2", "n3"}, d, nil)
	h.step(Message{Type: MsgAppend, From: "n2", To: "n1", Term: 3, PrevLogIndex: 2, PrevLogTerm: 1,
		Entries: []Entry{{Index: 3, Term: 3, Data: []byte("x")}}, LeaderCommit: 3})
	r := h.only(MsgAppendReply)
	if !r.Success || r.MatchIndex != 3 {
		t.Fatalf("reply %+v", r)
	}
	if got := termsOf(d); len(got) != 3 || got[2] != 3 {
		t.Fatalf("log terms %v, want [1 1 3]", got)
	}
	if h.n.Status().Commit != 3 {
		t.Fatalf("commit %d, want 3", h.n.Status().Commit)
	}
}

// A late, shorter append (a duplicate of one already applied) must not cut
// entries a newer append added: only a conflict deletes (Figure 2,
// AppendEntries receiver rule 3).
func TestStaleShorterAppendDoesNotTruncate(t *testing.T) {
	d := diskWith(2, 1, 2, 2, 2)
	h := newHarness(t, "n1", []string{"n2", "n3"}, d, nil)
	h.step(Message{Type: MsgAppend, From: "n2", To: "n1", Term: 2, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 2, Data: []byte("b")}}})
	r := h.only(MsgAppendReply)
	if !r.Success || r.MatchIndex != 2 {
		t.Fatalf("reply %+v, want success matching 2", r)
	}
	if d.LastIndex() != 4 {
		t.Fatalf("log cut to %d entries by a stale append", d.LastIndex())
	}
}

// A follower commits only up to what this append vouched for, not its own
// last index (its tail may be stale).
func TestFollowerCommitIsBoundedByTheAppend(t *testing.T) {
	d := diskWith(2, 1, 1, 1, 1, 1)
	h := newHarness(t, "n1", []string{"n2", "n3"}, d, nil)
	h.step(Message{Type: MsgAppend, From: "n2", To: "n1", Term: 2, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 9})
	if c := h.n.Status().Commit; c != 2 {
		t.Fatalf("commit %d, want 2", c)
	}
}

// §5.4.2 (Figure 8): a leader never commits an entry from an earlier term
// by counting replicas. It commits it only together with an entry of its
// own term.
func TestLeaderCommitsOnlyCurrentTermEntriesByCounting(t *testing.T) {
	d := diskWith(2, 1, 2) // entry 2 is from term 2
	h := newHarness(t, "n1", []string{"n2", "n3"}, d, func(c *Config) { c.CheckQuorum = false })
	for h.n.Status().Role != Candidate {
		h.n.Tick()
	}
	term := h.n.Status().Term
	h.take()
	h.step(Message{Type: MsgVoteReply, From: "n2", To: "n1", Term: term, Granted: true})
	if h.n.Status().Role != Leader {
		t.Fatal("did not become leader with 2 of 3 votes")
	}
	if last, _ := d.Term(3); d.LastIndex() != 3 || last != term {
		t.Fatalf("new leader should append a no-op of its term at 3; log %v", termsOf(d))
	}
	h.take()

	// n2 confirms it holds index 2 (term 2): a majority has it, but it is
	// not from the current term, so it must not be committed.
	h.step(Message{Type: MsgAppendReply, From: "n2", To: "n1", Term: term, Success: true, MatchIndex: 2})
	if c := h.n.Status().Commit; c != 0 {
		t.Fatalf("committed %d by counting an old-term entry", c)
	}
	// n2 now holds the no-op (term 3): committing it commits 1 and 2 too.
	h.step(Message{Type: MsgAppendReply, From: "n2", To: "n1", Term: term, Success: true, MatchIndex: 3})
	if c := h.n.Status().Commit; c != 3 {
		t.Fatalf("commit %d, want 3", c)
	}
}

// A higher term in any message turns a leader into a follower.
func TestHigherTermDeposesLeader(t *testing.T) {
	h := newHarness(t, "n1", []string{"n2", "n3"}, diskWith(1), nil)
	for h.n.Status().Role != Candidate {
		h.n.Tick()
	}
	term := h.n.Status().Term
	h.step(Message{Type: MsgVoteReply, From: "n2", To: "n1", Term: term, Granted: true})
	h.take()
	h.step(Message{Type: MsgAppendReply, From: "n3", To: "n1", Term: term + 5})
	if st := h.n.Status(); st.Role != Follower || st.Term != term+5 {
		t.Fatalf("status %+v, want follower in term %d", st, term+5)
	}
	if _, _, err := h.n.Propose([][]byte{[]byte("x")}); err != ErrNotLeader {
		t.Fatalf("propose after losing leadership: %v", err)
	}
}

// The candidate persists its new term and its own vote before asking.
func TestCampaignPersistsBeforeAsking(t *testing.T) {
	d := diskWith(4)
	h := newHarness(t, "n1", []string{"n2", "n3"}, d, nil)
	for len(h.sent) == 0 {
		h.n.Tick()
	}
	if term, vote := d.HardState(); term != 5 || vote != "n1" {
		t.Fatalf("hard state %d %q when asking for votes, want 5 n1", term, vote)
	}
	for _, m := range h.take() {
		if m.Type != MsgVote || m.Term != 5 {
			t.Fatalf("sent %+v", m)
		}
	}
}

// Election timeouts are random within [E, 2E) ticks, so they differ.
func TestElectionTimeoutIsRandomized(t *testing.T) {
	seen := map[int]bool{}
	for seed := uint64(0); seed < 20; seed++ {
		h := newHarness(t, "n1", []string{"n2", "n3"}, diskWith(0), func(c *Config) { c.Rand = rand.New(rand.NewPCG(seed, 0)) })
		ticks := 0
		for h.n.Status().Role == Follower {
			h.n.Tick()
			ticks++
		}
		if ticks < 10 || ticks >= 20 {
			t.Fatalf("campaigned after %d ticks, want 10..19", ticks)
		}
		seen[ticks] = true
	}
	if len(seen) < 3 {
		t.Fatalf("only %d distinct timeouts over 20 seeds", len(seen))
	}
}
