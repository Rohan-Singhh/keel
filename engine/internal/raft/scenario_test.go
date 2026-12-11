package raft

import (
	"fmt"
	"slices"
	"testing"
)

func TestElectsExactlyOneLeader(t *testing.T) {
	s := newSim(t, 1, 3, nil)
	l := s.electLeader()
	s.run(50) // heartbeats keep it in place
	if s.leader() != l {
		t.Fatalf("leader moved from %s to %s with nothing wrong", l, s.leader())
	}
	term := s.status(l).Term
	for _, id := range s.ids {
		st := s.status(id)
		if id != l && (st.Role != Follower || st.Leader != l || st.Term != term) {
			t.Fatalf("%s: %+v, want follower of %s in term %d", id, st, l, term)
		}
	}
}

// Election safety under bad networks: the harness fails the test the
// moment two nodes lead one term. Many seeds, lossy and slow links.
func TestElectionSafetyManySeeds(t *testing.T) {
	for seed := uint64(1); seed <= 200; seed++ {
		s := newSim(t, seed, 3, nil)
		s.drop, s.maxDelay = 0.2, 4
		for i := 0; i < 600; i++ {
			s.step()
			if i%97 == 0 {
				if l := s.leader(); l != "" && s.rng.IntN(2) == 0 {
					s.crash(l)
				}
			}
			if i%53 == 0 {
				for _, id := range s.ids {
					s.restart(id)
				}
			}
		}
	}
}

func TestNewLeaderAfterLeaderLoss(t *testing.T) {
	s := newSim(t, 2, 3, nil)
	old := s.electLeader()
	oldTerm := s.status(old).Term
	for i := 0; i < 5; i++ {
		s.mustPropose(old, fmt.Sprintf("a%d", i))
	}
	s.settle(200)
	s.crash(old)

	s.runUntil(200, "a new leader", func() bool { l := s.leader(); return l != "" && l != old })
	nl := s.leader()
	if st := s.status(nl); st.Term <= oldTerm {
		t.Fatalf("new leader's term %d, want above %d", st.Term, oldTerm)
	}
	s.mustPropose(nl, "b0")
	s.runUntil(200, "b0 applied on both live nodes", func() bool {
		for _, id := range s.ids {
			if id != old && !slices.Contains(s.appliedData(id), "b0") {
				return false
			}
		}
		return true
	})
	for _, id := range s.ids {
		if id != old && fmt.Sprint(s.appliedData(id)) != "[a0 a1 a2 a3 a4 b0]" {
			t.Fatalf("%s applied %v", id, s.appliedData(id))
		}
	}
}

func TestLaggingFollowerCatchesUp(t *testing.T) {
	s := newSim(t, 3, 3, nil)
	l := s.electLeader()
	var lag string
	for _, id := range s.ids {
		if id != l {
			lag = id
			break
		}
	}
	s.crash(lag)
	// Far more than one append can carry (MaxAppendEntries), so catching up
	// takes many rounds of reject, rewind and send.
	for i := 0; i < 1000; i++ {
		s.mustPropose(l, fmt.Sprintf("e%d", i))
		if i%50 == 0 {
			s.step()
		}
	}
	s.runUntil(300, "the two live nodes to commit everything", func() bool { return s.status(l).Commit == s.disk[l].LastIndex() })
	if s.disk[lag].LastIndex() != 0 {
		t.Fatal("the crashed follower should have nothing yet")
	}

	s.restart(lag)
	s.settle(500)
	if got, want := s.appliedData(lag), s.appliedData(l); !slices.Equal(got, want) || len(got) != 1000 {
		t.Fatalf("follower applied %d entries, leader %d", len(got), len(want))
	}
	s.checkLogMatching()
}

// A leader cut off from the others keeps appending entries nobody else
// sees (check quorum off, so it stays leader). The others elect a new
// leader and commit different entries at the same indexes. When the
// network heals, the old leader sees the higher term, steps down, and its
// conflicting entries are truncated and replaced (§5.3).
func TestConflictingEntriesAreOverwritten(t *testing.T) {
	s := newSim(t, 4, 3, func(c *Config) { c.CheckQuorum = false })
	old := s.electLeader()
	s.mustPropose(old, "shared")
	s.settle(200)
	oldTerm := s.status(old).Term

	s.isolate(old)
	for i := 0; i < 20; i++ {
		s.mustPropose(old, fmt.Sprintf("lost%d", i))
	}
	s.runUntil(300, "a leader among the other two", func() bool {
		l := s.leader()
		return l != "" && l != old && s.status(l).Term > oldTerm
	})
	nl := s.leader()
	for i := 0; i < 5; i++ {
		s.mustPropose(nl, fmt.Sprintf("kept%d", i))
	}
	s.run(50)
	if s.status(old).Role != Leader || s.status(old).Commit >= s.disk[old].LastIndex() {
		t.Fatalf("cut-off old leader: %+v; it must still think it leads and must not commit its new entries", s.status(old))
	}

	s.heal()
	s.settle(500)
	if s.status(old).Role == Leader {
		t.Fatal("old leader did not step down")
	}
	want := []string{"shared", "kept0", "kept1", "kept2", "kept3", "kept4"}
	for _, id := range s.ids {
		if got := s.appliedData(id); !slices.Equal(got, want) {
			t.Fatalf("%s applied %v, want %v", id, got, want)
		}
	}
	s.checkLogMatching()
	for _, e := range s.acked {
		if len(e.Data) >= 4 && string(e.Data[:4]) == "lost" {
			t.Fatalf("an entry from the cut-off leader was acknowledged: %s", e.Data)
		}
	}
}

// The partitioned old leader cannot commit anything, and steps down as
// soon as it hears the higher term (check quorum off: this is the paper's
// own mechanism, §5.1).
func TestPartitionedOldLeaderCannotCommitAndStepsDownOnHigherTerm(t *testing.T) {
	s := newSim(t, 5, 3, func(c *Config) { c.CheckQuorum = false })
	old := s.electLeader()
	s.settle(100)
	commitBefore := s.status(old).Commit
	s.isolate(old)
	for i := 0; i < 10; i++ {
		s.mustPropose(old, fmt.Sprintf("x%d", i))
	}
	s.run(300)
	if st := s.status(old); st.Commit != commitBefore || st.Role != Leader {
		t.Fatalf("isolated old leader: %+v (commit was %d)", st, commitBefore)
	}
	nl := s.leader()
	if nl == old || nl == "" {
		t.Fatalf("the majority side should have its own leader, got %q", nl)
	}
	newTerm := s.status(nl).Term

	s.heal()
	s.runUntil(50, "the old leader to step down", func() bool { return s.status(old).Role != Leader })
	if st := s.status(old); st.Term < newTerm {
		t.Fatalf("old leader stepped down into term %d, want at least %d", st.Term, newTerm)
	}
}

// With check quorum on, a leader that cannot hear a majority steps down on
// its own, in the same term, within about one election timeout.
func TestCheckQuorumStepsDownWithoutMajority(t *testing.T) {
	s := newSim(t, 6, 3, nil)
	old := s.electLeader()
	term := s.status(old).Term
	s.isolate(old)
	s.runUntil(25, "the cut-off leader to step down", func() bool { return s.status(old).Role != Leader })
	if st := s.status(old); st.Term != term && st.Role == Candidate {
		// It may already have timed out and campaigned; that is fine, but
		// it must never have led again.
		if s.leaders[st.Term] == old {
			t.Fatalf("cut-off node led term %d", st.Term)
		}
	}
	if _, err := s.propose(old, "refused"); err != ErrNotLeader {
		t.Fatalf("propose to a stepped-down leader: %v, want ErrNotLeader", err)
	}
}

// With only one of three nodes alive nothing is committed, ever; once a
// second node is back, writes commit again.
func TestNoMajorityNoCommit(t *testing.T) {
	s := newSim(t, 7, 3, func(c *Config) { c.CheckQuorum = false })
	l := s.electLeader()
	s.settle(100)
	commit := s.status(l).Commit
	var others []string
	for _, id := range s.ids {
		if id != l {
			others = append(others, id)
			s.crash(id)
		}
	}
	for i := 0; i < 5; i++ {
		s.mustPropose(l, fmt.Sprintf("alone%d", i))
	}
	s.run(500)
	if s.status(l).Commit != commit {
		t.Fatalf("committed without a majority: %d -> %d", commit, s.status(l).Commit)
	}

	s.restart(others[0])
	s.runUntil(300, "a commit with two nodes", func() bool { return s.status(l).Commit > commit })
}

// A lone node never becomes leader.
func TestLoneNodeNeverLeads(t *testing.T) {
	s := newSim(t, 8, 3, nil)
	s.crash("n2")
	s.crash("n3")
	s.run(500)
	if st := s.status("n1"); st.Role == Leader {
		t.Fatalf("n1 leads alone: %+v", st)
	}
}
