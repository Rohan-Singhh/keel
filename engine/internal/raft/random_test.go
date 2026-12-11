package raft

import (
	"fmt"
	"slices"
	"testing"
)

// randomSeeds is the fixed list of schedules TestRandomSchedules runs. A
// fixed list keeps the test deterministic; a failure names its seed, and
// rerunning that seed replays the exact run.
func randomSeeds() []uint64 {
	n := 400
	if testing.Short() {
		n = 50
	}
	seeds := make([]uint64, n)
	for i := range seeds {
		seeds[i] = uint64(1000 + i*7919)
	}
	return seeds
}

// TestRandomSchedules is the core safety test. Each seed runs a schedule
// of random message loss and delay, partitions, crashes and restarts,
// with proposals throughout. The harness checks election safety, leader
// completeness and state machine safety on every step. At the end the
// network is healed, every node restarted, and the cluster left to settle;
// then every node must have applied the same entries, and every proposal a
// leader acknowledged (applied while still leading its term) must be among
// them. Committed entries are never lost.
func TestRandomSchedules(t *testing.T) {
	for _, seed := range randomSeeds() {
		t.Run(fmt.Sprint(seed), func(t *testing.T) { runRandomSchedule(t, seed) })
	}
}

func runRandomSchedule(t *testing.T, seed uint64) {
	s := newSim(t, seed, 3, func(c *Config) {
		c.MaxAppendEntries = 8 // small, so catch-up takes many rounds
	})
	s.drop = s.rng.Float64() * 0.25
	s.maxDelay = s.rng.IntN(4)
	next := 0

	for i := 0; i < 1500; i++ {
		switch r := s.rng.IntN(100); {
		case r < 25:
			if l := s.leader(); l != "" {
				for k := s.rng.IntN(3) + 1; k > 0; k-- {
					s.propose(l, fmt.Sprintf("s%d-%d", seed, next))
					next++
				}
			}
		case r < 27:
			s.crash(s.ids[s.rng.IntN(len(s.ids))])
		case r < 31:
			s.restart(s.ids[s.rng.IntN(len(s.ids))])
		case r < 33:
			k := s.rng.IntN(len(s.ids))
			s.split(s.ids[k : k+1]) // one node alone
		case r < 34:
			s.split(s.ids[:2])
		case r < 37:
			s.heal()
		}
		s.step()
		if i%100 == 0 {
			s.checkLogMatching()
		}
	}

	drop, delay := s.drop, s.maxDelay
	s.heal()
	s.drop, s.maxDelay = 0, 0
	for _, id := range s.ids {
		s.restart(id)
	}
	s.settle(2000)
	s.checkLogMatching()

	final := s.appliedData(s.ids[0])
	for _, id := range s.ids[1:] {
		if got := s.appliedData(id); !slices.Equal(got, final) {
			t.Fatalf("%s applied %d entries, %s applied %d", id, len(got), s.ids[0], len(final))
		}
	}
	have := map[string]bool{}
	for _, d := range final {
		have[d] = true
	}
	for _, e := range s.acked {
		if !have[string(e.Data)] {
			t.Fatalf("acknowledged entry %q (index %d, term %d) is lost", e.Data, e.Index, e.Term)
		}
	}
	t.Logf("drop %.2f delay %d: %d terms with a leader, %d proposals, %d acknowledged, %d applied", drop, delay, len(s.leaders), next, len(s.acked), len(final))
}
