package raft

// The simulation: three (or more) Nodes, a fake network and a fake clock,
// all driven by one goroutine from one seeded random source. The same
// seed always gives the same run, so a failing seed can be replayed.
//
// One simulated step:
//  1. deliver every message whose delivery time has come, in random order
//     (a message to a crashed node, or across a cut link, is lost);
//  2. tick every live node once;
//  3. apply what each node has committed, and check the invariants.
//
// Invariants checked on every step (Raft paper, Figure 3):
//   - Election safety: at most one leader per term, ever.
//   - Leader completeness: a node that becomes leader holds every entry
//     anyone has applied (applied implies committed).
//   - State machine safety: every node applies the same entry at a given
//     index.
// Log matching is checked by checkLogMatching, every few steps and at the
// end.

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"
)

type simMsg struct {
	m  Message
	at int // step at which it is delivered
}

type sim struct {
	t    testing.TB
	rng  *rand.Rand
	ids  []string
	cfg  func(id string) Config // base config per node (Storage, Send and Rand are filled in)
	node map[string]*Node       // nil while crashed
	disk map[string]Storage     // survives crashes, like a disk

	now      int
	inflight []simMsg
	drop     float64 // chance a message is lost
	maxDelay int     // messages take 0..maxDelay steps
	cut      map[[2]string]bool

	applied   map[string]uint64 // per node, this incarnation
	committed map[uint64]Entry  // every entry anyone applied, by index
	leaders   map[uint64]string // term -> the one node that led it
	wasLeader map[string]uint64 // node -> last term we saw it lead (to check completeness once per term)

	proposed map[uint64]Entry // index -> what a leader proposed there (latest)
	acked    []Entry          // proposals whose proposer applied them: "the client got ok"
}

func newSim(t testing.TB, seed uint64, n int, mutate func(*Config)) *sim {
	return newSimOn(t, seed, n, mutate, func(string) Storage { return NewMemStorage() })
}

// newSimOn is newSim with each node's storage made by newDisk (the real
// WALStorage, for example).
func newSimOn(t testing.TB, seed uint64, n int, mutate func(*Config), newDisk func(id string) Storage) *sim {
	s := &sim{
		t: t, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		node: map[string]*Node{}, disk: map[string]Storage{}, cut: map[[2]string]bool{},
		applied: map[string]uint64{}, committed: map[uint64]Entry{}, leaders: map[uint64]string{},
		wasLeader: map[string]uint64{}, proposed: map[uint64]Entry{},
	}
	for i := 1; i <= n; i++ {
		s.ids = append(s.ids, fmt.Sprintf("n%d", i))
	}
	s.cfg = func(id string) Config {
		var peers []string
		for _, p := range s.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		c := Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, CheckQuorum: true}
		if mutate != nil {
			mutate(&c)
		}
		return c
	}
	for _, id := range s.ids {
		s.disk[id] = newDisk(id)
		s.start(id)
	}
	return s
}

// start creates the node on its disk (first start or restart after a crash).
func (s *sim) start(id string) {
	c := s.cfg(id)
	c.Storage = s.disk[id]
	c.Rand = rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64()))
	c.Send = func(m Message) { s.send(m) }
	nd, err := NewNode(c)
	if err != nil {
		s.t.Fatalf("NewNode(%s): %v", id, err)
	}
	s.node[id] = nd
	s.applied[id] = 0 // the commit index is volatile: applying starts over
}

func (s *sim) crash(id string) { s.node[id] = nil }

func (s *sim) restart(id string) {
	if s.node[id] == nil {
		s.start(id)
	}
}

func (s *sim) send(m Message) {
	if s.cut[[2]string{m.From, m.To}] || s.rng.Float64() < s.drop {
		return
	}
	delay := 0
	if s.maxDelay > 0 {
		delay = s.rng.IntN(s.maxDelay + 1)
	}
	// Copy entries: the receiver must not share the sender's slices.
	m.Entries = append([]Entry(nil), m.Entries...)
	s.inflight = append(s.inflight, simMsg{m: m, at: s.now + delay})
}

// isolate cuts every link between id and the others, both ways.
func (s *sim) isolate(id string) {
	for _, p := range s.ids {
		if p != id {
			s.cut[[2]string{id, p}] = true
			s.cut[[2]string{p, id}] = true
		}
	}
}

// split cuts the nodes into two groups that cannot talk to each other.
func (s *sim) split(a []string) {
	in := map[string]bool{}
	for _, id := range a {
		in[id] = true
	}
	for _, x := range s.ids {
		for _, y := range s.ids {
			if in[x] != in[y] {
				s.cut[[2]string{x, y}] = true
			}
		}
	}
}

func (s *sim) heal() { s.cut = map[[2]string]bool{} }

// step runs one simulated step (see the top of the file).
func (s *sim) step() {
	s.t.Helper()
	var due, later []simMsg
	for _, im := range s.inflight {
		if im.at <= s.now {
			due = append(due, im)
		} else {
			later = append(later, im)
		}
	}
	s.inflight = later
	s.rng.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	for _, im := range due {
		nd := s.node[im.m.To]
		if nd == nil || s.cut[[2]string{im.m.From, im.m.To}] {
			continue
		}
		if err := nd.Step(im.m); err != nil {
			s.t.Fatalf("step %d: %s.Step(%+v): %v", s.now, im.m.To, im.m, err)
		}
		s.check()
	}
	for _, id := range s.ids {
		if nd := s.node[id]; nd != nil {
			if err := nd.Tick(); err != nil {
				s.t.Fatalf("step %d: %s.Tick: %v", s.now, id, err)
			}
		}
	}
	s.check()
	s.now++
}

func (s *sim) run(steps int) {
	s.t.Helper()
	for i := 0; i < steps; i++ {
		s.step()
	}
}

// runUntil steps until cond holds, or fails after max steps.
func (s *sim) runUntil(max int, what string, cond func() bool) {
	s.t.Helper()
	for i := 0; i < max; i++ {
		if cond() {
			return
		}
		s.step()
	}
	if !cond() {
		s.t.Fatalf("step %d: %s did not happen within %d steps", s.now, what, max)
	}
}

// check applies newly committed entries and checks the invariants.
func (s *sim) check() {
	s.t.Helper()
	for _, id := range s.ids {
		nd := s.node[id]
		if nd == nil {
			continue
		}
		st := nd.Status()
		if st.Role == Leader {
			if other, ok := s.leaders[st.Term]; ok && other != id {
				s.t.Fatalf("step %d: election safety: %s and %s both lead term %d", s.now, other, id, st.Term)
			}
			s.leaders[st.Term] = id
			if s.wasLeader[id] != st.Term {
				s.wasLeader[id] = st.Term
				s.checkCompleteness(id)
			}
		}
		for s.applied[id] < st.Commit {
			i := s.applied[id] + 1
			es, err := s.disk[id].Entries(i, i)
			if err != nil {
				s.t.Fatalf("%s: entry %d below commit %d: %v", id, i, st.Commit, err)
			}
			e := es[0]
			if prev, ok := s.committed[i]; ok && (prev.Term != e.Term || !bytes.Equal(prev.Data, e.Data)) {
				s.t.Fatalf("step %d: state machine safety: %s applied %v at %d, someone applied %v", s.now, id, e, i, prev)
			}
			s.committed[i] = e
			if p, ok := s.proposed[i]; ok && p.Term == e.Term && bytes.Equal(p.Data, e.Data) && st.Role == Leader && st.Term == e.Term {
				s.acked = append(s.acked, e)
				delete(s.proposed, i)
			}
			s.applied[id] = i
		}
	}
}

// checkCompleteness: a new leader's log holds every committed entry
// (§5.4.1, Leader Completeness).
func (s *sim) checkCompleteness(id string) {
	s.t.Helper()
	d := s.disk[id]
	for i, e := range s.committed {
		if i > d.LastIndex() {
			s.t.Fatalf("step %d: leader completeness: new leader %s lacks committed entry %d", s.now, id, i)
		}
		got, _ := d.Entries(i, i)
		if got[0].Term != e.Term || !bytes.Equal(got[0].Data, e.Data) {
			s.t.Fatalf("step %d: leader completeness: new leader %s has %v at %d, committed %v", s.now, id, got[0], i, e)
		}
	}
}

// checkLogMatching: if two logs hold an entry with the same index and
// term, they are identical up to and including it (§5.3).
func (s *sim) checkLogMatching() {
	s.t.Helper()
	for a := 0; a < len(s.ids); a++ {
		for b := a + 1; b < len(s.ids); b++ {
			da, db := s.disk[s.ids[a]], s.disk[s.ids[b]]
			n := min(da.LastIndex(), db.LastIndex())
			// Find the highest index where the terms agree; everything at
			// or below it must be equal.
			agree := uint64(0)
			for i := n; i >= 1; i-- {
				ta, _ := da.Term(i)
				tb, _ := db.Term(i)
				if ta == tb {
					agree = i
					break
				}
			}
			if agree == 0 {
				continue
			}
			ea, _ := da.Entries(1, agree)
			eb, _ := db.Entries(1, agree)
			for i := range ea {
				if ea[i].Term != eb[i].Term || !bytes.Equal(ea[i].Data, eb[i].Data) {
					s.t.Fatalf("step %d: log matching: %s and %s agree at %d but differ at %d", s.now, s.ids[a], s.ids[b], agree, i+1)
				}
			}
		}
	}
}

// leader returns the live node that believes it leads the highest term,
// or "" if none.
func (s *sim) leader() string {
	best, bestTerm := "", uint64(0)
	for _, id := range s.ids {
		if nd := s.node[id]; nd != nil {
			if st := nd.Status(); st.Role == Leader && st.Term >= bestTerm {
				best, bestTerm = id, st.Term
			}
		}
	}
	return best
}

func (s *sim) status(id string) Status { return s.node[id].Status() }

// propose asks id to propose data; it must be the leader.
func (s *sim) propose(id string, data string) (uint64, error) {
	first, term, err := s.node[id].Propose([][]byte{[]byte(data)})
	if err == nil {
		s.proposed[first] = Entry{Index: first, Term: term, Data: []byte(data)}
	}
	return first, err
}

func (s *sim) mustPropose(id, data string) uint64 {
	s.t.Helper()
	i, err := s.propose(id, data)
	if err != nil {
		s.t.Fatalf("propose to %s: %v", id, err)
	}
	return i
}

// appliedData is what node id has applied so far, no-ops left out.
func (s *sim) appliedData(id string) []string {
	var out []string
	if s.applied[id] == 0 {
		return out
	}
	es, _ := s.disk[id].Entries(1, s.applied[id])
	for _, e := range es {
		if len(e.Data) > 0 {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func (s *sim) electLeader() string {
	s.t.Helper()
	s.runUntil(500, "a leader", func() bool { return s.leader() != "" })
	return s.leader()
}

// settle waits until every live node has applied everything the leader
// committed, and the leader has committed its whole log.
func (s *sim) settle(max int) {
	s.t.Helper()
	s.runUntil(max, "the cluster to settle", func() bool {
		l := s.leader()
		if l == "" {
			return false
		}
		ls := s.status(l)
		if ls.Commit != ls.LastIndex {
			return false
		}
		for _, id := range s.ids {
			if s.node[id] == nil || s.applied[id] != ls.Commit || s.disk[id].LastIndex() != ls.LastIndex {
				return false
			}
		}
		return true
	})
}
