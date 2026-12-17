package store

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// fakeLog stands in for a Raft host: Propose "commits" at once, at the next
// index, and applies through ApplyEntry like the host's apply loop.
type fakeLog struct {
	mu    sync.Mutex
	s     *Store
	last  uint64
	fail  error
	saved [][]byte
}

func (f *fakeLog) Propose(_ context.Context, data []byte) (any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	f.last++
	f.saved = append(f.saved, data)
	return f.s.ApplyEntry(f.last, data), nil
}

func (f *fakeLog) LastIndex() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.last
}

func (f *fakeLog) noop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.last++
	f.saved = append(f.saved, nil) // saved[i] is entry i+1
	f.s.ApplyEntry(f.last, nil)
}

func newReplicated(t *testing.T) (*Store, *fakeLog) {
	s := NewReplicated()
	f := &fakeLog{s: s}
	s.Replicate(f)
	t.Cleanup(func() { s.Close() })
	return s, f
}

func TestReplicatedCommitAppliesThroughTheLog(t *testing.T) {
	s, f := newReplicated(t)
	f.noop() // a leader's first entry
	if r := mustCommit(t, s, submit("j1", 1)); r.Err != nil || r.Job.Status != StatusPending {
		t.Fatalf("submit: %+v", r)
	}
	if r := mustCommit(t, s, ack("ghost", 1, 2)); !errors.Is(r.Err, ErrNotFound) {
		t.Fatalf("unknown ack: %+v", r)
	}
	if s.Applied() != 3 || s.LastIndex() != 3 {
		t.Fatalf("Applied %d LastIndex %d, want 3 3", s.Applied(), s.LastIndex())
	}
	if _, ok := s.Job("j1"); !ok {
		t.Fatal("job not in state")
	}
}

// A follower's store applies entries it never proposed, in order; the
// result is the same state.
func TestReplicatedFollowerAppliesSameState(t *testing.T) {
	leader, f := newReplicated(t)
	mustCommit(t, leader, submit("j1", 1))
	mustCommit(t, leader, leaseReq("q", 1, 1000, 2))
	mustCommit(t, leader, ack("j1", 1, 3))

	follower := NewReplicated()
	defer follower.Close()
	for i, data := range f.saved {
		follower.ApplyEntry(uint64(i+1), data)
	}
	lj, _ := leader.Job("j1")
	fj, ok := follower.Job("j1")
	if !ok || fj.Status != StatusDone || fj.CompletedAt != lj.CompletedAt {
		t.Fatalf("follower job %+v, leader job %+v", fj, lj)
	}
}

// A leader's no-op advances the applied index but is not an event: no
// subscriber hears about it.
func TestReplicatedNoopIsNotPublished(t *testing.T) {
	s, f := newReplicated(t)
	sub := s.Subscribe(8)
	f.noop()
	mustCommit(t, s, submit("j1", 1))
	c := <-sub.C
	if c.Index != 2 || c.Event.Type != EventJobSubmitted {
		t.Fatalf("first change %+v, want the submit at index 2", c)
	}
	if s.Applied() != 2 {
		t.Fatalf("Applied %d", s.Applied())
	}
}

// A failed proposal is a failed commit: the caller must not acknowledge.
func TestReplicatedProposeErrorIsCommitError(t *testing.T) {
	s, f := newReplicated(t)
	boom := errors.New("leadership lost")
	f.fail = boom
	if _, err := s.Commit(submit("j1", 1)); !errors.Is(err, boom) {
		t.Fatalf("Commit = %v, want the propose error", err)
	}
}

// An entry that does not decode changes nothing, on every node alike, and
// is reported in its Result.
func TestReplicatedBadEntryChangesNothing(t *testing.T) {
	s, _ := newReplicated(t)
	v := s.ApplyEntry(1, []byte("{not an event"))
	r, ok := v.(Result)
	if !ok || r.Err == nil {
		t.Fatalf("ApplyEntry of garbage = %#v", v)
	}
	if s.Applied() != 1 {
		t.Fatalf("Applied %d; a bad entry must still advance it", s.Applied())
	}
}

func TestReplicatedCommitAfterClose(t *testing.T) {
	s, _ := newReplicated(t)
	s.Close()
	if _, err := s.Commit(submit("j1", 1)); err == nil {
		t.Fatal("Commit after Close must fail")
	}
}

// Review fix: a new leader whose clock is ahead used to read every lease
// the old leader granted as expired, and hand those jobs to a second worker
// while the first was still running them. The first event after a
// leader's no-op now renews every live lease on the new leader's clock, on
// every node alike, before that event's own rules run.
func TestNewTermRenewsLeasesOnTheNewLeadersClock(t *testing.T) {
	s, f := newReplicated(t)
	f.noop()
	mustCommit(t, s, submit("j1", 1000))
	mustCommit(t, s, leaseReq("q", 1, 5000, 1000)) // until 6000 on the old clock

	f.noop() // a new leader, its clock 20 s ahead
	if r := mustCommit(t, s, leaseReq("q", 1, 5000, 21000)); len(r.Jobs) != 0 {
		t.Fatalf("new leader handed out a job still leased: %+v", r.Jobs)
	}
	j, _ := s.Job("j1")
	if j.Attempt != 1 || j.LeaseUntil != 26000 {
		t.Fatalf("j1 after the new term: attempt %d, lease until %d; want 1 and 26000", j.Attempt, j.LeaseUntil)
	}
	// The first worker still holds it.
	if r := mustCommit(t, s, heartbeat("j1", 1, 5000, 21500)); r.Err != nil {
		t.Fatalf("heartbeat of the first worker: %v", r.Err)
	}
	// Only once: a later event of the same term does not renew again.
	if r := mustCommit(t, s, leaseReq("q", 1, 5000, 40000)); len(r.Jobs) != 1 || r.Jobs[0].Attempt != 2 {
		t.Fatalf("lease after the renewed lease ran out: %+v", r.Jobs)
	}

	// A follower replaying the same entries reaches the same state.
	follower := NewReplicated()
	defer follower.Close()
	for i, data := range f.saved {
		follower.ApplyEntry(uint64(i+1), data)
	}
	lj, _ := s.Job("j1")
	fj, _ := follower.Job("j1")
	if lj.Attempt != fj.Attempt || lj.LeaseUntil != fj.LeaseUntil {
		t.Fatalf("follower %+v, leader %+v", fj, lj)
	}
}
