package store

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/Rohan-Singhh/keel/engine/internal/wal"
)

var fastOpts = Options{WAL: wal.Options{NoSync: true}}

func mustOpenStore(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func mustCommit(t *testing.T, s *Store, e Event) Result {
	t.Helper()
	r, err := s.Commit(e)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return r
}

func TestCommitAndRead(t *testing.T) {
	s := mustOpenStore(t, t.TempDir(), Options{})
	defer s.Close()
	if r := mustCommit(t, s, submit("j1", 1)); r.Err != nil || r.Job.Status != StatusPending {
		t.Fatalf("submit: %+v", r)
	}
	if r := mustCommit(t, s, leaseReq("q", 1, 1000, 2)); len(r.Jobs) != 1 || r.Jobs[0].Attempt != 1 {
		t.Fatalf("lease: %+v", r)
	}
	if r := mustCommit(t, s, ack("j1", 1, 3)); r.Err != nil || r.Job.Status != StatusDone {
		t.Fatalf("ack: %+v", r)
	}
	if r := mustCommit(t, s, ack("ghost", 1, 4)); !errors.Is(r.Err, ErrNotFound) {
		t.Fatalf("unknown ack: %+v", r)
	}
	if j, ok := s.Job("j1"); !ok || j.CompletedAt != 3 {
		t.Fatalf("Job: %+v %v", j, ok)
	}
	if s.Applied() != 4 {
		t.Fatalf("Applied = %d, want 4", s.Applied())
	}
}

func TestReopenEqualsLive(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenStore(t, dir, fastOpts)
	events := randomEvents(1500, 11)
	for _, e := range events {
		mustCommit(t, s, e)
	}
	live := map[string]Job{}
	for _, e := range events {
		if j, ok := s.Job(e.ID); ok {
			live[e.ID] = j
		}
	}
	applied := s.Applied()
	liveState := s.state
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = mustOpenStore(t, dir, fastOpts)
	defer s.Close()
	replayed := map[string]Job{}
	for _, e := range events {
		if j, ok := s.Job(e.ID); ok {
			replayed[e.ID] = j
		}
	}
	if !reflect.DeepEqual(live, replayed) {
		t.Fatal("replayed jobs differ from live jobs")
	}
	// Also the indexes beside the jobs (open jobs per queue, keys).
	if !reflect.DeepEqual(liveState, s.state) {
		t.Fatal("replayed state differs from live state")
	}
	if s.Applied() != applied {
		t.Fatalf("Applied = %d, want %d", s.Applied(), applied)
	}
}

func TestConcurrentCommitOrder(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenStore(t, dir, fastOpts)
	const goroutines, each = 32, 100
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				// One queue per goroutine, so the lease below can only
				// find this goroutine's job.
				queue := fmt.Sprintf("g%d", g)
				id := fmt.Sprintf("g%d-%d", g, i)
				if r, err := s.Commit(submitTo(queue, id, 1)); err != nil || r.Err != nil {
					t.Errorf("submit %s: %v %v", id, err, r.Err)
					return
				}
				// The submit was applied before Commit returned, so this
				// lease must find the job.
				r, err := s.Commit(leaseReq(queue, 1, 1000, 2))
				if err != nil || len(r.Jobs) != 1 || r.Jobs[0].ID != id {
					t.Errorf("lease %s: %v %+v", id, err, r)
					return
				}
				if r, err := s.Commit(ack(id, 1, 3)); err != nil || r.Err != nil {
					t.Errorf("ack %s: %v %v", id, err, r.Err)
					return
				}
			}
		}()
	}
	wg.Wait()
	want := map[JobStatus]int{StatusDone: goroutines * each}
	if got := s.Counts(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Counts = %v, want %v", got, want)
	}
	s.Close()
	s = mustOpenStore(t, dir, fastOpts)
	defer s.Close()
	if got := s.Counts(); !reflect.DeepEqual(got, want) {
		t.Fatalf("after reopen Counts = %v, want %v", got, want)
	}
}

// Review fix: live state must hold exactly the bytes the log holds, even
// when the caller's payload is not compact JSON or is changed afterwards.
func TestLiveEqualsReplayForAnyPayload(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenStore(t, dir, fastOpts)
	payload := []byte(`{ "a" : "<b>" }`)
	e := submit("j1", 1)
	e.Payload = payload
	mustCommit(t, s, e)
	payload[3] = 'X' // caller reuses its buffer
	live, _ := s.Job("j1")
	s.Close()

	s = mustOpenStore(t, dir, fastOpts)
	defer s.Close()
	replayed, _ := s.Job("j1")
	if !reflect.DeepEqual(live, replayed) {
		t.Fatalf("live payload %s, replayed %s", live.Payload, replayed.Payload)
	}
}

// Review fix: a Job handed to a caller must not share memory with state.
func TestJobCopyIsIndependent(t *testing.T) {
	s := mustOpenStore(t, t.TempDir(), fastOpts)
	defer s.Close()
	r := mustCommit(t, s, submit("j1", 1))
	r.Job.Payload[0] = 'X'
	j, _ := s.Job("j1")
	j.Payload[1] = 'Y'
	if again, _ := s.Job("j1"); string(again.Payload) != `{"n":1}` {
		t.Fatalf("stored payload changed to %s", again.Payload)
	}
}

func TestOpenRejectsUnknownEventType(t *testing.T) {
	dir := t.TempDir()
	l, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]byte(`{"t":"job_teleported","id":"x"}`)); err != nil {
		t.Fatal(err)
	}
	l.Close()
	if _, err := Open(dir, Options{}); err == nil || !strings.Contains(err.Error(), "index 1") {
		t.Fatalf("err = %v, want an error naming index 1", err)
	}
}

func TestOpenRejectsBadEvent(t *testing.T) {
	dir := t.TempDir()
	l, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("not json")); err != nil {
		t.Fatal(err)
	}
	l.Close()

	_, err = Open(dir, Options{})
	if err == nil || !strings.Contains(err.Error(), "index 1") {
		t.Fatalf("err = %v, want an error naming index 1", err)
	}
}

// A workflow stopped mid-run (one step done, sleeping) is rebuilt by replay
// and carries on from where it was: the timer is still set and fires.
func TestWorkflowContinuesAfterReopen(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenStore(t, dir, fastOpts)
	mustCommit(t, s, startWF("W", 0, task("a", "q"), sleepStep(100), task("b", "q")))
	l := mustCommit(t, s, leaseReq("q", 1, 1000, 1))
	mustCommit(t, s, ackWith(l.Jobs[0].ID, 1, `{"a":1}`, 2))
	s.Close()

	s = mustOpenStore(t, dir, fastOpts)
	defer s.Close()
	w, ok := s.Workflow("W")
	if !ok || w.Current != 1 || w.Steps[1].Status != StepSleeping {
		t.Fatalf("after reopen: %+v", w)
	}
	if at, ok := s.NextTimer(); !ok || at != 102 {
		t.Fatalf("NextTimer = %d %v, want 102", at, ok)
	}
	if r := mustCommit(t, s, fire(102)); len(r.Created) != 1 || r.Created[0].ID != "W-s2" {
		t.Fatalf("fire after reopen: %+v", r)
	}
	if c := s.WorkflowCounts(); c[WorkflowRunning] != 1 {
		t.Fatalf("counts %v", c)
	}
}

// Review fix: a leader whose clock is behind the last one's stamped events
// with earlier times than state already held, so leases, retries and
// timers it set ran on a clock that had jumped back. A commit is never
// stamped earlier than the latest time applied, on this node or replayed
// from the log; times derived from the caller's clock (available_at,
// retry_at) move with it, so delays keep their length.
func TestCommitNeverStampsEarlierThanApplied(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenStore(t, dir, fastOpts)
	mustCommit(t, s, submit("j1", 1000))

	late := submit("j2", 500) // a clock 500 ms behind
	late.AvailableAt = 700    // a 200 ms delay on that clock
	r := mustCommit(t, s, late)
	if r.Job.SubmittedAt != 1000 || r.Job.AvailableAt != 1200 {
		t.Fatalf("j2 stamped at %d, available at %d; want 1000 and 1200", r.Job.SubmittedAt, r.Job.AvailableAt)
	}
	s.Close()

	// The floor survives a restart: it is rebuilt by replay.
	s = mustOpenStore(t, dir, fastOpts)
	defer s.Close()
	if r := mustCommit(t, s, submit("j3", 400)); r.Job.SubmittedAt != 1000 {
		t.Fatalf("after reopen, j3 stamped at %d, want 1000", r.Job.SubmittedAt)
	}
	// A clock ahead is used as it is.
	if r := mustCommit(t, s, submit("j4", 5000)); r.Job.SubmittedAt != 5000 {
		t.Fatalf("j4 stamped at %d, want 5000", r.Job.SubmittedAt)
	}
}
