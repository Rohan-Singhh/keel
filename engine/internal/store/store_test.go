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
	if r := mustCommit(t, s, complete("j1", 2)); r.Err != nil || r.Job.Status != StatusDone {
		t.Fatalf("complete: %+v", r)
	}
	if r := mustCommit(t, s, complete("ghost", 3)); !errors.Is(r.Err, ErrNotFound) {
		t.Fatalf("unknown complete: %+v", r)
	}
	if j, ok := s.Job("j1"); !ok || j.CompletedAt != 2 {
		t.Fatalf("Job: %+v %v", j, ok)
	}
	if s.Applied() != 3 {
		t.Fatalf("Applied = %d, want 3", s.Applied())
	}
}

func TestReopenEqualsLive(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenStore(t, dir, fastOpts)
	events := randomEvents(500, 11)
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
				id := fmt.Sprintf("g%d-%d", g, i)
				if r, err := s.Commit(submit(id, 1)); err != nil || r.Err != nil {
					t.Errorf("submit %s: %v %v", id, err, r.Err)
					return
				}
				// The submit was applied before Commit returned, so this
				// complete must find the job.
				if r, err := s.Commit(complete(id, 2)); err != nil || r.Err != nil {
					t.Errorf("complete %s: %v %v", id, err, r.Err)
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
