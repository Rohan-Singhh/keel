package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

func submit(id string, at int64) Event {
	return Event{Type: EventJobSubmitted, ID: id, Queue: "q", Payload: json.RawMessage(`{"n":1}`), At: at}
}

func complete(id string, at int64) Event {
	return Event{Type: EventJobCompleted, ID: id, At: at}
}

func TestEventRoundTrip(t *testing.T) {
	e := submit("abc", 42)
	b, err := e.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeEvent(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, e) {
		t.Fatalf("got %+v, want %+v", got, e)
	}
	if _, err := DecodeEvent([]byte(`{"t":"nope","id":"x"}`)); err == nil {
		t.Fatal("unknown type accepted")
	}
	if _, err := DecodeEvent([]byte(`{"t":"job_completed","id":""}`)); err == nil {
		t.Fatal("empty id accepted")
	}
	if _, err := DecodeEvent([]byte(`not json`)); err == nil {
		t.Fatal("bad json accepted")
	}
}

func TestNewIDUniqueAndSortable(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 10000; i++ {
		id := NewID()
		if len(id) != 32 || seen[id] {
			t.Fatalf("bad or duplicate id %q", id)
		}
		seen[id] = true
	}
	a := NewID()
	time.Sleep(2 * time.Millisecond)
	if b := NewID(); b <= a {
		t.Fatalf("later id %q sorts before %q", b, a)
	}
}

func TestApplySubmitThenComplete(t *testing.T) {
	s := NewState()
	if r := s.Apply(submit("j1", 10)); r.Err != nil || r.Job.Status != StatusPending {
		t.Fatalf("submit: %+v", r)
	}
	r := s.Apply(complete("j1", 20))
	if r.Err != nil || r.Job.Status != StatusDone || r.Job.CompletedAt != 20 || r.Job.SubmittedAt != 10 {
		t.Fatalf("complete: %+v", r)
	}
	if j, ok := s.Job("j1"); !ok || j.Status != StatusDone {
		t.Fatalf("Job: %+v %v", j, ok)
	}
}

func TestApplyCompleteUnknown(t *testing.T) {
	s := NewState()
	if r := s.Apply(complete("missing", 1)); !errors.Is(r.Err, ErrNotFound) {
		t.Fatalf("err = %v", r.Err)
	}
	if s.Len() != 0 {
		t.Fatalf("Len = %d", s.Len())
	}
}

func TestApplyDuplicateSubmit(t *testing.T) {
	s := NewState()
	s.Apply(submit("j1", 10))
	dup := submit("j1", 99)
	dup.Queue = "other"
	if r := s.Apply(dup); !errors.Is(r.Err, ErrDuplicateID) {
		t.Fatalf("err = %v", r.Err)
	}
	if j, _ := s.Job("j1"); j.Queue != "q" || j.SubmittedAt != 10 {
		t.Fatalf("first job changed: %+v", j)
	}
}

func TestApplyCompleteTwice(t *testing.T) {
	s := NewState()
	s.Apply(submit("j1", 10))
	s.Apply(complete("j1", 20))
	if r := s.Apply(complete("j1", 30)); r.Err != nil || r.Job.CompletedAt != 20 {
		t.Fatalf("second complete: %+v", r)
	}
}

// randomEvents makes a fixed pseudo-random mix of submits and completes,
// including completes of unknown ids and duplicate submits.
func randomEvents(n int, seed int64) []Event {
	rng := rand.New(rand.NewSource(seed))
	var events []Event
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("j%d", rng.Intn(n/3+1))
		if rng.Intn(2) == 0 {
			events = append(events, submit(id, int64(i)))
		} else {
			events = append(events, complete(id, int64(i)))
		}
	}
	return events
}

func TestApplyDeterministic(t *testing.T) {
	events := randomEvents(1000, 7)
	a, b := NewState(), NewState()
	for _, e := range events {
		ra, rb := a.Apply(e), b.Apply(e)
		if !reflect.DeepEqual(ra, rb) {
			t.Fatalf("results differ: %+v vs %+v", ra, rb)
		}
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatal("states differ after same events")
	}
	counts := a.Counts()
	if counts[StatusPending]+counts[StatusDone] != a.Len() {
		t.Fatalf("counts %v do not add up to %d", counts, a.Len())
	}
}
