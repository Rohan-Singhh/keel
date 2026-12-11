package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/wal"
)

// fakeClock is a clock the test moves by hand.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// newTestService opens a store and a service with a fake clock. tick < 0
// turns the ticker off, so the test drives FireDue by hand.
func newTestService(t *testing.T, tick time.Duration) (*Service, *store.Store, *fakeClock) {
	t.Helper()
	st, err := store.Open(t.TempDir(), store.Options{WAL: wal.Options{NoSync: true}})
	if err != nil {
		t.Fatal(err)
	}
	clock := &fakeClock{now: time.UnixMilli(1_000_000)}
	n := 0
	var mu sync.Mutex
	svc := New(st, Options{
		Now:       clock.Now,
		TickEvery: tick,
		NewID: func() string {
			mu.Lock()
			defer mu.Unlock()
			n++
			return fmt.Sprintf("wf%04d", n)
		},
	})
	t.Cleanup(func() {
		svc.Close()
		st.Close()
	})
	return svc, st, clock
}

func task(name, q string) store.StepDef {
	return store.StepDef{Kind: store.StepTask, Name: name, Queue: q}
}

func TestStartValidation(t *testing.T) {
	svc, _, _ := newTestService(t, -1)
	ok := []store.StepDef{task("a", "q")}
	tooMany := make([]store.StepDef, MaxSteps+1)
	for i := range tooMany {
		tooMany[i] = task("a", "q")
	}
	bad := map[string]StartRequest{
		"empty name":         {Name: "", Steps: ok},
		"bad name":           {Name: "has space", Steps: ok},
		"no steps":           {Name: "n"},
		"too many steps":     {Name: "n", Steps: tooMany},
		"unknown kind":       {Name: "n", Steps: []store.StepDef{{Kind: "jump"}}},
		"task without name":  {Name: "n", Steps: []store.StepDef{{Kind: store.StepTask, Queue: "q"}}},
		"task bad queue":     {Name: "n", Steps: []store.StepDef{task("a", "bad queue")}},
		"task bad undo":      {Name: "n", Steps: []store.StepDef{{Kind: store.StepTask, Name: "a", Queue: "q", CompensateQueue: "no/slash"}}},
		"task attempts":      {Name: "n", Steps: []store.StepDef{{Kind: store.StepTask, Name: "a", Queue: "q", MaxAttempts: 101}}},
		"task with ms":       {Name: "n", Steps: []store.StepDef{{Kind: store.StepTask, Name: "a", Queue: "q", Ms: 5}}},
		"sleep zero":         {Name: "n", Steps: []store.StepDef{{Kind: store.StepSleep}}},
		"sleep too long":     {Name: "n", Steps: []store.StepDef{{Kind: store.StepSleep, Ms: queue.MaxDelayMs + 1}}},
		"sleep with queue":   {Name: "n", Steps: []store.StepDef{{Kind: store.StepSleep, Ms: 5, Queue: "q"}}},
		"input not object":   {Name: "n", Steps: ok, Input: json.RawMessage(`[1]`)},
		"input not JSON":     {Name: "n", Steps: ok, Input: json.RawMessage(`{`)},
		"key too long":       {Name: "n", Steps: ok, IdempotencyKey: strings.Repeat("k", queue.MaxKeyBytes+1)},
		"step name too long": {Name: "n", Steps: []store.StepDef{task(strings.Repeat("a", 129), "q")}},
	}
	for name, req := range bad {
		if _, _, err := svc.Start(req); !errors.Is(err, queue.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

// The message must match what is accepted: 0 means "the default".
func TestStartValidationNamesTheAttemptsRange(t *testing.T) {
	svc, _, _ := newTestService(t, -1)
	_, _, err := svc.Start(StartRequest{Name: "n", Steps: []store.StepDef{{Kind: store.StepTask, Name: "a", Queue: "q", MaxAttempts: -1}}})
	want := fmt.Sprintf("max_attempts must be 0 (the default, %d) to %d", store.DefaultMaxAttempts, queue.MaxMaxAttempts)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %v, want it to say %q", err, want)
	}
	if _, _, err := svc.Start(StartRequest{Name: "n", Steps: []store.StepDef{{Kind: store.StepTask, Name: "a", Queue: "q"}}}); err != nil {
		t.Fatalf("max_attempts 0 refused: %v", err)
	}
}

// Close is called by deferred cleanup in more than one place (keeld, tests);
// a second call must not panic on the closed channel.
func TestCloseTwice(t *testing.T) {
	svc, _, _ := newTestService(t, 10*time.Millisecond)
	svc.Close()
	svc.Close() // and once more by the test cleanup
}

func TestStartGetAndDuplicate(t *testing.T) {
	svc, _, clock := newTestService(t, -1)
	w, dup, err := svc.Start(StartRequest{Name: "order", Steps: []store.StepDef{task("charge", "pay")}, IdempotencyKey: "o-1"})
	if err != nil || dup || w.ID != "wf0001" || w.Status != store.WorkflowRunning || w.StartedAt != clock.Now().UnixMilli() {
		t.Fatalf("start: %+v %v %v", w, dup, err)
	}
	if string(w.Input) != "{}" {
		t.Fatalf("no input should mean {}, got %s", w.Input)
	}
	again, dup, err := svc.Start(StartRequest{Name: "order", Steps: []store.StepDef{task("charge", "pay")}, IdempotencyKey: "o-1"})
	if err != nil || !dup || again.ID != w.ID {
		t.Fatalf("duplicate: %+v %v %v", again, dup, err)
	}
	got, err := svc.Get(w.ID)
	if err != nil || got.ID != w.ID || got.Steps[0].JobID != w.ID+"-s0" {
		t.Fatalf("get: %+v %v", got, err)
	}
	if _, err := svc.Get("nope"); !errors.Is(err, store.ErrWorkflowNotFound) {
		t.Fatalf("get unknown: %v", err)
	}
}

func TestFireDueFollowsTheClock(t *testing.T) {
	svc, st, clock := newTestService(t, -1)
	w, _, err := svc.Start(StartRequest{Name: "n", Steps: []store.StepDef{{Kind: store.StepSleep, Ms: 1000}, task("after", "q")}})
	if err != nil {
		t.Fatal(err)
	}
	before := st.LastIndex()
	clock.Advance(999 * time.Millisecond)
	if n, err := svc.FireDue(); n != 0 || err != nil {
		t.Fatalf("FireDue before due: %d %v", n, err)
	}
	if st.LastIndex() != before {
		t.Fatal("a tick with nothing due wrote to the log")
	}
	clock.Advance(time.Millisecond)
	if n, err := svc.FireDue(); n != 1 || err != nil {
		t.Fatalf("FireDue when due: %d %v", n, err)
	}
	got, _ := svc.Get(w.ID)
	if got.Current != 1 || got.Steps[0].Status != store.StepDone || got.Steps[1].Status != store.StepRunning {
		t.Fatalf("after fire: %+v", got)
	}
}

// The real ticker against the fake clock: the timer fires once the clock
// passes fire_at, not before.
func TestTickerFiresDueTimers(t *testing.T) {
	svc, st, clock := newTestService(t, 5*time.Millisecond)
	w, _, err := svc.Start(StartRequest{Name: "n", Steps: []store.StepDef{{Kind: store.StepSleep, Ms: 500}, task("after", "q")}})
	if err != nil {
		t.Fatal(err)
	}
	before := st.LastIndex()
	time.Sleep(50 * time.Millisecond) // many ticks, nothing due
	if st.LastIndex() != before {
		t.Fatalf("idle ticks wrote %d records", st.LastIndex()-before)
	}
	clock.Advance(500 * time.Millisecond)
	deadline := time.Now().Add(3 * time.Second)
	for {
		got, _ := svc.Get(w.ID)
		if got.Current == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("ticker did not fire the timer: %+v", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// On a cluster only the leader fires timers; a follower's tick does
// nothing, even with a timer due (the leader's will fire it).
func TestFireDueOnlyOnTheLeader(t *testing.T) {
	svc, st, clock := newTestService(t, -1)
	leader := false
	svc.opts.IsLeader = func() bool { return leader }
	if _, _, err := svc.Start(StartRequest{Name: "n", Steps: []store.StepDef{{Kind: store.StepSleep, Ms: 10}, task("after", "q")}}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	before := st.LastIndex()
	if n, err := svc.FireDue(); n != 0 || err != nil || st.LastIndex() != before {
		t.Fatalf("follower FireDue: %d %v, log %d -> %d", n, err, before, st.LastIndex())
	}
	leader = true
	if n, err := svc.FireDue(); n != 1 || err != nil {
		t.Fatalf("leader FireDue: %d %v", n, err)
	}
}

type failingLog struct{ err error }

func (f failingLog) Propose(context.Context, []byte) (any, error) { return nil, f.err }
func (f failingLog) LastIndex() uint64                            { return 0 }

// A failed commit keeps its cause, so the API can tell "not the leader"
// (nothing appended) from "outcome unknown".
func TestCommitErrorKeepsItsCause(t *testing.T) {
	cause := errors.New("raft: not the leader")
	st := store.NewReplicated()
	st.Replicate(failingLog{cause})
	svc := New(st, Options{TickEvery: -1})
	defer svc.Close()
	_, _, err := svc.Start(StartRequest{Name: "n", Steps: []store.StepDef{task("a", "q")}})
	if !errors.Is(err, queue.ErrCommit) || !errors.Is(err, cause) {
		t.Fatalf("Start error %v: want both ErrCommit and the cause", err)
	}
}

func TestFindByKey(t *testing.T) {
	svc, _, _ := newTestService(t, -1)
	w, _, err := svc.Start(StartRequest{Name: "order", Steps: []store.StepDef{task("charge", "pay")}, IdempotencyKey: "o-1"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := svc.FindByKey("order", "o-1")
	if err != nil || got.ID != w.ID {
		t.Fatalf("find o-1: %+v %v", got, err)
	}
	if _, err := svc.FindByKey("order", "o-2"); !errors.Is(err, store.ErrWorkflowNotFound) {
		t.Fatalf("find o-2: %v", err)
	}
	if _, err := svc.FindByKey("", "o-1"); !errors.Is(err, queue.ErrInvalid) {
		t.Fatalf("find without a name: %v", err)
	}
	if _, err := svc.FindByKey("order", ""); !errors.Is(err, queue.ErrInvalid) {
		t.Fatalf("find without a key: %v", err)
	}
}
