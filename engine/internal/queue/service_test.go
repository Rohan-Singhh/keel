package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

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

// newTestService opens a store in a temp dir and a service on it. With
// clock nil the service uses the real clock.
func newTestService(t *testing.T, clock *fakeClock) (*Service, *store.Store) {
	t.Helper()
	st, err := store.Open(t.TempDir(), store.Options{WAL: wal.Options{NoSync: true}})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	var mu sync.Mutex
	opts := Options{
		Rand:      func() float64 { return 0.5 },
		RetryBase: 100 * time.Millisecond,
		RetryCap:  time.Second,
		// Ids that sort in creation order, like store.NewID, but readable.
		NewID: func() string {
			mu.Lock()
			defer mu.Unlock()
			n++
			return fmt.Sprintf("id-%04d", n)
		},
	}
	if clock != nil {
		opts.Now = clock.Now
	}
	svc := New(st, opts)
	t.Cleanup(func() {
		svc.Close()
		st.Close()
	})
	return svc, st
}

func newClock() *fakeClock { return &fakeClock{now: time.UnixMilli(1_000_000)} }

func mustSubmit(t *testing.T, svc *Service, req SubmitRequest) store.Job {
	t.Helper()
	j, _, err := svc.Submit(req)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	return j
}

func mustLease(t *testing.T, svc *Service, req LeaseRequest) []store.Job {
	t.Helper()
	jobs, err := svc.Lease(t.Context(), req)
	if err != nil {
		t.Fatalf("Lease: %v", err)
	}
	return jobs
}

func TestSubmitValidation(t *testing.T) {
	svc, _ := newTestService(t, newClock())
	bad := []SubmitRequest{
		{Queue: ""},
		{Queue: "has space"},
		{Queue: strings.Repeat("q", 129)},
		{Queue: "q", Payload: json.RawMessage(`{not json`)},
		{Queue: "q", Payload: json.RawMessage(`"` + strings.Repeat("x", MaxPayload) + `"`)},
		{Queue: "q", IdempotencyKey: strings.Repeat("k", 257)},
		{Queue: "q", MaxAttempts: -1},
		{Queue: "q", MaxAttempts: 101},
		{Queue: "q", DelayMs: -1},
		{Queue: "q", DelayMs: 31 * 24 * 3600 * 1000},
	}
	for _, req := range bad {
		if _, _, err := svc.Submit(req); !errors.Is(err, ErrInvalid) {
			t.Errorf("Submit(%.60v): err = %v, want ErrInvalid", req, err)
		}
	}
}

// The message must match what is accepted: 0 means "the default".
func TestSubmitValidationNamesTheAttemptsRange(t *testing.T) {
	svc, _ := newTestService(t, newClock())
	_, _, err := svc.Submit(SubmitRequest{Queue: "q", MaxAttempts: 101})
	want := fmt.Sprintf("max_attempts must be 0 (the default, %d) to %d", store.DefaultMaxAttempts, MaxMaxAttempts)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %v, want it to say %q", err, want)
	}
}

func TestSubmitDefaultsDelayAndDuplicate(t *testing.T) {
	clock := newClock()
	svc, _ := newTestService(t, clock)
	now := clock.Now().UnixMilli()

	j := mustSubmit(t, svc, SubmitRequest{Queue: "email", Payload: json.RawMessage(`{"to":"a"}`)})
	if j.MaxAttempts != store.DefaultMaxAttempts || j.AvailableAt != now || j.Status != store.StatusPending {
		t.Fatalf("defaults: %+v", j)
	}
	j = mustSubmit(t, svc, SubmitRequest{Queue: "email", DelayMs: 5000, MaxAttempts: 2, IdempotencyKey: "k1"})
	if j.AvailableAt != now+5000 || j.MaxAttempts != 2 || string(j.Payload) != "null" {
		t.Fatalf("delay and max attempts: %+v", j)
	}
	again, dup, err := svc.Submit(SubmitRequest{Queue: "email", IdempotencyKey: "k1"})
	if err != nil || !dup || again.ID != j.ID {
		t.Fatalf("duplicate: %+v %v %v", again, dup, err)
	}
}

func TestLeaseAckAndGet(t *testing.T) {
	clock := newClock()
	svc, _ := newTestService(t, clock)
	j := mustSubmit(t, svc, SubmitRequest{Queue: "q", Payload: json.RawMessage(`1`)})

	jobs := mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "w"})
	if len(jobs) != 1 || jobs[0].ID != j.ID || jobs[0].Attempt != 1 ||
		jobs[0].LeaseUntil != clock.Now().UnixMilli()+DefaultLeaseMs {
		t.Fatalf("lease: %+v", jobs)
	}
	done, err := svc.Ack(j.ID, 1, json.RawMessage(`{"ok":true}`))
	if err != nil || done.Status != store.StatusDone {
		t.Fatalf("ack: %+v %v", done, err)
	}
	got, err := svc.Get(j.ID)
	if err != nil || string(got.Result) != `{"ok":true}` {
		t.Fatalf("Get: %+v %v", got, err)
	}
	if _, err := svc.Get("nope"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Get unknown: %v", err)
	}
	if _, err := svc.Ack(j.ID, 0, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ack with attempt 0: %v", err)
	}
}

func TestLeaseValidation(t *testing.T) {
	svc, _ := newTestService(t, newClock())
	bad := []LeaseRequest{
		{Queue: "q"}, // no worker
		{Queue: "", Worker: "w"},
		{Queue: "q", Worker: "w", Max: 101},
		{Queue: "q", Worker: "w", LeaseMs: 5},
		{Queue: "q", Worker: "w", LeaseMs: 16 * 60 * 1000},
		{Queue: "q", Worker: "w", WaitMs: 30001},
	}
	for _, req := range bad {
		if _, err := svc.Lease(t.Context(), req); !errors.Is(err, ErrInvalid) {
			t.Errorf("Lease(%+v): err = %v, want ErrInvalid", req, err)
		}
	}
}

// Expiry is judged against the time in the event, which comes from the
// injected clock: moving the fake clock is enough to expire a lease.
func TestLeaseExpiryFollowsTheClock(t *testing.T) {
	clock := newClock()
	svc, _ := newTestService(t, clock)
	j := mustSubmit(t, svc, SubmitRequest{Queue: "q"})
	mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "a", LeaseMs: 1000})

	clock.Advance(999 * time.Millisecond)
	if jobs := mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "b"}); len(jobs) != 0 {
		t.Fatalf("leased before expiry: %+v", jobs)
	}
	clock.Advance(time.Millisecond)
	jobs := mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "b"})
	if len(jobs) != 1 || jobs[0].ID != j.ID || jobs[0].Attempt != 2 || jobs[0].Worker != "b" {
		t.Fatalf("after expiry: %+v", jobs)
	}
	if _, err := svc.Ack(j.ID, 1, nil); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("old worker ack: %v", err)
	}
}

func TestNackBacksOffThenDies(t *testing.T) {
	clock := newClock()
	svc, _ := newTestService(t, clock)
	j := mustSubmit(t, svc, SubmitRequest{Queue: "q", MaxAttempts: 2})
	mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "w"})

	failed, err := svc.Nack(j.ID, 1, "timeout talking to bank")
	// attempt 1: base 100 ms, plus jitter 0.5 * 100 / 2 = 25 ms.
	if err != nil || failed.Status != store.StatusPending || failed.AvailableAt != clock.Now().UnixMilli()+125 ||
		failed.LastError != "timeout talking to bank" {
		t.Fatalf("first nack: %+v %v", failed, err)
	}
	clock.Advance(125 * time.Millisecond)
	if jobs := mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "w"}); len(jobs) != 1 || jobs[0].Attempt != 2 {
		t.Fatalf("retry: %+v", jobs)
	}
	dead, err := svc.Nack(j.ID, 2, "again")
	if err != nil || dead.Status != store.StatusDead {
		t.Fatalf("last nack: %+v %v", dead, err)
	}
	list, err := svc.Dead("q")
	if err != nil || len(list) != 1 || list[0].ID != j.ID {
		t.Fatalf("Dead: %+v %v", list, err)
	}
	back, err := svc.Requeue(j.ID, 0)
	if err != nil || back.Status != store.StatusPending || back.Attempt != 2 || back.AttemptBase != 2 {
		t.Fatalf("requeue: %+v %v", back, err)
	}
	if _, err := svc.Requeue(j.ID, 0); !errors.Is(err, store.ErrNotDead) {
		t.Fatalf("requeue twice: %v", err)
	}
}

func TestNackTruncatesLongErrors(t *testing.T) {
	svc, _ := newTestService(t, newClock())
	j := mustSubmit(t, svc, SubmitRequest{Queue: "q"})
	mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "w"})
	got, err := svc.Nack(j.ID, 1, strings.Repeat("é", MaxErrorBytes))
	if err != nil || len(got.LastError) > MaxErrorBytes || !strings.HasPrefix(got.LastError, "éé") {
		t.Fatalf("nack: len %d, err %v", len(got.LastError), err)
	}
}

func TestHeartbeatKeepsTheJob(t *testing.T) {
	clock := newClock()
	svc, _ := newTestService(t, clock)
	j := mustSubmit(t, svc, SubmitRequest{Queue: "q"})
	mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "a", LeaseMs: 1000})
	clock.Advance(900 * time.Millisecond)
	if _, err := svc.Heartbeat(j.ID, 1, 0); err != nil {
		t.Fatal(err)
	}
	clock.Advance(900 * time.Millisecond)
	if jobs := mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "b"}); len(jobs) != 0 {
		t.Fatal("job taken although its worker heartbeated")
	}
	if _, err := svc.Heartbeat(j.ID, 1, MinLeaseMs-1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("heartbeat lease_ms below the minimum: %v", err)
	}
}

func TestStats(t *testing.T) {
	svc, st := newTestService(t, newClock())
	mustSubmit(t, svc, SubmitRequest{Queue: "a"})
	mustSubmit(t, svc, SubmitRequest{Queue: "a"})
	j := mustSubmit(t, svc, SubmitRequest{Queue: "b", MaxAttempts: 1})
	mustLease(t, svc, LeaseRequest{Queue: "b", Worker: "w"})
	svc.Nack(j.ID, 1, "x")

	s := svc.Stats()
	if s.Queues["a"][store.StatusPending] != 2 || s.Queues["b"][store.StatusDead] != 1 || s.Dead != 1 {
		t.Fatalf("Stats = %+v", s)
	}
	if s.Applied != st.Applied() || s.LastIndex != st.LastIndex() || s.Applied != 5 {
		t.Fatalf("indexes: %+v", s)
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
	svc := New(st, Options{})
	defer svc.Close()
	_, _, err := svc.Submit(SubmitRequest{Queue: "q", Payload: json.RawMessage(`{}`)})
	if !errors.Is(err, ErrCommit) || !errors.Is(err, cause) {
		t.Fatalf("Submit error %v: want both ErrCommit and the cause", err)
	}
}
