package queue

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// These tests use the real clock: they are about waiting.

// An idle worker must not cost log writes: a lease on an empty queue is not
// committed at all.
func TestEmptyLeaseWritesNothing(t *testing.T) {
	svc, st := newTestService(t, nil)
	before := st.LastIndex()
	mustLease(t, svc, LeaseRequest{Queue: "idle", Worker: "w"})
	mustLease(t, svc, LeaseRequest{Queue: "idle", Worker: "w", WaitMs: 50})
	if after := st.LastIndex(); after != before {
		t.Fatalf("empty leases wrote %d records", after-before)
	}
}

func TestLongPollWakesOnSubmit(t *testing.T) {
	svc, _ := newTestService(t, nil)
	got := make(chan int, 1)
	start := time.Now()
	go func() {
		jobs, _ := svc.Lease(context.Background(), LeaseRequest{Queue: "q", Worker: "w", WaitMs: 10000})
		got <- len(jobs)
	}()
	time.Sleep(50 * time.Millisecond)
	mustSubmit(t, svc, SubmitRequest{Queue: "q"})
	select {
	case n := <-got:
		if n != 1 {
			t.Fatalf("long poll returned %d jobs, want 1", n)
		}
		if waited := time.Since(start); waited > 2*time.Second {
			t.Fatalf("long poll took %v; it should wake on the submit", waited)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long poll did not wake on submit")
	}
}

func TestLongPollWaitsForDelayedJob(t *testing.T) {
	svc, _ := newTestService(t, nil)
	mustSubmit(t, svc, SubmitRequest{Queue: "q", DelayMs: 150})
	start := time.Now()
	jobs := mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "w", WaitMs: 5000})
	waited := time.Since(start)
	if len(jobs) != 1 || waited < 100*time.Millisecond || waited > 2*time.Second {
		t.Fatalf("got %d jobs after %v, want 1 after about 150ms", len(jobs), waited)
	}
}

func TestLongPollEndsAtTheWait(t *testing.T) {
	svc, _ := newTestService(t, nil)
	start := time.Now()
	jobs := mustLease(t, svc, LeaseRequest{Queue: "q", Worker: "w", WaitMs: 100})
	if waited := time.Since(start); len(jobs) != 0 || waited < 90*time.Millisecond || waited > 2*time.Second {
		t.Fatalf("got %d jobs after %v, want 0 after about 100ms", len(jobs), waited)
	}
}

func TestLongPollStopsWhenCallerGoesAway(t *testing.T) {
	svc, _ := newTestService(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	start := time.Now()
	_, err := svc.Lease(ctx, LeaseRequest{Queue: "q", Worker: "w", WaitMs: 10000})
	if err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("err = %v after %v, want context error soon", err, time.Since(start))
	}
}

// Many workers on one queue: every job is handed out exactly once (no lease
// expires here), and every job ends done.
func TestConcurrentWorkersNeverShareAJob(t *testing.T) {
	svc, st := newTestService(t, nil)
	const jobs, workers = 300, 8
	for i := 0; i < jobs; i++ {
		mustSubmit(t, svc, SubmitRequest{Queue: "q"})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				got, err := svc.Lease(context.Background(), LeaseRequest{Queue: "q", Worker: fmt.Sprint(w), Max: 3, WaitMs: 100})
				if err != nil {
					t.Error(err)
					return
				}
				if len(got) == 0 {
					return
				}
				for _, j := range got {
					mu.Lock()
					seen[j.ID]++
					mu.Unlock()
					if _, err := svc.Ack(j.ID, j.Attempt, nil); err != nil {
						t.Errorf("ack %s: %v", j.ID, err)
					}
				}
			}
		}()
	}
	wg.Wait()
	if len(seen) != jobs {
		t.Fatalf("%d distinct jobs handed out, want %d", len(seen), jobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %s handed out %d times", id, n)
		}
	}
	if c := st.Counts(); c[store.StatusDone] != jobs {
		t.Fatalf("Counts = %v", c)
	}
}

// Review fix: a caller that has already gone away must not get a lease
// committed for it. Nobody would see those jobs, and each lease burns an
// attempt (with max_attempts 1, the job would go dead untouched).
func TestLeaseForCancelledCallerCommitsNothing(t *testing.T) {
	svc, st := newTestService(t, nil)
	j := mustSubmit(t, svc, SubmitRequest{Queue: "q", MaxAttempts: 1})
	before := st.LastIndex()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.Lease(ctx, LeaseRequest{Queue: "q", Worker: "w"}); err == nil {
		t.Fatal("lease for a cancelled caller returned no error")
	}
	if after := st.LastIndex(); after != before {
		t.Fatalf("lease for a cancelled caller wrote %d records", after-before)
	}
	if got, _ := svc.Get(j.ID); got.Status != store.StatusPending || got.Attempt != 0 {
		t.Fatalf("job changed: %+v", got)
	}
}
