package queue

import (
	"context"
	"errors"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// LeaseRequest asks for jobs from one queue.
type LeaseRequest struct {
	Queue   string
	Worker  string // who is asking; kept on the job for debugging
	Max     int    // most jobs to return; 0 means 1
	LeaseMs int64  // lease length; 0 means DefaultLeaseMs
	WaitMs  int64  // long poll: wait up to this long for a job; 0 returns at once
}

// Lease hands out up to Max jobs. With WaitMs > 0 it waits until a job is
// ready or the wait ends, then returns what it got (possibly nothing).
//
// The loop:
//  1. Ask the store when the next job in this queue is ready (a read-only
//     hint).
//  2. If one is ready now, commit a lease_requested event. Apply picks the
//     jobs. Another worker may have taken them first; then go round again.
//  3. Otherwise sleep until the next ready time, a wake-up (a job became
//     pending in this queue), or the end of the wait.
//
// Nothing is written to the log while there is nothing to hand out, so an
// idle worker costs no disk writes. The wait is measured in real time; the
// ready time comes from the injected clock.
func (s *Service) Lease(ctx context.Context, req LeaseRequest) ([]store.Job, error) {
	if err := CheckQueue(req.Queue); err != nil {
		return nil, err
	}
	if req.Worker == "" || len(req.Worker) > MaxKeyBytes {
		return nil, invalid("worker must be 1-%d bytes", MaxKeyBytes)
	}
	if req.Max < 0 || req.Max > MaxLeaseJobs {
		return nil, invalid("max must be 1-%d", MaxLeaseJobs)
	}
	if err := checkLeaseMs(req.LeaseMs); err != nil {
		return nil, err
	}
	if req.WaitMs < 0 || req.WaitMs > MaxWaitMs {
		return nil, invalid("wait_ms must be 0-%d", MaxWaitMs)
	}
	if req.Max == 0 {
		req.Max = 1
	}
	if req.LeaseMs == 0 {
		req.LeaseMs = DefaultLeaseMs
	}

	waitEnd := time.NewTimer(time.Duration(req.WaitMs) * time.Millisecond)
	defer waitEnd.Stop()
	for {
		jobs, done, err := s.leaseOnce(ctx, req, waitEnd.C)
		if done {
			return jobs, err
		}
	}
}

// leaseOnce is one turn of Lease's loop: look, then commit or sleep.
// done false means "go round again".
func (s *Service) leaseOnce(ctx context.Context, req LeaseRequest, waitEnd <-chan time.Time) (jobs []store.Job, done bool, err error) {
	// A caller that has gone away must not get a lease committed for it:
	// nobody would see the jobs, and each lease uses up an attempt.
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	// Only a request that may wait registers for wake-ups (and leaves when
	// this turn ends). It takes the channel before looking, so a submit
	// that lands between the look and the sleep still wakes it.
	var woken <-chan struct{}
	if req.WaitMs > 0 {
		c, release := s.wake.channel(req.Queue)
		defer release()
		woken = c
	}
	now := s.now()
	readyAt, hasOpen := s.store.NextReady(req.Queue)
	if hasOpen && readyAt <= now {
		r, err := s.commit(store.Event{
			Type:    store.EventLeaseRequested,
			ID:      s.opts.NewID(),
			At:      now,
			Queue:   req.Queue,
			Worker:  req.Worker,
			Max:     req.Max,
			LeaseMs: req.LeaseMs,
		})
		if err != nil || len(r.Jobs) > 0 {
			return r.Jobs, true, err
		}
		return nil, false, nil // lost the race, or only expired jobs that went dead: look again
	}

	if req.WaitMs == 0 {
		return []store.Job{}, true, nil
	}
	if err := s.sleep(ctx, woken, waitEnd, readyAt, hasOpen, now); err != nil {
		if err == errWaitOver {
			return []store.Job{}, true, nil
		}
		return nil, true, err
	}
	return nil, false, nil
}

var errWaitOver = errors.New("wait over")

// sleep waits for a wake-up, the next ready time (if the queue has open
// jobs), the end of the wait (errWaitOver) or the caller going away.
func (s *Service) sleep(ctx context.Context, woken <-chan struct{}, waitEnd <-chan time.Time, readyAt int64, hasOpen bool, now int64) error {
	var nextReady <-chan time.Time
	if hasOpen {
		t := time.NewTimer(time.Duration(readyAt-now) * time.Millisecond)
		defer t.Stop()
		nextReady = t.C
	}
	select {
	case <-woken:
	case <-nextReady:
	case <-waitEnd:
		return errWaitOver
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}
