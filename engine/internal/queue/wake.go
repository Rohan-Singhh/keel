package queue

import (
	"sync"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// waker lets waiting lease requests sleep until their queue may have a new
// job. It is not state: if every channel were lost, waiters would still wake
// at their next ready time or at the end of their wait.
type waker struct {
	mu    sync.Mutex
	chans map[string]chan struct{} // closed (and removed) on wake
}

func newWaker() *waker { return &waker{chans: map[string]chan struct{}{}} }

// channel returns a channel that is closed at the next wake of queue. Take
// it before looking at the store, so a job that arrives between the look and
// the wait still wakes the waiter.
func (w *waker) channel(queue string) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	c, ok := w.chans[queue]
	if !ok {
		c = make(chan struct{})
		w.chans[queue] = c
	}
	return c
}

func (w *waker) wake(queue string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if c, ok := w.chans[queue]; ok {
		close(c)
		delete(w.chans, queue)
	}
}

func (w *waker) wakeAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for q, c := range w.chans {
		close(c)
		delete(w.chans, q)
	}
}

// follow wakes waiters for every applied change that can make a job
// available now: a new job, a retry, a requeue. Lease expiry and delays are
// time, not events; waiters sleep until the next ready time for those. Runs
// until the subscription is closed.
func (w *waker) follow(changes <-chan store.Change) {
	for c := range changes {
		if c.Resync { // we missed changes: wake everyone to look again
			w.wakeAll()
			continue
		}
		if c.Result.Err != nil {
			continue
		}
		switch c.Event.Type {
		case store.EventJobSubmitted, store.EventJobNacked, store.EventJobRequeued:
			w.wake(c.Result.Job.Queue)
		}
	}
}
