package queue

import (
	"sync"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// waker lets waiting lease requests sleep until their queue may have a new
// job. It is not state: if every channel were lost, waiters would still wake
// at their next ready time or at the end of their wait.
//
// Only lease requests that will actually wait register here, and a queue's
// entry is removed when it is woken or when its last waiter leaves, so the
// map holds only queues somebody is waiting on right now.
type waker struct {
	mu      sync.Mutex
	waiting map[string]*waiters
}

// waiters is one queue's wake-up channel and how many requests hold it.
type waiters struct {
	c chan struct{} // closed on wake
	n int
}

func newWaker() *waker { return &waker{waiting: map[string]*waiters{}} }

// channel returns a channel that is closed at the next wake of queue, and a
// release func the caller must call when it stops waiting. Take it before
// looking at the store, so a job that arrives between the look and the wait
// still wakes the waiter.
func (w *waker) channel(queue string) (<-chan struct{}, func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	ws, ok := w.waiting[queue]
	if !ok {
		ws = &waiters{c: make(chan struct{})}
		w.waiting[queue] = ws
	}
	ws.n++
	return ws.c, func() { w.release(queue, ws) }
}

// release drops one waiter. The entry may already be gone (woken) or
// replaced by a newer one; only the entry this waiter joined is touched.
func (w *waker) release(queue string, ws *waiters) {
	w.mu.Lock()
	defer w.mu.Unlock()
	ws.n--
	if ws.n == 0 && w.waiting[queue] == ws {
		delete(w.waiting, queue)
	}
}

func (w *waker) wake(queue string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ws, ok := w.waiting[queue]; ok {
		close(ws.c)
		delete(w.waiting, queue)
	}
}

func (w *waker) wakeAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for q, ws := range w.waiting {
		close(ws.c)
		delete(w.waiting, q)
	}
}

// follow wakes waiters for every applied change that can make a job
// available now: a new job, a retry, a requeue, or a job that Apply
// created as a side effect (a workflow's next step or undo job, listed in
// Result.Created). Lease expiry and delays are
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
		for _, j := range c.Result.Created {
			w.wake(j.Queue)
		}
	}
}
