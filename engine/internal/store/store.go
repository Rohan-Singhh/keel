package store

import (
	"fmt"
	"path/filepath"
	"sync"

	"github.com/Rohan-Singhh/keel/engine/internal/wal"
)

// Options tune a Store.
type Options struct {
	WAL wal.Options
}

// Store is the durable state: a log plus the state it replays to. The log
// is a local wal (Open) or a replicated log (NewReplicated). Safe for
// concurrent use.
type Store struct {
	log *wal.Log   // single node; nil on a cluster
	rep Replicator // cluster; nil on a single node

	mu      sync.Mutex
	turn    *sync.Cond // signalled each time applied grows
	state   *State
	applied uint64 // index of the last event applied to state
	issued  int64  // the latest event time this store has stamped
	subs    map[*Subscription]struct{}
	closed  bool
}

// Open opens the store in dir (the log lives in dir/wal) and rebuilds state
// by replaying every event in the log.
func Open(dir string, opts Options) (*Store, error) {
	l, err := wal.Open(filepath.Join(dir, "wal"), opts.WAL)
	if err != nil {
		return nil, err
	}
	s := &Store{log: l, state: NewState(), subs: map[*Subscription]struct{}{}}
	s.turn = sync.NewCond(&s.mu)

	err = l.Replay(func(index uint64, payload []byte) error {
		e, err := DecodeEvent(payload)
		if err != nil {
			return fmt.Errorf("store: log record at index %d: %w", index, err)
		}
		s.state.Apply(e)
		s.applied = index
		return nil
	})
	if err != nil {
		l.Close()
		return nil, err
	}
	return s, nil
}

// Commit makes e durable, then applies it, and returns what it did.
//
// The returned error means the event is not known to be durable: do not
// acknowledge it to anyone. (It may still be in the log; see wal.Append.)
// Result.Err means the event is durable but changed nothing, for example
// acking a job that does not exist.
func (s *Store) Commit(e Event) (Result, error) {
	s.stamp(&e)
	payload, err := e.Encode()
	if err != nil {
		return Result{}, err
	}
	// Apply exactly what the log holds, not the caller's event: encoding
	// can change the payload bytes (JSON compaction and escaping), and the
	// caller may reuse its buffer. Replay decodes these same bytes.
	logged, err := DecodeEvent(payload)
	if err != nil {
		return Result{}, err
	}
	if s.rep != nil {
		return s.commitReplicated(payload)
	}
	index, err := s.log.Append(payload)
	if err != nil {
		return Result{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	// Apply in log order: wait for every earlier record to be applied.
	for s.applied != index-1 {
		s.turn.Wait()
	}
	r := s.state.Apply(logged)
	s.applied = index
	s.turn.Broadcast()
	// Still under s.mu, so subscribers see changes in log order. publish
	// never blocks (see subscribe.go).
	s.publish(Change{Index: index, Event: logged, Result: r})
	return r, nil
}

// stamp moves e's time forward to the latest time applied or stamped here,
// if the caller's clock is behind it. Apply compares an event's time with
// times earlier events wrote (lease_until, available_at, fire_at), often on
// another leader's clock; a clock that jumped back would stretch every one
// of them. Times the caller derived from its clock (available_at,
// retry_at) move by the same amount, so delays keep their length.
//
// Commits in flight together can still reach the log a few milliseconds
// out of time order; no commit is stamped earlier than what was already
// applied. A clock that is ahead is not caught here (see LIMITS.md).
func (s *Store) stamp(e *Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	floor := max(s.issued, s.state.lastAt)
	if d := floor - e.At; d > 0 {
		e.At = floor
		if e.AvailableAt != 0 {
			e.AvailableAt += d
		}
		if e.RetryAt != 0 {
			e.RetryAt += d
		}
	}
	s.issued = max(s.issued, e.At)
}

// Job returns a copy of one job.
func (s *Store) Job(id string) (Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.Job(id)
}

// Counts returns how many jobs are in each status.
func (s *Store) Counts() map[JobStatus]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.Counts()
}

// QueueCounts returns, per queue, how many jobs are in each status.
func (s *Store) QueueCounts() map[string]map[JobStatus]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.QueueCounts()
}

// DeadJobs returns up to limit dead jobs of a queue.
func (s *Store) DeadJobs(queue string, limit int) []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.DeadJobs(queue, limit)
}

// NextReady returns the earliest time a job in queue can be leased; false
// if the queue has no open jobs. A hint for when to try, nothing more: by
// the time a lease request is applied, another worker may have taken it.
func (s *Store) NextReady(queue string) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.NextReady(queue)
}

// Applied is the log index of the last event applied to the state.
func (s *Store) Applied() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

// LastIndex is the index of the last record in the log. It can be ahead of
// Applied for a moment, while a commit waits for its turn to apply (on a
// cluster: while entries wait to be committed).
func (s *Store) LastIndex() uint64 {
	if s.log == nil {
		if s.rep == nil {
			return s.Applied()
		}
		return s.rep.LastIndex()
	}
	return s.log.LastIndex()
}

// Close closes the log and ends every subscription. Commits after Close
// fail.
func (s *Store) Close() error {
	s.mu.Lock()
	s.closed = true
	s.closeSubs()
	s.mu.Unlock()
	if s.log == nil {
		return nil // the replicated log belongs to its host
	}
	return s.log.Close()
}

// Workflow returns a copy of one workflow.
func (s *Store) Workflow(id string) (Workflow, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.Workflow(id)
}

// WorkflowByKey returns a copy of the workflow started under name with
// idempotency key key.
func (s *Store) WorkflowByKey(name, key string) (Workflow, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.WorkflowByKey(name, key)
}

// NextTimer returns the earliest fire_at of any timer; false if none. A
// hint for when to commit timers_fire: Apply decides which timers fire.
func (s *Store) NextTimer() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.NextTimer()
}

// WorkflowCounts returns how many workflows are in each status.
func (s *Store) WorkflowCounts() map[WorkflowStatus]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.WorkflowCounts()
}
