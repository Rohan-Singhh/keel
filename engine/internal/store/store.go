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

// Store is the durable state: a log on disk plus the state it replays to.
// Safe for concurrent use.
type Store struct {
	log *wal.Log

	mu      sync.Mutex
	turn    *sync.Cond // signalled each time applied grows
	state   *State
	applied uint64 // index of the last event applied to state
}

// Open opens the store in dir (the log lives in dir/wal) and rebuilds state
// by replaying every event in the log.
func Open(dir string, opts Options) (*Store, error) {
	l, err := wal.Open(filepath.Join(dir, "wal"), opts.WAL)
	if err != nil {
		return nil, err
	}
	s := &Store{log: l, state: NewState()}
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
// completing a job that does not exist.
func (s *Store) Commit(e Event) (Result, error) {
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
	return r, nil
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

// Applied is the log index of the last event applied to the state.
func (s *Store) Applied() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

// Close closes the log. Commits after Close fail.
func (s *Store) Close() error {
	return s.log.Close()
}
