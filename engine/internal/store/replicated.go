package store

import (
	"context"
	"errors"
	"fmt"
)

// Replicator is a replicated log (raft.Host in keeld). Propose returns once
// data is committed and applied on this node, with what ApplyEntry returned
// for it; an error means the outcome is unknown or nothing was appended.
type Replicator interface {
	Propose(ctx context.Context, data []byte) (any, error)
	LastIndex() uint64
}

// ErrClosed: the store is closed.
var ErrClosed = errors.New("store: closed")

// NewReplicated returns a store whose log is a Replicator instead of a
// local wal: Commit proposes the event, and the replicator calls
// ApplyEntry for every committed entry, in order, on every node. Call
// Replicate before the first Commit. State starts empty and is rebuilt by
// ApplyEntry from index 1 (no snapshots).
func NewReplicated() *Store {
	// No turn condition: ApplyEntry is called in order by one goroutine.
	return &Store{state: NewState(), subs: map[*Subscription]struct{}{}}
}

// Replicate sets the log Commit proposes to. It is separate from
// NewReplicated because the replicator needs ApplyEntry first.
func (s *Store) Replicate(r Replicator) { s.rep = r }

// commitReplicated is Commit on a cluster: the event is applied when the
// replicated log applies it, here and on every other node.
func (s *Store) commitReplicated(payload []byte) (Result, error) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return Result{}, ErrClosed
	}
	v, err := s.rep.Propose(context.Background(), payload)
	if err != nil {
		return Result{}, err
	}
	r, ok := v.(Result)
	if !ok {
		return Result{}, fmt.Errorf("store: replicated log returned %T, not a Result", v)
	}
	return r, nil
}

// ApplyEntry applies committed log entry index. The replicator calls it
// once per entry, in index order, from one goroutine. Empty data is a
// leader's no-op: it moves the applied index, publishes nothing, and makes
// the next event renew every live lease on the new leader's clock
// (State.renewAll).
//
// An entry that does not decode changes nothing and gets a Result with
// Err set: every node sees the same bytes, so every node does the same.
func (s *Store) ApplyEntry(index uint64, data []byte) any {
	var e Event
	var decodeErr error
	if len(data) > 0 {
		e, decodeErr = DecodeEvent(data)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if index != s.applied+1 {
		// A bug in the replicator; applying would break "state = replay".
		panic(fmt.Sprintf("store: ApplyEntry(%d) after %d", index, s.applied))
	}
	s.applied = index
	if len(data) == 0 {
		s.state.TermStarted()
		return Result{}
	}
	if decodeErr != nil {
		return Result{Err: fmt.Errorf("store: log entry %d: %w", index, decodeErr)}
	}
	r := s.state.Apply(e)
	s.publish(Change{Index: index, Event: e, Result: r})
	return r
}
