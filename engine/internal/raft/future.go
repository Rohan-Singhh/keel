package raft

import "errors"

var (
	// ErrLeadershipLost: the node stopped leading the term a proposal was
	// made in before the proposal was applied, or another entry was applied
	// at its index. The proposal may or may not end up committed (a new
	// leader may commit it); the outcome is unknown.
	ErrLeadershipLost = errors.New("raft: leadership lost before the entry was applied; outcome unknown")
	// ErrTimeout: no commit within CommitTimeout (no majority reachable,
	// for example). The outcome is unknown.
	ErrTimeout = errors.New("raft: entry not committed in time; outcome unknown")
	// ErrClosed: the host is shut down.
	ErrClosed = errors.New("raft: host closed")
)

// future is one proposal waiting to learn how it ended. It is registered
// under (index, term) when the entry is appended, and resolved exactly
// once: with the apply result if the entry applied at index has that term,
// or with an error.
type future struct {
	index, term uint64
	done        chan futureResult // buffered, size 1
}

type futureResult struct {
	value any
	err   error
}

func newFuture() *future { return &future{done: make(chan futureResult, 1)} }

func (f *future) resolve(v any, err error) { f.done <- futureResult{v, err} }
