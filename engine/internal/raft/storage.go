package raft

import (
	"fmt"
	"sync"
)

// Storage is a node's persistent state (Figure 2): currentTerm, votedFor
// and the log. Every method that changes it returns only once the change
// is durable: a node promises things to other nodes (a vote, "I have these
// entries") right after calling it.
//
// Node calls Storage from one goroutine at a time. MemStorage is also safe
// for concurrent reads, because tests read it while a node runs.
type Storage interface {
	// HardState is the term and vote last saved ("" = no vote).
	HardState() (term uint64, vote string)
	// SetHardState saves term and vote together, durably.
	SetHardState(term uint64, vote string) error
	// LastIndex is the index of the last entry, 0 if the log is empty.
	LastIndex() uint64
	// Term is the term of entry i; Term(0) is 0. i must be <= LastIndex.
	Term(i uint64) (uint64, error)
	// Entries returns entries lo..hi, inclusive; 1 <= lo <= hi <= LastIndex.
	Entries(lo, hi uint64) ([]Entry, error)
	// Append adds entries at the end, durably. entries[0].Index must be
	// LastIndex()+1 and indexes must be consecutive.
	Append(entries []Entry) error
	// TruncateAfter deletes every entry after index i, durably.
	TruncateAfter(i uint64) error
}

// MemStorage keeps everything in memory. "Durable" means "survives a Node
// being thrown away and a new one created on the same MemStorage", which is
// what a crash is in the simulation.
type MemStorage struct {
	mu      sync.Mutex
	term    uint64
	vote    string
	entries []Entry // entries[i] has Index i+1
}

func NewMemStorage() *MemStorage { return &MemStorage{} }

func (m *MemStorage) HardState() (uint64, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.term, m.vote
}

func (m *MemStorage) SetHardState(term uint64, vote string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.term, m.vote = term, vote
	return nil
}

func (m *MemStorage) LastIndex() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return uint64(len(m.entries))
}

func (m *MemStorage) Term(i uint64) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i == 0 {
		return 0, nil
	}
	if i > uint64(len(m.entries)) {
		return 0, fmt.Errorf("raft: term of %d past the last index %d", i, len(m.entries))
	}
	return m.entries[i-1].Term, nil
}

func (m *MemStorage) Entries(lo, hi uint64) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if lo < 1 || hi < lo || hi > uint64(len(m.entries)) {
		return nil, fmt.Errorf("raft: entries %d..%d out of range 1..%d", lo, hi, len(m.entries))
	}
	out := make([]Entry, 0, hi-lo+1)
	for _, e := range m.entries[lo-1 : hi] {
		e.Data = append([]byte(nil), e.Data...)
		out = append(out, e)
	}
	return out, nil
}

func (m *MemStorage) Append(entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := checkAppend(uint64(len(m.entries)), entries); err != nil {
		return err
	}
	for _, e := range entries {
		e.Data = append([]byte(nil), e.Data...)
		m.entries = append(m.entries, e)
	}
	return nil
}

func (m *MemStorage) TruncateAfter(i uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i < uint64(len(m.entries)) {
		m.entries = m.entries[:i]
	}
	return nil
}

// checkAppend refuses entries that do not continue the log exactly. A gap
// here would be a bug in Node, so it is an error rather than silently
// accepted.
func checkAppend(last uint64, entries []Entry) error {
	for k, e := range entries {
		if e.Index != last+1+uint64(k) {
			return fmt.Errorf("raft: append of index %d after last index %d", e.Index, last+uint64(k))
		}
	}
	return nil
}
