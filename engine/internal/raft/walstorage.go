package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/wal"
)

// WALOptions tune a WALStorage.
type WALOptions struct {
	// NoSync skips disk syncs: NOT durable. Tests only.
	NoSync bool
	// DiskDelay, if set, is called before every write (log append,
	// truncation, hard state) and its answer slept: chaos's slow disk.
	DiskDelay func() time.Duration
}

// WALStorage is the real Storage:
//
//	<dir>/state.json   term and vote (hardstate.go)
//	<dir>/log/         a wal whose record N is entry N: 8 bytes term
//	                   (little endian) + data
//
// The wal's own index is the Raft index, so nothing else needs storing.
// Every entry's term is also kept in memory (8 bytes per entry), because
// votes, the consistency check and the commit rule ask for terms all the
// time; entry data is read from the wal only to send or apply it.
type WALStorage struct {
	dir  string
	opts WALOptions
	log  *wal.Log

	mu    sync.RWMutex // guards terms, term, vote (Node is serialised; tests read alongside)
	terms []uint64     // terms[i] is the term of entry i+1
	term  uint64
	vote  string
}

// OpenWALStorage opens (or creates) the storage in dir and reads every
// entry's term back. A damaged log (a bad record with more after it) is
// wal.ErrCorrupt and the node does not start: Raft assumes a node never
// forgets an entry it acknowledged, and cutting at the damage would make
// it forget (review fix, stage 6). Only a real torn tail is cut, and its
// entries were never acknowledged: a follower answers after the sync.
func OpenWALStorage(dir string, opts WALOptions) (*WALStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	term, vote, err := loadHardState(dir)
	if err != nil {
		return nil, err
	}
	l, err := wal.Open(filepath.Join(dir, "log"), wal.Options{NoSync: opts.NoSync})
	if err != nil {
		return nil, err
	}
	s := &WALStorage{dir: dir, opts: opts, log: l, term: term, vote: vote}
	err = l.Replay(func(index uint64, rec []byte) error {
		e, err := decodeEntry(index, rec)
		if err != nil {
			return err
		}
		s.terms = append(s.terms, e.Term)
		return nil
	})
	if err != nil {
		l.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the log.
func (s *WALStorage) Close() error { return s.log.Close() }

func (s *WALStorage) HardState() (uint64, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.term, s.vote
}

func (s *WALStorage) SetHardState(term uint64, vote string) error {
	s.slow()
	if err := saveHardState(s.dir, term, vote, s.opts.NoSync); err != nil {
		return err
	}
	s.mu.Lock()
	s.term, s.vote = term, vote
	s.mu.Unlock()
	return nil
}

func (s *WALStorage) LastIndex() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return uint64(len(s.terms))
}

func (s *WALStorage) Term(i uint64) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if i == 0 {
		return 0, nil
	}
	if i > uint64(len(s.terms)) {
		return 0, fmt.Errorf("raft: term of %d past the last index %d", i, len(s.terms))
	}
	return s.terms[i-1], nil
}

func (s *WALStorage) Entries(lo, hi uint64) ([]Entry, error) {
	recs, err := s.log.Read(lo, hi)
	if err != nil {
		return nil, err
	}
	out := make([]Entry, len(recs))
	for k, rec := range recs {
		if out[k], err = decodeEntry(lo+uint64(k), rec); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Append writes all entries as one wal batch: one sync for the lot.
func (s *WALStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	if err := checkAppend(s.LastIndex(), entries); err != nil {
		return err
	}
	s.slow()
	recs := make([][]byte, len(entries))
	for k, e := range entries {
		recs[k] = encodeEntry(e)
	}
	first, err := s.log.AppendBatch(recs)
	if err != nil {
		return err
	}
	if first != entries[0].Index {
		return fmt.Errorf("raft: wal put entry %d at index %d", entries[0].Index, first)
	}
	s.mu.Lock()
	for _, e := range entries {
		s.terms = append(s.terms, e.Term)
	}
	s.mu.Unlock()
	return nil
}

func (s *WALStorage) TruncateAfter(i uint64) error {
	if i >= s.LastIndex() {
		return nil
	}
	s.slow()
	if err := s.log.TruncateAfter(i); err != nil {
		return err
	}
	s.mu.Lock()
	s.terms = s.terms[:i]
	s.mu.Unlock()
	return nil
}

func (s *WALStorage) slow() {
	if s.opts.DiskDelay != nil {
		if d := s.opts.DiskDelay(); d > 0 {
			time.Sleep(d)
		}
	}
}

// encodeEntry is the wal record for an entry: term, then data. The index
// is not stored; it is the record's position in the wal.
func encodeEntry(e Entry) []byte {
	rec := make([]byte, 8+len(e.Data))
	binary.LittleEndian.PutUint64(rec, e.Term)
	copy(rec[8:], e.Data)
	return rec
}

var errShortEntry = errors.New("raft: log record shorter than its term")

func decodeEntry(index uint64, rec []byte) (Entry, error) {
	if len(rec) < 8 {
		return Entry{}, fmt.Errorf("%w at index %d", errShortEntry, index)
	}
	e := Entry{Index: index, Term: binary.LittleEndian.Uint64(rec)}
	if len(rec) > 8 {
		e.Data = append([]byte(nil), rec[8:]...)
	}
	return e, nil
}
