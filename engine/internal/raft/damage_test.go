package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Rohan-Singhh/keel/engine/internal/wal"
)

// Review fix, stage 6 (the reviewer's scenario, seed 7, on real
// WALStorage): n1 leads, n3 is cut off, entries commit on n1 and n2. Both
// crash, and one byte of n2's log is damaged. The wal used to cut n2's
// log at the damage and open without an error, so n2 forgot entries it
// had acknowledged; with n1 still down, n2 and n3 could elect a leader
// lacking committed entries (leader completeness, §5.4.1). Now n2 refuses
// to open: a damaged node must be repaired by hand (LIMITS.md).
func TestDamagedLogRefusesToOpenInsteadOfForgettingCommittedEntries(t *testing.T) {
	dirs := map[string]string{}
	disks := map[string]*WALStorage{}
	s := newSimOn(t, 7, 3, nil, func(id string) Storage {
		dirs[id] = t.TempDir()
		st, err := OpenWALStorage(dirs[id], WALOptions{NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		disks[id] = st
		t.Cleanup(func() { st.Close() })
		return st
	})
	l := s.electLeader()
	var f, cut string
	for _, id := range s.ids {
		if id != l {
			if f == "" {
				f = id
			} else {
				cut = id
			}
		}
	}
	s.isolate(cut)
	var last uint64
	for i := 0; i < 3; i++ {
		last = s.mustPropose(l, fmt.Sprintf("e%d", i))
	}
	s.runUntil(200, "3 entries committed on the leader and the follower", func() bool {
		return s.status(l).Commit >= last && s.disk[f].LastIndex() >= last
	})

	s.crash(l)
	s.crash(f)
	disks[f].Close()
	// Damage the payload of entry 2 (entry 1 is the leader's no-op).
	seg := filepath.Join(dirs[f], "log", fmt.Sprintf("%020d.wal", 1))
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	const segHeader, recHeader = 16, 8
	rec1 := recHeader + int(binary.LittleEndian.Uint32(data[segHeader:]))
	data[segHeader+rec1+recHeader] ^= 0xFF
	if err := os.WriteFile(seg, data, 0o644); err != nil {
		t.Fatal(err)
	}

	r, err := OpenWALStorage(dirs[f], WALOptions{NoSync: true})
	if !errors.Is(err, wal.ErrCorrupt) {
		if r != nil {
			n := r.LastIndex()
			r.Close()
			t.Fatalf("damaged log opened without an error: last index %d (was %d)", n, last)
		}
		t.Fatalf("open: %v, want wal.ErrCorrupt", err)
	}
}
