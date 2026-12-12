package raft

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// storageCases runs the same checks on every Storage: what Node relies on
// must hold for the simulation's MemStorage and for the real WALStorage.
func storageCases(t *testing.T, open func(t *testing.T) Storage) {
	t.Run("empty", func(t *testing.T) {
		s := open(t)
		if s.LastIndex() != 0 {
			t.Fatalf("LastIndex %d", s.LastIndex())
		}
		if term, err := s.Term(0); err != nil || term != 0 {
			t.Fatalf("Term(0) = %d, %v", term, err)
		}
		if term, vote := s.HardState(); term != 0 || vote != "" {
			t.Fatalf("hard state %d %q", term, vote)
		}
	})
	t.Run("append, read, truncate", func(t *testing.T) {
		s := open(t)
		es := []Entry{{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 1}, {Index: 3, Term: 2, Data: []byte("c")}}
		if err := s.Append(es); err != nil {
			t.Fatal(err)
		}
		if s.LastIndex() != 3 {
			t.Fatalf("LastIndex %d", s.LastIndex())
		}
		got, err := s.Entries(1, 3)
		if err != nil || fmt.Sprint(got) != fmt.Sprint([]Entry{{1, 1, []byte("a")}, {2, 1, nil}, {3, 2, []byte("c")}}) {
			t.Fatalf("Entries = %v, %v", got, err)
		}
		if term, _ := s.Term(3); term != 2 {
			t.Fatalf("Term(3) = %d", term)
		}
		if _, err := s.Term(4); err == nil {
			t.Fatal("Term past the end should fail")
		}
		if err := s.Append([]Entry{{Index: 5, Term: 2}}); err == nil {
			t.Fatal("an append with a gap must be refused")
		}
		if err := s.TruncateAfter(1); err != nil {
			t.Fatal(err)
		}
		if err := s.Append([]Entry{{Index: 2, Term: 3, Data: []byte("x")}}); err != nil {
			t.Fatal(err)
		}
		if got, _ := s.Entries(1, 2); fmt.Sprint(got) != fmt.Sprint([]Entry{{1, 1, []byte("a")}, {2, 3, []byte("x")}}) {
			t.Fatalf("after truncate and append: %v", got)
		}
	})
	t.Run("hard state", func(t *testing.T) {
		s := open(t)
		if err := s.SetHardState(7, "n2"); err != nil {
			t.Fatal(err)
		}
		if term, vote := s.HardState(); term != 7 || vote != "n2" {
			t.Fatalf("hard state %d %q", term, vote)
		}
	})
}

func TestMemStorage(t *testing.T) {
	storageCases(t, func(*testing.T) Storage { return NewMemStorage() })
}

func openWAL(t *testing.T, dir string) *WALStorage {
	t.Helper()
	s, err := OpenWALStorage(dir, WALOptions{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestWALStorage(t *testing.T) {
	storageCases(t, func(t *testing.T) Storage { return openWAL(t, t.TempDir()) })
}

// Everything survives a reopen: entries, their terms, term and vote.
func TestWALStorageReopens(t *testing.T) {
	dir := t.TempDir()
	s := openWAL(t, dir)
	s.SetHardState(4, "n3")
	s.Append([]Entry{{Index: 1, Term: 2, Data: []byte("a")}, {Index: 2, Term: 4}, {Index: 3, Term: 4, Data: []byte("c")}})
	s.TruncateAfter(2)
	s.Close()

	r := openWAL(t, dir)
	if term, vote := r.HardState(); term != 4 || vote != "n3" {
		t.Fatalf("hard state after reopen %d %q", term, vote)
	}
	if r.LastIndex() != 2 {
		t.Fatalf("LastIndex %d after reopen", r.LastIndex())
	}
	if got, _ := r.Entries(1, 2); fmt.Sprint(got) != fmt.Sprint([]Entry{{1, 2, []byte("a")}, {2, 4, nil}}) {
		t.Fatalf("entries after reopen %v", got)
	}
}

// The hard state file is replaced atomically: a crash mid-write leaves a
// temp file next to the old one, never a half-written state.json. The old
// state is what a restart sees.
func TestHardStateCrashMidWriteKeepsOldState(t *testing.T) {
	dir := t.TempDir()
	if err := saveHardState(dir, 3, "n1", false); err != nil {
		t.Fatal(err)
	}
	// What a crash after writing part of the temp file leaves behind.
	if err := os.WriteFile(filepath.Join(dir, hardStateFile+".tmp"), []byte(`{"term":9,"vo`), 0o644); err != nil {
		t.Fatal(err)
	}
	term, vote, err := loadHardState(dir)
	if err != nil || term != 3 || vote != "n1" {
		t.Fatalf("load after a torn temp file: %d %q %v, want 3 n1", term, vote, err)
	}
	if err := saveHardState(dir, 4, "", false); err != nil {
		t.Fatal(err)
	}
	if term, vote, _ := loadHardState(dir); term != 4 || vote != "" {
		t.Fatalf("after the next save: %d %q", term, vote)
	}
}

// A damaged state.json is an error, never "term 0": starting over at term
// 0 could let this node vote twice in a term it already voted in.
func TestHardStateDamagedFileIsAnError(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, hardStateFile), []byte("{garbage"), 0o644)
	if _, _, err := loadHardState(dir); err == nil {
		t.Fatal("a damaged state.json must not load as an empty state")
	}
}

// Recent entries are served from memory: the leader reads every new entry
// to send it and every node reads it again to apply it, and opening a
// segment file per read cost milliseconds on Windows (stage 6 benchmark:
// a three-node cluster took about 9 ms per write, about 0.2 ms with the
// entries in memory). Older entries still come from disk, and the memory
// copy follows truncation.
func TestWALStorageServesRecentEntriesFromMemory(t *testing.T) {
	dir := t.TempDir()
	s := openWAL(t, dir)
	var all []Entry
	for i := uint64(1); i <= 10; i++ {
		e := Entry{Index: i, Term: 1, Data: []byte(fmt.Sprintf("e%d", i))}
		all = append(all, e)
		if err := s.Append([]Entry{e}); err != nil {
			t.Fatal(err)
		}
	}
	before := s.diskReads.Load()
	if got, _ := s.Entries(3, 10); fmt.Sprint(got) != fmt.Sprint(all[2:10]) {
		t.Fatalf("entries 3..10: %v", got)
	}
	if n := s.diskReads.Load() - before; n != 0 {
		t.Fatalf("%d disk reads for entries just appended", n)
	}

	// Truncate and append a new term: the memory copy must follow.
	if err := s.TruncateAfter(5); err != nil {
		t.Fatal(err)
	}
	repl := []Entry{{Index: 6, Term: 2, Data: []byte("x6")}, {Index: 7, Term: 2, Data: []byte("x7")}}
	if err := s.Append(repl); err != nil {
		t.Fatal(err)
	}
	want := append(append([]Entry(nil), all[:5]...), repl...)
	if got, _ := s.Entries(1, 7); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after truncate: %v", got)
	}

	// Past the memory window, entries come from disk, correctly.
	var big []Entry
	for i := uint64(8); i < 8+walCacheEntries+10; i++ {
		big = append(big, Entry{Index: i, Term: 2, Data: []byte(fmt.Sprintf("b%d", i))})
	}
	if err := s.Append(big); err != nil {
		t.Fatal(err)
	}
	before = s.diskReads.Load()
	if got, _ := s.Entries(1, 9); fmt.Sprint(got) != fmt.Sprint(append(want, big[:2]...)) {
		t.Fatalf("old entries: %v", got)
	}
	if s.diskReads.Load() == before {
		t.Fatal("entries older than the memory window did not come from disk")
	}

	// And after a reopen (nothing in memory) everything is still there.
	s.Close()
	r := openWAL(t, dir)
	if got, _ := r.Entries(5, 8); fmt.Sprint(got) != fmt.Sprint([]Entry{all[4], repl[0], repl[1], big[0]}) {
		t.Fatalf("after reopen: %v", got)
	}
}
