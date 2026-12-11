package wal

import (
	"errors"
	"fmt"
	"testing"
)

// payloadsOf turns records into strings for easy comparison.
func payloadsOf(recs [][]byte) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r)
	}
	return out
}

func mustRead(t *testing.T, l *Log, lo, hi uint64) []string {
	t.Helper()
	recs, err := l.Read(lo, hi)
	if err != nil {
		t.Fatalf("Read(%d, %d): %v", lo, hi, err)
	}
	return payloadsOf(recs)
}

func TestReadOneAndRange(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{NoSync: true})
	defer l.Close()
	for i := 1; i <= 5; i++ {
		mustAppend(t, l, fmt.Sprintf("r%d", i))
	}
	if got := mustRead(t, l, 3, 3); fmt.Sprint(got) != "[r3]" {
		t.Fatalf("Read(3,3) = %v", got)
	}
	if got := mustRead(t, l, 2, 5); fmt.Sprint(got) != "[r2 r3 r4 r5]" {
		t.Fatalf("Read(2,5) = %v", got)
	}
}

func TestReadOutOfRange(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{NoSync: true})
	defer l.Close()
	mustAppend(t, l, "a")
	for _, r := range [][2]uint64{{0, 1}, {1, 2}, {2, 2}, {2, 1}} {
		if _, err := l.Read(r[0], r[1]); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("Read(%d, %d) err %v, want ErrOutOfRange", r[0], r[1], err)
		}
	}
}

// Reads must work across segment boundaries and after a reopen, when the
// offsets are rebuilt from the files.
func TestReadAcrossSegmentsAndReopen(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{NoSync: true, SegmentBytes: 64})
	var want []string
	for i := 1; i <= 40; i++ {
		p := fmt.Sprintf("record-%02d", i)
		want = append(want, p)
		mustAppend(t, l, p)
	}
	if n := len(segmentFiles(t, dir)); n < 5 {
		t.Fatalf("want several segments, got %d", n)
	}
	if got := mustRead(t, l, 1, 40); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("read before reopen: %v", got)
	}
	l.Close()

	l = mustOpen(t, dir, Options{NoSync: true, SegmentBytes: 64})
	defer l.Close()
	if got := mustRead(t, l, 7, 33); fmt.Sprint(got) != fmt.Sprint(want[6:33]) {
		t.Fatalf("read after reopen: %v", got)
	}
	mustAppend(t, l, "record-41")
	if got := mustRead(t, l, 40, 41); fmt.Sprint(got) != "[record-40 record-41]" {
		t.Fatalf("read after append: %v", got)
	}
}

func TestAppendBatch(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	defer l.Close()
	mustAppend(t, l, "a")
	before := l.syncCount.Load()
	first, err := l.AppendBatch([][]byte{[]byte("b"), []byte("c"), []byte("d")})
	if err != nil || first != 2 {
		t.Fatalf("AppendBatch = %d, %v; want 2", first, err)
	}
	if n := l.syncCount.Load() - before; n != 1 {
		t.Fatalf("a batch of 3 took %d syncs, want 1", n)
	}
	if l.LastIndex() != 4 {
		t.Fatalf("LastIndex %d", l.LastIndex())
	}
	if got := mustRead(t, l, 1, 4); fmt.Sprint(got) != "[a b c d]" {
		t.Fatalf("records %v", got)
	}
	if _, err := l.AppendBatch(nil); !errors.Is(err, ErrEmpty) {
		t.Fatalf("empty batch: %v", err)
	}
	if _, err := l.AppendBatch([][]byte{[]byte("x"), nil}); !errors.Is(err, ErrEmpty) {
		t.Fatalf("batch with an empty record: %v", err)
	}
	if l.LastIndex() != 4 {
		t.Fatal("a refused batch must append nothing")
	}
}
