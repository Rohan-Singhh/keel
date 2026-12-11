package wal

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// fill appends n records "r1".."rn".
func fill(t *testing.T, l *Log, n int) []string {
	t.Helper()
	var want []string
	for i := 1; i <= n; i++ {
		p := fmt.Sprintf("r%d", i)
		want = append(want, p)
		mustAppend(t, l, p)
	}
	return want
}

func TestTruncateAfterMidSegment(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{NoSync: true})
	fill(t, l, 6)
	if err := l.TruncateAfter(3); err != nil {
		t.Fatal(err)
	}
	if l.LastIndex() != 3 {
		t.Fatalf("LastIndex %d, want 3", l.LastIndex())
	}
	if got := mustAppend(t, l, "new4"); got != 4 {
		t.Fatalf("next append got index %d, want 4", got)
	}
	if got := replayAll(t, l); fmt.Sprint(got) != "[r1 r2 r3 new4]" {
		t.Fatalf("after truncate: %v", got)
	}
	if _, err := l.Read(5, 5); err == nil {
		t.Fatal("record 5 should be gone")
	}
	l.Close()

	l = mustOpen(t, dir, Options{NoSync: true})
	defer l.Close()
	if got := replayAll(t, l); fmt.Sprint(got) != "[r1 r2 r3 new4]" {
		t.Fatalf("after reopen: %v", got)
	}
}

func TestTruncateAfterAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	opts := Options{NoSync: true, SegmentBytes: 48}
	l := mustOpen(t, dir, opts)
	want := fill(t, l, 30)
	segsBefore := len(segmentFiles(t, dir))
	if segsBefore < 4 {
		t.Fatalf("want several segments, got %d", segsBefore)
	}
	for _, n := range []uint64{25, 17, 9} {
		if err := l.TruncateAfter(n); err != nil {
			t.Fatal(err)
		}
		if got := replayAll(t, l); fmt.Sprint(got) != fmt.Sprint(want[:n]) {
			t.Fatalf("after TruncateAfter(%d): %v", n, got)
		}
	}
	if len(segmentFiles(t, dir)) >= segsBefore {
		t.Fatal("segments after the cut should be deleted")
	}
	mustAppend(t, l, "after")
	l.Close()
	l = mustOpen(t, dir, opts)
	defer l.Close()
	if got := replayAll(t, l); fmt.Sprint(got) != fmt.Sprint(append(want[:9:9], "after")) {
		t.Fatalf("after reopen: %v", got)
	}
}

// Cutting exactly at the end of a segment deletes the next segment and
// leaves the earlier one whole.
func TestTruncateAfterAtSegmentBoundary(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{NoSync: true, SegmentBytes: 48})
	defer l.Close()
	want := fill(t, l, 20)
	firsts, err := listSegments(dir)
	if err != nil || len(firsts) < 3 {
		t.Fatalf("segments %v %v", firsts, err)
	}
	n := firsts[1] - 1 // last record of the first segment
	if err := l.TruncateAfter(n); err != nil {
		t.Fatal(err)
	}
	if got, _ := listSegments(dir); len(got) != 1 {
		t.Fatalf("segments left %v, want only the first", got)
	}
	if got := replayAll(t, l); fmt.Sprint(got) != fmt.Sprint(want[:n]) {
		t.Fatalf("records %v", got)
	}
	if i := mustAppend(t, l, "x"); i != n+1 {
		t.Fatalf("append index %d", i)
	}
}

func TestTruncateAfterZeroAndNoop(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{NoSync: true, SegmentBytes: 48})
	defer l.Close()
	fill(t, l, 10)
	if err := l.TruncateAfter(10); err != nil || l.LastIndex() != 10 {
		t.Fatalf("truncating after the last record must change nothing: %v %d", err, l.LastIndex())
	}
	if err := l.TruncateAfter(0); err != nil {
		t.Fatal(err)
	}
	if l.LastIndex() != 0 || len(replayAll(t, l)) != 0 {
		t.Fatal("log should be empty")
	}
	if i := mustAppend(t, l, "fresh"); i != 1 {
		t.Fatalf("first append after emptying got %d", i)
	}
}

// copyDir copies every file in src to dst: what the disk holds at this
// instant. A process killed now would leave exactly this (the data is
// already in the operating system), so reopening the copy is reopening
// after a crash at this point.
func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		in, err := os.Open(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out, err := os.Create(filepath.Join(dst, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			t.Fatal(err)
		}
		in.Close()
		out.Close()
	}
}

// The crash-safety test for truncation. A copy of the directory is taken
// at every step of TruncateAfter (after each segment is deleted, after the
// cut). Each copy must open, be contiguous, and hold either the whole old
// log or a prefix of it that is at least the new log. Never a gap, never
// an error: a crash mid-truncation leaves "not truncated yet" or "done".
func TestTruncateAfterCrashPoints(t *testing.T) {
	for _, n := range []uint64{0, 5, 13, 22} {
		t.Run(fmt.Sprintf("after%d", n), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{NoSync: true, SegmentBytes: 48}
			l := mustOpen(t, dir, opts)
			want := fill(t, l, 30)

			var copies []string
			truncateHook = func(step string) {
				c := filepath.Join(t.TempDir(), fmt.Sprintf("%02d-%s", len(copies), step))
				copyDir(t, dir, c)
				copies = append(copies, c)
			}
			defer func() { truncateHook = nil }()
			if err := l.TruncateAfter(n); err != nil {
				t.Fatal(err)
			}
			l.Close()
			if len(copies) < 2 {
				t.Fatalf("only %d crash points; the hook is not called at each step", len(copies))
			}

			for _, c := range copies {
				cl, err := Open(c, opts)
				if err != nil {
					t.Fatalf("copy %s does not open: %v", filepath.Base(c), err)
				}
				got := replayAll(t, cl)
				cl.Close()
				if uint64(len(got)) < n || fmt.Sprint(got) != fmt.Sprint(want[:len(got)]) {
					t.Fatalf("copy %s holds %v: not a prefix of the old log at least %d long", filepath.Base(c), got, n)
				}
			}
		})
	}
}
