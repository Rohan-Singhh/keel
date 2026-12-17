package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func mustOpen(t *testing.T, dir string, opts Options) *Log {
	t.Helper()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return l
}

func mustAppend(t *testing.T, l *Log, payload string) uint64 {
	t.Helper()
	i, err := l.Append([]byte(payload))
	if err != nil {
		t.Fatalf("Append(%q): %v", payload, err)
	}
	return i
}

func replayAll(t *testing.T, l *Log) []string {
	t.Helper()
	var out []string
	var want uint64 = 1
	err := l.Replay(func(i uint64, p []byte) error {
		if i != want {
			return fmt.Errorf("replay index %d, want %d", i, want)
		}
		want++
		out = append(out, string(p))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return out
}

func segmentFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if _, ok := parseSegmentName(e.Name()); ok {
			names = append(names, e.Name())
		}
	}
	return names
}

func TestOpenEmptyDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	l := mustOpen(t, dir, Options{})
	defer l.Close()
	if l.LastIndex() != 0 {
		t.Fatalf("LastIndex = %d", l.LastIndex())
	}
	if n := len(segmentFiles(t, dir)); n != 1 {
		t.Fatalf("%d segment files, want 1", n)
	}
}

func TestAppendReplay(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	defer l.Close()
	for i, p := range []string{"a", "b", "c"} {
		if got := mustAppend(t, l, p); got != uint64(i+1) {
			t.Fatalf("index %d, want %d", got, i+1)
		}
	}
	if got := replayAll(t, l); fmt.Sprint(got) != "[a b c]" {
		t.Fatalf("replay %v", got)
	}
}

func TestReopenKeepsRecords(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{})
	for i := 0; i < 100; i++ {
		mustAppend(t, l, fmt.Sprintf("r%d", i))
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l = mustOpen(t, dir, Options{})
	defer l.Close()
	if l.LastIndex() != 100 {
		t.Fatalf("LastIndex = %d", l.LastIndex())
	}
	if got := mustAppend(t, l, "next"); got != 101 {
		t.Fatalf("next index %d", got)
	}
	if got := replayAll(t, l); len(got) != 101 || got[0] != "r0" || got[100] != "next" {
		t.Fatalf("replay len %d", len(got))
	}
}

// fiveRecordSegment returns the bytes of a closed log holding "record-1" ..
// "record-5", and the offset where record 4 ends.
func fiveRecordSegment(t *testing.T) (data []byte, end4 int) {
	t.Helper()
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{})
	for i := 1; i <= 5; i++ {
		mustAppend(t, l, fmt.Sprintf("record-%d", i))
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, segmentName(1)))
	if err != nil {
		t.Fatal(err)
	}
	return data, segmentHeaderSize + 4*(headerSize+len("record-1"))
}

func TestTornTailEveryOffset(t *testing.T) {
	data, end4 := fiveRecordSegment(t)
	for size := end4 + 1; size < len(data); size++ {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, segmentName(1)), data[:size], 0o644); err != nil {
			t.Fatal(err)
		}
		l := mustOpen(t, dir, Options{})
		if l.LastIndex() != 4 {
			t.Fatalf("size %d: LastIndex = %d, want 4", size, l.LastIndex())
		}
		if got := replayAll(t, l); len(got) != 4 || got[3] != "record-4" {
			t.Fatalf("size %d: replay %v", size, got)
		}
		if got := mustAppend(t, l, "after"); got != 5 {
			t.Fatalf("size %d: append index %d", size, got)
		}
		l.Close()
		l = mustOpen(t, dir, Options{})
		if got := replayAll(t, l); len(got) != 5 || got[4] != "after" {
			t.Fatalf("size %d: replay after reopen %v", size, got)
		}
		l.Close()
	}
}

func TestCorruptTailRecordDropped(t *testing.T) {
	data, end4 := fiveRecordSegment(t)
	data[end4+headerSize] ^= 0xFF // first payload byte of record 5
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, segmentName(1)), data, 0o644); err != nil {
		t.Fatal(err)
	}
	l := mustOpen(t, dir, Options{})
	defer l.Close()
	if l.LastIndex() != 4 {
		t.Fatalf("LastIndex = %d, want 4", l.LastIndex())
	}
}

func TestCorruptEarlierSegment(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{SegmentBytes: 256})
	for len(segmentFiles(t, dir)) < 3 {
		mustAppend(t, l, "thirty-two bytes of payload data")
	}
	l.Close()
	path := filepath.Join(dir, segmentName(1))
	data, _ := os.ReadFile(path)
	data[segmentHeaderSize+headerSize] ^= 0xFF
	os.WriteFile(path, data, 0o644)

	_, err := Open(dir, Options{SegmentBytes: 256})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestSegmentRolling(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 256}
	l := mustOpen(t, dir, opts)
	for i := 0; i < 200; i++ {
		mustAppend(t, l, fmt.Sprintf("%032d", i))
	}
	if n := len(segmentFiles(t, dir)); n < 2 {
		t.Fatalf("%d segments, want more than 1", n)
	}
	if got := replayAll(t, l); len(got) != 200 || got[199] != fmt.Sprintf("%032d", 199) {
		t.Fatalf("replay len %d", len(got))
	}
	l.Close()
	l = mustOpen(t, dir, opts)
	defer l.Close()
	if l.LastIndex() != 200 || len(replayAll(t, l)) != 200 {
		t.Fatalf("after reopen LastIndex = %d", l.LastIndex())
	}
}

func TestConcurrentAppend(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{NoSync: true})
	defer l.Close()
	const goroutines, each = 64, 200
	var mu sync.Mutex
	wrote := map[uint64]string{}
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				p := fmt.Sprintf("g%d-%d", g, i)
				idx, err := l.Append([]byte(p))
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				if _, dup := wrote[idx]; dup {
					t.Errorf("index %d handed out twice", idx)
				}
				wrote[idx] = p
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(wrote) != goroutines*each {
		t.Fatalf("%d indexes, want %d", len(wrote), goroutines*each)
	}
	got := replayAll(t, l)
	for i, p := range got {
		if wrote[uint64(i+1)] != p {
			t.Fatalf("index %d: replay %q, appended %q", i+1, p, wrote[uint64(i+1)])
		}
	}
}

func TestGroupCommitBatches(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	defer l.Close()
	const goroutines, each = 64, 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := l.Append([]byte("x")); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	syncs := l.syncCount.Load()
	t.Logf("%d appends, %d syncs", goroutines*each, syncs)
	if syncs >= goroutines*each {
		t.Fatalf("%d syncs for %d appends: no batching", syncs, goroutines*each)
	}
}

func TestOpenIgnoresStrayFiles(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{})
	mustAppend(t, l, "a")
	mustAppend(t, l, "b")
	mustAppend(t, l, "c")
	l.Close()
	for _, name := range []string{"notes.txt", "LOCK", "5.tmp"} {
		os.WriteFile(filepath.Join(dir, name), []byte("junk"), 0o644)
	}
	l = mustOpen(t, dir, Options{})
	defer l.Close()
	if got := replayAll(t, l); fmt.Sprint(got) != "[a b c]" {
		t.Fatalf("replay %v", got)
	}
}

func TestAppendAfterClose(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestAppendRejectsBadPayload(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	defer l.Close()
	mustAppend(t, l, "first")
	if _, err := l.Append(nil); !errors.Is(err, ErrEmpty) {
		t.Fatalf("nil: err = %v", err)
	}
	if _, err := l.Append([]byte{}); !errors.Is(err, ErrEmpty) {
		t.Fatalf("empty: err = %v", err)
	}
	if _, err := l.Append(make([]byte, MaxPayload+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("too large: err = %v", err)
	}
	if got := mustAppend(t, l, "second"); got != 2 {
		t.Fatalf("index after rejects = %d, want 2", got)
	}
}

func TestReplayStopsOnCallbackError(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	defer l.Close()
	for _, p := range []string{"a", "b", "c"} {
		mustAppend(t, l, p)
	}
	errStop := errors.New("stop")
	var seen []uint64
	err := l.Replay(func(i uint64, _ []byte) error {
		seen = append(seen, i)
		if i == 2 {
			return errStop
		}
		return nil
	})
	if !errors.Is(err, errStop) || len(seen) != 2 {
		t.Fatalf("err = %v, seen %v", err, seen)
	}
}

func TestPartialHeaderLastSegment(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 256}
	l := mustOpen(t, dir, opts)
	for len(segmentFiles(t, dir)) < 2 {
		mustAppend(t, l, "thirty-two bytes of payload data")
	}
	l.Close()
	l = mustOpen(t, dir, opts)
	last := l.LastIndex()
	l.Close()

	partial := filepath.Join(dir, segmentName(last+1))
	if err := os.WriteFile(partial, []byte("KEELWAL"), 0o644); err != nil {
		t.Fatal(err)
	}
	l = mustOpen(t, dir, opts)
	defer l.Close()
	if _, err := os.Stat(partial); !os.IsNotExist(err) {
		t.Fatalf("partial segment still present: %v", err)
	}
	if l.LastIndex() != last {
		t.Fatalf("LastIndex = %d, want %d", l.LastIndex(), last)
	}
	if got := mustAppend(t, l, "continues"); got != last+1 {
		t.Fatalf("append index %d, want %d", got, last+1)
	}
}

// Review fix, stage 6: damage in the middle of the last segment used to be
// cut like a torn tail, silently dropping records the node had already
// acknowledged (on a cluster: entries it had promised the leader). Only a
// file that ends inside the bad record is a torn write; anything after a
// bad record means real damage, and Open refuses.
func TestDamageInTheMiddleOfTheLastSegmentIsCorrupt(t *testing.T) {
	data, _ := fiveRecordSegment(t)
	rec := headerSize + len("record-1")
	cases := map[string]func(d []byte){
		"payload byte of record 2": func(d []byte) { d[segmentHeaderSize+rec+headerSize] ^= 0xFF },
		"checksum of record 1":     func(d []byte) { d[segmentHeaderSize+4] ^= 0x01 },
		"length of record 3 too big": func(d []byte) {
			d[segmentHeaderSize+2*rec+3] = 0xFF // length > MaxPayload
		},
		"length of record 3 zeroed": func(d []byte) {
			copy(d[segmentHeaderSize+2*rec:], []byte{0, 0, 0, 0})
		},
		"length of record 4 grown within the file": func(d []byte) {
			d[segmentHeaderSize+3*rec] += 2 // claims 2 bytes of record 5
		},
		// A length that points past the end of the file used to read as a
		// torn write and cut every record from there on.
		"length of record 2 grown past the end of the file": func(d []byte) {
			d[segmentHeaderSize+rec+2] ^= 0x10 // about 1 MiB, under MaxPayload
		},
		"length of the last record grown past the end of the file": func(d []byte) {
			d[segmentHeaderSize+4*rec+2] ^= 0x10
		},
	}
	for name, damage := range cases {
		t.Run(name, func(t *testing.T) {
			d := append([]byte(nil), data...)
			damage(d)
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, segmentName(1)), d, 0o644); err != nil {
				t.Fatal(err)
			}
			l, err := Open(dir, Options{})
			if !errors.Is(err, ErrCorrupt) {
				if l != nil {
					l.Close()
					t.Fatalf("Open: err = %v, LastIndex %d; want ErrCorrupt", err, l.LastIndex())
				}
				t.Fatalf("Open: err = %v, want ErrCorrupt", err)
			}
			// Nothing was cut: the file is as it was found, for a human to look at.
			if got, _ := os.ReadFile(filepath.Join(dir, segmentName(1))); len(got) != len(d) {
				t.Fatalf("file cut from %d to %d bytes", len(d), len(got))
			}
		})
	}
}

// A crash can leave zeros after the last record (space the file system
// extended but never filled). A record is never zero length, so zeros are
// not data: they are cut like a torn tail.
func TestZerosAfterTheLastRecordAreATornTail(t *testing.T) {
	data, _ := fiveRecordSegment(t)
	dir := t.TempDir()
	d := append(append([]byte(nil), data...), make([]byte, 100)...)
	if err := os.WriteFile(filepath.Join(dir, segmentName(1)), d, 0o644); err != nil {
		t.Fatal(err)
	}
	l := mustOpen(t, dir, Options{})
	defer l.Close()
	if l.LastIndex() != 5 {
		t.Fatalf("LastIndex = %d, want 5", l.LastIndex())
	}
}

// But a zero length followed by something that is not zeros is damage.
func TestZeroLengthFollowedByDataIsCorrupt(t *testing.T) {
	data, _ := fiveRecordSegment(t)
	dir := t.TempDir()
	d := append(append([]byte(nil), data...), make([]byte, 20)...)
	d[len(d)-1] = 7
	if err := os.WriteFile(filepath.Join(dir, segmentName(1)), d, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

// Power loss during the last, unsynced batch: the file system may have
// extended the file while some of the batch's pages read back as zeros.
// The bad last record followed only by zeros is a torn tail and is cut;
// nothing after it was ever acknowledged. (Review fix, stage 6: these
// were refused as ErrCorrupt.)
func TestBadLastRecordFollowedByZerosIsATornTail(t *testing.T) {
	data, end4 := fiveRecordSegment(t)
	zeros := make([]byte, 4096)
	cases := map[string][]byte{
		// Record 5's payload partly zeroed, then 4 KiB of zeros.
		"payload partly zeroed": func() []byte {
			d := append([]byte(nil), data...)
			for i := len(d) - 4; i < len(d); i++ {
				d[i] = 0
			}
			return append(d, zeros...)
		}(),
		// Only record 5's length was written, then zeros.
		"only the length written": append(append([]byte(nil), data[:end4+4]...), zeros...),
		// A length no record can have (the page held garbage), then zeros.
		"impossible length, then zeros": func() []byte {
			d := append([]byte(nil), data[:end4]...)
			d = append(d, 0xFF, 0xFF, 0xFF, 0xFF)
			return append(d, zeros...)
		}(),
	}
	for name, d := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, segmentName(1)), d, 0o644); err != nil {
				t.Fatal(err)
			}
			l, err := Open(dir, Options{})
			if err != nil {
				t.Fatalf("Open: %v, want the tail cut", err)
			}
			defer l.Close()
			if l.LastIndex() != 4 {
				t.Fatalf("LastIndex = %d, want 4", l.LastIndex())
			}
		})
	}
}

// But anything that is not zero after the bad record is damage: data
// after the zeros, or non-zero bytes right after it.
func TestBadLastRecordFollowedByDataIsCorrupt(t *testing.T) {
	data, end4 := fiveRecordSegment(t)
	cases := map[string][]byte{
		"data after the zeros": func() []byte {
			d := append([]byte(nil), data...)
			for i := len(d) - 4; i < len(d); i++ {
				d[i] = 0
			}
			d = append(d, make([]byte, 4096)...)
			d[len(d)-1] = 7
			return d
		}(),
		"non-zero bytes right after the bad record": func() []byte {
			d := append([]byte(nil), data...)
			d[len(d)-1] ^= 0xFF // record 5 fails its checksum
			return append(d, 1, 2, 3, 4)
		}(),
		"impossible length, then data": func() []byte {
			d := append([]byte(nil), data[:end4]...)
			d = append(d, 0xFF, 0xFF, 0xFF, 0xFF)
			d = append(d, make([]byte, 100)...)
			d[len(d)-50] = 9
			return d
		}(),
	}
	for name, d := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, segmentName(1)), d, 0o644); err != nil {
				t.Fatal(err)
			}
			l, err := Open(dir, Options{})
			if !errors.Is(err, ErrCorrupt) {
				if l != nil {
					l.Close()
				}
				t.Fatalf("Open: err = %v, want ErrCorrupt", err)
			}
		})
	}
}
