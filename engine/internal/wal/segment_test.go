package wal

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSegmentName(t *testing.T) {
	if got := segmentName(1); got != "00000000000000000001.wal" {
		t.Fatalf("segmentName(1) = %q", got)
	}
	for _, first := range []uint64{1, 14381, 1 << 62} {
		got, ok := parseSegmentName(segmentName(first))
		if !ok || got != first {
			t.Fatalf("round trip %d: got %d ok=%v", first, got, ok)
		}
	}
	for _, bad := range []string{"x.wal", "1.wal", "notes.txt", "0000000000000000000a.wal", "00000000000000000001.wal.tmp"} {
		if _, ok := parseSegmentName(bad); ok {
			t.Fatalf("parseSegmentName(%q) accepted", bad)
		}
	}
}

// writeSegment creates a segment starting at first holding the payloads,
// then appends extra raw bytes.
func writeSegment(t *testing.T, dir string, first uint64, payloads []string, extra []byte) string {
	t.Helper()
	f, err := createSegment(dir, first)
	if err != nil {
		t.Fatal(err)
	}
	var buf []byte
	for _, p := range payloads {
		buf = appendRecord(buf, []byte(p))
	}
	buf = append(buf, extra...)
	if _, err := f.Write(buf); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, segmentName(first))
}

func TestCreateAndScanSegment(t *testing.T) {
	dir := t.TempDir()
	path := writeSegment(t, dir, 5, []string{"a", "bb", "ccc"}, nil)

	var indexes []uint64
	var payloads []string
	res, err := scanSegment(path, 5, func(i uint64, p []byte) error {
		indexes = append(indexes, i)
		payloads = append(payloads, string(p))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(path)
	if res.count != 3 || res.err != nil || res.validSize != info.Size() {
		t.Fatalf("res = %+v, size %d", res, info.Size())
	}
	if len(indexes) != 3 || indexes[0] != 5 || indexes[2] != 7 || payloads[1] != "bb" {
		t.Fatalf("indexes %v payloads %v", indexes, payloads)
	}
}

func TestScanSegmentTornTail(t *testing.T) {
	dir := t.TempDir()
	half := appendRecord(nil, []byte("half a record"))
	half = half[:len(half)/2]
	path := writeSegment(t, dir, 1, []string{"a", "b", "c"}, half)
	info, _ := os.Stat(path)

	res, err := scanSegment(path, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.count != 3 || !errors.Is(res.err, errTorn) || res.validSize != info.Size()-int64(len(half)) {
		t.Fatalf("res = %+v", res)
	}
}

func TestScanSegmentWrongFirst(t *testing.T) {
	dir := t.TempDir()
	path := writeSegment(t, dir, 5, []string{"a"}, nil)
	if _, err := scanSegment(path, 6, nil); !errors.Is(err, errBadHeader) {
		t.Fatalf("err = %v, want errBadHeader", err)
	}
}

func TestScanSegmentShortHeader(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, segmentName(1))
	if err := os.WriteFile(path, []byte("KEELWAL"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := scanSegment(path, 1, nil); !errors.Is(err, errBadHeader) {
		t.Fatalf("err = %v, want errBadHeader", err)
	}
}

// A segment in the old format (no header checksum) is refused with a
// message that says why, not read with the wrong record layout.
func TestOldFormatSegmentIsRefused(t *testing.T) {
	dir := t.TempDir()
	hdr := make([]byte, segmentHeaderSize)
	copy(hdr, magicV1)
	hdr[8] = 1
	old := append(hdr, 5, 0, 0, 0, 1, 2, 3, 4, 'h', 'e', 'l', 'l', 'o') // a record in the old layout
	if err := os.WriteFile(filepath.Join(dir, segmentName(1)), old, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Open(dir, Options{})
	if err == nil || !strings.Contains(err.Error(), "older format") {
		t.Fatalf("Open: err = %v, want an older-format error", err)
	}
}
