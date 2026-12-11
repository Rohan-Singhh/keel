package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
)

// A segment file:
//
//	8 bytes  magic "KEELWAL1"
//	8 bytes  index of the first record in this file (uint64, little endian)
//	records, back to back
//
// A record's index is not stored: it is the segment's first index plus the
// record's position in the file.
const (
	magic             = "KEELWAL1"
	segmentHeaderSize = 16
	segmentExt        = ".wal"
	segmentDigits     = 20 // enough for any uint64, so names sort in index order
)

// errBadHeader means a segment file is too short or its header does not
// match what its name promises.
var errBadHeader = errors.New("wal: bad segment header")

// segmentName is the file name of the segment whose first record is first.
func segmentName(first uint64) string {
	return fmt.Sprintf("%0*d%s", segmentDigits, first, segmentExt)
}

// parseSegmentName returns the first index encoded in a segment file name.
// Any other file name returns ok=false.
func parseSegmentName(name string) (first uint64, ok bool) {
	if len(name) != segmentDigits+len(segmentExt) || name[segmentDigits:] != segmentExt {
		return 0, false
	}
	digits := name[:segmentDigits]
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, false
		}
	}
	first, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, false
	}
	return first, true
}

// createSegment creates a new segment file, writes and syncs its header, and
// returns it positioned at the end, ready for records.
func createSegment(dir string, first uint64) (*os.File, error) {
	path := filepath.Join(dir, segmentName(first))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	var hdr [segmentHeaderSize]byte
	copy(hdr[:8], magic)
	binary.LittleEndian.PutUint64(hdr[8:], first)
	if _, err := f.Write(hdr[:]); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// scanResult describes what scanSegment found in one file.
type scanResult struct {
	count     uint64 // good records
	validSize int64  // offset just past the last good record
	err       error  // nil, errTorn or errCorrupt: why scanning stopped early
}

// scanSegment reads every record of the segment at path, calling fn (if not
// nil) for each good one. A bad record stops the scan and is reported in
// scanResult.err, not as the returned error. The returned error is for I/O
// failures, a bad header, or an error returned by fn.
func scanSegment(path string, wantFirst uint64, fn func(index uint64, payload []byte) error) (scanResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return scanResult{}, err
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 1<<20)
	var hdr [segmentHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return scanResult{}, fmt.Errorf("%w: %s: too short", errBadHeader, filepath.Base(path))
	}
	if string(hdr[:8]) != magic {
		return scanResult{}, fmt.Errorf("%w: %s: wrong magic", errBadHeader, filepath.Base(path))
	}
	if got := binary.LittleEndian.Uint64(hdr[8:]); got != wantFirst {
		return scanResult{}, fmt.Errorf("%w: %s: first index %d, want %d", errBadHeader, filepath.Base(path), got, wantFirst)
	}

	res := scanResult{validSize: segmentHeaderSize}
	var buf []byte
	for {
		payload, n, err := readRecord(r, buf)
		if err == io.EOF {
			return res, nil
		}
		if errors.Is(err, errTorn) || errors.Is(err, errCorrupt) {
			res.err = err
			return res, nil
		}
		if err != nil {
			return res, err // I/O error: not a statement about the data
		}
		buf = payload
		if fn != nil {
			if err := fn(wantFirst+res.count, payload); err != nil {
				return res, err
			}
		}
		res.count++
		res.validSize += n
	}
}
