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
//	8 bytes  magic "KEELWAL2" (KEELWAL1 had no header checksum)
//	8 bytes  index of the first record in this file (uint64, little endian)
//	records, back to back
//
// A record's index is not stored: it is the segment's first index plus the
// record's position in the file.
const (
	magic             = "KEELWAL2"
	magicV1           = "KEELWAL1"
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

// tornAt decides what the bad record starting at off is. It is a torn
// write (true: safe to cut) only if nothing but zeros follows it: the file
// ends inside it or at its claimed end, or everything after its claimed end
// is zero. A crash mid-write leaves the last batch short, never followed
// by more data, and zeros count as no data: a file system may extend a
// file before its bytes land (power loss on NTFS reads such pages back as
// zeros), and a record is never zero length. A length no record can have
// is checked from just after the header. Anything else is damage (false):
// cutting there would drop records after it that were synced and
// acknowledged.
//
// (Review fix, stage 6: any bad record in the last segment used to be cut,
// so one flipped byte in the middle silently dropped acknowledged records,
// and on a cluster a node could forget entries it had promised the leader.
// Second review fix: a bad last record followed only by zeros was then
// refused, though it is the torn tail of a batch never acknowledged.
// Third: the length is read only from a header that passes its own
// checksum; a damaged length that pointed past the end of the file used to
// read as torn, and cut every record after it.)
func tornAt(f *os.File, off int64) (bool, error) {
	st, err := f.Stat()
	if err != nil {
		return false, err
	}
	size := st.Size()
	if size-off < headerSize {
		return true, nil // the file ends inside the header
	}
	var hdr [headerSize]byte
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		return false, err
	}
	length := int64(binary.LittleEndian.Uint32(hdr[0:4]))
	switch {
	case !headerOK(hdr[:]):
		// The length is not to be trusted, so it cannot say where the
		// record ends. A header only partly written is followed by
		// nothing, or by zeros: the payload never landed, so the record
		// was never acknowledged. Anything else after it is damage. (A
		// header of zeros fails its checksum too, and lands here.)
		return allZero(f, off+headerSize, size)
	case length == 0:
		zeros, err := allZero(f, off, size)
		if err != nil {
			return false, err
		}
		return zeros, nil
	case length > MaxPayload:
		// Never written by this log: garbage, torn only if zeros follow.
		return allZero(f, off+headerSize, size)
	default:
		end := off + headerSize + length
		if end >= size {
			return true, nil // the file ends inside (or right at the end of) the bad record
		}
		return allZero(f, end, size) // zeros after it: torn; data: damage
	}
}

// allZero reports whether every byte of f from off to size is zero.
func allZero(f *os.File, off, size int64) (bool, error) {
	buf := make([]byte, 64<<10)
	for off < size {
		n := int64(len(buf))
		if size-off < n {
			n = size - off
		}
		if _, err := f.ReadAt(buf[:n], off); err != nil {
			return false, err
		}
		for _, b := range buf[:n] {
			if b != 0 {
				return false, nil
			}
		}
		off += n
	}
	return true, nil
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
	if string(hdr[:8]) == magicV1 {
		return scanResult{}, fmt.Errorf("%w: %s: written by an older format (KEELWAL1); start from empty data", errBadHeader, filepath.Base(path))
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
			// Whether the bad record is a torn write or damage depends on
			// what follows it in the file, not on which check failed.
			torn, err := tornAt(f, res.validSize)
			if err != nil {
				return res, err
			}
			res.err = errCorrupt
			if torn {
				res.err = errTorn
			}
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
