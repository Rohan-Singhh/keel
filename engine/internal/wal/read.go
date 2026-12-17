package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
)

// ErrOutOfRange is returned by Read for indexes outside 1..LastIndex.
var ErrOutOfRange = errors.New("wal: index out of range")

// Read returns records lo..hi (inclusive), in order. Each is a fresh copy.
// It uses the offsets recorded by Open and by every append, so it reads
// only the records asked for, one positioned read each, with no scan.
//
// Read may run alongside appends. It must not run alongside a
// TruncateAfter that removes the records being read (raft serialises the
// two under its own lock).
func (l *Log) Read(lo, hi uint64) ([][]byte, error) {
	if lo < 1 || hi < lo || hi > l.LastIndex() {
		return nil, fmt.Errorf("%w: %d..%d (log has 1..%d)", ErrOutOfRange, lo, hi, l.LastIndex())
	}
	l.idxMu.RLock()
	locs := append([]recordLoc(nil), l.locs[lo-1:hi]...)
	segs := append([]uint64(nil), l.segs...)
	l.idxMu.RUnlock()

	out := make([][]byte, 0, hi-lo+1)
	var f *os.File
	var fFirst uint64
	defer func() {
		if f != nil {
			f.Close()
		}
	}()
	for i, loc := range locs {
		index := lo + uint64(i)
		first := segmentOf(segs, index)
		if f == nil || first != fFirst {
			if f != nil {
				f.Close()
			}
			var err error
			if f, err = os.Open(filepath.Join(l.dir, segmentName(first))); err != nil {
				return nil, err
			}
			fFirst = first
		}
		rec := make([]byte, headerSize+int(loc.size))
		if _, err := f.ReadAt(rec, loc.off); err != nil {
			return nil, fmt.Errorf("wal: read record %d: %w", index, err)
		}
		payload := rec[headerSize:]
		if !headerOK(rec) || binary.LittleEndian.Uint32(rec[0:4]) != loc.size || crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(rec[4:8]) {
			return nil, fmt.Errorf("%w: record %d fails its checks on read", ErrCorrupt, index)
		}
		out = append(out, payload)
	}
	return out, nil
}

// segmentOf returns the first index of the segment holding index: the
// largest segment start at or below it.
func segmentOf(segs []uint64, index uint64) uint64 {
	i := sort.Search(len(segs), func(i int) bool { return segs[i] > index })
	return segs[i-1]
}
