package wal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

// DefaultSegmentBytes is the size past which the log starts a new segment.
const DefaultSegmentBytes = 64 << 20

// Options tune a Log.
type Options struct {
	// SegmentBytes: start a new segment file once the current one reaches
	// this size. Zero means DefaultSegmentBytes.
	SegmentBytes int64
	// NoSync skips syncing to disk. Appends are then NOT durable. For tests
	// and benchmarks only.
	NoSync bool
}

var (
	// ErrClosed is returned by Append after Close.
	ErrClosed = errors.New("wal: log closed")
	// ErrCorrupt is returned by Open or Replay when a record that is not at
	// the very end of the log fails its checks. That cannot be explained by
	// a crash mid-write, so the log refuses to guess.
	ErrCorrupt = errors.New("wal: log corrupt")
)

// Log is an append-only, durable sequence of records. Indexes start at 1
// and have no gaps. Safe for concurrent use.
type Log struct {
	dir  string
	opts Options

	last      atomic.Uint64 // index of the last durable record
	syncCount atomic.Int64  // file syncs performed; tests read it

	// Close coordination. Append holds mu for reading while it hands a
	// request to the writer, so Close (which takes it for writing) knows no
	// Append is mid-send when it closes the channel.
	mu       sync.RWMutex
	closed   bool
	requests chan request
	done     chan struct{} // closed when the writer goroutine has exited
	closeErr error         // set by the writer before done is closed

	// Where each record is, so Read needs no scan. Written by Open and by
	// the writer goroutine (after a batch is synced, and by TruncateAfter);
	// read by Read. locs[i] is record i+1; segs holds the first index of
	// every segment, ascending.
	idxMu sync.RWMutex
	locs  []recordLoc
	segs  []uint64

	// Owned by the writer goroutine once Open returns.
	f        *os.File // current (last) segment
	segFirst uint64   // first index in the current segment
	segSize  int64    // bytes in the current segment
	failErr  error    // first write or sync error; latched forever
}

// Open opens the log in dir, creating dir and the first segment if needed.
//
// Recovery rules:
//   - Files whose names are not segment names are ignored.
//   - Segments must be contiguous, starting at index 1.
//   - A bad record at the very end of the last segment (the file ends inside
//     it, or only zeros follow it) is a crash mid-write: the file is cut
//     back to the last good record. That record was never acknowledged:
//     a batch is acknowledged only after it is synced, and a synced batch
//     is never cut short by a later crash.
//   - A bad record with more data after it is damage, wherever it is:
//     ErrCorrupt, and the file is left as found. Cutting there would drop
//     records that were acknowledged (review fix, stage 6).
//   - A last segment holding no more than a partial header is a crash while
//     starting a new segment: it is removed.
//   - A bad record anywhere else is reported as ErrCorrupt.
func Open(dir string, opts Options) (*Log, error) {
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = DefaultSegmentBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	firsts, err := listSegments(dir)
	if err != nil {
		return nil, err
	}

	l := &Log{dir: dir, opts: opts}
	expected := uint64(1) // first index the next segment must start at
	var lastSize int64

	for i := 0; i < len(firsts); i++ {
		first := firsts[i]
		path := filepath.Join(dir, segmentName(first))
		isLast := i == len(firsts)-1
		if first != expected {
			return nil, fmt.Errorf("%w: segment %s starts at %d, want %d (segments not contiguous)",
				ErrCorrupt, segmentName(first), first, expected)
		}

		off := int64(segmentHeaderSize)
		res, err := scanSegment(path, first, func(_ uint64, p []byte) error {
			l.locs = append(l.locs, recordLoc{off: off, size: uint32(len(p))})
			off += int64(headerSize + len(p))
			return nil
		})
		if errors.Is(err, errBadHeader) && isLast && fileSize(path) <= segmentHeaderSize {
			// Crash while creating this segment: it never held a record.
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			firsts = firsts[:i]
			break
		}
		if err != nil {
			return nil, err
		}
		if res.err != nil {
			if !isLast || errors.Is(res.err, errCorrupt) {
				return nil, fmt.Errorf("%w: %s at offset %d: %v", ErrCorrupt, segmentName(first), res.validSize, res.err)
			}
			if err := truncateFile(path, res.validSize); err != nil {
				return nil, err
			}
		}
		expected = first + res.count
		lastSize = res.validSize
		l.segs = append(l.segs, first)
	}

	if len(firsts) == 0 {
		f, err := createSegment(dir, 1)
		if err != nil {
			return nil, err
		}
		l.f, l.segFirst, l.segSize = f, 1, segmentHeaderSize
		l.segs = []uint64{1}
	} else {
		first := firsts[len(firsts)-1]
		f, err := os.OpenFile(filepath.Join(dir, segmentName(first)), os.O_WRONLY, 0)
		if err != nil {
			return nil, err
		}
		if _, err := f.Seek(lastSize, io.SeekStart); err != nil {
			f.Close()
			return nil, err
		}
		l.f, l.segFirst, l.segSize = f, first, lastSize
	}
	l.last.Store(expected - 1)

	l.requests = make(chan request, maxBatch)
	l.done = make(chan struct{})
	go l.run()
	return l, nil
}

// LastIndex returns the index of the last durable record, 0 if none.
func (l *Log) LastIndex() uint64 { return l.last.Load() }

// errStopReplay ends a scan once Replay has passed the index it started with.
var errStopReplay = errors.New("wal: stop replay")

// Replay calls fn for every record from index 1 up to LastIndex at the time
// of the call, in order. The payload slice is only valid during the call.
// If fn returns an error, Replay stops and returns it.
func (l *Log) Replay(fn func(index uint64, payload []byte) error) error {
	limit := l.LastIndex()
	if limit == 0 {
		return nil
	}
	firsts, err := listSegments(l.dir)
	if err != nil {
		return err
	}
	for _, first := range firsts {
		if first > limit {
			break
		}
		res, err := scanSegment(filepath.Join(l.dir, segmentName(first)), first, func(i uint64, p []byte) error {
			if i > limit {
				return errStopReplay
			}
			return fn(i, p)
		})
		if errors.Is(err, errStopReplay) {
			return nil
		}
		if err != nil {
			return err
		}
		if res.err != nil && first+res.count <= limit {
			return fmt.Errorf("%w: %s: %v", ErrCorrupt, segmentName(first), res.err)
		}
	}
	return nil
}

// Close waits for queued appends to finish, syncs and closes the current
// segment. Appends made after Close return ErrClosed. Closing twice is a
// no-op.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.requests)
	l.mu.Unlock()

	<-l.done
	return l.closeErr
}

// listSegments returns the first index of every segment in dir, sorted.
func listSegments(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var firsts []uint64
	for _, e := range entries {
		if first, ok := parseSegmentName(e.Name()); ok && e.Type().IsRegular() {
			firsts = append(firsts, first)
		}
	}
	sort.Slice(firsts, func(i, j int) bool { return firsts[i] < firsts[j] })
	return firsts, nil
}

func fileSize(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return -1
	}
	return info.Size()
}

func truncateFile(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
