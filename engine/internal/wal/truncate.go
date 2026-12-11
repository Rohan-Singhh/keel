package wal

import (
	"io"
	"os"
	"path/filepath"
)

// truncateHook, when set (tests only), is called after each step of a
// truncation, so a test can copy the directory and check that a crash at
// that point leaves a log that opens.
var truncateHook func(step string)

func hook(step string) {
	if truncateHook != nil {
		truncateHook(step)
	}
}

// TruncateAfter deletes every record after index n, durably, and returns
// once that is on disk. The next append gets index n+1. n at or past
// LastIndex changes nothing; n = 0 empties the log.
//
// Raft needs this when a follower's log holds entries that conflict with
// the leader's: they are deleted, and the leader's entries take their
// place.
//
// The steps are ordered so a crash at any point leaves a log that opens
// and is contiguous: first delete whole segments after n, newest first
// (a crash leaves a shorter, still contiguous, list of segments), then cut
// the segment holding n just after record n. A crash before the cut
// leaves records after n in place: the truncation simply did not happen
// yet, which the caller (who has not replied to anyone) can redo.
func (l *Log) TruncateAfter(n uint64) error {
	return l.send(request{truncate: true, after: n}).err
}

// truncate runs in the writer goroutine.
func (l *Log) truncate(n uint64) error {
	if l.failErr != nil {
		return l.failErr
	}
	if n >= l.last.Load() {
		return nil
	}
	if err := l.doTruncate(n); err != nil {
		l.failErr = err // the files may be half changed: stop, like a failed sync
		return err
	}
	return nil
}

func (l *Log) doTruncate(n uint64) error {
	l.idxMu.RLock()
	segs := append([]uint64(nil), l.segs...)
	var cut int64 // offset just past record n, in the segment holding n
	if n > 0 {
		loc := l.locs[n-1]
		cut = loc.off + headerSize + int64(loc.size)
	}
	l.idxMu.RUnlock()

	// 1. Whole segments after n, newest first.
	keep := len(segs)
	for keep > 0 && segs[keep-1] > n {
		first := segs[keep-1]
		if first == l.segFirst && l.f != nil {
			// Windows will not delete a file that is open.
			if err := l.f.Close(); err != nil {
				return err
			}
			l.f = nil
		}
		if err := os.Remove(filepath.Join(l.dir, segmentName(first))); err != nil {
			return err
		}
		keep--
		hook("removed-" + segmentName(first))
	}
	if err := syncDir(l.dir); err != nil {
		return err
	}

	// 2. Cut the segment that holds n (if any), or start an empty log.
	var f *os.File
	var segFirst uint64
	var segSize int64
	if keep == 0 {
		var err error
		if f, err = createSegment(l.dir, 1); err != nil {
			return err
		}
		segFirst, segSize = 1, segmentHeaderSize
		hook("created-first")
	} else {
		segFirst = segs[keep-1]
		if segFirst == l.segFirst && l.f != nil {
			f, l.f = l.f, nil
		} else {
			if l.f != nil {
				l.f.Close() // an older segment is current only after the cut; drop the handle
				l.f = nil
			}
			var err error
			if f, err = os.OpenFile(filepath.Join(l.dir, segmentName(segFirst)), os.O_WRONLY, 0); err != nil {
				return err
			}
		}
		if err := f.Truncate(cut); err != nil {
			f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
		if _, err := f.Seek(cut, io.SeekStart); err != nil {
			f.Close()
			return err
		}
		segSize = cut
		hook("cut")
	}

	// 3. Carry on appending in that segment.
	l.f, l.segFirst, l.segSize = f, segFirst, segSize
	l.idxMu.Lock()
	l.locs = l.locs[:n]
	if keep == 0 {
		l.segs = []uint64{1}
	} else {
		l.segs = l.segs[:keep]
	}
	l.idxMu.Unlock()
	l.last.Store(n)
	return nil
}
