package wal

import (
	"os"
	"runtime"
)

// maxBatch caps how many appends one write+sync covers.
const maxBatch = 1024

type request struct {
	payload []byte
	done    chan result // buffered, size 1
}

type result struct {
	index uint64
	err   error
}

// Append writes payload as the next record and returns its index once the
// record is synced to disk. The caller must not change payload until Append
// returns.
//
// An error means the record is not known to be durable. It may still be on
// disk (for example if the sync failed after the write), so a caller must
// treat it as "unknown", not "absent".
func (l *Log) Append(payload []byte) (uint64, error) {
	if len(payload) == 0 {
		return 0, ErrEmpty
	}
	if len(payload) > MaxPayload {
		return 0, ErrTooLarge
	}
	done := make(chan result, 1)

	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return 0, ErrClosed
	}
	l.requests <- request{payload: payload, done: done}
	l.mu.RUnlock()

	r := <-done
	return r.index, r.err
}

// run is the writer goroutine: the only code that touches the segment file
// after Open. It takes one request (waiting if none), then every other
// request already queued, and commits them as one batch. While a batch is
// being synced, new requests queue up and form the next batch, so batches
// grow by themselves under load.
func (l *Log) run() {
	defer close(l.done)
	batch := make([]request, 0, maxBatch)
	var buf []byte

	for first := range l.requests {
		batch = append(batch[:0], first)
	drain:
		for len(batch) < maxBatch {
			select {
			case r, ok := <-l.requests:
				if !ok {
					break drain
				}
				batch = append(batch, r)
			default:
				break drain
			}
		}
		buf = l.commit(batch, buf[:0])
	}
	l.closeErr = l.finish()
}

// commit writes and syncs one batch, then answers every caller in it.
func (l *Log) commit(batch []request, buf []byte) []byte {
	if l.failErr == nil {
		l.failErr = l.writeBatch(batch, &buf)
	}
	if l.failErr != nil {
		for _, r := range batch {
			r.done <- result{err: l.failErr}
		}
		return buf
	}
	next := l.last.Load() + 1
	l.last.Store(next + uint64(len(batch)) - 1) // before replying: LastIndex never lags an ack
	for i, r := range batch {
		r.done <- result{index: next + uint64(i)}
	}
	return buf
}

// writeBatch encodes the batch into buf, starting new segments where the
// current one is full, writes it and syncs once.
func (l *Log) writeBatch(batch []request, buf *[]byte) error {
	index := l.last.Load() + 1
	for _, r := range batch {
		full := l.segSize+int64(len(*buf)) >= l.opts.SegmentBytes
		hasRecords := l.segSize+int64(len(*buf)) > segmentHeaderSize
		if full && hasRecords {
			if err := l.flush(buf); err != nil {
				return err
			}
			if err := l.roll(index); err != nil {
				return err
			}
		}
		*buf = appendRecord(*buf, r.payload)
		index++
	}
	if err := l.flush(buf); err != nil {
		return err
	}
	return l.sync()
}

// flush writes buf to the current segment and empties it.
func (l *Log) flush(buf *[]byte) error {
	if len(*buf) == 0 {
		return nil
	}
	n, err := l.f.Write(*buf)
	l.segSize += int64(n)
	*buf = (*buf)[:0]
	return err
}

func (l *Log) sync() error {
	if l.opts.NoSync {
		return nil
	}
	l.syncCount.Add(1)
	return l.f.Sync()
}

// roll syncs and closes the current segment and starts a new one whose
// first record will have index first.
func (l *Log) roll(first uint64) error {
	if err := l.sync(); err != nil {
		return err
	}
	if err := l.f.Close(); err != nil {
		return err
	}
	f, err := createSegment(l.dir, first)
	if err != nil {
		return err
	}
	l.f, l.segFirst, l.segSize = f, first, segmentHeaderSize
	return syncDir(l.dir)
}

// finish runs when the writer exits: sync (unless failed) and close.
func (l *Log) finish() error {
	var err error
	if l.failErr == nil {
		err = l.sync()
	}
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// syncDir makes a newly created file's directory entry durable. Windows has
// no way to do this, so there it is skipped (see docs/LIMITS.md).
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
