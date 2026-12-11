package wal

import (
	"os"
	"runtime"
)

// maxBatch caps how many requests one write+sync covers.
const maxBatch = 1024

// request is one call waiting for the writer: an append of one or more
// records, or (truncate true) a TruncateAfter.
type request struct {
	payloads [][]byte
	truncate bool
	after    uint64      // truncate: keep records 1..after
	done     chan result // buffered, size 1
}

type result struct {
	index uint64 // append: index of the first record
	err   error
}

// recordLoc is where one record sits in its segment: the offset of its
// header and the length of its payload.
type recordLoc struct {
	off  int64
	size uint32
}

// Append writes payload as the next record and returns its index once the
// record is synced to disk. The caller must not change payload until Append
// returns.
//
// An error means the record is not known to be durable. It may still be on
// disk (for example if the sync failed after the write), so a caller must
// treat it as "unknown", not "absent".
func (l *Log) Append(payload []byte) (uint64, error) {
	return l.AppendBatch([][]byte{payload})
}

// AppendBatch writes payloads as consecutive records and returns the index
// of the first, once all of them are synced. They are never split by
// another caller's records and share one sync. Either every payload is
// valid or nothing is appended. Errors mean what they mean for Append.
func (l *Log) AppendBatch(payloads [][]byte) (uint64, error) {
	if len(payloads) == 0 {
		return 0, ErrEmpty
	}
	for _, p := range payloads {
		if len(p) == 0 {
			return 0, ErrEmpty
		}
		if len(p) > MaxPayload {
			return 0, ErrTooLarge
		}
	}
	r := l.send(request{payloads: payloads})
	return r.index, r.err
}

// send hands a request to the writer goroutine and waits for its answer.
func (l *Log) send(req request) result {
	req.done = make(chan result, 1)
	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return result{err: ErrClosed}
	}
	l.requests <- req
	l.mu.RUnlock()
	return <-req.done
}

// run is the writer goroutine: the only code that touches the segment file
// after Open. It takes one request (waiting if none), then every other
// append already queued, and commits them as one batch. While a batch is
// being synced, new requests queue up and form the next batch, so batches
// grow by themselves under load.
//
// A truncation is never mixed into a batch: appends queued before it are
// committed first, then it runs on its own, so requests take effect in the
// order they were sent.
func (l *Log) run() {
	defer close(l.done)
	batch := make([]request, 0, maxBatch)
	var buf []byte
	var carry *request // a truncation that ended the previous drain

	for {
		var first request
		if carry != nil {
			first, carry = *carry, nil
		} else {
			r, ok := <-l.requests
			if !ok {
				break
			}
			first = r
		}
		if first.truncate {
			first.done <- result{err: l.truncate(first.after)}
			continue
		}
		batch = append(batch[:0], first)
	drain:
		for len(batch) < maxBatch {
			select {
			case r, ok := <-l.requests:
				if !ok {
					break drain
				}
				if r.truncate {
					carry = &r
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
	var locs []recordLoc
	if l.failErr == nil {
		locs, l.failErr = l.writeBatch(batch, &buf)
	}
	if l.failErr != nil {
		for _, r := range batch {
			r.done <- result{err: l.failErr}
		}
		return buf
	}
	next := l.last.Load() + 1
	l.idxMu.Lock()
	l.locs = append(l.locs, locs...)
	l.idxMu.Unlock()
	l.last.Store(next + uint64(len(locs)) - 1) // before replying: LastIndex never lags an ack
	for _, r := range batch {
		r.done <- result{index: next}
		next += uint64(len(r.payloads))
	}
	return buf
}

// writeBatch encodes the batch into buf, starting new segments where the
// current one is full, writes it and syncs once. It returns where each
// record landed.
func (l *Log) writeBatch(batch []request, buf *[]byte) ([]recordLoc, error) {
	index := l.last.Load() + 1
	var locs []recordLoc
	for _, r := range batch {
		for _, p := range r.payloads {
			full := l.segSize+int64(len(*buf)) >= l.opts.SegmentBytes
			hasRecords := l.segSize+int64(len(*buf)) > segmentHeaderSize
			if full && hasRecords {
				if err := l.flush(buf); err != nil {
					return nil, err
				}
				if err := l.roll(index); err != nil {
					return nil, err
				}
			}
			locs = append(locs, recordLoc{off: l.segSize + int64(len(*buf)), size: uint32(len(p))})
			*buf = appendRecord(*buf, p)
			index++
		}
	}
	if err := l.flush(buf); err != nil {
		return nil, err
	}
	return locs, l.sync()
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
	l.idxMu.Lock()
	l.segs = append(l.segs, first)
	l.idxMu.Unlock()
	return syncDir(l.dir)
}

// finish runs when the writer exits: sync (unless failed) and close.
func (l *Log) finish() error {
	var err error
	if l.failErr == nil {
		err = l.sync()
	}
	if l.f == nil { // a failed truncation left no segment open
		return err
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
