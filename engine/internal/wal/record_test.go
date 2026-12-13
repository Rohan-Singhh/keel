package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestRecordRoundTrip(t *testing.T) {
	big := bytes.Repeat([]byte{0xAB}, 1<<20)
	for _, payload := range [][]byte{[]byte("hello"), big} {
		framed := appendRecord(nil, payload)
		got, n, err := readRecord(bytes.NewReader(framed), nil)
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("payload mismatch: got %d bytes, want %d", len(got), len(payload))
		}
		if n != int64(headerSize+len(payload)) {
			t.Fatalf("n = %d, want %d", n, headerSize+len(payload))
		}
	}
}

func TestReadRecordCleanEOF(t *testing.T) {
	_, _, err := readRecord(bytes.NewReader(nil), nil)
	if err != io.EOF {
		t.Fatalf("err = %v, want io.EOF", err)
	}
}

func TestReadRecordTorn(t *testing.T) {
	framed := appendRecord(nil, []byte("hello world"))
	for cut := 1; cut < len(framed); cut++ {
		_, _, err := readRecord(bytes.NewReader(framed[:cut]), nil)
		if !errors.Is(err, errTorn) {
			t.Fatalf("cut at %d: err = %v, want errTorn", cut, err)
		}
	}
}

// failingReader returns data, then a read error that is not EOF (a disk I/O
// error, say).
type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// Review fix: an I/O error is not a torn record. Treating it as one would
// make Open cut off acknowledged records.
func TestReadRecordIOErrorIsNotTorn(t *testing.T) {
	errDisk := errors.New("disk read failed")
	framed := appendRecord(nil, []byte("hello world"))
	for _, cut := range []int{0, 3, headerSize, headerSize + 4} {
		_, _, err := readRecord(&failingReader{data: framed[:cut], err: errDisk}, nil)
		if !errors.Is(err, errDisk) {
			t.Fatalf("cut %d: err = %v, want the disk error", cut, err)
		}
	}
}

func TestReadRecordZeroLength(t *testing.T) {
	_, _, err := readRecord(bytes.NewReader(make([]byte, headerSize)), nil)
	if !errors.Is(err, errTorn) {
		t.Fatalf("err = %v, want errTorn", err)
	}
}

func TestReadRecordBadCRC(t *testing.T) {
	framed := appendRecord(nil, []byte("hello"))
	framed[headerSize] ^= 0xFF
	_, _, err := readRecord(bytes.NewReader(framed), nil)
	if !errors.Is(err, errCorrupt) {
		t.Fatalf("err = %v, want errCorrupt", err)
	}
}

func TestReadRecordHugeLength(t *testing.T) {
	hdr := make([]byte, headerSize)
	binary.LittleEndian.PutUint32(hdr[0:4], 0xFFFFFFFF)
	_, _, err := readRecord(bytes.NewReader(hdr), nil)
	if !errors.Is(err, errCorrupt) {
		t.Fatalf("err = %v, want errCorrupt", err)
	}
}

// A damaged length is caught by the header checksum, whatever it claims.
func TestReadRecordDamagedLength(t *testing.T) {
	framed := appendRecord(nil, []byte("hello"))
	framed[0]++ // claims 6 bytes; the payload checksum alone would only fail on short data
	_, _, err := readRecord(bytes.NewReader(append(framed, 'x')), nil)
	if !errors.Is(err, errCorrupt) {
		t.Fatalf("err = %v, want errCorrupt", err)
	}
}
