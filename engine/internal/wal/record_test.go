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
