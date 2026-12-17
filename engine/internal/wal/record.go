package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// A record on disk:
//
//	4 bytes  payload length N (uint32, little endian)
//	4 bytes  CRC-32C of the payload
//	4 bytes  CRC-32C of the 8 bytes above
//	N bytes  payload
//
// The header has its own checksum because recovery trusts the length to
// tell a torn write from damage. Without it, a damaged length that points
// past the end of the file reads as a torn tail, and Open cuts every
// acknowledged record from there on (review fix: format KEELWAL2).
const headerSize = 12

// MaxPayload is the largest payload a record may carry.
const MaxPayload = 16 << 20

var (
	// ErrEmpty is returned when appending an empty payload. A record of
	// length zero is never valid, so a run of zero bytes on disk can never
	// be mistaken for data.
	ErrEmpty = errors.New("wal: empty payload")
	// ErrTooLarge is returned when a payload exceeds MaxPayload.
	ErrTooLarge = errors.New("wal: payload too large")

	// errTorn means the bytes stop partway through a record: the write was
	// cut short, usually by a crash.
	errTorn = errors.New("wal: torn record")
	// errCorrupt means a complete-looking record failed its checks.
	errCorrupt = errors.New("wal: corrupt record")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// appendRecord frames payload as a record and appends it to dst.
func appendRecord(dst []byte, payload []byte) []byte {
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crcTable))
	binary.LittleEndian.PutUint32(hdr[8:12], crc32.Checksum(hdr[0:8], crcTable))
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

// readRecord reads one record from r. buf is reused for the payload when it
// is large enough. n is the number of bytes the record occupied.
//
// It returns io.EOF only when r is exhausted exactly at a record boundary.
func readRecord(r io.Reader, buf []byte) (payload []byte, n int64, err error) {
	var hdr [headerSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return nil, 0, io.EOF
		}
		return nil, 0, shortRead(err)
	}

	length := binary.LittleEndian.Uint32(hdr[0:4])
	sum := binary.LittleEndian.Uint32(hdr[4:8])
	if length == 0 {
		return nil, 0, errTorn
	}
	if !headerOK(hdr[:]) {
		return nil, 0, errCorrupt // the length cannot be trusted
	}
	if length > MaxPayload {
		return nil, 0, errCorrupt // checked before allocating
	}

	if cap(buf) >= int(length) {
		buf = buf[:length]
	} else {
		buf = make([]byte, length)
	}
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, 0, shortRead(err)
	}
	if crc32.Checksum(buf, crcTable) != sum {
		return nil, 0, errCorrupt
	}
	return buf, int64(headerSize) + int64(length), nil
}

// headerOK reports whether a record header matches its own checksum.
func headerOK(hdr []byte) bool {
	return crc32.Checksum(hdr[0:8], crcTable) == binary.LittleEndian.Uint32(hdr[8:12])
}

// shortRead classifies a failed read inside a record. Running out of bytes
// means the record is torn. Any other error (a disk I/O error) is passed up
// unchanged: it says nothing about the data, so recovery must not cut the
// log because of it.
func shortRead(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errTorn
	}
	return err
}
