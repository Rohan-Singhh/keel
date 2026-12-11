package store

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

// Event types. Stage 2 adds leases, failures, retries.
const (
	EventJobSubmitted = "job_submitted"
	EventJobCompleted = "job_completed"
)

// Event is one state change, as stored in the log. Stored as JSON so the log
// can be read by a human (keelctl log dump).
type Event struct {
	Type    string          `json:"t"`
	ID      string          `json:"id"`
	Queue   string          `json:"queue,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
	At      int64           `json:"at"` // Unix milliseconds, set by the caller
}

// Encode returns the event's log record bytes.
func (e Event) Encode() ([]byte, error) {
	if err := e.validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

// DecodeEvent parses a log record. Unknown types and empty ids are errors.
func DecodeEvent(b []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(b, &e); err != nil {
		return Event{}, fmt.Errorf("store: decode event: %w", err)
	}
	if err := e.validate(); err != nil {
		return Event{}, err
	}
	return e, nil
}

func (e Event) validate() error {
	switch e.Type {
	case EventJobSubmitted, EventJobCompleted:
	default:
		return fmt.Errorf("store: unknown event type %q", e.Type)
	}
	if e.ID == "" {
		return fmt.Errorf("store: %s event with empty id", e.Type)
	}
	return nil
}

// NewID returns a 32-character hex id: 8 bytes of Unix milliseconds (so ids
// sort by creation time) followed by 8 random bytes.
func NewID() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixMilli()))
	if _, err := rand.Read(b[8:]); err != nil {
		panic(err) // crypto/rand does not fail on supported platforms
	}
	return hex.EncodeToString(b[:])
}
