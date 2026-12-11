package store

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

// Event types. Stage 1's job_completed is gone: job_acked replaced it,
// because a completion that skips the lease check would defeat leases.
const (
	EventJobSubmitted   = "job_submitted"   // a new job, or a duplicate of one with the same key
	EventLeaseRequested = "lease_requested" // a worker asks for jobs; Apply picks them
	EventJobAcked       = "job_acked"       // the worker finished the job
	EventJobNacked      = "job_nacked"      // the worker failed: retry later or dead
	EventJobHeartbeat   = "job_heartbeat"   // the worker is alive: extend the lease
	EventJobRequeued    = "job_requeued"    // move a dead job back to pending

	// Stage 3: workflows. Step jobs are created inside Apply, so these two
	// are the only new events; acks, nacks and leases of step jobs move
	// workflows along (see state_workflow.go).
	EventWorkflowStarted = "workflow_started" // a new workflow, or a duplicate of one with the same key
	EventTimersFire      = "timers_fire"      // fire every timer due at At
)

// Event is one state change, as stored in the log. Stored as JSON so the log
// can be read by a human (keelctl log dump). Each type uses some of the
// fields; the rest stay empty and are left out of the JSON.
//
// Everything that varies (time, ids, retry delays with jitter) is decided by
// the caller and written here before the append. Apply only reads it.
type Event struct {
	Type string `json:"t"`
	// ID is the job id; for lease_requested, an id for the request itself.
	ID string `json:"id"`
	At int64  `json:"at"` // Unix milliseconds, set by the caller

	// job_submitted (Queue also for lease_requested)
	Queue       string          `json:"queue,omitempty"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	Key         string          `json:"key,omitempty"`          // idempotency key, unique per queue
	MaxAttempts int             `json:"max_attempts,omitempty"` // 0 means DefaultMaxAttempts
	AvailableAt int64           `json:"available_at,omitempty"` // 0 means At (no delay)

	// lease_requested (LeaseMs also for job_heartbeat)
	Worker  string `json:"worker,omitempty"`
	Max     int    `json:"max,omitempty"`      // most jobs to hand out
	LeaseMs int64  `json:"lease_ms,omitempty"` // lease length

	// job_acked, job_nacked, job_heartbeat
	Attempt int             `json:"attempt,omitempty"`  // the lease token the worker was given
	Result  json.RawMessage `json:"result,omitempty"`   // job_acked: the handler's output
	Error   string          `json:"error,omitempty"`    // job_nacked: why it failed
	RetryAt int64           `json:"retry_at,omitempty"` // job_nacked: when to try again

	// workflow_started (ID is the workflow id, Payload the input, Key an
	// idempotency key unique per workflow name)
	Name  string    `json:"name,omitempty"`
	Steps []StepDef `json:"steps,omitempty"`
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
	case EventJobSubmitted, EventLeaseRequested:
		if e.Queue == "" {
			return fmt.Errorf("store: %s event with empty queue", e.Type)
		}
	case EventWorkflowStarted:
		if err := checkSteps(e.Name, e.Steps); err != nil {
			return err
		}
	case EventJobAcked, EventJobNacked, EventJobHeartbeat, EventJobRequeued, EventTimersFire:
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
