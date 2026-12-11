package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// Limits and defaults for requests. They keep one bad request from filling
// the log or memory; none of them is needed for correctness.
const (
	MaxPayload     = store.MaxPayload // bytes, for a job payload or an ack result; also the cap on a workflow step's merged payload
	MaxKeyBytes    = 256
	MaxErrorBytes  = 4096 // nack messages are cut to this
	MaxMaxAttempts = 100
	MaxDelayMs     = 30 * 24 * 3600 * 1000 // 30 days
	MaxLeaseJobs   = 100
	MinLeaseMs     = 10
	MaxLeaseMs     = 15 * 60 * 1000
	DefaultLeaseMs = 30 * 1000
	MaxWaitMs      = 30 * 1000
)

var (
	// ErrInvalid wraps every validation error. The API answers 400.
	ErrInvalid = errors.New("invalid request")
	// ErrCommit wraps a failed store commit. The event may or may not be in
	// the log: the outcome is unknown, not "nothing happened".
	ErrCommit = errors.New("commit failed")
)

var queueName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// CheckQueue checks a queue name. Exported for the workflow service, whose
// steps name queues.
func CheckQueue(q string) error {
	if !queueName.MatchString(q) {
		return invalid("queue must be 1-128 characters of A-Z a-z 0-9 . _ -")
	}
	return nil
}

// checkJSON accepts nil (no value) or one valid JSON value up to MaxPayload.
func checkJSON(field string, v json.RawMessage) error {
	if v == nil {
		return nil
	}
	if len(v) > MaxPayload {
		return invalid("%s is larger than %d bytes", field, MaxPayload)
	}
	if !json.Valid(v) {
		return invalid("%s is not valid JSON", field)
	}
	return nil
}

func checkAttempt(attempt int) error {
	if attempt < 1 {
		return invalid("attempt must be the attempt number the lease gave (1 or more)")
	}
	return nil
}

// checkLeaseMs accepts 0 (use the default) or MinLeaseMs..MaxLeaseMs.
func checkLeaseMs(ms int64) error {
	if ms != 0 && (ms < MinLeaseMs || ms > MaxLeaseMs) {
		return invalid("lease_ms must be %d-%d", MinLeaseMs, MaxLeaseMs)
	}
	return nil
}

// cutError shortens a nack message to MaxErrorBytes without splitting a
// UTF-8 character. Worker errors can be whole stack traces.
func cutError(msg string) string {
	if len(msg) <= MaxErrorBytes {
		return msg
	}
	n := MaxErrorBytes
	for n > 0 && !utf8.RuneStart(msg[n]) { // back up to the start of a character
		n--
	}
	return strings.ToValidUTF8(msg[:n], "")
}
