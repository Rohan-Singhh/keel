package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// maxBody caps a request body: a 1 MiB payload plus JSON escaping and the
// other fields.
const maxBody = 2 << 20

type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

// writeError sends {"error": msg, "code": code}.
func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, errorBody{Error: msg, Code: code})
}

// fail maps an error from the queue or workflow service to an HTTP answer.
func fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, queue.ErrInvalid):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "job not found")
	case errors.Is(err, store.ErrWorkflowNotFound):
		writeError(w, http.StatusNotFound, "not_found", "workflow not found")
	case errors.Is(err, store.ErrLeaseLost):
		writeError(w, http.StatusConflict, "lease_lost",
			"lease lost: wrong attempt, lease expired, or the job is not leased")
	case errors.Is(err, store.ErrNotDead):
		writeError(w, http.StatusConflict, "not_dead", "job is not in the dead-letter list")
	case errors.Is(err, queue.ErrCommit):
		// The write may or may not have reached the log. Saying so is the
		// honest answer; an idempotency key makes the retry safe.
		writeError(w, http.StatusInternalServerError, "commit_failed",
			"could not write to the log; the outcome is unknown: "+err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}

// writeJSON sends v as JSON with the given status.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) // the status is sent; a write error here has no one to go to
}

// readJSON decodes exactly one JSON object from the body into v. Unknown
// fields are rejected, so a typo like "max_attempt" fails loudly instead of
// silently meaning "use the default". On error it answers 400 and returns
// false.
func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil && dec.Decode(&struct{}{}) != io.EOF {
		err = errors.New("body must hold one JSON object")
	}
	if err != nil {
		if err == io.EOF {
			err = errors.New("body is empty")
		}
		writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("bad JSON body: %v", err))
		return false
	}
	return true
}
