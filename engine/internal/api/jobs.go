package api

import (
	"encoding/json"
	"net/http"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

type jobAnswer struct {
	Job jobView `json:"job"`
}

type submitBody struct {
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
	MaxAttempts    int             `json:"max_attempts"`
	DelayMs        int64           `json:"delay_ms"`
}

// submit: POST /v1/jobs. 201 for a new job, 200 with duplicate true when
// the idempotency key was already used.
func (s *server) submit(w http.ResponseWriter, r *http.Request) {
	var b submitBody
	if !readJSON(w, r, &b) {
		return
	}
	j, dup, err := s.Queue.Submit(queue.SubmitRequest{
		Queue: b.Queue, Payload: b.Payload, IdempotencyKey: b.IdempotencyKey,
		MaxAttempts: b.MaxAttempts, DelayMs: b.DelayMs,
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	status := http.StatusCreated
	if dup {
		status = http.StatusOK
	}
	writeJSON(w, status, struct {
		Job       jobView `json:"job"`
		Duplicate bool    `json:"duplicate"`
	}{viewJob(j), dup})
}

// getJob: GET /v1/jobs/{id}.
func (s *server) getJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.Queue.Get(r.PathValue("id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, jobAnswer{viewJob(j)})
}

type ackBody struct {
	Attempt int             `json:"attempt"`
	Result  json.RawMessage `json:"result"`
}

// ack: POST /v1/jobs/{id}/ack.
func (s *server) ack(w http.ResponseWriter, r *http.Request) {
	var b ackBody
	if !readJSON(w, r, &b) {
		return
	}
	j, err := s.Queue.Ack(r.PathValue("id"), b.Attempt, b.Result)
	s.answerJob(w, j, err)
}

type nackBody struct {
	Attempt int    `json:"attempt"`
	Error   string `json:"error"`
}

// nack: POST /v1/jobs/{id}/nack.
func (s *server) nack(w http.ResponseWriter, r *http.Request) {
	var b nackBody
	if !readJSON(w, r, &b) {
		return
	}
	j, err := s.Queue.Nack(r.PathValue("id"), b.Attempt, b.Error)
	s.answerJob(w, j, err)
}

type heartbeatBody struct {
	Attempt int   `json:"attempt"`
	LeaseMs int64 `json:"lease_ms"`
}

// heartbeat: POST /v1/jobs/{id}/heartbeat.
func (s *server) heartbeat(w http.ResponseWriter, r *http.Request) {
	var b heartbeatBody
	if !readJSON(w, r, &b) {
		return
	}
	j, err := s.Queue.Heartbeat(r.PathValue("id"), b.Attempt, b.LeaseMs)
	s.answerJob(w, j, err)
}

type requeueBody struct {
	Attempt int `json:"attempt"`
}

// requeue: POST /v1/jobs/{id}/requeue. Body {"attempt": n}, the attempt the
// job died at, makes it safe to repeat; with no body it requeues whatever
// death is current.
func (s *server) requeue(w http.ResponseWriter, r *http.Request) {
	var b requeueBody
	if r.ContentLength != 0 && !readJSON(w, r, &b) {
		return
	}
	j, err := s.Queue.Requeue(r.PathValue("id"), b.Attempt)
	s.answerJob(w, j, err)
}

// answerJob sends {"job": ...} or the error.
func (s *server) answerJob(w http.ResponseWriter, j store.Job, err error) {
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, jobAnswer{viewJob(j)})
}
