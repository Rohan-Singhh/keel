package api

import (
	"net/http"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
)

type jobsAnswer struct {
	Jobs []jobView `json:"jobs"`
}

type leaseBody struct {
	Worker  string `json:"worker"`
	Max     int    `json:"max"`
	LeaseMs int64  `json:"lease_ms"`
	WaitMs  int64  `json:"wait_ms"` // long poll, up to 30 s
}

// lease: POST /v1/queues/{queue}/lease. Answers {"jobs": [...]}, possibly
// empty. With wait_ms the request stays open until a job is ready or the
// wait ends.
func (s *server) lease(w http.ResponseWriter, r *http.Request) {
	var b leaseBody
	if !readJSON(w, r, &b) {
		return
	}
	jobs, err := s.Queue.Lease(r.Context(), queue.LeaseRequest{
		Queue: r.PathValue("queue"), Worker: b.Worker, Max: b.Max, LeaseMs: b.LeaseMs, WaitMs: b.WaitMs,
	})
	if r.Context().Err() != nil {
		// The client left, or the server is shutting down (keeld cancels
		// every request's context before Shutdown). If the client left,
		// nobody reads this; at shutdown it tells the worker the node went
		// away, instead of an empty 200 that looks like "no jobs". If jobs
		// were leased just before, their leases will simply expire.
		writeError(w, http.StatusServiceUnavailable, "unavailable", "request ended before an answer: client gone or node shutting down")
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, jobsAnswer{viewJobs(jobs)})
}

// dead: GET /v1/queues/{queue}/dead. Up to queue.DeadListLimit dead jobs,
// oldest first.
func (s *server) dead(w http.ResponseWriter, r *http.Request) {
	jobs, err := s.Queue.Dead(r.PathValue("queue"))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, jobsAnswer{viewJobs(jobs)})
}
