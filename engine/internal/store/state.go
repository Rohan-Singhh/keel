package store

import (
	"bytes"
	"encoding/json"
	"errors"
)

// JobStatus is where a job is in its life.
type JobStatus string

const (
	StatusPending JobStatus = "pending"
	StatusDone    JobStatus = "done"
)

// Job is the current view of one job.
type Job struct {
	ID          string
	Queue       string
	Payload     json.RawMessage
	Status      JobStatus
	SubmittedAt int64
	CompletedAt int64
}

var (
	// ErrNotFound: the event names a job that does not exist.
	ErrNotFound = errors.New("store: job not found")
	// ErrDuplicateID: a submit reused an id that already exists.
	ErrDuplicateID = errors.New("store: duplicate job id")
)

// Result is what applying one event did. A non-nil Err means the event is in
// the log but changed nothing; it is a normal outcome, not a failure.
type Result struct {
	Job Job
	Err error
}

// State is all jobs, built only by Apply. Not safe for concurrent use: Store
// guards it.
type State struct {
	jobs map[string]*Job
}

// NewState returns an empty state.
func NewState() *State {
	return &State{jobs: map[string]*Job{}}
}

// Apply changes the state for one event and reports what happened.
func (s *State) Apply(e Event) Result {
	switch e.Type {
	case EventJobSubmitted:
		if j, ok := s.jobs[e.ID]; ok {
			return Result{Job: j.clone(), Err: ErrDuplicateID}
		}
		j := &Job{ID: e.ID, Queue: e.Queue, Payload: bytes.Clone(e.Payload), Status: StatusPending, SubmittedAt: e.At}
		s.jobs[e.ID] = j
		return Result{Job: j.clone()}

	case EventJobCompleted:
		j, ok := s.jobs[e.ID]
		if !ok {
			return Result{Err: ErrNotFound}
		}
		if j.Status != StatusDone { // completing twice keeps the first time
			j.Status = StatusDone
			j.CompletedAt = e.At
		}
		return Result{Job: j.clone()}
	}
	// Unreachable for events that passed DecodeEvent or Encode.
	return Result{Err: errors.New("store: unknown event type " + e.Type)}
}

// Job returns a copy of one job.
func (s *State) Job(id string) (Job, bool) {
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return j.clone(), true
}

// clone copies a job so the caller cannot change state through Payload.
func (j *Job) clone() Job {
	c := *j
	c.Payload = bytes.Clone(j.Payload)
	return c
}

// Len is the number of jobs.
func (s *State) Len() int { return len(s.jobs) }

// Counts returns how many jobs are in each status.
func (s *State) Counts() map[JobStatus]int {
	c := map[JobStatus]int{}
	for _, j := range s.jobs {
		c[j.Status]++
	}
	return c
}
