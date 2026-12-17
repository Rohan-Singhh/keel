package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"sort"
)

// JobStatus is where a job is in its life.
type JobStatus string

const (
	StatusPending JobStatus = "pending" // waiting for available_at, then for a worker
	StatusLeased  JobStatus = "leased"  // a worker holds it until lease_until
	StatusDone    JobStatus = "done"    // acked; final
	StatusDead    JobStatus = "dead"    // out of attempts; waits in the dead-letter list
)

// DefaultMaxAttempts is used when a submit does not say. It lives here, not
// only in the service layer, because Apply needs a fixed answer for an event
// with max_attempts 0.
const DefaultMaxAttempts = 5

// Job is the current view of one job. Times are Unix milliseconds.
type Job struct {
	ID             string
	Queue          string
	Payload        json.RawMessage
	IdempotencyKey string
	Status         JobStatus
	Attempt        int // leases handed out so far; also the current lease token
	MaxAttempts    int
	// AttemptBase is Attempt at the last requeue. The attempts left are
	// MaxAttempts - (Attempt - AttemptBase). Requeue raises the base instead
	// of lowering Attempt, so a lease token is never handed out twice.
	AttemptBase int
	AvailableAt int64 // pending: may be leased from this time on
	LeaseUntil  int64 // leased: the lease is expired once an event's At reaches this
	LeaseMs     int64 // leased: lease length, reused by a heartbeat that gives none
	Worker      string
	LastError   string
	Result      json.RawMessage
	SubmittedAt int64
	CompletedAt int64

	// Set on jobs Apply creates for workflow steps.
	Workflow     string // workflow id
	Step         int    // step index
	Compensation bool   // the step's undo job, not the step itself
}

var (
	// ErrNotFound: the event names a job that does not exist.
	ErrNotFound = errors.New("store: job not found")
	// ErrDuplicateID: a submit reused an id that already exists.
	ErrDuplicateID = errors.New("store: duplicate job id")
	// ErrLeaseLost: an ack, nack or heartbeat whose lease is no longer
	// valid: wrong attempt, lease expired, or the job is not leased.
	ErrLeaseLost = errors.New("store: lease lost")
	// ErrNotDead: requeue of a job that is not in the dead-letter list.
	ErrNotDead = errors.New("store: job is not dead")
	// ErrWorkflowNotFound: a read named a workflow that does not exist.
	ErrWorkflowNotFound = errors.New("store: workflow not found")
)

// Result is what applying one event did. A non-nil Err means the event is in
// the log but changed nothing; it is a normal outcome, not a failure.
type Result struct {
	Job       Job   // the job the event named
	Jobs      []Job // lease_requested: the jobs handed out
	Dead      []Job // lease_requested: jobs whose last lease expired, now dead
	Duplicate bool  // job_submitted, workflow_started: the key was already used

	Workflow  Workflow   // workflow_started: the workflow (the first one, if Duplicate)
	Workflows []Workflow // every workflow the event changed, after the change, without step payloads, results or history (see summary)
	Created   []Job      // jobs the event created (step and undo jobs)
	Err       error
}

// keyRef names one idempotency key. Keys are unique per queue.
type keyRef struct{ queue, key string }

// State is all jobs, built only by Apply. Not safe for concurrent use: Store
// guards it.
type State struct {
	jobs map[string]*Job
	// open indexes pending and leased jobs per queue, so a lease request
	// looks only at jobs that could be handed out.
	open map[string]map[string]*Job
	keys map[keyRef]string // idempotency key -> job id

	workflows map[string]*Workflow
	wfKeys    map[nameKey]string // workflow idempotency key -> workflow id
	timers    map[string]int64   // workflow id -> fire_at of its sleeping step

	lastAt int64 // the latest event time applied: the floor for new events

	// renewLeases: a leader's no-op was applied, so the next event is the
	// first of a new term, stamped on the new leader's clock.
	renewLeases bool
}

// NewState returns an empty state.
func NewState() *State {
	return &State{
		jobs: map[string]*Job{},
		open: map[string]map[string]*Job{},
		keys: map[keyRef]string{},

		workflows: map[string]*Workflow{},
		wfKeys:    map[nameKey]string{},
		timers:    map[string]int64{},
	}
}

// Apply changes the state for one event and reports what happened. The
// rules for each event are in state_queue.go.
func (s *State) Apply(e Event) Result {
	if e.At > s.lastAt {
		s.lastAt = e.At
	}
	if s.renewLeases {
		s.renewLeases = false
		s.renewAll(e.At)
	}
	switch e.Type {
	case EventJobSubmitted:
		return s.submit(e)
	case EventLeaseRequested:
		return s.lease(e)
	case EventJobAcked:
		return s.ack(e)
	case EventJobNacked:
		return s.nack(e)
	case EventJobHeartbeat:
		return s.heartbeat(e)
	case EventJobRequeued:
		return s.requeue(e)
	case EventWorkflowStarted:
		return s.startWorkflow(e)
	case EventTimersFire:
		return s.fireTimers(e)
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

// clone copies a job so the caller cannot change state through its byte
// slices.
func (j *Job) clone() Job {
	c := *j
	c.Payload = bytes.Clone(j.Payload)
	c.Result = bytes.Clone(j.Result)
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

// QueueCounts returns, per queue, how many jobs are in each status. A leased
// job whose lease has run out still counts as leased: nothing has judged it
// expired yet. Scans every job.
func (s *State) QueueCounts() map[string]map[JobStatus]int {
	c := map[string]map[JobStatus]int{}
	for _, j := range s.jobs {
		if c[j.Queue] == nil {
			c[j.Queue] = map[JobStatus]int{}
		}
		c[j.Queue][j.Status]++
	}
	return c
}

// DeadJobs returns up to limit dead jobs of a queue, sorted by id (which is
// submission order for ids made by NewID). Scans every job.
func (s *State) DeadJobs(queue string, limit int) []Job {
	var dead []*Job
	for _, j := range s.jobs {
		if j.Queue == queue && j.Status == StatusDead {
			dead = append(dead, j)
		}
	}
	sort.Slice(dead, func(a, b int) bool { return dead[a].ID < dead[b].ID })
	out := []Job{}
	for _, j := range dead {
		if len(out) == limit {
			break
		}
		out = append(out, j.clone())
	}
	return out
}

// NextReady returns the earliest time at which some job in queue can be
// leased (see readyAt), and false if the queue has no open jobs. Read-only:
// the service layer uses it to decide when to try a lease, never which jobs
// to hand out. Scans the queue's open jobs.
func (s *State) NextReady(queue string) (int64, bool) {
	var best int64
	found := false
	for _, j := range s.open[queue] {
		if at := readyAt(j); !found || at < best {
			best, found = at, true
		}
	}
	return best, found
}
