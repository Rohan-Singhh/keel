package api

import (
	"encoding/json"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// jobView is a job as the API shows it. Times are Unix milliseconds.
type jobView struct {
	ID             string          `json:"id"`
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload,omitempty"` // left out of event-stream frames
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Status         string          `json:"status"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	// AttemptBase is attempt at the last requeue (0 if never requeued):
	// attempts left = max_attempts - (attempt - attempt_base).
	AttemptBase int   `json:"attempt_base,omitempty"`
	AvailableAt int64 `json:"available_at"`
	// A leased job with lease_until in the past has an expired lease. It
	// still shows "leased": expiry is only acted on at the next lease
	// request for its queue.
	LeaseUntil  int64           `json:"lease_until,omitempty"`
	Worker      string          `json:"worker,omitempty"`
	LastError   string          `json:"last_error,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	SubmittedAt int64           `json:"submitted_at"`
	CompletedAt int64           `json:"completed_at,omitempty"`
	// Set for jobs a workflow created: which workflow, which step, and
	// whether this is the step's undo job.
	WorkflowID   string `json:"workflow_id,omitempty"`
	Step         *int   `json:"step,omitempty"`
	Compensation bool   `json:"compensation,omitempty"`
}

func viewJob(j store.Job) jobView {
	payload := j.Payload
	if payload == nil {
		payload = json.RawMessage("null")
	}
	v := jobView{
		ID: j.ID, Queue: j.Queue, Payload: payload, IdempotencyKey: j.IdempotencyKey,
		Status: string(j.Status), Attempt: j.Attempt, MaxAttempts: j.MaxAttempts, AttemptBase: j.AttemptBase,
		AvailableAt: j.AvailableAt, LeaseUntil: j.LeaseUntil, Worker: j.Worker,
		LastError: j.LastError, Result: j.Result,
		SubmittedAt: j.SubmittedAt, CompletedAt: j.CompletedAt,
		WorkflowID: j.Workflow, Compensation: j.Compensation,
	}
	if j.Workflow != "" {
		step := j.Step
		v.Step = &step
	}
	return v
}

// viewJobs never returns nil, so an empty list is [] in JSON, not null.
func viewJobs(jobs []store.Job) []jobView {
	out := make([]jobView, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, viewJob(j))
	}
	return out
}

// frameJob is a job for an event-stream frame: without payload and result,
// which can be up to 1 MiB each (review fix, stage 4). GET /v1/jobs/{id}
// has them.
func frameJob(j store.Job) jobView {
	v := viewJob(j)
	v.Payload, v.Result = nil, nil
	return v
}

func frameJobs(jobs []store.Job) []jobView {
	out := make([]jobView, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, frameJob(j))
	}
	return out
}

// changeView is one applied event on the event stream.
type changeView struct {
	Index     uint64    `json:"index"` // log index
	Type      string    `json:"type"`  // event type, e.g. job_acked
	At        int64     `json:"at"`
	ID        string    `json:"id"` // job id; lease_requested: the request id; workflow_started: the workflow id
	Queue     string    `json:"queue,omitempty"`
	Job       *jobView  `json:"job,omitempty"`  // the job after the event
	Jobs      []jobView `json:"jobs,omitempty"` // lease_requested: jobs handed out
	Dead      []jobView `json:"dead,omitempty"` // lease_requested: expired on last attempt
	Duplicate bool      `json:"duplicate,omitempty"`
	// Workflows the event changed (without input, output, step payloads or
	// history), and jobs it created (a workflow's next step or undo job).
	// No job in a frame carries its payload or result: frames go to every
	// stream reader on every change, so they stay small.
	Workflows []workflowView `json:"workflows,omitempty"`
	Created   []jobView      `json:"created,omitempty"`
	// Error is set when Apply turned the event down (e.g. "store: lease
	// lost"). The event is still in the log; it just changed nothing.
	Error string `json:"error,omitempty"`
}

func viewChange(c store.Change) changeView {
	v := changeView{
		Index: c.Index, Type: c.Event.Type, At: c.Event.At, ID: c.Event.ID,
		Queue: c.Event.Queue, Duplicate: c.Result.Duplicate,
	}
	if c.Result.Job.ID != "" {
		j := frameJob(c.Result.Job)
		v.Job = &j
		v.Queue = j.Queue
	}
	if len(c.Result.Jobs) > 0 {
		v.Jobs = frameJobs(c.Result.Jobs)
	}
	if len(c.Result.Dead) > 0 {
		v.Dead = frameJobs(c.Result.Dead)
	}
	for _, w := range c.Result.Workflows {
		v.Workflows = append(v.Workflows, viewWorkflow(w, false))
	}
	if len(c.Result.Created) > 0 {
		v.Created = frameJobs(c.Result.Created)
	}
	if c.Result.Err != nil {
		v.Error = c.Result.Err.Error()
	}
	return v
}
