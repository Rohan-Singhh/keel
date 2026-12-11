package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// The workflow rules. A workflow is a declared list of steps. A task step
// runs as an ordinary job that Apply creates; a sleep step is a timer (see
// state_timer.go). Workflows move only inside Apply:
//
//   - workflow_started creates the workflow and enters step 0.
//   - Acking a step's job (job_acked) marks the step done and, in the same
//     Apply, enters the next step. There is no moment in the log where the
//     step is done but the next step does not exist yet, so a crash cannot
//     leave a workflow stuck between two steps.
//   - A step job going dead (last nack, or last lease expired) fails the
//     workflow and starts compensation: undo jobs for steps that have a
//     compensate queue and may have done their effect (done steps, and the
//     step that just failed), newest first, one at a time.
//
// Ids and keys of step jobs are derived from the workflow id, so Apply needs
// no randomness. Times come from the event being applied.

// StepKind says what a step does.
type StepKind string

const (
	StepTask  StepKind = "task"  // run a job in Queue
	StepSleep StepKind = "sleep" // wait Ms milliseconds (a durable timer)
)

// StepDef is one declared step, as sent with the workflow and stored in
// the log.
type StepDef struct {
	Kind            StepKind `json:"kind"`
	Name            string   `json:"name,omitempty"`
	Queue           string   `json:"queue,omitempty"`            // task
	MaxAttempts     int      `json:"max_attempts,omitempty"`     // task; 0 means DefaultMaxAttempts
	CompensateQueue string   `json:"compensate_queue,omitempty"` // task, optional: where its undo job runs
	Ms              int64    `json:"ms,omitempty"`               // sleep
}

// WorkflowStatus is where a workflow is in its life.
type WorkflowStatus string

const (
	WorkflowRunning      WorkflowStatus = "running"
	WorkflowCompleted    WorkflowStatus = "completed"    // every step done; final
	WorkflowFailed       WorkflowStatus = "failed"       // a step (or an undo) died; final
	WorkflowCompensating WorkflowStatus = "compensating" // a step died; undo jobs are running
	WorkflowCompensated  WorkflowStatus = "compensated"  // every undo done; final
)

// StepStatus is where one step is.
type StepStatus string

const (
	StepPending            StepStatus = "pending"  // not reached
	StepRunning            StepStatus = "running"  // its job exists
	StepSleeping           StepStatus = "sleeping" // its timer is set
	StepDone               StepStatus = "done"
	StepFailed             StepStatus = "failed" // its job went dead
	StepCompensating       StepStatus = "compensating"
	StepCompensated        StepStatus = "compensated"
	StepCompensationFailed StepStatus = "compensation_failed"
)

// Step is a declared step plus what has happened to it. Times are Unix ms.
type Step struct {
	StepDef
	Status            StepStatus
	JobID             string          // task: the step's job
	CompensationJobID string          // its undo job, once compensation reaches it
	Input             json.RawMessage // the payload the step received
	Result            json.RawMessage // task: the ack's result
	FireAt            int64           // sleep: when the timer fires
	StartedAt         int64
	FinishedAt        int64
}

// HistoryEntry is one thing that happened to a workflow. Apply appends
// these; they are derived from the log like all state, not a second log.
type HistoryEntry struct {
	At      int64
	Kind    string // workflow_started, step_started, attempt_started, ...
	Step    int    // step index; -1 for the workflow as a whole
	Undo    bool   // about the step's undo job
	Attempt int
	Worker  string
	Error   string
}

// Workflow is the current view of one workflow.
type Workflow struct {
	ID         string
	Name       string
	Key        string // idempotency key, unique per name
	Input      json.RawMessage
	Status     WorkflowStatus
	Current    int // the step running or sleeping now; len(Steps) once completed
	Steps      []Step
	History    []HistoryEntry
	Output     json.RawMessage // completed: the last step's payload merged with its result
	Error      string          // failed or compensated: what went wrong
	StartedAt  int64
	FinishedAt int64
}

// MaxPayload is the largest payload a step may receive, in bytes. Each step
// receives the workflow input merged with every earlier result, so without
// a cap 50 steps with 1 MiB results would build a 50 MiB payload, copied on
// every lease and ack. A step whose result would push the next payload over
// the cap fails (see onAcked). The queue service uses the same number for
// job payloads and ack results.
const MaxPayload = 1 << 20

// nameKey names one workflow idempotency key. Keys are unique per name.
type nameKey struct{ name, key string }

// checkSteps is the shape check for workflow_started, run when an event is
// encoded or decoded, so Apply only ever sees well-formed steps. Limits on
// sizes and names are the service layer's.
func checkSteps(name string, steps []StepDef) error {
	if name == "" {
		return fmt.Errorf("store: workflow_started event with empty name")
	}
	if len(steps) == 0 {
		return fmt.Errorf("store: workflow_started event with no steps")
	}
	for i, st := range steps {
		switch {
		case st.Kind == StepTask && st.Queue != "":
		case st.Kind == StepSleep && st.Ms > 0:
		default:
			return fmt.Errorf("store: workflow step %d: need a task with a queue or a sleep with ms > 0", i)
		}
	}
	return nil
}

func stepJobID(wf string, i int) string { return wf + "-s" + strconv.Itoa(i) }
func undoJobID(wf string, i int) string { return wf + "-c" + strconv.Itoa(i) }
func stepKey(wf string, i int) string   { return wf + ":" + strconv.Itoa(i) }
func undoKey(wf string, i int) string   { return wf + ":" + strconv.Itoa(i) + ":compensate" }

// startWorkflow creates a workflow and enters its first step, unless the
// key was already used for this workflow name: then the first workflow is
// returned and nothing changes.
func (s *State) startWorkflow(e Event) Result {
	if e.Key != "" {
		if id, ok := s.wfKeys[nameKey{e.Name, e.Key}]; ok {
			return Result{Workflow: s.workflows[id].clone(), Duplicate: true}
		}
	}
	if w, ok := s.workflows[e.ID]; ok {
		return Result{Workflow: w.clone(), Err: ErrDuplicateID}
	}

	input := bytes.Clone(e.Payload)
	if len(input) == 0 {
		input = json.RawMessage("{}")
	}
	w := &Workflow{ID: e.ID, Name: e.Name, Key: e.Key, Input: input, Status: WorkflowRunning, StartedAt: e.At}
	for _, d := range e.Steps {
		w.Steps = append(w.Steps, Step{StepDef: d, Status: StepPending})
	}
	s.workflows[w.ID] = w
	if e.Key != "" {
		s.wfKeys[nameKey{e.Name, e.Key}] = w.ID
	}

	var r Result
	w.note(HistoryEntry{At: e.At, Kind: "workflow_started", Step: -1})
	s.enterStep(w, 0, input, e.At, &r)
	r.Workflow = w.clone()
	r.touched(w)
	return r
}

// enterStep starts step i with the given payload: a task gets its job, a
// sleep gets its timer. Past the last step, the workflow is completed.
func (s *State) enterStep(w *Workflow, i int, input json.RawMessage, at int64, r *Result) {
	w.Current = i
	if i == len(w.Steps) {
		w.Status = WorkflowCompleted
		w.Output = input
		w.FinishedAt = at
		w.note(HistoryEntry{At: at, Kind: "workflow_completed", Step: -1})
		return
	}
	st := &w.Steps[i]
	st.Input = input
	st.StartedAt = at
	if st.Kind == StepSleep {
		st.Status = StepSleeping
		st.FireAt = at + st.Ms
		s.timers[w.ID] = st.FireAt
		w.note(HistoryEntry{At: at, Kind: "timer_set", Step: i})
		return
	}
	st.Status = StepRunning
	st.JobID = stepJobID(w.ID, i)
	j := s.addJob(&Job{
		ID: st.JobID, Queue: st.Queue, Payload: bytes.Clone(input), IdempotencyKey: stepKey(w.ID, i),
		Status: StatusPending, MaxAttempts: st.MaxAttempts, AvailableAt: at, SubmittedAt: at,
		Workflow: w.ID, Step: i,
	})
	r.Created = append(r.Created, j.clone())
	w.note(HistoryEntry{At: at, Kind: "step_started", Step: i})
}

// waitingFor reports whether j is the job w is waiting on right now: the
// current step's job while running, or the undo job being run while
// compensating. Anything else (a requeued job of a step that already
// failed) must not move the workflow.
func (w *Workflow) waitingFor(j *Job) bool {
	if j.Step < 0 || j.Step >= len(w.Steps) {
		return false
	}
	st := w.Steps[j.Step]
	if j.Compensation {
		return w.Status == WorkflowCompensating && st.Status == StepCompensating && st.CompensationJobID == j.ID
	}
	return w.Status == WorkflowRunning && w.Current == j.Step && st.Status == StepRunning && st.JobID == j.ID
}

// workflowOf returns the workflow a job belongs to, or nil for plain jobs.
func (s *State) workflowOf(j *Job) *Workflow {
	if j.Workflow == "" {
		return nil
	}
	return s.workflows[j.Workflow]
}

// The hooks below are called by the queue rules in state_queue.go, inside
// the same Apply, whenever a job changes. They do nothing for plain jobs.

// onLeased records an attempt of a step job (and the expiry of the one
// before it, if that is why the job was available).
func (s *State) onLeased(j *Job, expired bool, at int64, r *Result) {
	w := s.workflowOf(j)
	if w == nil {
		return
	}
	if expired {
		w.note(HistoryEntry{At: at, Kind: "lease_expired", Step: j.Step, Undo: j.Compensation, Attempt: j.Attempt - 1})
	}
	w.note(HistoryEntry{At: at, Kind: "attempt_started", Step: j.Step, Undo: j.Compensation, Attempt: j.Attempt, Worker: j.Worker})
	r.touched(w)
}

// onRetry records a failed attempt that will be retried.
func (s *State) onRetry(j *Job, at int64, r *Result) {
	w := s.workflowOf(j)
	if w == nil {
		return
	}
	w.note(HistoryEntry{At: at, Kind: "attempt_failed", Step: j.Step, Undo: j.Compensation, Attempt: j.Attempt, Error: j.LastError})
	r.touched(w)
}

// onAcked moves the workflow on: the next step, or the next undo.
func (s *State) onAcked(j *Job, at int64, r *Result) {
	w := s.workflowOf(j)
	if w == nil {
		return
	}
	defer r.touched(w)
	if !w.waitingFor(j) {
		w.note(HistoryEntry{At: at, Kind: "ignored", Step: j.Step, Undo: j.Compensation, Attempt: j.Attempt,
			Error: "acked, but the workflow is not waiting for this job"})
		return
	}
	st := &w.Steps[j.Step]
	if j.Compensation {
		st.Status = StepCompensated
		w.note(HistoryEntry{At: at, Kind: "compensation_done", Step: j.Step, Undo: true, Attempt: j.Attempt})
		s.compensateNext(w, at, r)
		return
	}
	st.Result = bytes.Clone(j.Result)
	st.FinishedAt = at
	next := mergeJSON(st.Input, st.Result)
	if len(next) > MaxPayload {
		// The job is done (its ack is in the log), but the workflow cannot
		// carry its result on. Failing here is decided from logged bytes
		// only, so every replay fails at the same step.
		msg := fmt.Sprintf("result makes the next payload %d bytes, over the %d-byte limit", len(next), MaxPayload)
		s.failStep(w, j.Step, j.Attempt, msg, at, r)
		return
	}
	st.Status = StepDone
	w.note(HistoryEntry{At: at, Kind: "step_done", Step: j.Step, Attempt: j.Attempt})
	s.enterStep(w, j.Step+1, next, at, r)
}

// onDead fails the step (or its undo) for good.
func (s *State) onDead(j *Job, at int64, r *Result) {
	w := s.workflowOf(j)
	if w == nil {
		return
	}
	defer r.touched(w)
	if !w.waitingFor(j) {
		w.note(HistoryEntry{At: at, Kind: "ignored", Step: j.Step, Undo: j.Compensation, Attempt: j.Attempt,
			Error: "went dead, but the workflow is not waiting for this job"})
		return
	}
	st := &w.Steps[j.Step]
	if j.Compensation {
		// An undo that cannot be done: stop and say so. Undoing older steps
		// anyway could leave things worse (a refund for a hold that stays).
		st.Status = StepCompensationFailed
		w.note(HistoryEntry{At: at, Kind: "compensation_failed", Step: j.Step, Undo: true, Attempt: j.Attempt, Error: j.LastError})
		w.Error += fmt.Sprintf("; undo of step %d (%s) failed: %s", j.Step, st.Name, j.LastError)
		w.Status = WorkflowFailed
		w.FinishedAt = at
		w.note(HistoryEntry{At: at, Kind: "workflow_failed", Step: -1})
		return
	}
	s.failStep(w, j.Step, j.Attempt, j.LastError, at, r)
}

// failStep fails step i for good with the given reason and starts
// compensation (or fails the workflow if there is nothing to undo).
func (s *State) failStep(w *Workflow, i, attempt int, reason string, at int64, r *Result) {
	st := &w.Steps[i]
	st.Status = StepFailed
	st.FinishedAt = at
	w.note(HistoryEntry{At: at, Kind: "step_failed", Step: i, Attempt: attempt, Error: reason})
	w.Error = fmt.Sprintf("step %d (%s) failed: %s", i, st.Name, reason)
	s.compensateNext(w, at, r)
}

// compensateNext creates the undo job of the newest step that has a
// compensate queue and may have done its side effect: a done step, or the
// step that just failed. A failed step is included because "failed" only
// means its job never got acked: the charge may have gone through before
// every lease expired. Its undo job runs first (it is the newest step that
// ran) and must accept that there may be nothing to undo. With none left,
// the workflow ends: compensated if it undid anything, failed if there was
// nothing to undo.
func (s *State) compensateNext(w *Workflow, at int64, r *Result) {
	for i := len(w.Steps) - 1; i >= 0; i-- {
		st := &w.Steps[i]
		if (st.Status != StepDone && st.Status != StepFailed) || st.CompensateQueue == "" {
			continue
		}
		// A done step's undo sees what the step received plus its result.
		// A failed step's undo sees only what it received: its result, if
		// it has one, is the one that was too large to carry on.
		payload := bytes.Clone(st.Input)
		if st.Status == StepDone {
			payload = mergeJSON(st.Input, st.Result)
		}
		w.Status = WorkflowCompensating
		st.Status = StepCompensating
		st.CompensationJobID = undoJobID(w.ID, i)
		j := s.addJob(&Job{
			ID: st.CompensationJobID, Queue: st.CompensateQueue, Payload: payload,
			IdempotencyKey: undoKey(w.ID, i), Status: StatusPending, MaxAttempts: st.MaxAttempts,
			AvailableAt: at, SubmittedAt: at, Workflow: w.ID, Step: i, Compensation: true,
		})
		r.Created = append(r.Created, j.clone())
		w.note(HistoryEntry{At: at, Kind: "compensation_started", Step: i, Undo: true})
		return
	}
	w.FinishedAt = at
	if w.Status == WorkflowCompensating {
		w.Status = WorkflowCompensated
		w.note(HistoryEntry{At: at, Kind: "workflow_compensated", Step: -1})
		return
	}
	w.Status = WorkflowFailed
	w.note(HistoryEntry{At: at, Kind: "workflow_failed", Step: -1})
}

// mergeJSON returns base with over's fields laid on top (over wins). Both
// are meant to be JSON objects; an over that is not an object adds nothing.
// json.Marshal writes map keys sorted, so the bytes are the same on every
// replay.
func mergeJSON(base, over json.RawMessage) json.RawMessage {
	m := map[string]json.RawMessage{}
	json.Unmarshal(base, &m) // a non-object base leaves m empty
	var o map[string]json.RawMessage
	if json.Unmarshal(over, &o) == nil {
		for k, v := range o {
			m[k] = v
		}
	}
	b, err := json.Marshal(m)
	if err != nil { // unreachable: the values came out of valid JSON
		return bytes.Clone(base)
	}
	return b
}

// note appends a history entry.
func (w *Workflow) note(h HistoryEntry) { w.History = append(w.History, h) }

// touched puts a copy of w, as it is now, in r.Workflows, replacing an
// earlier copy of the same workflow.
func (r *Result) touched(w *Workflow) {
	c := w.summary()
	for i := range r.Workflows {
		if r.Workflows[i].ID == w.ID {
			r.Workflows[i] = c
			return
		}
	}
	r.Workflows = append(r.Workflows, c)
}

// summary is a copy of w without its input and output, step payloads,
// step results or history: the part of a workflow that is small and
// changes on every event. It is what Result.Workflows (and so the event
// stream) carries; the rest is read with State.Workflow. (Input and output
// left out after the stage 4 review: each can be up to 1 MiB, and every
// change of the workflow would repeat them. Key stays, for labels.)
func (w *Workflow) summary() Workflow {
	c := *w
	c.Input, c.Output = nil, nil
	c.Steps = make([]Step, len(w.Steps))
	for i, st := range w.Steps {
		st.Input, st.Result = nil, nil
		c.Steps[i] = st
	}
	c.History = nil
	return c
}

// clone copies a workflow deeply, so callers cannot change state through
// its slices.
func (w *Workflow) clone() Workflow {
	c := *w
	c.Input = bytes.Clone(w.Input)
	c.Output = bytes.Clone(w.Output)
	c.Steps = make([]Step, len(w.Steps))
	for i, st := range w.Steps {
		st.Input = bytes.Clone(st.Input)
		st.Result = bytes.Clone(st.Result)
		c.Steps[i] = st
	}
	c.History = append([]HistoryEntry(nil), w.History...)
	return c
}

// Workflow returns a copy of one workflow.
func (s *State) Workflow(id string) (Workflow, bool) {
	w, ok := s.workflows[id]
	if !ok {
		return Workflow{}, false
	}
	return w.clone(), true
}

// WorkflowByKey returns a copy of the workflow started under name with
// idempotency key key. A client whose start had an unknown outcome (the
// leader died before answering) uses it to learn whether the start
// happened. An empty key names no workflow.
func (s *State) WorkflowByKey(name, key string) (Workflow, bool) {
	if key == "" {
		return Workflow{}, false
	}
	id, ok := s.wfKeys[nameKey{name, key}]
	if !ok {
		return Workflow{}, false
	}
	return s.Workflow(id)
}

// WorkflowCounts returns how many workflows are in each status. Scans every
// workflow.
func (s *State) WorkflowCounts() map[WorkflowStatus]int {
	c := map[WorkflowStatus]int{}
	for _, w := range s.workflows {
		c[w.Status]++
	}
	return c
}
