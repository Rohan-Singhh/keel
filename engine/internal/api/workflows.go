package api

import (
	"encoding/json"
	"net/http"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/workflow"
)

// stepDef is a declared step as the API takes and shows it.
type stepDef struct {
	Kind            string `json:"kind"`
	Name            string `json:"name,omitempty"`
	Queue           string `json:"queue,omitempty"`
	MaxAttempts     int    `json:"max_attempts,omitempty"`
	CompensateQueue string `json:"compensate_queue,omitempty"`
	Ms              int64  `json:"ms,omitempty"`
}

type startBody struct {
	Name           string          `json:"name"`
	Steps          []stepDef       `json:"steps"`
	Input          json.RawMessage `json:"input,omitempty"` // left out of event-stream frames
	IdempotencyKey string          `json:"idempotency_key"`
}

// startWorkflow: POST /v1/workflows. 201 for a new workflow, 200 with
// duplicate true when the idempotency key was already used for this name.
func (s *server) startWorkflow(w http.ResponseWriter, r *http.Request) {
	var b startBody
	if !readJSON(w, r, &b) {
		return
	}
	steps := make([]store.StepDef, len(b.Steps))
	for i, d := range b.Steps {
		steps[i] = store.StepDef{
			Kind: store.StepKind(d.Kind), Name: d.Name, Queue: d.Queue,
			MaxAttempts: d.MaxAttempts, CompensateQueue: d.CompensateQueue, Ms: d.Ms,
		}
	}
	wf, dup, err := s.Workflow.Start(workflow.StartRequest{
		Name: b.Name, Steps: steps, Input: b.Input, IdempotencyKey: b.IdempotencyKey,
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
		Workflow  workflowView `json:"workflow"`
		Duplicate bool         `json:"duplicate"`
	}{viewWorkflow(wf, true), dup})
}

// getWorkflow: GET /v1/workflows/{id}, with steps and full history.
func (s *server) getWorkflow(w http.ResponseWriter, r *http.Request) {
	wf, err := s.Workflow.Get(r.PathValue("id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Workflow workflowView `json:"workflow"`
	}{viewWorkflow(wf, true)})
}

// findWorkflow: GET /v1/workflows?name=N&idempotency_key=K, the workflow
// started under that name and key, or 404. Asked by a client whose start
// had an unknown outcome (the answer was lost when a leader died).
func (s *server) findWorkflow(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	wf, err := s.Workflow.FindByKey(q.Get("name"), q.Get("idempotency_key"))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Workflow workflowView `json:"workflow"`
	}{viewWorkflow(wf, true)})
}

// workflowView is a workflow as the API shows it. Times are Unix ms.
type workflowView struct {
	ID             string          `json:"id"`
	Name           string          `json:"name"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Status         string          `json:"status"`
	Input          json.RawMessage `json:"input,omitempty"` // left out of event-stream frames
	Output         json.RawMessage `json:"output,omitempty"`
	Error          string          `json:"error,omitempty"`
	// CurrentStep is the step running or sleeping now; len(steps) once
	// completed.
	CurrentStep int           `json:"current_step"`
	Steps       []stepView    `json:"steps"`
	History     []historyView `json:"history,omitempty"`
	StartedAt   int64         `json:"started_at"`
	FinishedAt  int64         `json:"finished_at,omitempty"`
}

type stepView struct {
	Index int `json:"index"`
	stepDef
	Status            string          `json:"status"`
	JobID             string          `json:"job_id,omitempty"`
	CompensationJobID string          `json:"compensation_job_id,omitempty"`
	Input             json.RawMessage `json:"input,omitempty"`
	Result            json.RawMessage `json:"result,omitempty"`
	FireAt            int64           `json:"fire_at,omitempty"`
	StartedAt         int64           `json:"started_at,omitempty"`
	FinishedAt        int64           `json:"finished_at,omitempty"`
}

type historyView struct {
	At      int64  `json:"at"`
	Kind    string `json:"kind"`
	Step    *int   `json:"step,omitempty"` // absent for the workflow as a whole
	Undo    bool   `json:"undo,omitempty"` // about the step's undo job
	Attempt int    `json:"attempt,omitempty"`
	Worker  string `json:"worker,omitempty"`
	Error   string `json:"error,omitempty"`
}

// viewWorkflow converts a workflow; history is left out of event-stream
// frames, which would otherwise repeat it on every change.
func viewWorkflow(w store.Workflow, withHistory bool) workflowView {
	v := workflowView{
		ID: w.ID, Name: w.Name, IdempotencyKey: w.Key, Status: string(w.Status),
		Input: w.Input, Output: w.Output, Error: w.Error, CurrentStep: w.Current,
		Steps: make([]stepView, len(w.Steps)), StartedAt: w.StartedAt, FinishedAt: w.FinishedAt,
	}
	for i, st := range w.Steps {
		v.Steps[i] = stepView{
			Index: i,
			stepDef: stepDef{
				Kind: string(st.Kind), Name: st.Name, Queue: st.Queue, MaxAttempts: st.MaxAttempts,
				CompensateQueue: st.CompensateQueue, Ms: st.Ms,
			},
			Status: string(st.Status), JobID: st.JobID, CompensationJobID: st.CompensationJobID,
			Input: st.Input, Result: st.Result, FireAt: st.FireAt,
			StartedAt: st.StartedAt, FinishedAt: st.FinishedAt,
		}
	}
	if withHistory {
		v.History = make([]historyView, len(w.History))
		for i, h := range w.History {
			hv := historyView{At: h.At, Kind: h.Kind, Undo: h.Undo, Attempt: h.Attempt, Worker: h.Worker, Error: h.Error}
			if h.Step >= 0 {
				step := h.Step
				hv.Step = &step
			}
			v.History[i] = hv
		}
	}
	return v
}

// allWorkflowStatuses is listed in stats, zeros included.
var allWorkflowStatuses = []store.WorkflowStatus{
	store.WorkflowRunning, store.WorkflowCompleted, store.WorkflowFailed,
	store.WorkflowCompensating, store.WorkflowCompensated,
}
