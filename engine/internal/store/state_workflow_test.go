package store

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// Builders for the workflow tests. Times are plain numbers, as in the
// queue tests.

func task(name, queue string) StepDef {
	return StepDef{Kind: StepTask, Name: name, Queue: queue}
}

func sleepStep(ms int64) StepDef { return StepDef{Kind: StepSleep, Ms: ms} }

func startWF(id string, at int64, steps ...StepDef) Event {
	return Event{Type: EventWorkflowStarted, ID: id, At: at, Name: "order", Steps: steps, Payload: json.RawMessage(`{"order":7}`)}
}

func ackWith(id string, attempt int, result string, at int64) Event {
	e := ack(id, attempt, at)
	e.Result = json.RawMessage(result)
	return e
}

func fire(at int64) Event { return Event{Type: EventTimersFire, ID: "tick", At: at} }

// runStep leases the only ready job of queue and acks it with result.
func runStep(t *testing.T, s *State, queue, result string, at int64) Result {
	t.Helper()
	l := s.Apply(leaseReq(queue, 1, 1000, at))
	if len(l.Jobs) != 1 {
		t.Fatalf("lease %s at %d: got %d jobs", queue, at, len(l.Jobs))
	}
	r := s.Apply(ackWith(l.Jobs[0].ID, l.Jobs[0].Attempt, result, at+1))
	if r.Err != nil {
		t.Fatalf("ack %s: %v", l.Jobs[0].ID, r.Err)
	}
	return r
}

func mustWorkflow(t *testing.T, s *State, id string) Workflow {
	t.Helper()
	w, ok := s.Workflow(id)
	if !ok {
		t.Fatalf("workflow %s not found", id)
	}
	return w
}

func historyKinds(w Workflow) []string {
	var out []string
	for _, h := range w.History {
		out = append(out, h.Kind)
	}
	return out
}

func TestWorkflowStartCreatesFirstStepJob(t *testing.T) {
	s := NewState()
	r := s.Apply(startWF("W", 10, task("charge", "pay"), task("email", "mail")))
	if r.Err != nil || r.Duplicate {
		t.Fatalf("start: %+v", r)
	}
	if r.Workflow.ID != "W" || r.Workflow.Status != WorkflowRunning || r.Workflow.Current != 0 {
		t.Fatalf("workflow: %+v", r.Workflow)
	}
	if len(r.Created) != 1 {
		t.Fatalf("created %d jobs, want 1", len(r.Created))
	}
	j := r.Created[0]
	if j.ID != "W-s0" || j.Queue != "pay" || j.IdempotencyKey != "W:0" || j.Status != StatusPending ||
		j.AvailableAt != 10 || j.MaxAttempts != DefaultMaxAttempts || j.Workflow != "W" || j.Step != 0 || j.Compensation {
		t.Fatalf("step job: %+v", j)
	}
	if string(j.Payload) != `{"order":7}` {
		t.Fatalf("step 0 payload %s, want the workflow input", j.Payload)
	}
	if st := r.Workflow.Steps[0]; st.Status != StepRunning || st.JobID != "W-s0" || st.StartedAt != 10 {
		t.Fatalf("step 0: %+v", st)
	}
	if st := r.Workflow.Steps[1]; st.Status != StepPending || st.JobID != "" {
		t.Fatalf("step 1: %+v", st)
	}
	if len(r.Workflows) != 1 || r.Workflows[0].ID != "W" {
		t.Fatalf("Workflows: %+v", r.Workflows)
	}
	// The step job is an ordinary job, and its idempotency key is taken.
	dup := submitTo("pay", "other", 11)
	dup.Key = "W:0"
	if r := s.Apply(dup); !r.Duplicate || r.Job.ID != "W-s0" {
		t.Fatalf("step key not registered: %+v", r)
	}
}

func TestWorkflowAckAdvancesAndMergesPayload(t *testing.T) {
	s := NewState()
	s.Apply(startWF("W", 10, task("charge", "pay"), task("reserve", "stock"), task("email", "mail")))

	r := runStep(t, s, "pay", `{"chargeId":"c1","order":8}`, 20)
	if len(r.Created) != 1 || r.Created[0].ID != "W-s1" || r.Created[0].IdempotencyKey != "W:1" || r.Created[0].AvailableAt != 21 {
		t.Fatalf("ack did not create step 1's job: %+v", r.Created)
	}
	// Result wins on a clash (order 8), the input is kept.
	if got := string(r.Created[0].Payload); got != `{"chargeId":"c1","order":8}` {
		t.Fatalf("step 1 payload %s", got)
	}
	w := mustWorkflow(t, s, "W")
	if w.Current != 1 || w.Steps[0].Status != StepDone || string(w.Steps[0].Result) != `{"chargeId":"c1","order":8}` || w.Steps[0].FinishedAt != 21 {
		t.Fatalf("after step 0: %+v", w)
	}

	// A result that is not an object adds nothing; earlier results carry on.
	r = runStep(t, s, "stock", `"ok"`, 30)
	if got := string(r.Created[0].Payload); got != `{"chargeId":"c1","order":8}` {
		t.Fatalf("step 2 payload %s", got)
	}

	r = runStep(t, s, "mail", `{"sent":true}`, 40)
	if len(r.Created) != 0 {
		t.Fatalf("last ack created jobs: %+v", r.Created)
	}
	w = mustWorkflow(t, s, "W")
	if w.Status != WorkflowCompleted || w.Current != 3 || w.FinishedAt != 41 {
		t.Fatalf("not completed: %+v", w)
	}
	if string(w.Output) != `{"chargeId":"c1","order":8,"sent":true}` {
		t.Fatalf("output %s", w.Output)
	}
	want := []string{"workflow_started", "step_started", "attempt_started", "step_done", "step_started",
		"attempt_started", "step_done", "step_started", "attempt_started", "step_done", "workflow_completed"}
	if got := historyKinds(w); !reflect.DeepEqual(got, want) {
		t.Fatalf("history %v\nwant    %v", got, want)
	}
}

// Result.Workflows goes to every subscriber on every change (the event
// stream sends it to browsers). Step payloads and results can be large and
// the history grows with every attempt, so the copy there leaves them out;
// the full workflow is still in state for GET /v1/workflows/{id}.
func TestWorkflowChangesLeaveOutStepPayloadsAndHistory(t *testing.T) {
	s := NewState()
	s.Apply(startWF("W", 10, task("charge", "pay"), task("email", "mail")))
	r := runStep(t, s, "pay", `{"chargeId":"c1"}`, 20)
	if len(r.Workflows) != 1 {
		t.Fatalf("workflows in result: %d", len(r.Workflows))
	}
	c := r.Workflows[0]
	if c.Current != 1 || c.Steps[0].Status != StepDone || c.Steps[1].Status != StepRunning || c.Key != w0Key(s, "W") {
		t.Fatalf("summary lost the state: %+v", c)
	}
	// Review fix (stage 4): the workflow's own input and output can be up
	// to 1 MiB too, so they stay out of the summary like step payloads.
	if c.Input != nil || c.Output != nil {
		t.Fatalf("change carries input %s, output %s", c.Input, c.Output)
	}
	for i, st := range c.Steps {
		if st.Input != nil || st.Result != nil {
			t.Fatalf("step %d in the change carries input %s, result %s", i, st.Input, st.Result)
		}
	}
	if c.History != nil {
		t.Fatalf("change carries %d history entries", len(c.History))
	}
	w := mustWorkflow(t, s, "W")
	if string(w.Steps[0].Result) != `{"chargeId":"c1"}` || string(w.Steps[1].Input) != `{"chargeId":"c1","order":7}` || len(w.History) == 0 {
		t.Fatalf("full workflow lost data: %+v", w)
	}
}

// Each step receives every earlier result, so 50 steps with big results
// could build payloads of many MiB, copied on every lease and ack. Apply
// caps the merged payload at MaxPayload: past it, the step fails, the same
// way on every replay.
func TestWorkflowStepFailsWhenTheMergedPayloadIsTooLarge(t *testing.T) {
	s := NewState()
	charge := task("charge", "pay")
	charge.CompensateQueue = "refund"
	big := func(field string, n int) string { return `{"` + field + `":"` + strings.Repeat("x", n) + `"}` }
	start := startWF("W", 0, charge, task("email", "mail"))
	start.Payload = json.RawMessage(big("a", MaxPayload/2))
	s.Apply(start)
	r := runStep(t, s, "pay", big("b", MaxPayload/2+10), 10)
	if len(r.Created) != 1 || r.Created[0].ID != "W-c0" {
		t.Fatalf("created %+v, want only the undo job", r.Created)
	}
	if len(r.Created[0].Payload) > MaxPayload {
		t.Fatalf("undo payload is %d bytes, over the limit", len(r.Created[0].Payload))
	}
	w := mustWorkflow(t, s, "W")
	if w.Status != WorkflowCompensating || w.Steps[0].Status != StepCompensating || w.Steps[1].Status != StepPending {
		t.Fatalf("workflow: %+v", w)
	}
	if !strings.Contains(w.Error, "step 0 (charge) failed: result makes the next payload") {
		t.Fatalf("error %q", w.Error)
	}
	if j, _ := s.Job("W-s0"); j.Status != StatusDone {
		t.Fatalf("the step's job was acked; it should stay done, got %s", j.Status)
	}
}

func TestWorkflowRepeatedAckDoesNotAdvanceTwice(t *testing.T) {
	s := NewState()
	s.Apply(startWF("W", 0, task("a", "q"), task("b", "q")))
	l := s.Apply(leaseReq("q", 1, 1000, 1))
	s.Apply(ackWith("W-s0", l.Jobs[0].Attempt, `{}`, 2))
	r := s.Apply(ackWith("W-s0", l.Jobs[0].Attempt, `{}`, 3)) // the client retried a lost reply
	if r.Err != nil || len(r.Created) != 0 || len(r.Workflows) != 0 {
		t.Fatalf("repeat ack: %+v", r)
	}
	if w := mustWorkflow(t, s, "W"); w.Current != 1 {
		t.Fatalf("current %d, want 1", w.Current)
	}
}

func TestWorkflowSleepSetsATimerThatFiresOnlyWhenDue(t *testing.T) {
	s := NewState()
	r := s.Apply(startWF("W", 100, sleepStep(50), task("email", "mail")))
	if len(r.Created) != 0 {
		t.Fatalf("sleep step created a job: %+v", r.Created)
	}
	if st := r.Workflow.Steps[0]; st.Status != StepSleeping || st.FireAt != 150 {
		t.Fatalf("sleep step: %+v", st)
	}
	if at, ok := s.NextTimer(); !ok || at != 150 {
		t.Fatalf("NextTimer = %d %v, want 150", at, ok)
	}
	if r := s.Apply(fire(149)); len(r.Workflows) != 0 || len(r.Created) != 0 {
		t.Fatalf("timer fired early: %+v", r)
	}
	r = s.Apply(fire(160))
	if len(r.Created) != 1 || r.Created[0].ID != "W-s1" || r.Created[0].AvailableAt != 160 {
		t.Fatalf("fire: %+v", r)
	}
	if string(r.Created[0].Payload) != `{"order":7}` {
		t.Fatalf("payload after sleep %s", r.Created[0].Payload)
	}
	if _, ok := s.NextTimer(); ok {
		t.Fatal("fired timer still pending")
	}
	if r := s.Apply(fire(500)); len(r.Workflows) != 0 {
		t.Fatalf("timer fired twice: %+v", r)
	}
}

func TestWorkflowSleepAfterATaskUsesTheAckTime(t *testing.T) {
	s := NewState()
	s.Apply(startWF("W", 0, task("a", "q"), sleepStep(1000)))
	runStep(t, s, "q", `{"x":1}`, 10) // acked at 11
	w := mustWorkflow(t, s, "W")
	if w.Steps[1].Status != StepSleeping || w.Steps[1].FireAt != 1011 {
		t.Fatalf("sleep: %+v", w.Steps[1])
	}
	s.Apply(fire(1011))
	if w := mustWorkflow(t, s, "W"); w.Status != WorkflowCompleted || string(w.Output) != `{"order":7,"x":1}` {
		t.Fatalf("after sleep: %+v", w)
	}
}

func TestTimersFireInOrder(t *testing.T) {
	s := NewState()
	s.Apply(startWF("B", 0, sleepStep(10), task("t", "q")))
	s.Apply(startWF("A", 0, sleepStep(10), task("t", "q")))
	s.Apply(startWF("C", 0, sleepStep(5), task("t", "q")))
	s.Apply(startWF("D", 0, sleepStep(99), task("t", "q")))
	r := s.Apply(fire(10))
	var got []string
	for _, w := range r.Workflows {
		got = append(got, w.ID)
	}
	if want := []string{"C", "A", "B"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("fired %v, want %v (by fire_at, then id)", got, want)
	}
	if got := ids(r.Created); !reflect.DeepEqual(got, []string{"C-s1", "A-s1", "B-s1"}) {
		t.Fatalf("created %v", got)
	}
}

func TestWorkflowStepDeadFailsTheWorkflow(t *testing.T) {
	s := NewState()
	steps := []StepDef{task("a", "q"), task("b", "q")}
	steps[0].MaxAttempts = 2
	s.Apply(startWF("W", 0, steps...))
	s.Apply(leaseReq("q", 1, 100, 1))
	r := s.Apply(nack("W-s0", 1, 50, 2))
	if r.Job.Status != StatusPending || len(r.Workflows) != 1 {
		t.Fatalf("first nack: %+v", r)
	}
	s.Apply(leaseReq("q", 1, 100, 50))
	r = s.Apply(nack("W-s0", 2, 0, 60))
	if r.Job.Status != StatusDead {
		t.Fatalf("second nack: %+v", r.Job)
	}
	w := mustWorkflow(t, s, "W")
	if w.Status != WorkflowFailed || w.Steps[0].Status != StepFailed || w.Error != "step 0 (a) failed: boom" || w.FinishedAt != 60 {
		t.Fatalf("workflow: %+v", w)
	}
	want := []string{"workflow_started", "step_started", "attempt_started", "attempt_failed",
		"attempt_started", "step_failed", "workflow_failed"}
	if got := historyKinds(w); !reflect.DeepEqual(got, want) {
		t.Fatalf("history %v\nwant    %v", got, want)
	}
	if h := w.History[3]; h.Attempt != 1 || h.Error != "boom" || h.Step != 0 {
		t.Fatalf("attempt_failed entry: %+v", h)
	}
}

func TestWorkflowLeaseExpiryShowsInHistoryAndCanFailTheStep(t *testing.T) {
	s := NewState()
	steps := []StepDef{task("a", "q")}
	steps[0].MaxAttempts = 2
	s.Apply(startWF("W", 0, steps...))
	s.Apply(leaseReq("q", 1, 100, 1)) // attempt 1, worker dies
	s.Apply(leaseReq("q", 1, 100, 200))
	w := mustWorkflow(t, s, "W")
	want := []string{"workflow_started", "step_started", "attempt_started", "lease_expired", "attempt_started"}
	if got := historyKinds(w); !reflect.DeepEqual(got, want) {
		t.Fatalf("history %v", got)
	}
	r := s.Apply(leaseReq("q", 1, 100, 400)) // attempt 2 expired too: dead
	if len(r.Dead) != 1 || len(r.Workflows) != 1 || r.Workflows[0].Status != WorkflowFailed {
		t.Fatalf("expiry on last attempt: %+v", r)
	}
}

func TestWorkflowCompensatesNewestFirst(t *testing.T) {
	s := NewState()
	charge := task("charge", "pay")
	charge.CompensateQueue = "refund"
	hold := task("hold", "stock")
	hold.CompensateQueue = "release"
	ship := task("ship", "courier")
	ship.MaxAttempts = 1
	s.Apply(startWF("W", 0, charge, task("email", "mail"), hold, ship))
	runStep(t, s, "pay", `{"chargeId":"c1"}`, 10)
	runStep(t, s, "mail", `{}`, 20)
	runStep(t, s, "stock", `{"holdId":"h1"}`, 30)

	s.Apply(leaseReq("courier", 1, 100, 40))
	r := s.Apply(nack("W-s3", 1, 0, 41))
	if len(r.Created) != 1 {
		t.Fatalf("dead step created %d jobs, want the newest undo", len(r.Created))
	}
	undo := r.Created[0]
	if undo.ID != "W-c2" || undo.Queue != "release" || undo.IdempotencyKey != "W:2:compensate" || !undo.Compensation || undo.Step != 2 {
		t.Fatalf("first undo job: %+v", undo)
	}
	if string(undo.Payload) != `{"chargeId":"c1","holdId":"h1","order":7}` {
		t.Fatalf("undo payload %s", undo.Payload)
	}
	w := r.Workflows[0]
	if w.Status != WorkflowCompensating || w.Steps[3].Status != StepFailed || w.Steps[2].Status != StepCompensating {
		t.Fatalf("compensating: %+v", w)
	}

	r = runStep(t, s, "release", `{}`, 50)
	if len(r.Created) != 1 || r.Created[0].ID != "W-c0" || r.Created[0].Queue != "refund" {
		t.Fatalf("second undo: %+v", r.Created)
	}
	if string(r.Created[0].Payload) != `{"chargeId":"c1","order":7}` {
		t.Fatalf("refund payload %s", r.Created[0].Payload)
	}
	runStep(t, s, "refund", `{"refundId":"r1"}`, 60)
	w = mustWorkflow(t, s, "W")
	if w.Status != WorkflowCompensated || w.Steps[0].Status != StepCompensated || w.Steps[2].Status != StepCompensated ||
		w.Steps[1].Status != StepDone || w.FinishedAt != 61 {
		t.Fatalf("compensated: %+v", w)
	}
	if w.Error != "step 3 (ship) failed: boom" {
		t.Fatalf("error %q", w.Error)
	}
}

// A step that fails for good may still have done its side effect (the
// charge went through, then every lease expired before the ack). So a
// failed step with a compensate queue is undone too, first, since it is the
// newest step that ran. Its undo job must tolerate "nothing to undo".
func TestWorkflowCompensatesTheFailedStepToo(t *testing.T) {
	s := NewState()
	charge := task("charge", "pay")
	charge.CompensateQueue = "refund"
	charge.MaxAttempts = 1
	s.Apply(startWF("W", 0, charge, task("email", "mail")))
	s.Apply(leaseReq("pay", 1, 100, 1))        // the worker charges, then dies
	r := s.Apply(leaseReq("pay", 1, 100, 200)) // expired on its last attempt: dead
	if len(r.Dead) != 1 || len(r.Created) != 1 {
		t.Fatalf("dead charge: dead %d, created %d, want the refund job", len(r.Dead), len(r.Created))
	}
	undo := r.Created[0]
	if undo.ID != "W-c0" || undo.Queue != "refund" || undo.IdempotencyKey != "W:0:compensate" || !undo.Compensation {
		t.Fatalf("undo job: %+v", undo)
	}
	if string(undo.Payload) != `{"order":7}` { // no result: the step never finished
		t.Fatalf("undo payload %s", undo.Payload)
	}
	w := mustWorkflow(t, s, "W")
	if w.Status != WorkflowCompensating || w.Steps[0].Status != StepCompensating {
		t.Fatalf("compensating: %+v", w)
	}
	runStep(t, s, "refund", `{"refunded":false}`, 300)
	w = mustWorkflow(t, s, "W")
	if w.Status != WorkflowCompensated || w.Steps[0].Status != StepCompensated || w.Steps[1].Status != StepPending {
		t.Fatalf("compensated: %+v", w)
	}
	want := []string{"workflow_started", "step_started", "attempt_started", "step_failed",
		"compensation_started", "attempt_started", "compensation_done", "workflow_compensated"}
	if got := historyKinds(w); !reflect.DeepEqual(got, want) {
		t.Fatalf("history %v\nwant    %v", got, want)
	}
}

func TestWorkflowUndoThatDiesFailsTheWorkflow(t *testing.T) {
	s := NewState()
	a := task("a", "q")
	a.CompensateQueue = "undo"
	a.MaxAttempts = 1
	b := task("b", "q2")
	b.MaxAttempts = 1
	s.Apply(startWF("W", 0, a, b))
	runStep(t, s, "q", `{}`, 10)
	s.Apply(leaseReq("q2", 1, 100, 20))
	s.Apply(nack("W-s1", 1, 0, 21))
	s.Apply(leaseReq("undo", 1, 100, 30))
	s.Apply(nack("W-c0", 1, 0, 31))
	w := mustWorkflow(t, s, "W")
	if w.Status != WorkflowFailed || w.Steps[0].Status != StepCompensationFailed {
		t.Fatalf("workflow: %+v", w)
	}
	if w.Error != "step 1 (b) failed: boom; undo of step 0 (a) failed: boom" {
		t.Fatalf("error %q", w.Error)
	}
}

func TestWorkflowIgnoresAckOfRequeuedStepJob(t *testing.T) {
	s := NewState()
	a := task("a", "q")
	a.MaxAttempts = 1
	s.Apply(startWF("W", 0, a, task("b", "q")))
	s.Apply(leaseReq("q", 1, 100, 1))
	s.Apply(nack("W-s0", 1, 0, 2))
	s.Apply(requeue("W-s0", 3))
	r := runStep(t, s, "q", `{}`, 4)
	if len(r.Created) != 0 {
		t.Fatalf("requeued job revived the workflow: %+v", r.Created)
	}
	w := mustWorkflow(t, s, "W")
	if w.Status != WorkflowFailed || w.History[len(w.History)-1].Kind != "ignored" {
		t.Fatalf("workflow: %+v", w)
	}
}

func TestWorkflowIdempotencyKeyAndDuplicateID(t *testing.T) {
	s := NewState()
	e := startWF("W1", 0, task("a", "q"))
	e.Key = "order-7"
	s.Apply(e)
	again := startWF("W2", 1, task("a", "q"))
	again.Key = "order-7"
	r := s.Apply(again)
	if !r.Duplicate || r.Workflow.ID != "W1" || len(r.Created) != 0 {
		t.Fatalf("same key: %+v", r)
	}
	if _, ok := s.Workflow("W2"); ok {
		t.Fatal("duplicate start created a workflow")
	}
	other := startWF("W3", 2, task("a", "q"))
	other.Key = "order-7"
	other.Name = "refund-only"
	if r := s.Apply(other); r.Duplicate {
		t.Fatal("keys are per workflow name")
	}
	if r := s.Apply(startWF("W1", 3, task("a", "q"))); !errors.Is(r.Err, ErrDuplicateID) {
		t.Fatalf("reused id: %+v", r.Err)
	}
}

func TestWorkflowCounts(t *testing.T) {
	s := NewState()
	s.Apply(startWF("W1", 0, task("a", "q")))
	s.Apply(startWF("W2", 0, sleepStep(5)))
	s.Apply(fire(5))
	want := map[WorkflowStatus]int{WorkflowRunning: 1, WorkflowCompleted: 1}
	if got := s.WorkflowCounts(); !reflect.DeepEqual(got, want) {
		t.Fatalf("counts %v, want %v", got, want)
	}
}

func TestWorkflowEventValidation(t *testing.T) {
	bad := []string{
		`{"t":"workflow_started","id":"w","name":"","steps":[{"kind":"task","name":"a","queue":"q"}]}`,
		`{"t":"workflow_started","id":"w","name":"n","steps":[]}`,
		`{"t":"workflow_started","id":"w","name":"n","steps":[{"kind":"task","name":"a"}]}`,
		`{"t":"workflow_started","id":"w","name":"n","steps":[{"kind":"sleep","ms":0}]}`,
		`{"t":"workflow_started","id":"w","name":"n","steps":[{"kind":"jump"}]}`,
		`{"t":"timers_fire","id":""}`,
	}
	for _, b := range bad {
		if _, err := DecodeEvent([]byte(b)); err == nil {
			t.Errorf("accepted %s", b)
		}
	}
	good := startWF("W", 1, task("a", "q"), sleepStep(5))
	b, err := good.Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, err := DecodeEvent(b)
	if err != nil || !reflect.DeepEqual(back, good) {
		t.Fatalf("round trip: %+v %v", back, err)
	}
}

// A workflow handed out in a Result must not share memory with state.
func TestWorkflowCopyIsIndependent(t *testing.T) {
	s := NewState()
	r := s.Apply(startWF("W", 0, task("a", "q")))
	r.Workflow.Steps[0].Status = "hacked"
	r.Workflow.History[0].Kind = "hacked"
	r.Workflow.Input[0] = 'X'
	w := mustWorkflow(t, s, "W")
	if w.Steps[0].Status != StepRunning || w.History[0].Kind != "workflow_started" || string(w.Input) != `{"order":7}` {
		t.Fatalf("state changed through a copy: %+v", w)
	}
}

// w0Key is the idempotency key the workflow was started with.
func w0Key(s *State, id string) string {
	w, _ := s.Workflow(id)
	return w.Key
}

func TestWorkflowByKeyFindsTheWorkflowStartedUnderThatKey(t *testing.T) {
	s := NewState()
	e := startWF("wf1", 1, task("charge", "pay"))
	e.Key = "o-1"
	s.Apply(e)
	other := startWF("wf2", 2, task("charge", "pay"))
	other.Name, other.Key = "refund", "o-1" // same key, another name: a different workflow
	s.Apply(other)

	w, ok := s.WorkflowByKey("order", "o-1")
	if !ok || w.ID != "wf1" {
		t.Fatalf("order/o-1: %+v %v", w, ok)
	}
	if w, ok := s.WorkflowByKey("refund", "o-1"); !ok || w.ID != "wf2" {
		t.Fatalf("refund/o-1: %+v %v", w, ok)
	}
	if _, ok := s.WorkflowByKey("order", "o-2"); ok {
		t.Fatal("o-2 was never started")
	}
	if _, ok := s.WorkflowByKey("order", ""); ok {
		t.Fatal("an empty key names no workflow")
	}
}
