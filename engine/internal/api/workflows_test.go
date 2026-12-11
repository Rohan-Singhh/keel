package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

const orderBody = `{"name":"order","idempotency_key":"o-1","input":{"orderId":"o-1"},"steps":[
	{"kind":"task","name":"charge","queue":"pay","max_attempts":3,"compensate_queue":"refund"},
	{"kind":"sleep","ms":20},
	{"kind":"task","name":"email","queue":"mail"}]}`

func TestStartAndGetWorkflow(t *testing.T) {
	ts := newTestServer(t)
	code, env := call(t, ts, "POST", "/v1/workflows", orderBody)
	if code != http.StatusCreated || env.Duplicate {
		t.Fatalf("start: %d %+v", code, env)
	}
	w := env.Workflow
	if w.ID == "" || w.Name != "order" || w.Status != "running" || w.CurrentStep != 0 || len(w.Steps) != 3 {
		t.Fatalf("workflow: %+v", w)
	}
	s0 := w.Steps[0]
	if s0.Kind != "task" || s0.Queue != "pay" || s0.CompensateQueue != "refund" || s0.MaxAttempts != 3 ||
		s0.Status != "running" || s0.JobID != w.ID+"-s0" || string(s0.Input) != `{"orderId":"o-1"}` {
		t.Fatalf("step 0: %+v", s0)
	}
	if w.Steps[1].Kind != "sleep" || w.Steps[1].Ms != 20 || w.Steps[1].Status != "pending" {
		t.Fatalf("step 1: %+v", w.Steps[1])
	}
	if len(w.History) != 2 || w.History[0].Kind != "workflow_started" || w.History[0].Step != nil ||
		w.History[1].Kind != "step_started" || w.History[1].Step == nil || *w.History[1].Step != 0 {
		t.Fatalf("history: %+v", w.History)
	}

	code, env = call(t, ts, "POST", "/v1/workflows", orderBody)
	if code != http.StatusOK || !env.Duplicate || env.Workflow.ID != w.ID {
		t.Fatalf("duplicate start: %d %+v", code, env)
	}

	// The step job is a job, and says which workflow step it runs.
	code, env = call(t, ts, "GET", "/v1/jobs/"+s0.JobID, "")
	if code != 200 || env.Job.WorkflowID != w.ID || env.Job.Step == nil || *env.Job.Step != 0 ||
		env.Job.IdempotencyKey != w.ID+":0" || env.Job.Compensation {
		t.Fatalf("step job: %d %+v", code, env.Job)
	}

	// Run it: lease, ack. The sleep's timer fires from the ticker, then
	// the email step's job exists.
	_, env = call(t, ts, "POST", "/v1/queues/pay/lease", `{"worker":"w"}`)
	if len(env.Jobs) != 1 {
		t.Fatalf("lease: %+v", env)
	}
	call(t, ts, "POST", "/v1/jobs/"+s0.JobID+"/ack", `{"attempt":1,"result":{"chargeId":"c1"}}`)
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, env = call(t, ts, "GET", "/v1/workflows/"+w.ID, "")
		if env.Workflow.CurrentStep == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("workflow did not reach step 2: %+v", env.Workflow)
		}
		time.Sleep(10 * time.Millisecond)
	}
	s2 := env.Workflow.Steps[2]
	if s2.Status != "running" || string(s2.Input) != `{"chargeId":"c1","orderId":"o-1"}` {
		t.Fatalf("step 2: %+v", s2)
	}
	if env.Workflow.Steps[1].FireAt == 0 || env.Workflow.Steps[1].Status != "done" {
		t.Fatalf("sleep step: %+v", env.Workflow.Steps[1])
	}
}

func TestWorkflowErrors(t *testing.T) {
	ts := newTestServer(t)
	if code, env := call(t, ts, "GET", "/v1/workflows/nope", ""); code != 404 || env.Code != "not_found" || env.Error != "workflow not found" {
		t.Fatalf("unknown: %d %+v", code, env)
	}
	bad := []string{
		`{"name":"x","steps":[]}`,
		`{"name":"x","steps":[{"kind":"task","name":"a"}]}`,
		`{"name":"x","steps":[{"kind":"task","name":"a","queue":"q","max_attempt":3}]}`, // typo: unknown field
		`{"name":"x","steps":[{"kind":"task","name":"a","queue":"q"}],"input":[1]}`,
	}
	for _, b := range bad {
		if code, env := call(t, ts, "POST", "/v1/workflows", b); code != 400 || env.Code != "bad_request" {
			t.Errorf("%s: %d %+v", b, code, env)
		}
	}
}

func TestStatsCountWorkflows(t *testing.T) {
	ts := newTestServer(t)
	call(t, ts, "POST", "/v1/workflows", orderBody)
	res, err := ts.Client().Get(ts.URL + "/v1/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var stats struct {
		Workflows map[string]int `json:"workflows"`
	}
	json.NewDecoder(res.Body).Decode(&stats)
	if stats.Workflows["running"] != 1 || stats.Workflows["completed"] != 0 {
		t.Fatalf("workflow stats: %+v", stats.Workflows)
	}
	if _, ok := stats.Workflows["compensated"]; !ok {
		t.Fatal("stats should list every workflow status, zeros included")
	}
}

func TestEventStreamShowsWorkflows(t *testing.T) {
	ts := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/v1/events", nil)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	lines := bufio.NewScanner(res.Body)
	lines.Scan() // ": connected"

	_, env := call(t, ts, "POST", "/v1/workflows", orderBody)
	for lines.Scan() {
		line := lines.Bytes()
		if !bytes.HasPrefix(line, []byte("data: ")) {
			continue
		}
		var c changeView
		if err := json.Unmarshal(line[len("data: "):], &c); err != nil {
			t.Fatal(err)
		}
		if c.Type != "workflow_started" || c.ID != env.Workflow.ID || len(c.Workflows) != 1 || len(c.Created) != 1 {
			t.Fatalf("frame: %+v", c)
		}
		if c.Workflows[0].Status != "running" || c.Workflows[0].History != nil || c.Created[0].Queue != "pay" {
			t.Fatalf("frame content: %+v", c)
		}
		// Step payloads stay out of frames: they can be large, and every
		// change would repeat them. GET /v1/workflows/{id} has them.
		if st := c.Workflows[0].Steps[0]; st.Input != nil || st.Result != nil || st.Status != "running" {
			t.Fatalf("frame step: %+v", st)
		}
		// Review fix (stage 4): nor the workflow's input and output, nor
		// job payloads and results. The key is there for labels.
		if wf := c.Workflows[0]; wf.Input != nil || wf.Output != nil || wf.IdempotencyKey != "o-1" {
			t.Fatalf("frame workflow: input %s output %s key %q", wf.Input, wf.Output, wf.IdempotencyKey)
		}
		if j := c.Created[0]; j.Payload != nil || j.Result != nil {
			t.Fatalf("frame job: payload %s result %s", j.Payload, j.Result)
		}
		return
	}
	t.Fatalf("no frame: %v", lines.Err())
}

// A client that lost the answer to a start (the leader died mid-commit)
// asks by name and idempotency key whether the workflow exists.
func TestFindWorkflowByKey(t *testing.T) {
	ts := newTestServer(t)
	_, env := call(t, ts, "POST", "/v1/workflows", orderBody)
	id := env.Workflow.ID
	code, env := call(t, ts, "GET", "/v1/workflows?name=order&idempotency_key=o-1", "")
	if code != 200 || env.Workflow.ID != id || env.Workflow.IdempotencyKey != "o-1" || len(env.Workflow.History) == 0 {
		t.Fatalf("find o-1: %d %+v", code, env.Workflow)
	}
	if code, env := call(t, ts, "GET", "/v1/workflows?name=order&idempotency_key=o-2", ""); code != 404 || env.Code != "not_found" {
		t.Fatalf("find o-2: %d %+v", code, env)
	}
	if code, env := call(t, ts, "GET", "/v1/workflows?name=order", ""); code != 400 || env.Code != "bad_request" {
		t.Fatalf("find without a key: %d %+v", code, env)
	}
}
