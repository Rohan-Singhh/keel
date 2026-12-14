package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/wal"
	"github.com/Rohan-Singhh/keel/engine/internal/workflow"
)

// envelope holds any answer of this API: tests read the fields they need.
type envelope struct {
	Job       jobView      `json:"job"`
	Jobs      []jobView    `json:"jobs"`
	Workflow  workflowView `json:"workflow"`
	Duplicate bool         `json:"duplicate"`
	Error     string       `json:"error"`
	Code      string       `json:"code"`
}

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	st, err := store.Open(t.TempDir(), store.Options{WAL: wal.Options{NoSync: true}})
	if err != nil {
		t.Fatal(err)
	}
	svc := queue.New(st, queue.Options{RetryBase: 10 * time.Millisecond, RetryCap: 50 * time.Millisecond})
	wf := workflow.New(st, workflow.Options{TickEvery: 10 * time.Millisecond})
	ts := httptest.NewUnstartedServer(nil)
	ts.Config.Handler = New(Config{Queue: svc, Workflow: wf, Store: st, NodeID: "n1", URL: "http://test"})
	ts.Start()
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
		wf.Close()
		svc.Close()
		st.Close()
	})
	return ts
}

// call sends a request with an optional JSON body (a string, sent as is) and
// decodes the answer.
func call(t *testing.T, ts *httptest.Server, method, path, body string) (int, envelope) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, ts.URL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if ct := res.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("%s %s: Content-Type %q", method, path, ct)
	}
	var env envelope
	if err := json.NewDecoder(res.Body).Decode(&env); err != nil {
		t.Fatalf("%s %s: decode: %v", method, path, err)
	}
	return res.StatusCode, env
}

func submitJob(t *testing.T, ts *httptest.Server, body string) jobView {
	t.Helper()
	code, env := call(t, ts, "POST", "/v1/jobs", body)
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("submit: %d %+v", code, env)
	}
	return env.Job
}

func TestSubmitGetAndDuplicate(t *testing.T) {
	ts := newTestServer(t)
	code, env := call(t, ts, "POST", "/v1/jobs", `{"queue":"email","payload":{"to":"a@b"},"idempotency_key":"k1","max_attempts":3}`)
	if code != http.StatusCreated || env.Duplicate || env.Job.Status != "pending" || env.Job.MaxAttempts != 3 ||
		string(env.Job.Payload) != `{"to":"a@b"}` || env.Job.IdempotencyKey != "k1" {
		t.Fatalf("submit: %d %+v", code, env)
	}
	id := env.Job.ID

	code, env = call(t, ts, "POST", "/v1/jobs", `{"queue":"email","payload":{"to":"other"},"idempotency_key":"k1"}`)
	if code != http.StatusOK || !env.Duplicate || env.Job.ID != id {
		t.Fatalf("duplicate submit: %d %+v", code, env)
	}
	code, env = call(t, ts, "GET", "/v1/jobs/"+id, "")
	if code != http.StatusOK || env.Job.ID != id || env.Job.Queue != "email" {
		t.Fatalf("get: %d %+v", code, env)
	}
}

func TestErrors(t *testing.T) {
	ts := newTestServer(t)
	cases := []struct {
		method, path, body string
		status             int
		code               string
	}{
		{"POST", "/v1/jobs", `{"queue":`, 400, "bad_request"},
		{"POST", "/v1/jobs", `{"queue":"q","colour":"red"}`, 400, "bad_request"},
		{"POST", "/v1/jobs", `{"queue":"q"} {"queue":"q"}`, 400, "bad_request"},
		{"POST", "/v1/jobs", `{"queue":"bad name"}`, 400, "bad_request"},
		{"POST", "/v1/jobs", "", 400, "bad_request"},
		{"GET", "/v1/jobs/nope", "", 404, "not_found"},
		{"POST", "/v1/jobs/nope/ack", `{"attempt":1}`, 404, "not_found"},
		{"POST", "/v1/queues/q/lease", `{"worker":"w","wait_ms":30001}`, 400, "bad_request"},
		{"GET", "/v1/nothing-here", "", 404, "not_found"},
	}
	for _, c := range cases {
		status, env := call(t, ts, c.method, c.path, c.body)
		if status != c.status || env.Code != c.code || env.Error == "" {
			t.Errorf("%s %s %s: got %d %q %q, want %d %q", c.method, c.path, c.body, status, env.Code, env.Error, c.status, c.code)
		}
	}
}

func TestLeaseAckFlow(t *testing.T) {
	ts := newTestServer(t)
	id := submitJob(t, ts, `{"queue":"q","payload":1}`).ID

	code, env := call(t, ts, "POST", "/v1/queues/q/lease", `{"worker":"w1","max":5,"lease_ms":60000}`)
	if code != 200 || len(env.Jobs) != 1 || env.Jobs[0].ID != id || env.Jobs[0].Attempt != 1 || env.Jobs[0].Status != "leased" {
		t.Fatalf("lease: %d %+v", code, env)
	}
	if code, env := call(t, ts, "POST", "/v1/jobs/"+id+"/ack", `{"attempt":2}`); code != 409 || env.Code != "lease_lost" {
		t.Fatalf("ack with wrong attempt: %d %+v", code, env)
	}
	code, env = call(t, ts, "POST", "/v1/jobs/"+id+"/ack", `{"attempt":1,"result":{"sent":true}}`)
	if code != 200 || env.Job.Status != "done" || string(env.Job.Result) != `{"sent":true}` {
		t.Fatalf("ack: %d %+v", code, env)
	}
	// An empty queue answers at once with an empty list, not null.
	code, env = call(t, ts, "POST", "/v1/queues/q/lease", `{"worker":"w1"}`)
	if code != 200 || env.Jobs == nil || len(env.Jobs) != 0 {
		t.Fatalf("empty lease: %d %+v", code, env)
	}
}

func TestNackDeadListAndRequeue(t *testing.T) {
	ts := newTestServer(t)
	id := submitJob(t, ts, `{"queue":"q","max_attempts":1}`).ID
	call(t, ts, "POST", "/v1/queues/q/lease", `{"worker":"w"}`)

	code, env := call(t, ts, "POST", "/v1/jobs/"+id+"/nack", `{"attempt":1,"error":"card declined"}`)
	if code != 200 || env.Job.Status != "dead" || env.Job.LastError != "card declined" {
		t.Fatalf("nack: %d %+v", code, env)
	}
	code, env = call(t, ts, "GET", "/v1/queues/q/dead", "")
	if code != 200 || len(env.Jobs) != 1 || env.Jobs[0].ID != id {
		t.Fatalf("dead list: %d %+v", code, env)
	}
	code, env = call(t, ts, "POST", "/v1/jobs/"+id+"/requeue", "")
	if code != 200 || env.Job.Status != "pending" || env.Job.Attempt != 1 || env.Job.AttemptBase != 1 {
		t.Fatalf("requeue: %d %+v", code, env)
	}
	if code, env := call(t, ts, "POST", "/v1/jobs/"+id+"/requeue", ""); code != 409 || env.Code != "not_dead" {
		t.Fatalf("requeue twice: %d %+v", code, env)
	}
}

// A requeue that names the attempt the job died at is safe to repeat: the
// repeat answers 200 with the job and changes nothing.
func TestRequeueWithAttemptIsSafeToRepeat(t *testing.T) {
	ts := newTestServer(t)
	id := submitJob(t, ts, `{"queue":"q","max_attempts":1}`).ID
	call(t, ts, "POST", "/v1/queues/q/lease", `{"worker":"w"}`)
	call(t, ts, "POST", "/v1/jobs/"+id+"/nack", `{"attempt":1,"error":"card declined"}`)

	for i := 0; i < 2; i++ {
		code, env := call(t, ts, "POST", "/v1/jobs/"+id+"/requeue", `{"attempt":1}`)
		if code != 200 || env.Job.Status != "pending" || env.Job.AttemptBase != 1 {
			t.Fatalf("requeue %d: %d %+v", i+1, code, env)
		}
	}
	if code, env := call(t, ts, "POST", "/v1/jobs/"+id+"/requeue", `{"attempt":-1}`); code != 400 {
		t.Fatalf("negative attempt: %d %+v", code, env)
	}
}

func TestHeartbeat(t *testing.T) {
	ts := newTestServer(t)
	id := submitJob(t, ts, `{"queue":"q","payload":{"big":"x"}}`).ID
	_, env := call(t, ts, "POST", "/v1/queues/q/lease", `{"worker":"w","lease_ms":1000}`)
	first := env.Jobs[0].LeaseUntil
	time.Sleep(5 * time.Millisecond)
	code, env := call(t, ts, "POST", "/v1/jobs/"+id+"/heartbeat", `{"attempt":1,"lease_ms":5000}`)
	if code != 200 || env.Job.LeaseUntil < first+4000 {
		t.Fatalf("heartbeat: %d %+v (first lease_until %d)", code, env, first)
	}
}

func TestLongPollOverHTTP(t *testing.T) {
	ts := newTestServer(t)
	type answer struct {
		code int
		env  envelope
	}
	got := make(chan answer, 1)
	go func() {
		res, err := ts.Client().Post(ts.URL+"/v1/queues/slow/lease", "application/json",
			strings.NewReader(`{"worker":"w","wait_ms":10000}`))
		if err != nil {
			got <- answer{}
			return
		}
		defer res.Body.Close()
		var env envelope
		json.NewDecoder(res.Body).Decode(&env)
		got <- answer{res.StatusCode, env}
	}()
	time.Sleep(100 * time.Millisecond)
	id := submitJob(t, ts, `{"queue":"slow"}`).ID
	select {
	case a := <-got:
		if a.code != 200 || len(a.env.Jobs) != 1 || a.env.Jobs[0].ID != id {
			t.Fatalf("long poll: %+v", a)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long poll did not return after a submit")
	}
}

func TestStatsAndCluster(t *testing.T) {
	ts := newTestServer(t)
	submitJob(t, ts, `{"queue":"a"}`)
	submitJob(t, ts, `{"queue":"b","max_attempts":1}`)

	res, err := ts.Client().Get(ts.URL + "/v1/stats")
	if err != nil {
		t.Fatal(err)
	}
	var stats struct {
		Queues       map[string]map[string]int `json:"queues"`
		Dead         int                       `json:"dead"`
		AppliedIndex uint64                    `json:"applied_index"`
		LastIndex    uint64                    `json:"last_index"`
	}
	json.NewDecoder(res.Body).Decode(&stats)
	res.Body.Close()
	if stats.Queues["a"]["pending"] != 1 || stats.Queues["b"]["dead"] != 0 || stats.AppliedIndex != 2 || stats.LastIndex != 2 {
		t.Fatalf("stats: %+v", stats)
	}
	if _, ok := stats.Queues["a"]["leased"]; !ok {
		t.Fatal("stats should list every status, zeros included")
	}

	res, err = ts.Client().Get(ts.URL + "/v1/cluster")
	if err != nil {
		t.Fatal(err)
	}
	var cluster struct {
		Leader string `json:"leader"`
		Nodes  []struct {
			ID, URL, Role string
			LastIndex     uint64 `json:"last_index"`
		} `json:"nodes"`
	}
	json.NewDecoder(res.Body).Decode(&cluster)
	res.Body.Close()
	if cluster.Leader != "n1" || len(cluster.Nodes) != 1 || cluster.Nodes[0].Role != "leader" ||
		cluster.Nodes[0].URL != "http://test" || cluster.Nodes[0].LastIndex != 2 {
		t.Fatalf("cluster: %+v", cluster)
	}
}

func TestEventStream(t *testing.T) {
	ts := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/v1/events", nil)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if ct := res.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type %q", ct)
	}
	lines := bufio.NewScanner(res.Body)
	lines.Scan() // ": connected" comment, sent at once so the client knows it is subscribed

	id := submitJob(t, ts, `{"queue":"q","payload":{"big":"x"}}`).ID
	call(t, ts, "POST", "/v1/queues/q/lease", `{"worker":"w"}`)

	var got []changeView
	for len(got) < 2 && lines.Scan() {
		line := lines.Bytes()
		if !bytes.HasPrefix(line, []byte("data: ")) {
			continue
		}
		var c changeView
		if err := json.Unmarshal(line[len("data: "):], &c); err != nil {
			t.Fatalf("bad data line %q: %v", line, err)
		}
		got = append(got, c)
	}
	if len(got) != 2 {
		t.Fatalf("got %d events: %v", len(got), lines.Err())
	}
	if got[0].Type != "job_submitted" || got[0].Job == nil || got[0].Job.ID != id || got[0].Index != 1 {
		t.Fatalf("first event: %+v", got[0])
	}
	if got[1].Type != "lease_requested" || len(got[1].Jobs) != 1 || got[1].Queue != "q" {
		t.Fatalf("second event: %+v", got[1])
	}
	// Review fix (stage 4): payloads (up to 1 MiB) stay out of frames;
	// GET /v1/jobs/{id} has them.
	if got[0].Job.Payload != nil || got[1].Jobs[0].Payload != nil {
		t.Fatalf("frames carry payloads: %s, %s", got[0].Job.Payload, got[1].Jobs[0].Payload)
	}
}

// Review fix: a long poll cut off by server shutdown must not look like an
// empty answer (200 with no body). It gets 503 and a JSON error.
func TestLongPollAtShutdownAnswers503(t *testing.T) {
	st, err := store.Open(t.TempDir(), store.Options{WAL: wal.Options{NoSync: true}})
	if err != nil {
		t.Fatal(err)
	}
	svc := queue.New(st, queue.Options{})
	wf := workflow.New(st, workflow.Options{})
	base, shutdown := context.WithCancel(context.Background())
	ts := httptest.NewUnstartedServer(New(Config{Queue: svc, Workflow: wf, Store: st, NodeID: "n1", URL: "http://test"}))
	ts.Config.BaseContext = func(net.Listener) context.Context { return base }
	ts.Start()
	t.Cleanup(func() {
		ts.Close()
		wf.Close()
		svc.Close()
		st.Close()
	})

	time.AfterFunc(100*time.Millisecond, shutdown)
	res, err := ts.Client().Post(ts.URL+"/v1/queues/q/lease", "application/json", strings.NewReader(`{"worker":"w","wait_ms":10000}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var env envelope
	json.NewDecoder(res.Body).Decode(&env)
	if res.StatusCode != http.StatusServiceUnavailable || env.Code != "unavailable" {
		t.Fatalf("got %d %+v, want 503 unavailable", res.StatusCode, env)
	}
}
