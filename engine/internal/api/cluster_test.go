package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/raft"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/workflow"
)

// fakeCluster plays this node's view of a cluster.
type fakeCluster struct {
	mu        sync.Mutex
	serve     bool
	leaderID  string
	leaderURL string
	self      raft.StatusView
	nodes     []raft.NodeView
}

func (f *fakeCluster) Route() (bool, string, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.serve, f.leaderID, f.leaderURL
}

func (f *fakeCluster) Self() raft.StatusView { return f.self }

func (f *fakeCluster) Nodes(context.Context) []raft.NodeView { return f.nodes }

// syncLog commits at once, like a one-node cluster.
type syncLog struct {
	mu   sync.Mutex
	st   *store.Store
	last uint64
	err  error
}

func (l *syncLog) Propose(_ context.Context, data []byte) (any, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return nil, l.err
	}
	l.last++
	return l.st.ApplyEntry(l.last, data), nil
}

func (l *syncLog) LastIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

func newClusterServer(t *testing.T, c *fakeCluster) (*httptest.Server, *syncLog) {
	t.Helper()
	st := store.NewReplicated()
	log := &syncLog{st: st}
	st.Replicate(log)
	svc := queue.New(st, queue.Options{})
	wf := workflow.New(st, workflow.Options{TickEvery: -1})
	ts := httptest.NewServer(New(Config{Queue: svc, Workflow: wf, Store: st, NodeID: "n1", URL: "http://n1", Cluster: c}))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
		wf.Close()
		svc.Close()
		st.Close()
	})
	return ts, log
}

type refusal struct {
	Error  string `json:"error"`
	Code   string `json:"code"`
	Leader string `json:"leader"`
}

func do(t *testing.T, ts *httptest.Server, method, path, body string) (int, refusal) {
	t.Helper()
	req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var r refusal
	json.NewDecoder(res.Body).Decode(&r)
	return res.StatusCode, r
}

// The requests a follower refuses: every write, and the reads a client acts
// on.
var gated = [][2]string{
	{"POST", "/v1/jobs"},
	{"POST", "/v1/jobs/j1/ack"},
	{"POST", "/v1/jobs/j1/nack"},
	{"POST", "/v1/jobs/j1/heartbeat"},
	{"POST", "/v1/jobs/j1/requeue"},
	{"POST", "/v1/queues/q/lease"},
	{"POST", "/v1/workflows"},
	{"GET", "/v1/jobs/j1"},
	{"GET", "/v1/workflows/w1"},
	{"GET", "/v1/workflows?name=order&idempotency_key=o-1"},
	{"GET", "/v1/queues/q/dead"},
}

func TestFollowerAnswers421WithTheLeader(t *testing.T) {
	ts, _ := newClusterServer(t, &fakeCluster{leaderID: "n2", leaderURL: "http://n2"})
	for _, g := range gated {
		code, r := do(t, ts, g[0], g[1], `{"queue":"q"}`)
		if code != http.StatusMisdirectedRequest || r.Code != "not_leader" || r.Leader != "http://n2" || !strings.Contains(r.Error, "n2") {
			t.Fatalf("%s %s on a follower: %d %+v", g[0], g[1], code, r)
		}
	}
}

func TestNoLeaderAnswers503(t *testing.T) {
	ts, _ := newClusterServer(t, &fakeCluster{})
	for _, g := range gated {
		code, r := do(t, ts, g[0], g[1], `{"queue":"q"}`)
		if code != http.StatusServiceUnavailable || r.Code != "no_leader" || r.Leader != "" {
			t.Fatalf("%s %s with no leader: %d %+v", g[0], g[1], code, r)
		}
	}
}

// Node-local views answer on every node, leader or not.
func TestNodeLocalViewsAnswerEverywhere(t *testing.T) {
	ts, _ := newClusterServer(t, &fakeCluster{})
	for _, path := range []string{"/v1/stats", "/v1/cluster"} {
		if code, _ := do(t, ts, "GET", path, ""); code != http.StatusOK {
			t.Fatalf("GET %s on a non-leader: %d", path, code)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/v1/events", nil)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/events on a non-leader: %d", res.StatusCode)
	}
}

func TestLeaderServes(t *testing.T) {
	ts, _ := newClusterServer(t, &fakeCluster{serve: true, leaderID: "n1", leaderURL: "http://n1"})
	if code, r := do(t, ts, "POST", "/v1/jobs", `{"queue":"q"}`); code != http.StatusCreated {
		t.Fatalf("submit on the leader: %d %+v", code, r)
	}
}

// Leadership lost between the gate and the append: nothing was appended,
// so the answer is a refusal (503 here, no leader known), not "outcome
// unknown".
func TestNotLeaderAtProposeIsARefusal(t *testing.T) {
	ts, log := newClusterServer(t, &fakeCluster{serve: true, leaderID: "n1", leaderURL: "http://n1"})
	log.err = raft.ErrNotLeader
	if code, r := do(t, ts, "POST", "/v1/jobs", `{"queue":"q"}`); code != http.StatusServiceUnavailable || r.Code != "no_leader" {
		t.Fatalf("got %d %+v, want 503 no_leader", code, r)
	}
	log.err = raft.ErrLeadershipLost
	if code, r := do(t, ts, "POST", "/v1/jobs", `{"queue":"q"}`); code != http.StatusInternalServerError || r.Code != "commit_failed" {
		t.Fatalf("got %d %+v, want 500 commit_failed", code, r)
	}
}

func TestClusterViewOnARaftNode(t *testing.T) {
	c := &fakeCluster{
		leaderID: "n2", leaderURL: "http://n2",
		self: raft.StatusView{ID: "n1", Role: "follower", Term: 7, Leader: "n2"},
		nodes: []raft.NodeView{
			{StatusView: raft.StatusView{ID: "n1", Role: "follower", Term: 7, Leader: "n2", CommitIndex: 9, AppliedIndex: 9, LastIndex: 9}, URL: "http://n1", Reachable: true},
			{StatusView: raft.StatusView{ID: "n2", Role: "leader", Term: 7, Serving: true}, URL: "http://n2", Reachable: true},
			{StatusView: raft.StatusView{ID: "n3", Role: "unreachable"}, URL: "http://n3"},
		},
	}
	ts, _ := newClusterServer(t, c)
	res, err := ts.Client().Get(ts.URL + "/v1/cluster")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var got struct {
		Mode, Self, Leader string
		Term               uint64
		Nodes              []map[string]any
	}
	json.NewDecoder(res.Body).Decode(&got)
	if got.Mode != "raft" || got.Self != "n1" || got.Leader != "n2" || got.Term != 7 || len(got.Nodes) != 3 {
		t.Fatalf("cluster view: %+v", got)
	}
	n1 := got.Nodes[0]
	for _, k := range []string{"id", "url", "role", "term", "last_index", "commit_index", "applied_index", "reachable"} {
		if _, ok := n1[k]; !ok {
			t.Fatalf("node view lacks %q: %v", k, n1)
		}
	}
	if got.Nodes[2]["role"] != "unreachable" || got.Nodes[2]["reachable"] != false {
		t.Fatalf("unreachable node: %v", got.Nodes[2])
	}
}
