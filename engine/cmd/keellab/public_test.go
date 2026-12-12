package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeClock is a clock the test moves by hand.
type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time          { return c.now }
func (c *fakeClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

func TestLimiterOnePerGap(t *testing.T) {
	c := &fakeClock{now: time.UnixMilli(1_000_000)}
	l := &limiter{every: 2 * time.Second, burst: 1}
	if ok, _ := l.allow(c.Now()); !ok {
		t.Fatal("first request refused")
	}
	c.Advance(500 * time.Millisecond)
	ok, wait := l.allow(c.Now())
	if ok || wait != 1500*time.Millisecond {
		t.Fatalf("second request 0.5 s later: ok=%v wait=%v, want refused with 1.5 s to wait", ok, wait)
	}
	c.Advance(1500 * time.Millisecond)
	if ok, _ := l.allow(c.Now()); !ok {
		t.Fatal("request 2 s after the first refused")
	}
}

func TestLimiterBurstThenRate(t *testing.T) {
	c := &fakeClock{now: time.UnixMilli(1_000_000)}
	l := &limiter{every: 500 * time.Millisecond, burst: 5}
	for i := 0; i < 5; i++ {
		if ok, _ := l.allow(c.Now()); !ok {
			t.Fatalf("request %d of the burst refused", i+1)
		}
	}
	if ok, _ := l.allow(c.Now()); ok {
		t.Fatal("sixth request at once allowed")
	}
	c.Advance(500 * time.Millisecond)
	if ok, _ := l.allow(c.Now()); !ok {
		t.Fatal("one token should come back after 500 ms")
	}
	if ok, _ := l.allow(c.Now()); ok {
		t.Fatal("only one token should come back after 500 ms")
	}
	// A long quiet spell refills to the burst, never beyond.
	c.Advance(time.Hour)
	for i := 0; i < 5; i++ {
		l.allow(c.Now())
	}
	if ok, _ := l.allow(c.Now()); ok {
		t.Fatal("bucket grew past its burst")
	}
}

func TestPublicGuard(t *testing.T) {
	c := &fakeClock{now: time.UnixMilli(1_000_000)}
	reached := 0
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached++
		w.WriteHeader(http.StatusOK)
	})
	h := newPublicGuard(c.Now).wrap(next)
	do := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		return w
	}
	errorOf := func(w *httptest.ResponseRecorder) (body struct{ Error, Code string }) {
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("error body is not the API's JSON shape: %q", w.Body.String())
		}
		return body
	}

	// Everything the control room reads passes, as often as it likes.
	for _, p := range []string{"/v1/events", "/v1/cluster", "/v1/stats", "/v1/workflows/w1", "/lab/cluster", "/shop/load", "/"} {
		for i := 0; i < 3; i++ {
			if w := do("GET", p); w.Code != 200 {
				t.Fatalf("GET %s: %d", p, w.Code)
			}
		}
	}
	if w := do("HEAD", "/v1/stats"); w.Code != 200 {
		t.Fatalf("HEAD /v1/stats: %d", w.Code)
	}

	// Writes to the cluster are refused, in the API's error shape.
	for _, m := range []string{"POST", "PUT", "DELETE", "PATCH", "OPTIONS"} {
		w := do(m, "/v1/jobs")
		if w.Code != http.StatusForbidden || errorOf(w).Code != "read_only" {
			t.Fatalf("%s /v1/jobs: %d %s", m, w.Code, w.Body)
		}
	}
	// So is a write dressed up as an allowed route, or to anything unknown.
	for _, p := range []string{"/lab/nodes/../../v1/jobs", "/shop/../v1/jobs", "/lab/partition", "/elsewhere"} {
		if w := do("POST", p); w.Code != http.StatusForbidden {
			t.Fatalf("POST %s: %d, want 403", p, w.Code)
		}
	}

	// The lab buttons: one press every 2 s, whichever node.
	if w := do("POST", "/lab/nodes/n1/kill"); w.Code != 200 {
		t.Fatalf("first press: %d", w.Code)
	}
	w := do("POST", "/lab/nodes/n2/cut")
	if w.Code != http.StatusTooManyRequests || errorOf(w).Code != "rate_limited" || w.Header().Get("Retry-After") != "2" {
		t.Fatalf("second press at once: %d %s Retry-After=%q", w.Code, w.Body, w.Header().Get("Retry-After"))
	}
	if !strings.Contains(errorOf(w).Error, "2 s") {
		t.Fatalf("the message should say the limit: %q", errorOf(w).Error)
	}
	c.Advance(2 * time.Second)
	if w := do("POST", "/lab/nodes/n2/cut"); w.Code != 200 {
		t.Fatalf("press 2 s later: %d", w.Code)
	}

	// Shop writes: five at once, then refused; Verify has its own limit.
	for i := 0; i < 5; i++ {
		if w := do("POST", "/shop/orders"); w.Code != 200 {
			t.Fatalf("order %d: %d", i+1, w.Code)
		}
	}
	if w := do("POST", "/shop/load/start"); w.Code != http.StatusTooManyRequests {
		t.Fatalf("sixth shop write at once: %d", w.Code)
	}
	if w := do("POST", "/shop/load/verify"); w.Code != 200 {
		t.Fatalf("verify: %d", w.Code)
	}
	if w := do("POST", "/shop/load/verify"); w.Code != http.StatusTooManyRequests {
		t.Fatalf("second verify at once: %d", w.Code)
	}

	before := reached
	do("POST", "/v1/jobs")
	do("POST", "/lab/nodes/n1/kill")
	if reached != before {
		t.Fatal("a refused request reached the handler behind the guard")
	}
}

func TestHealerWaitsThenMends(t *testing.T) {
	t0 := time.UnixMilli(1_000_000)
	h := &healer{after: 60 * time.Second}
	at := func(d time.Duration, nodes ...nodeFault) []string {
		var ids []string
		for _, n := range h.due(t0.Add(d), nodes) {
			ids = append(ids, n.ID)
		}
		return ids
	}
	down := func(id string) nodeFault { return nodeFault{ID: id, Down: true} }
	cut := func(id string) nodeFault { return nodeFault{ID: id, Cut: true} }
	ok := func(id string) nodeFault { return nodeFault{ID: id} }

	if got := at(0, down("n1"), ok("n2"), ok("n3")); got != nil {
		t.Fatalf("mended at once: %v", got)
	}
	if got := at(10*time.Second, down("n1"), cut("n2"), down("n3")); got != nil {
		t.Fatalf("mended before 60 s: %v", got)
	}
	if got := at(40*time.Second, down("n1"), cut("n2"), ok("n3")); got != nil {
		t.Fatalf("mended before 60 s: %v", got)
	}
	// n1 has been down for 60 s; n2 cut for 50; n3 came back at 40 s and
	// went down again, so its clock started over.
	if got := at(60*time.Second, down("n1"), cut("n2"), down("n3")); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("at 60 s: %v, want [n1]", got)
	}
	if got := at(70*time.Second, down("n1"), cut("n2"), down("n3")); len(got) != 1 || got[0] != "n2" {
		t.Fatalf("at 70 s: %v, want [n2] (n1 was just mended; its clock starts over)", got)
	}
	if got := at(120*time.Second, ok("n1"), ok("n2"), down("n3")); len(got) != 1 || got[0] != "n3" {
		t.Fatalf("at 120 s: %v, want [n3]", got)
	}
}

// The healer on real processes: a killed node is restarted and a cut node
// healed, without anyone pressing a button.
func TestHealerMendsRealNodes(t *testing.T) {
	sup, lab := startLab(t)
	st := waitState(t, lab, "a healthy cluster", func(s ClusterState) bool { return s.Health == "healthy" })
	var follower string
	for _, n := range st.Nodes {
		if n.ID != st.Leader {
			follower = n.ID
			break
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go runHealer(ctx, sup, &healer{after: 300 * time.Millisecond}, 50*time.Millisecond, time.Now, io.Discard)

	if err := sup.Kill(st.Leader); err != nil {
		t.Fatal(err)
	}
	if err := sup.Cut(follower); err != nil {
		t.Fatal(err)
	}
	waitState(t, lab, "both nodes mended", func(s ClusterState) bool {
		killed, cutOff := node(s, st.Leader), node(s, follower)
		return s.Health == "healthy" && killed.Process == "running" && killed.Reachable && !cutOff.Cut
	})
}

// In public mode the cluster state says so, for the page's shop link.
func TestClusterStateSaysPublic(t *testing.T) {
	lab := NewLab(NewSupervisor(SupervisorConfig{}), time.Second)
	if lab.State().Public {
		t.Fatal("public by default")
	}
	lab.public = true
	b, _ := json.Marshal(lab.State())
	if !strings.Contains(string(b), `"public":true`) {
		t.Fatalf("state JSON: %s", b)
	}
}
