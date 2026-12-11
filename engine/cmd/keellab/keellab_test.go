package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func buildKeeld(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "keeld")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	out, err := exec.Command(filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-o", bin, "../keeld").CombinedOutput()
	if err != nil {
		t.Fatalf("go build keeld: %v\n%s", err, out)
	}
	return bin
}

func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var out []string
	var lns []net.Listener
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		out = append(out, ln.Addr().String())
	}
	for _, ln := range lns {
		ln.Close()
	}
	return out
}

// startLab runs three real keeld processes under a Supervisor and a Lab
// polling them, with a 10 ms Raft tick so elections take about 100-200 ms.
func startLab(t *testing.T) (*Supervisor, *Lab) {
	t.Helper()
	bin := buildKeeld(t)
	addrs := freeAddrs(t, 3)
	dir := t.TempDir()
	var specs []NodeSpec
	for i, a := range addrs {
		id := fmt.Sprintf("n%d", i+1)
		specs = append(specs, NodeSpec{ID: id, Addr: a, Data: filepath.Join(dir, id)})
	}
	out := io.Discard
	if testing.Verbose() {
		out = os.Stderr
	}
	sup := NewSupervisor(SupervisorConfig{Bin: bin, Nodes: specs, Out: out, ExtraArgs: []string{"-nosync", "-raft-tick", "10ms"}})
	if err := sup.StartAll(); err != nil {
		sup.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	lab := NewLab(sup, 25*time.Millisecond)
	go lab.Run(ctx)
	t.Cleanup(func() {
		cancel()
		sup.Close()
	})
	return sup, lab
}

func waitState(t *testing.T, lab *Lab, what string, cond func(ClusterState) bool) ClusterState {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st := lab.State()
		if cond(st) {
			return st
		}
		if time.Now().After(deadline) {
			b, _ := json.MarshalIndent(st, "", "  ")
			t.Fatalf("%s did not happen within 10 s; state:\n%s", what, b)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func node(st ClusterState, id string) NodeState {
	for _, n := range st.Nodes {
		if n.ID == id {
			return n
		}
	}
	return NodeState{}
}

func TestLabKillRestartCutHeal(t *testing.T) {
	sup, lab := startLab(t)
	st := waitState(t, lab, "a healthy cluster", func(s ClusterState) bool { return s.Health == "healthy" })
	first := st.Leader

	// Kill the leader: its process stops, the others elect a new leader, and
	// the story says who went down and how long the election took.
	if err := sup.Kill(first); err != nil {
		t.Fatal(err)
	}
	st = waitState(t, lab, "a new leader after the kill", func(s ClusterState) bool {
		return s.Leader != "" && s.Leader != first && s.Change != nil && s.Change.To == s.Leader
	})
	if p := node(st, first).Process; p != "stopped" {
		t.Fatalf("killed node's process is %q", p)
	}
	if c := st.Change; c.From != first || c.Reason != "killed" || c.ElectionMs <= 0 || c.Term <= 1 {
		t.Fatalf("leader change story: %+v", c)
	}

	// Restart it: it comes back as a follower.
	if err := sup.Restart(first); err != nil {
		t.Fatal(err)
	}
	waitState(t, lab, "the old leader back as follower", func(s ClusterState) bool {
		n := node(s, first)
		return n.Process == "running" && n.Reachable && n.Status != nil && n.Status.Role == "follower" && n.Status.Leader == s.Leader
	})

	// Cut the current leader off: the other two elect a leader and the
	// cluster stays healthy; the cut node is marked cut.
	second := lab.State().Leader
	if err := sup.Cut(second); err != nil {
		t.Fatal(err)
	}
	st = waitState(t, lab, "a leader on the majority side", func(s ClusterState) bool {
		return s.Health == "healthy" && s.Leader != second && node(s, second).Cut
	})
	if st.Change.Reason != "cut" {
		t.Fatalf("reason after a cut: %+v", st.Change)
	}

	// A cut node restarted stays cut (keeld -block), and heals on Heal.
	if err := sup.Kill(second); err != nil {
		t.Fatal(err)
	}
	if err := sup.Restart(second); err != nil {
		t.Fatal(err)
	}
	var chaos struct{ Blocked []string }
	res, err := http.Get(node(lab.State(), second).URL + "/lab/chaos")
	if err != nil {
		t.Fatal(err)
	}
	json.NewDecoder(res.Body).Decode(&chaos)
	res.Body.Close()
	if len(chaos.Blocked) != 2 {
		t.Fatalf("restarted cut node blocks %v, want both peers", chaos.Blocked)
	}
	if err := sup.Heal(second); err != nil {
		t.Fatal(err)
	}
	waitState(t, lab, "the healed node back as follower", func(s ClusterState) bool {
		n := node(s, second)
		return !n.Cut && n.Status != nil && n.Status.Role == "follower" && n.Status.Leader == s.Leader && s.Health == "healthy"
	})
}

// With two of three nodes down there is no majority: no leader, and the
// status says so rather than "electing".
func TestLabNoMajority(t *testing.T) {
	sup, lab := startLab(t)
	st := waitState(t, lab, "a healthy cluster", func(s ClusterState) bool { return s.Health == "healthy" })
	var killed int
	for _, n := range st.Nodes {
		if n.ID != st.Leader && killed < 1 {
			sup.Kill(n.ID)
			killed++
		}
	}
	sup.Kill(st.Leader)
	waitState(t, lab, "no majority", func(s ClusterState) bool { return s.Health == "no_majority" && s.Leader == "" })
}

func TestServer(t *testing.T) {
	sup, lab := startLab(t)
	waitState(t, lab, "a healthy cluster", func(s ClusterState) bool { return s.Health == "healthy" })
	dist := t.TempDir()
	os.WriteFile(filepath.Join(dist, "index.html"), []byte("<!doctype html><title>control room</title>"), 0o644)
	shop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"path":%q}`, r.URL.Path)
	}))
	defer shop.Close()
	ts := httptest.NewServer(NewServer(sup, lab, dist, shop.URL))
	defer ts.Close()

	get := func(path string) (int, string) {
		res, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}
	post := func(path string) int {
		res, err := http.Post(ts.URL+path, "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}

	if code, body := get("/lab/cluster"); code != 200 || !strings.Contains(body, `"health":"healthy"`) {
		t.Fatalf("/lab/cluster: %d %s", code, body)
	}
	if code, body := get("/"); code != 200 || !strings.Contains(body, "control room") {
		t.Fatalf("dashboard: %d %s", code, body)
	}
	if code, body := get("/shop/api/orders"); code != 200 || !strings.Contains(body, `"/api/orders"`) {
		t.Fatalf("shop proxy: %d %s", code, body)
	}
	// /v1 goes to the leader, so a write works through keellab.
	res, err := http.Post(ts.URL+"/v1/jobs", "application/json", strings.NewReader(`{"queue":"q"}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 201 {
		t.Fatalf("submit through the proxy: %d", res.StatusCode)
	}
	if code := post("/lab/nodes/n9/kill"); code != 404 {
		t.Fatalf("unknown node: %d", code)
	}
	if code := post("/lab/nodes/n1/explode"); code != 404 {
		t.Fatalf("unknown action: %d", code)
	}
	leader := lab.State().Leader
	if code := post("/lab/nodes/" + leader + "/kill"); code != 200 {
		t.Fatalf("kill: %d", code)
	}
	if p := node(lab.State(), leader).Process; p != "stopped" {
		t.Fatalf("after POST kill the process is %q", p)
	}
	if code := post("/lab/nodes/" + leader + "/restart"); code != 200 {
		t.Fatalf("restart: %d", code)
	}
}

// Close stops every child: no process left, no port held.
func TestCloseLeavesNothing(t *testing.T) {
	sup, lab := startLab(t)
	waitState(t, lab, "a healthy cluster", func(s ClusterState) bool { return s.Health == "healthy" })
	urls := []string{}
	for _, n := range lab.State().Nodes {
		urls = append(urls, n.URL)
	}
	sup.Close()
	for _, u := range urls {
		c, err := net.DialTimeout("tcp", strings.TrimPrefix(u, "http://"), 200*time.Millisecond)
		if err == nil {
			c.Close()
			t.Fatalf("%s still accepts connections after Close", u)
		}
	}
	if err := sup.Restart("n1"); err == nil {
		t.Fatal("Restart after Close started a process")
	}
}

func TestCommandErrors(t *testing.T) {
	for _, args := range [][]string{{}, {"explode"}, {"failover", "-runs", "0"}} {
		if err := run(context.Background(), args, io.Discard); err == nil {
			t.Fatalf("keellab %v: no error", args)
		}
	}
}
