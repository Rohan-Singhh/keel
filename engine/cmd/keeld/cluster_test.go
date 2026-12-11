package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// freeAddrs reserves n free local ports and releases them: cluster nodes
// need each other's addresses before they start. (Another program could
// take one in between; unlikely enough for a test.)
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

type inProcNode struct {
	id, url string
	cancel  context.CancelFunc
	exited  chan error
}

// startCluster runs three keeld nodes in this process (run() with -peers).
func startCluster(t *testing.T, extra ...string) []*inProcNode {
	t.Helper()
	addrs := freeAddrs(t, 3)
	var peers []string
	for i, a := range addrs {
		peers = append(peers, fmt.Sprintf("n%d=http://%s", i+1, a))
	}
	dir := t.TempDir()
	var nodes []*inProcNode
	for i, a := range addrs {
		id := fmt.Sprintf("n%d", i+1)
		ctx, cancel := context.WithCancel(context.Background())
		out := make(lineWriter, 8)
		n := &inProcNode{id: id, url: "http://" + a, cancel: cancel, exited: make(chan error, 1)}
		args := append([]string{"-id", id, "-addr", a, "-data", filepath.Join(dir, id), "-nosync",
			"-peers", strings.Join(peers, ","), "-raft-tick", "10ms"}, extra...)
		go func() { n.exited <- run(ctx, args, out) }()
		select {
		case <-out:
		case err := <-n.exited:
			t.Fatalf("%s exited early: %v", id, err)
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not start", id)
		}
		nodes = append(nodes, n)
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.cancel()
			select {
			case <-n.exited:
			case <-time.After(10 * time.Second):
				t.Errorf("%s did not stop", n.id)
			}
		}
	})
	return nodes
}

func getJSON(t *testing.T, url string, v any) int {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	json.NewDecoder(res.Body).Decode(v)
	return res.StatusCode
}

func TestClusterOfThreeElectsAndRoutes(t *testing.T) {
	nodes := startCluster(t)

	// Wait until some node reports a serving leader in /v1/cluster.
	var leaderURL string
	deadline := time.Now().Add(10 * time.Second)
	for leaderURL == "" {
		if time.Now().After(deadline) {
			t.Fatal("no serving leader within 10 s")
		}
		for _, n := range nodes {
			var c struct {
				Mode  string
				Nodes []struct {
					URL     string
					Serving bool
				}
			}
			getJSON(t, n.url+"/v1/cluster", &c)
			if c.Mode != "raft" {
				t.Fatalf("mode %q", c.Mode)
			}
			for _, v := range c.Nodes {
				if v.Serving {
					leaderURL = v.URL
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}

	res, err := http.Post(leaderURL+"/v1/jobs", "application/json", strings.NewReader(`{"queue":"q","payload":1}`))
	if err != nil {
		t.Fatal(err)
	}
	var sub struct{ Job struct{ ID string } }
	json.NewDecoder(res.Body).Decode(&sub)
	res.Body.Close()
	if res.StatusCode != 201 {
		t.Fatalf("submit on the leader: %d", res.StatusCode)
	}

	for _, n := range nodes {
		if n.url == leaderURL {
			continue
		}
		res, err := http.Post(n.url+"/v1/jobs", "application/json", strings.NewReader(`{"queue":"q"}`))
		if err != nil {
			t.Fatal(err)
		}
		var r struct{ Code, Leader string }
		json.NewDecoder(res.Body).Decode(&r)
		res.Body.Close()
		if res.StatusCode != 421 || r.Code != "not_leader" || r.Leader != leaderURL {
			t.Fatalf("submit on follower %s: %d %+v (leader %s)", n.id, res.StatusCode, r, leaderURL)
		}
		// The follower applies the job too, within a few heartbeats.
		deadline := time.Now().Add(5 * time.Second)
		for {
			var st struct {
				Queues map[string]map[string]int
			}
			getJSON(t, n.url+"/v1/stats", &st)
			if st.Queues["q"]["pending"] == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("follower %s never applied the job: %+v", n.id, st)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// /lab exists only with -lab.
func TestLabOnlyWithFlag(t *testing.T) {
	nodes := startCluster(t)
	if code := getJSON(t, nodes[0].url+"/lab/chaos", &struct{}{}); code != 404 {
		t.Fatalf("/lab/chaos without -lab: %d", code)
	}
}

func TestLabWithFlag(t *testing.T) {
	nodes := startCluster(t, "-lab")
	var c struct{ Blocked []string }
	if code := getJSON(t, nodes[0].url+"/lab/chaos", &c); code != 200 || c.Blocked == nil {
		t.Fatalf("/lab/chaos with -lab: %d %+v", code, c)
	}
}

func TestBadPeers(t *testing.T) {
	for _, peers := range []string{"n2=http://x:1,n3=http://y:2", "n1", "n1=http://a:1,n1=http://b:2", "n1=http://a:1,n2=http://b:2"} {
		err := run(context.Background(), []string{"-id", "n1", "-peers", peers}, lineWriter(make(chan string, 1)))
		if err == nil {
			t.Fatalf("-peers %q accepted", peers)
		}
	}
}

// -block starts a node with peers already cut off: keellab restarts a cut
// node this way, so it never hears its peers between start and re-cut.
func TestBlockFlag(t *testing.T) {
	addrs := freeAddrs(t, 3)
	peers := fmt.Sprintf("n1=http://%s,n2=http://%s,n3=http://%s", addrs[0], addrs[1], addrs[2])
	for _, bad := range [][]string{{"-block", "n2"}, {"-lab", "-block", "n9"}, {"-lab", "-block", "n1"}} {
		args := append([]string{"-id", "n1", "-peers", peers, "-addr", addrs[0], "-data", t.TempDir()}, bad...)
		if err := run(context.Background(), args, lineWriter(make(chan string, 1))); err == nil {
			t.Fatalf("%v accepted", bad)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	out := make(lineWriter, 4)
	exited := make(chan error, 1)
	go func() {
		exited <- run(ctx, []string{"-id", "n1", "-peers", peers, "-addr", addrs[0], "-data", t.TempDir(), "-nosync", "-lab", "-block", "n2,n3"}, out)
	}()
	select {
	case <-out:
	case err := <-exited:
		t.Fatal(err)
	}
	defer func() { cancel(); <-exited }()
	var c struct{ Blocked []string }
	getJSON(t, "http://"+addrs[0]+"/lab/chaos", &c)
	if fmt.Sprint(c.Blocked) != "[n2 n3]" {
		t.Fatalf("blocked at start: %v", c.Blocked)
	}
}
