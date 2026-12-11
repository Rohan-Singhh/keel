package raft

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// httpNode is one Host behind a real HTTP server, as in keeld.
type httpNode struct {
	id        string
	host      *Host
	transport *HTTPTransport
	cluster   *Cluster
	srv       *httptest.Server
	mu        sync.Mutex
	cut       map[string]bool
}

func (n *httpNode) blocked(peer string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cut[peer]
}

func (n *httpNode) setCut(peers ...string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut = map[string]bool{}
	for _, p := range peers {
		n.cut[p] = true
	}
}

func startHTTPCluster(t *testing.T) map[string]*httpNode {
	ids := []string{"n1", "n2", "n3"}
	nodes := map[string]*httpNode{}
	urls := map[string]string{}
	for _, id := range ids {
		n := &httpNode{id: id, cut: map[string]bool{}}
		// The handler is set once the host exists; the URL is needed first.
		var h http.Handler = http.NotFoundHandler()
		var hmu sync.Mutex
		n.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hmu.Lock()
			cur := h
			hmu.Unlock()
			cur.ServeHTTP(w, r)
		}))
		urls[id] = n.srv.URL
		nodes[id] = n
		t.Cleanup(n.srv.Close)
		defer func() {
			hmu.Lock()
			h = Handler(n.host, n.blocked)
			hmu.Unlock()
		}()
	}
	for _, id := range ids {
		n := nodes[id]
		peers := map[string]string{}
		var peerIDs []string
		for _, p := range ids {
			if p != id {
				peers[p] = urls[p]
				peerIDs = append(peerIDs, p)
			}
		}
		n.transport = NewHTTPTransport(id, peers, n.blocked)
		host, err := NewHost(HostConfig{
			ID: id, Peers: peerIDs, ElectionTicks: 10, HeartbeatTicks: 2, CheckQuorum: true,
			TickInterval: 10 * time.Millisecond, Storage: NewMemStorage(), Transport: n.transport,
			Apply: func(uint64, []byte) any { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		n.host = host
		n.cluster = &Cluster{Host: host, Transport: n.transport, SelfURL: urls[id]}
		t.Cleanup(func() { host.Close(); n.transport.Close() })
	}
	return nodes
}

func startAll(nodes map[string]*httpNode) {
	for _, n := range nodes {
		n.host.Start()
	}
}

func serving(nodes map[string]*httpNode) *httpNode {
	for _, n := range nodes {
		if n.host.Status().Serving {
			return n
		}
	}
	return nil
}

func TestHTTPTransportElectsAndCommits(t *testing.T) {
	nodes := startHTTPCluster(t)
	startAll(nodes)
	waitFor(t, "a serving leader over HTTP", func() bool { return serving(nodes) != nil })
	l := serving(nodes)
	if _, err := l.host.Propose(context.Background(), []byte("over http")); err != nil {
		t.Fatal(err)
	}

	// GET /raft/status
	res, err := http.Get(l.srv.URL + "/raft/status")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var st StatusView
	json.NewDecoder(res.Body).Decode(&st)
	if st.ID != l.id || st.Role != "leader" || !st.Serving || st.CommitIndex < 2 || st.AppliedIndex != st.CommitIndex {
		t.Fatalf("/raft/status: %+v", st)
	}

	// Every node's cluster view sees three reachable nodes and the leader.
	for _, n := range nodes {
		view := n.cluster.Nodes(context.Background())
		if len(view) != 3 {
			t.Fatalf("%s sees %d nodes", n.id, len(view))
		}
		for _, v := range view {
			if !v.Reachable || v.URL == "" {
				t.Fatalf("%s sees %+v", n.id, v)
			}
		}
		serve, leaderID, leaderURL := n.cluster.Route()
		if serve != (n == l) || leaderID != l.id || leaderURL != l.srv.URL {
			t.Fatalf("%s routes: serve=%v leader=%s %s", n.id, serve, leaderID, leaderURL)
		}
	}
}

// A node whose chaos switches block both peers is cut off in both
// directions: it loses leadership (or never gets it), the other two carry
// on, and it sees its peers as unreachable.
func TestHTTPTransportBlockedPeersPartition(t *testing.T) {
	nodes := startHTTPCluster(t)
	startAll(nodes)
	waitFor(t, "a serving leader", func() bool { return serving(nodes) != nil })
	old := serving(nodes)
	var others []string
	for id := range nodes {
		if id != old.id {
			others = append(others, id)
		}
	}
	old.setCut(others...)
	defer func() {
		if t.Failed() {
			for _, n := range nodes {
				t.Logf("%s: %+v", n.id, n.host.Status())
			}
		}
	}()

	waitFor(t, "a new leader on the other side", func() bool {
		l := serving(nodes)
		return l != nil && l != old
	})
	waitFor(t, "the cut-off node to step down", func() bool { return old.host.Status().Role != Leader })
	for _, v := range old.cluster.Nodes(context.Background()) {
		if v.ID != old.id && v.Reachable {
			t.Fatalf("cut-off node still reaches %s", v.ID)
		}
	}
	if serve, _, _ := old.cluster.Route(); serve {
		t.Fatal("cut-off node would serve clients")
	}

	old.setCut()
	waitFor(t, "the old leader to rejoin as follower", func() bool {
		st := old.host.Status()
		return st.Role == Follower && st.Leader != "" && st.Leader != old.id
	})
}
