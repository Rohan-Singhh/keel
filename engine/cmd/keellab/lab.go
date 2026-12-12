package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/raft"
)

// NodeState is one node in GET /lab/cluster.
type NodeState struct {
	ID        string           `json:"id"`
	URL       string           `json:"url"`
	Process   string           `json:"process"` // running, starting, stopped
	Cut       bool             `json:"cut"`
	Reachable bool             `json:"reachable"` // answered /raft/status in the last poll
	Status    *raft.StatusView `json:"status,omitempty"`
}

// LeaderChange is the story of the last change of leader, measured by
// keellab: who lost it and why, who won, and how long the cluster was
// without a serving leader.
type LeaderChange struct {
	From   string `json:"from"`   // "" for the first election
	To     string `json:"to"`     // "" while the election runs
	Term   uint64 `json:"term"`   // the winner's term
	Reason string `json:"reason"` // killed, cut, or lost (it stepped down by itself)
	// LostAt is when the old leader was killed or cut (from the button) or,
	// otherwise, when keellab first saw no serving leader. Unix ms.
	LostAt     int64 `json:"lost_at"`
	ElectedAt  int64 `json:"elected_at"`  // when keellab first saw the new leader serving; 0 while electing
	ElectionMs int64 `json:"election_ms"` // ElectedAt - LostAt
}

// ClusterState is GET /lab/cluster.
type ClusterState struct {
	Nodes  []NodeState `json:"nodes"`
	Leader string      `json:"leader"` // the serving leader, "" if none
	Term   uint64      `json:"term"`
	// Health: healthy (a leader serves), electing (no leader yet, but a
	// majority is up and connected), no_majority (fewer than 2 of 3 nodes
	// running and connected: writes are refused until that changes).
	Health string        `json:"health"`
	Change *LeaderChange `json:"last_change,omitempty"`
	Now    int64         `json:"now"` // keellab's clock, unix ms, for "since" on the page
	// Public: keellab demo -public. The page then links to the shop through
	// keellab (/shop/), the only port a public deploy exposes.
	Public bool `json:"public,omitempty"`
}

// Lab polls every node's /raft/status and keeps the cluster state and the
// leader story. Safe for concurrent use.
type Lab struct {
	sup    *Supervisor
	every  time.Duration
	client *http.Client
	public bool // reported in ClusterState; set before Run

	mu     sync.Mutex
	state  ClusterState
	change *LeaderChange
}

// NewLab polls sup's nodes every `every` once Run is called.
func NewLab(sup *Supervisor, every time.Duration) *Lab {
	return &Lab{sup: sup, every: every, client: &http.Client{Timeout: 200 * time.Millisecond}}
}

// Run polls until ctx ends.
func (l *Lab) Run(ctx context.Context) {
	for {
		l.poll(ctx)
		if waitCtx(ctx, l.every) {
			return
		}
	}
}

// State is the latest poll.
func (l *Lab) State() ClusterState {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.state
	st.Nodes = append([]NodeState(nil), st.Nodes...)
	// Process and cut are read live, so a button's effect shows in the very
	// answer to it; roles and indexes come from the last poll.
	for i := range st.Nodes {
		if n, ok := l.sup.node(st.Nodes[i].ID); ok {
			proc, cut, _, _ := n.process()
			st.Nodes[i].Process, st.Nodes[i].Cut = proc, cut
			if proc != "running" {
				st.Nodes[i].Reachable, st.Nodes[i].Status = false, nil
			}
		}
	}
	// A leader killed or cut since the last poll is no longer the leader.
	for _, n := range st.Nodes {
		if n.ID == st.Leader && (n.Process != "running" || n.Cut) {
			st.Leader = ""
			st.Health = health(st.Nodes, "")
		}
	}
	if l.change != nil {
		c := *l.change
		st.Change = &c
	}
	st.Now = time.Now().UnixMilli()
	st.Public = l.public
	return st
}

// LeaderURL is the serving leader's URL, "" if none.
func (l *Lab) LeaderURL() string {
	st := l.State()
	for _, n := range st.Nodes {
		if n.ID == st.Leader {
			return n.URL
		}
	}
	return ""
}

func (l *Lab) poll(ctx context.Context) {
	nodes := make([]NodeState, len(l.sup.nodes))
	var wg sync.WaitGroup
	for i, n := range l.sup.nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			proc, cut, _, _ := n.process()
			ns := NodeState{ID: n.ID, URL: n.url, Process: proc, Cut: cut}
			if proc == "running" {
				if st, err := l.status(ctx, n.url); err == nil {
					ns.Reachable, ns.Status = true, &st
				}
			}
			nodes[i] = ns
		}()
	}
	wg.Wait()

	// The leader: a reachable, uncut node serving clients. A cut leader may
	// still believe it leads for up to a check-quorum window, but it cannot
	// commit, so it is never the one /v1 goes to. If two serve for a moment
	// (an old leader that has not heard yet), the higher term wins.
	var leader string
	var term uint64
	for _, n := range nodes {
		if n.Status == nil {
			continue
		}
		if n.Status.Term > term {
			term = n.Status.Term
		}
		if n.Status.Serving && !n.Cut && (leader == "" || n.Status.Term > leaderTerm(nodes, leader)) {
			leader = n.ID
		}
	}
	if leader != "" {
		term = leaderTerm(nodes, leader)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	prev := l.state.Leader
	l.state = ClusterState{Nodes: nodes, Leader: leader, Term: term, Health: health(nodes, leader)}
	if leader != prev {
		l.noteChange(prev, leader, term)
	}
}

// noteChange updates the leader story (with l.mu held).
func (l *Lab) noteChange(prev, leader string, term uint64) {
	now := time.Now()
	if prev != "" {
		// The old leader is gone. Why, and since when: from the button that
		// did it, if one did recently; otherwise it lost by itself.
		reason, lostAt := "lost", now
		if n, ok := l.sup.node(prev); ok {
			_, _, action, at := n.process()
			if action != "" && now.Sub(at) < 30*time.Second {
				reason, lostAt = action, at
			}
		}
		l.change = &LeaderChange{From: prev, Reason: reason, LostAt: lostAt.UnixMilli()}
	}
	if leader == "" {
		return
	}
	if l.change == nil || l.change.To != "" {
		// The first election, or a switch keellab never saw a gap in.
		l.change = &LeaderChange{From: prev, LostAt: now.UnixMilli()}
	}
	l.change.To, l.change.Term = leader, term
	l.change.ElectedAt = now.UnixMilli()
	l.change.ElectionMs = l.change.ElectedAt - l.change.LostAt
}

// health: healthy with a leader; otherwise no_majority when fewer than a
// majority of nodes are running and not cut, else electing.
func health(nodes []NodeState, leader string) string {
	if leader != "" {
		return "healthy"
	}
	connected := 0
	for _, n := range nodes {
		if n.Process == "running" && !n.Cut {
			connected++
		}
	}
	if connected < len(nodes)/2+1 {
		return "no_majority"
	}
	return "electing"
}

func leaderTerm(nodes []NodeState, id string) uint64 {
	for _, n := range nodes {
		if n.ID == id && n.Status != nil {
			return n.Status.Term
		}
	}
	return 0
}

func (l *Lab) status(ctx context.Context, url string) (raft.StatusView, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url+"/raft/status", nil)
	if err != nil {
		return raft.StatusView{}, err
	}
	res, err := l.client.Do(req)
	if err != nil {
		return raft.StatusView{}, err
	}
	defer res.Body.Close()
	var st raft.StatusView
	err = json.NewDecoder(res.Body).Decode(&st)
	return st, err
}
