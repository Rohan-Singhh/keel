package raft

import (
	"context"
	"sort"
	"sync"
	"time"
)

// Cluster answers the two questions the HTTP API asks about the cluster:
// may this node serve a client right now (and if not, who should), and
// what does every node look like from here.
type Cluster struct {
	Host      *Host
	Transport *HTTPTransport
	SelfURL   string
}

// NodeView is one node as seen from this node.
type NodeView struct {
	StatusView
	URL       string `json:"url"`
	Reachable bool   `json:"reachable"`
}

// Route: serve is true when this node is the leader and has applied its
// term's no-op. Otherwise leaderID and leaderURL name the leader this node
// believes in ("" when it knows none, or when it is the leader but not
// serving yet).
func (c *Cluster) Route() (serve bool, leaderID, leaderURL string) {
	st := c.Host.Status()
	if st.Serving {
		return true, st.ID, c.SelfURL
	}
	if st.Leader == "" || st.Leader == st.ID {
		return false, st.Leader, ""
	}
	return false, st.Leader, c.Transport.PeerURL(st.Leader)
}

// IsLeader is Route's serve.
func (c *Cluster) IsLeader() bool { return c.Host.Status().Serving }

// LeaderURL is the URL of the leader this node believes in ("" if none).
func (c *Cluster) LeaderURL(id string) string {
	if id == c.Host.cfg.ID {
		return c.SelfURL
	}
	return c.Transport.PeerURL(id)
}

// peerStatusTimeout bounds each peer query for Nodes.
const peerStatusTimeout = 300 * time.Millisecond

// Nodes is this node and every peer, sorted by id. Peers are asked for
// their status in parallel; one that does not answer in time (killed, or
// cut off) is listed with Reachable false and role "unreachable". It is
// this node's view: a cut-off node sees both others as unreachable.
func (c *Cluster) Nodes(ctx context.Context) []NodeView {
	out := []NodeView{{StatusView: c.Host.View(), URL: c.SelfURL, Reachable: true}}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, url := range c.Transport.peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			qctx, cancel := context.WithTimeout(ctx, peerStatusTimeout)
			defer cancel()
			v := NodeView{StatusView: StatusView{ID: id, Role: "unreachable"}, URL: url}
			if st, err := c.Transport.PeerStatus(qctx, id); err == nil {
				v.StatusView, v.Reachable = st, true
			}
			mu.Lock()
			out = append(out, v)
			mu.Unlock()
		}()
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
