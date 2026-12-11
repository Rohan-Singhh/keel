package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/Rohan-Singhh/keel/engine/internal/raft"
)

// Cluster is what the API asks about the cluster (raft.Cluster in keeld).
// Nil in Config means a single node, which always serves.
type Cluster interface {
	// Route: serve is true if this node is the leader and ready (it has
	// applied an entry of its own term). Otherwise the leader it believes
	// in, if any.
	Route() (serve bool, leaderID, leaderURL string)
	Self() raft.StatusView
	Nodes(ctx context.Context) []raft.NodeView
}

// leaderOnly wraps a handler that only the serving leader may answer:
// writes, and the reads a client acts on. A follower that knows the leader
// answers 421 with its URL; otherwise 503 (an election is running, the
// leader is not ready, or no majority is reachable). Clients retry.
func (s *server) leaderOnly(h http.HandlerFunc) http.HandlerFunc {
	if s.Cluster == nil {
		return h
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if serve, _, _ := s.Cluster.Route(); !serve {
			s.refuse(w)
			return
		}
		h(w, r)
	}
}

// refuse answers "not here": 421 naming the leader, or 503 if none is
// known (or this node is the leader but not ready).
func (s *server) refuse(w http.ResponseWriter) {
	serve, id, url := s.Cluster.Route()
	if !serve && url != "" {
		writeJSON(w, http.StatusMisdirectedRequest, struct {
			errorBody
			Leader string `json:"leader"`
		}{errorBody{Error: "not the leader; the leader is " + id, Code: "not_leader"}, url})
		return
	}
	writeError(w, http.StatusServiceUnavailable, "no_leader",
		"no leader: an election is running or no majority is reachable")
}

// failOnCluster is fail plus one case: the node stopped being leader
// between the gate and the append. Nothing was appended, so this is a
// refusal the client can safely send elsewhere, not "outcome unknown".
func (s *server) failOnCluster(w http.ResponseWriter, err error) {
	if errors.Is(err, raft.ErrNotLeader) {
		s.refuse(w)
		return
	}
	fail(w, err)
}
