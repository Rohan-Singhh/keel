package api

import (
	"net/http"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// allStatuses is listed in every queue's stats, zeros included, so clients
// need no "missing means zero" rule.
var allStatuses = []store.JobStatus{store.StatusPending, store.StatusLeased, store.StatusDone, store.StatusDead}

// stats: GET /v1/stats.
func (s *server) stats(w http.ResponseWriter, r *http.Request) {
	st := s.Queue.Stats()
	queues := map[string]map[string]int{}
	for name, counts := range st.Queues {
		q := map[string]int{}
		for _, status := range allStatuses {
			q[string(status)] = counts[status]
		}
		queues[name] = q
	}
	wfCounts := s.Workflow.Counts()
	workflows := map[string]int{}
	for _, status := range allWorkflowStatuses {
		workflows[string(status)] = wfCounts[status]
	}
	writeJSON(w, http.StatusOK, struct {
		Queues       map[string]map[string]int `json:"queues"`
		Dead         int                       `json:"dead"`
		Workflows    map[string]int            `json:"workflows"`
		AppliedIndex uint64                    `json:"applied_index"`
		LastIndex    uint64                    `json:"last_index"`
	}{queues, st.Dead, workflows, st.Applied, st.LastIndex})
}

// nodeView is one node in GET /v1/cluster. Same fields on a single node and
// on a cluster, so clients have one shape.
type nodeView struct {
	ID           string `json:"id"`
	URL          string `json:"url"`
	Role         string `json:"role"` // leader, follower, candidate, unreachable
	Term         uint64 `json:"term"`
	Leader       string `json:"leader,omitempty"`
	LastIndex    uint64 `json:"last_index"`
	CommitIndex  uint64 `json:"commit_index"`
	AppliedIndex uint64 `json:"applied_index"`
	Serving      bool   `json:"serving"`
	Reachable    bool   `json:"reachable"`
}

type clusterView struct {
	Mode   string     `json:"mode"` // single or raft
	Self   string     `json:"self"`
	Leader string     `json:"leader"` // "" while no leader is known
	Term   uint64     `json:"term"`
	Nodes  []nodeView `json:"nodes"`
}

// cluster: GET /v1/cluster. This node's view: on a cluster, peers that do
// not answer /raft/status in time show as unreachable, so a cut-off node
// sees nobody. On a single node it is the leader of term 0.
func (s *server) cluster(w http.ResponseWriter, r *http.Request) {
	if s.Cluster == nil {
		applied := s.Store.Applied()
		self := nodeView{
			ID: s.NodeID, URL: s.URL, Role: "leader", Term: 0, Leader: s.NodeID,
			LastIndex: s.Store.LastIndex(), CommitIndex: applied, AppliedIndex: applied, Serving: true, Reachable: true,
		}
		writeJSON(w, http.StatusOK, clusterView{"single", s.NodeID, s.NodeID, 0, []nodeView{self}})
		return
	}
	self := s.Cluster.Self()
	view := clusterView{Mode: "raft", Self: self.ID, Leader: self.Leader, Term: self.Term, Nodes: []nodeView{}}
	for _, n := range s.Cluster.Nodes(r.Context()) {
		view.Nodes = append(view.Nodes, nodeView{
			ID: n.ID, URL: n.URL, Role: n.Role, Term: n.Term, Leader: n.Leader, LastIndex: n.LastIndex,
			CommitIndex: n.CommitIndex, AppliedIndex: n.AppliedIndex, Serving: n.Serving, Reachable: n.Reachable,
		})
	}
	writeJSON(w, http.StatusOK, view)
}
