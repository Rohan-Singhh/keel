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

type nodeView struct {
	ID           string `json:"id"`
	URL          string `json:"url"`
	Role         string `json:"role"`
	Term         uint64 `json:"term"`
	LastIndex    uint64 `json:"last_index"`
	AppliedIndex uint64 `json:"applied_index"`
}

// cluster: GET /v1/cluster. Until stage 5 there is one node, and it is
// always the leader of term 0. The shape is the one the three-node cluster
// will fill in, so clients do not change later.
func (s *server) cluster(w http.ResponseWriter, r *http.Request) {
	self := nodeView{
		ID: s.NodeID, URL: s.URL, Role: "leader", Term: 0,
		LastIndex: s.Store.LastIndex(), AppliedIndex: s.Store.Applied(),
	}
	writeJSON(w, http.StatusOK, struct {
		Mode   string     `json:"mode"`
		Leader string     `json:"leader"`
		Term   uint64     `json:"term"`
		Nodes  []nodeView `json:"nodes"`
	}{"single", s.NodeID, 0, []nodeView{self}})
}
