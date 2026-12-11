package api

import (
	"net/http"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/workflow"
)

// Config is what the API needs from the rest of the node.
type Config struct {
	Queue    *queue.Service
	Workflow *workflow.Service
	Store    *store.Store // for the event stream and log indexes
	NodeID   string       // shown in /v1/cluster
	URL      string       // this node's address as clients should use it
	// Cluster is nil on a single node. On a cluster, only the serving
	// leader answers writes and the reads a client acts on (route.go).
	Cluster Cluster
	// PingEvery is how often an idle event stream gets a comment line, so
	// proxies and clients can tell a quiet stream from a dead one. Default
	// 15 s.
	PingEvery time.Duration
}

type server struct {
	Config
	fail func(http.ResponseWriter, error) // error to HTTP answer (errors.go)
}

// New returns the HTTP handler for one node. Queue, Workflow and Store are
// all required; a missing one is a wiring bug, reported here rather than as
// a nil pointer on the first request that needs it.
func New(cfg Config) http.Handler {
	if cfg.Queue == nil || cfg.Workflow == nil || cfg.Store == nil {
		panic("api.New: Config needs Queue, Workflow and Store")
	}
	if cfg.PingEvery <= 0 {
		cfg.PingEvery = 15 * time.Second
	}
	s := &server{Config: cfg}
	if s.Cluster != nil {
		s.fail = s.failOnCluster
	} else {
		s.fail = fail
	}
	mux := http.NewServeMux()
	// Go 1.22 patterns: method, path, and {wildcards} read with PathValue.
	mux.HandleFunc("POST /v1/jobs", s.leaderOnly(s.submit))
	mux.HandleFunc("GET /v1/jobs/{id}", s.leaderOnly(s.getJob))
	mux.HandleFunc("POST /v1/jobs/{id}/ack", s.leaderOnly(s.ack))
	mux.HandleFunc("POST /v1/jobs/{id}/nack", s.leaderOnly(s.nack))
	mux.HandleFunc("POST /v1/jobs/{id}/heartbeat", s.leaderOnly(s.heartbeat))
	mux.HandleFunc("POST /v1/jobs/{id}/requeue", s.leaderOnly(s.requeue))
	mux.HandleFunc("POST /v1/queues/{queue}/lease", s.leaderOnly(s.lease))
	mux.HandleFunc("GET /v1/queues/{queue}/dead", s.leaderOnly(s.dead))
	mux.HandleFunc("POST /v1/workflows", s.leaderOnly(s.startWorkflow))
	mux.HandleFunc("GET /v1/workflows/{id}", s.leaderOnly(s.getWorkflow))
	mux.HandleFunc("GET /v1/workflows", s.leaderOnly(s.findWorkflow))
	// Node-local views: every node answers with what it sees.
	mux.HandleFunc("GET /v1/stats", s.stats)
	mux.HandleFunc("GET /v1/cluster", s.cluster)
	mux.HandleFunc("GET /v1/events", s.events)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no route for "+r.Method+" "+r.URL.Path)
	})
	return mux
}
