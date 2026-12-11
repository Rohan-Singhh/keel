package api

import (
	"net/http"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// Config is what the API needs from the rest of the node.
type Config struct {
	Queue  *queue.Service
	Store  *store.Store // for the event stream and log indexes
	NodeID string       // shown in /v1/cluster
	URL    string       // this node's address as clients should use it
	// PingEvery is how often an idle event stream gets a comment line, so
	// proxies and clients can tell a quiet stream from a dead one. Default
	// 15 s.
	PingEvery time.Duration
}

type server struct{ Config }

// New returns the HTTP handler for one node.
func New(cfg Config) http.Handler {
	if cfg.PingEvery <= 0 {
		cfg.PingEvery = 15 * time.Second
	}
	s := &server{cfg}
	mux := http.NewServeMux()
	// Go 1.22 patterns: method, path, and {wildcards} read with PathValue.
	mux.HandleFunc("POST /v1/jobs", s.submit)
	mux.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	mux.HandleFunc("POST /v1/jobs/{id}/ack", s.ack)
	mux.HandleFunc("POST /v1/jobs/{id}/nack", s.nack)
	mux.HandleFunc("POST /v1/jobs/{id}/heartbeat", s.heartbeat)
	mux.HandleFunc("POST /v1/jobs/{id}/requeue", s.requeue)
	mux.HandleFunc("POST /v1/queues/{queue}/lease", s.lease)
	mux.HandleFunc("GET /v1/queues/{queue}/dead", s.dead)
	mux.HandleFunc("GET /v1/stats", s.stats)
	mux.HandleFunc("GET /v1/cluster", s.cluster)
	mux.HandleFunc("GET /v1/events", s.events)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no route for "+r.Method+" "+r.URL.Path)
	})
	return mux
}
