package main

import (
	"encoding/json"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

// NewServer is keellab's HTTP surface, all on one origin so the page needs
// no CORS:
//
//	GET  /lab/cluster                     ClusterState
//	POST /lab/nodes/{id}/kill|restart|cut|heal
//	/v1/*    proxied to the current serving leader (503 no_leader if none)
//	/shop/*  proxied to the order app, "/shop" removed
//	/*       the built dashboard (dist)
func NewServer(sup *Supervisor, lab *Lab, dist, shopURL string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /lab/cluster", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, lab.State())
	})
	mux.HandleFunc("POST /lab/nodes/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, ok := sup.node(id); !ok {
			writeError(w, http.StatusNotFound, "not_found", "no node "+id)
			return
		}
		actions := map[string]func(string) error{"kill": sup.Kill, "restart": sup.Restart, "cut": sup.Cut, "heal": sup.Heal}
		act, ok := actions[r.PathValue("action")]
		if !ok {
			writeError(w, http.StatusNotFound, "not_found", "no action "+r.PathValue("action"))
			return
		}
		if err := act(id); err != nil {
			writeError(w, http.StatusInternalServerError, "lab_failed", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, lab.State())
	})

	leader := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			target, _ := url.Parse(lab.LeaderURL())
			pr.SetURL(target)
		},
		FlushInterval: -1, // the event stream must not sit in a buffer
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			writeError(w, http.StatusBadGateway, "leader_unreachable", "the leader did not answer: "+err.Error())
		},
	}
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		if lab.LeaderURL() == "" {
			writeError(w, http.StatusServiceUnavailable, "no_leader",
				"no leader: an election is running or no majority is reachable")
			return
		}
		leader.ServeHTTP(w, r)
	})

	if shopURL != "" {
		target, _ := url.Parse(shopURL)
		shop := &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(target)
				pr.Out.URL.Path = strings.TrimPrefix(pr.In.URL.Path, "/shop")
				pr.Out.URL.RawPath = ""
			},
			FlushInterval: -1,
		}
		mux.Handle("/shop/", shop)
	}
	if dist != "" {
		mux.Handle("/", http.FileServer(http.Dir(dist)))
	}
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{"error": msg, "code": code})
}
