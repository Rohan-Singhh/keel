package chaos

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

// Handler serves the lab endpoints. Mount it under /lab/ only when the
// node runs with -lab.
//
//	GET  /lab/chaos                          {"blocked": [...], "disk_delay_ms": 0}
//	POST /lab/partition {"peers": ["n2"]}    drop traffic to and from these peers
//	POST /lab/heal      {"peers": ["n2"]}    unblock these peers; empty body: all
//	POST /lab/slow-disk {"ms": 200}          delay every disk write (0: off)
func Handler(s *Switches) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /lab/chaos", func(w http.ResponseWriter, r *http.Request) { writeState(w, s) })
	mux.HandleFunc("POST /lab/partition", func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			Peers []string `json:"peers"`
		}
		if !read(w, r, &b, false) {
			return
		}
		if len(b.Peers) == 0 {
			fail(w, "peers is empty")
			return
		}
		s.Block(b.Peers...)
		writeState(w, s)
	})
	mux.HandleFunc("POST /lab/heal", func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			Peers []string `json:"peers"`
		}
		if !read(w, r, &b, true) {
			return
		}
		s.Heal(b.Peers...)
		writeState(w, s)
	})
	mux.HandleFunc("POST /lab/slow-disk", func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			Ms int64 `json:"ms"`
		}
		if !read(w, r, &b, false) {
			return
		}
		if b.Ms < 0 || b.Ms > 10_000 {
			fail(w, "ms must be 0-10000")
			return
		}
		s.SetDiskDelay(time.Duration(b.Ms) * time.Millisecond)
		writeState(w, s)
	})
	return mux
}

func writeState(w http.ResponseWriter, s *Switches) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(struct {
		Blocked     []string `json:"blocked"`
		DiskDelayMs int64    `json:"disk_delay_ms"`
	}{s.BlockedPeers(), s.DiskDelay().Milliseconds()})
}

func read(w http.ResponseWriter, r *http.Request, v any, emptyOK bool) bool {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(v)
	if errors.Is(err, io.EOF) && emptyOK {
		return true
	}
	if err != nil {
		fail(w, "bad JSON body: "+err.Error())
		return false
	}
	return true
}

func fail(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	json.NewEncoder(w).Encode(map[string]string{"error": msg, "code": "bad_request"})
}
