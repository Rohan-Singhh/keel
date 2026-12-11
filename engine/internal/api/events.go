package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// eventBuffer is how many changes may wait for a slow stream reader before
// the store drops them and sends a resync instead.
const eventBuffer = 256

// events: GET /v1/events, as Server-Sent Events.
//
// Frames:
//
//	: connected                  comment, sent at once
//	data: {"index":7,...}         one per applied event (see changeView)
//	event: resync                 we dropped events for you: re-read state
//	data: {"index":9}
//	: ping                       keep-alive while idle
func (s *server) events(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	sub := s.Store.Subscribe(eventBuffer)
	defer sub.Close()

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if _, err := fmt.Fprint(w, ": connected\n\n"); err != nil || rc.Flush() != nil {
		return
	}

	ping := time.NewTicker(s.PingEvery)
	defer ping.Stop()
	for {
		var err error
		select {
		case <-r.Context().Done(): // client left or server shutting down
			return
		case c, ok := <-sub.C:
			if !ok { // store closed
				return
			}
			if c.Resync {
				_, err = fmt.Fprintf(w, "event: resync\ndata: {\"index\":%d}\n\n", c.Index)
			} else {
				b, _ := json.Marshal(viewChange(c)) // plain structs: cannot fail
				_, err = fmt.Fprintf(w, "data: %s\n\n", b)
			}
		case <-ping.C:
			_, err = fmt.Fprint(w, ": ping\n\n")
		}
		if err != nil || rc.Flush() != nil {
			return
		}
	}
}
