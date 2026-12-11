package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// peerQueue is how many messages may wait for one peer. When it is full
// the newest message is dropped: Raft treats that like any lost message,
// and Send must never block (it runs under the host's lock).
const peerQueue = 64

// maxMessageBytes caps a message body: 256 entries of up to 4 MiB in all,
// base64 (4/3) and JSON around them.
const maxMessageBytes = 16 << 20

// HTTPTransport sends messages as POST <peer>/raft/message, one goroutine
// and one queue per peer, so a slow or dead peer never holds up the
// others or the node.
type HTTPTransport struct {
	self    string
	peers   map[string]string // id -> base URL
	blocked func(peer string) bool
	client  *http.Client
	queues  map[string]chan Message
	stop    chan struct{}
	wg      sync.WaitGroup
	once    sync.Once
}

// NewHTTPTransport starts one sender per peer. blocked (may be nil) is
// asked before every send and for every arriving message: chaos's network
// cut.
func NewHTTPTransport(self string, peers map[string]string, blocked func(peer string) bool) *HTTPTransport {
	if blocked == nil {
		blocked = func(string) bool { return false }
	}
	t := &HTTPTransport{
		self: self, peers: peers, blocked: blocked,
		// Short: a message that takes longer than this is better lost; the
		// leader resends on the next heartbeat.
		client: &http.Client{Timeout: 2 * time.Second},
		queues: map[string]chan Message{},
		stop:   make(chan struct{}),
	}
	for id, url := range peers {
		q := make(chan Message, peerQueue)
		t.queues[id] = q
		t.wg.Add(1)
		go t.sender(url, q)
	}
	return t
}

// Send queues m for its peer, or drops it (blocked, unknown peer, queue
// full). Never blocks.
func (t *HTTPTransport) Send(m Message) {
	if t.blocked(m.To) {
		return
	}
	q, ok := t.queues[m.To]
	if !ok {
		return
	}
	select {
	case q <- m:
	default:
	}
}

// Close stops the senders.
func (t *HTTPTransport) Close() {
	t.once.Do(func() {
		close(t.stop)
		t.wg.Wait()
	})
}

// PeerURL is a peer's base URL ("" if unknown).
func (t *HTTPTransport) PeerURL(id string) string { return t.peers[id] }

func (t *HTTPTransport) sender(url string, q chan Message) {
	defer t.wg.Done()
	for {
		select {
		case <-t.stop:
			return
		case m := <-q:
			if t.blocked(m.To) { // cut while it waited in the queue
				continue
			}
			body, err := json.Marshal(m)
			if err != nil {
				continue
			}
			res, err := t.client.Post(url+"/raft/message", "application/json", bytes.NewReader(body))
			if err != nil {
				continue // peer down: the message is lost, like any other
			}
			io.Copy(io.Discard, res.Body) // let the connection be reused
			res.Body.Close()
		}
	}
}

// PeerStatus asks a peer for GET /raft/status. A blocked peer is not asked:
// a cut node must really see nobody.
func (t *HTTPTransport) PeerStatus(ctx context.Context, id string) (StatusView, error) {
	url, ok := t.peers[id]
	if !ok {
		return StatusView{}, fmt.Errorf("raft: unknown peer %s", id)
	}
	if t.blocked(id) {
		return StatusView{}, errors.New("raft: network to peer is cut")
	}
	req, err := http.NewRequestWithContext(ctx, "GET", url+"/raft/status", nil)
	if err != nil {
		return StatusView{}, err
	}
	res, err := t.client.Do(req)
	if err != nil {
		return StatusView{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return StatusView{}, fmt.Errorf("raft: %s answered %d", id, res.StatusCode)
	}
	var st StatusView
	err = json.NewDecoder(res.Body).Decode(&st)
	return st, err
}

// StatusView is a node's status as JSON (GET /raft/status).
type StatusView struct {
	ID           string `json:"id"`
	Role         string `json:"role"` // leader, follower, candidate
	Term         uint64 `json:"term"`
	Leader       string `json:"leader,omitempty"`
	LastIndex    uint64 `json:"last_index"`
	CommitIndex  uint64 `json:"commit_index"`
	AppliedIndex uint64 `json:"applied_index"`
	Serving      bool   `json:"serving"`
}

// View is the host's status as a StatusView.
func (h *Host) View() StatusView {
	st := h.Status()
	return StatusView{
		ID: st.ID, Role: st.Role.String(), Term: st.Term, Leader: st.Leader,
		LastIndex: st.LastIndex, CommitIndex: st.Commit, AppliedIndex: st.Applied, Serving: st.Serving,
	}
}

// Handler serves /raft/* for one host:
//
//	POST /raft/message   one Message; answered 204 at once (a reply, if
//	                     any, travels as its own POST the other way)
//	GET  /raft/status    StatusView
//
// A message from a blocked peer is dropped, still with 204: a cut network
// does not answer.
func Handler(h *Host, blocked func(peer string) bool) http.Handler {
	if blocked == nil {
		blocked = func(string) bool { return false }
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/message", func(w http.ResponseWriter, r *http.Request) {
		var m Message
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxMessageBytes)).Decode(&m); err != nil {
			http.Error(w, "bad message: "+err.Error(), http.StatusBadRequest)
			return
		}
		if !blocked(m.From) {
			h.Step(m)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /raft/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(h.View())
	})
	return mux
}
