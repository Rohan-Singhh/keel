package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// Transport sends messages to other nodes. Send must not block (it is
// called with the host's lock held); a message it cannot deliver is
// simply lost, which Raft tolerates.
type Transport interface {
	Send(Message)
}

// HostConfig sets up a Host.
type HostConfig struct {
	ID             string
	Peers          []string
	ElectionTicks  int  // see Config
	HeartbeatTicks int  // see Config
	CheckQuorum    bool // see Config
	// TickInterval is real time per tick. Default 50 ms; below zero turns
	// the ticker off (tests that tick by hand).
	TickInterval time.Duration
	// CommitTimeout bounds how long Propose waits for its entry to be
	// applied. Default 5 s.
	CommitTimeout time.Duration

	Storage   Storage
	Transport Transport
	// Apply is called for every committed entry, in index order, exactly
	// once per entry per process (after a restart it starts again at 1).
	// Empty data is a leader's no-op. Its return value goes back to the
	// proposer. It is never called with the host's lock held.
	Apply func(index uint64, data []byte) any
	// OnFatal is called once if a storage error stops the node. The
	// process should exit and be restarted.
	OnFatal func(error)
	Rand    *rand.Rand // default: randomly seeded
}

// HostStatus is Status plus what only the host knows.
type HostStatus struct {
	Status
	Applied uint64 // last index handed to Apply
	// Serving: this node is the leader and has applied its own term's
	// no-op, so its state holds every committed entry. Only a serving
	// leader answers clients (05-cluster.md, "Leader readiness").
	Serving bool
}

// maxProposalBatch caps how many proposals go into one append.
const maxProposalBatch = 256

type proposal struct {
	data []byte
	fut  *future
}

// Host runs a Node in a real process. See doc.go for the lock discipline.
type Host struct {
	cfg  HostConfig
	mu   sync.Mutex
	node *Node

	// Guarded by mu.
	applied  uint64
	pending  map[uint64]*future // by index
	leading  bool               // were we leader after the last call into node?
	leadTerm uint64             // ... of which term
	fatal    bool
	closed   bool

	proposals chan proposal
	applyWake chan struct{} // buffered 1: "commit moved"
	stop      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// NewHost creates the node on cfg.Storage. Call Start to run it.
func NewHost(cfg HostConfig) (*Host, error) {
	if cfg.Transport == nil || cfg.Apply == nil {
		return nil, errors.New("raft: HostConfig needs Transport and Apply")
	}
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 50 * time.Millisecond
	}
	if cfg.CommitTimeout <= 0 {
		cfg.CommitTimeout = 5 * time.Second
	}
	if cfg.Rand == nil {
		// Seeded from the runtime's random source, never from the clock:
		// nodes started in the same instant would draw the same timeouts
		// and split every vote forever (§5.2 relies on them differing).
		cfg.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	h := &Host{
		cfg:       cfg,
		pending:   map[uint64]*future{},
		proposals: make(chan proposal, 4*maxProposalBatch),
		applyWake: make(chan struct{}, 1),
		stop:      make(chan struct{}),
	}
	n, err := NewNode(Config{
		ID: cfg.ID, Peers: cfg.Peers, ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		CheckQuorum: cfg.CheckQuorum, Storage: cfg.Storage, Send: cfg.Transport.Send, Rand: cfg.Rand,
	})
	if err != nil {
		return nil, err
	}
	h.node = n
	return h, nil
}

// Start runs the ticker, the batcher and the apply loop.
func (h *Host) Start() {
	h.wg.Add(3)
	go h.tickLoop()
	go h.batchLoop()
	go h.applyLoop()
}

// Close stops the goroutines and fails every waiting proposal with
// ErrClosed. Messages arriving later are ignored. It does not close the
// storage.
func (h *Host) Close() {
	h.closeOnce.Do(func() {
		h.mu.Lock()
		h.closed = true
		h.failPending(ErrClosed)
		h.mu.Unlock()
		close(h.stop)
		h.wg.Wait()
	})
}

// Step hands a message from another node to the node.
func (h *Host) Step(m Message) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.fatal {
		return
	}
	h.after(h.node.Step(m))
}

// Tick advances the node's clock once (the ticker calls it; tests with
// TickInterval < 0 may too).
func (h *Host) Tick() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.fatal {
		return
	}
	h.after(h.node.Tick())
}

// Propose replicates data and waits until it is applied on this node,
// then returns what Apply returned for it.
//
// Errors: ErrNotLeader (nothing was appended: safe to send elsewhere),
// ErrLeadershipLost and ErrTimeout (the outcome is unknown), ErrClosed,
// ctx.Err().
func (h *Host) Propose(ctx context.Context, data []byte) (any, error) {
	p := proposal{data: data, fut: newFuture()}
	select {
	case h.proposals <- p:
	case <-h.stop:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	timer := time.NewTimer(h.cfg.CommitTimeout)
	defer timer.Stop()
	select {
	case r := <-p.fut.done:
		return r.value, r.err
	case <-h.stop:
		// Closed. A result that is already there wins; otherwise the
		// proposal was still queued (never appended) or Close failed it.
		select {
		case r := <-p.fut.done:
			return r.value, r.err
		default:
			h.forget(p.fut)
			return nil, ErrClosed
		}
	case <-timer.C:
		h.forget(p.fut)
		return nil, ErrTimeout
	case <-ctx.Done():
		h.forget(p.fut)
		return nil, ctx.Err()
	}
}

// Status reports the node's state.
func (h *Host) Status() HostStatus {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.statusLocked()
}

func (h *Host) statusLocked() HostStatus {
	st := h.node.Status()
	return HostStatus{Status: st, Applied: h.applied, Serving: st.Role == Leader && st.TermStart > 0 && h.applied >= st.TermStart}
}

// IsLeader: this node is the leader and serving. The workflow ticker asks
// before it fires timers.
func (h *Host) IsLeader() bool { return h.Status().Serving }

// LastIndex is the index of the last entry in the log.
func (h *Host) LastIndex() uint64 { return h.cfg.Storage.LastIndex() }

// after runs (with mu held) after every call into the node: stop on a
// storage error, fail proposals if leadership was lost, and wake the
// apply loop if the commit index moved.
func (h *Host) after(err error) {
	if err != nil && !h.fatal {
		h.fatal = true
		h.failPending(err)
		if h.cfg.OnFatal != nil {
			go h.cfg.OnFatal(err)
		}
		return
	}
	st := h.node.Status()
	if h.leading && (st.Role != Leader || st.Term != h.leadTerm) {
		// We no longer lead the term these proposals were made in. Each may
		// still be committed by the next leader, or be overwritten: we
		// cannot tell, so the answer is "unknown".
		h.failPending(ErrLeadershipLost)
	}
	h.leading, h.leadTerm = st.Role == Leader, st.Term
	if st.Commit > h.applied {
		select {
		case h.applyWake <- struct{}{}:
		default:
		}
	}
}

func (h *Host) failPending(err error) {
	for i, f := range h.pending {
		f.resolve(nil, err)
		delete(h.pending, i)
	}
}

// forget drops a future that stopped waiting (timeout, cancelled).
func (h *Host) forget(f *future) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pending[f.index] == f {
		delete(h.pending, f.index)
	}
}

func (h *Host) tickLoop() {
	defer h.wg.Done()
	if h.cfg.TickInterval < 0 {
		<-h.stop
		return
	}
	t := time.NewTicker(h.cfg.TickInterval)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-t.C:
			h.Tick()
		}
	}
}

// batchLoop takes one proposal (waiting if none), then every other one
// already queued, and proposes them as one batch: one append, one disk
// sync, one message per follower. Batches grow by themselves under load,
// like the wal's group commit.
func (h *Host) batchLoop() {
	defer h.wg.Done()
	batch := make([]proposal, 0, maxProposalBatch)
	for {
		select {
		case <-h.stop:
			h.failQueued()
			return
		case p := <-h.proposals:
			batch = append(batch[:0], p)
		}
	drain:
		for len(batch) < maxProposalBatch {
			select {
			case p := <-h.proposals:
				batch = append(batch, p)
			default:
				break drain
			}
		}
		h.proposeBatch(batch)
	}
}

// failQueued resolves every proposal still in the queue with ErrClosed:
// none was appended. (Review fix, stage 6: they used to wait for
// CommitTimeout and report ErrTimeout, "outcome unknown", for an entry
// that never existed.)
func (h *Host) failQueued() {
	for {
		select {
		case p := <-h.proposals:
			p.fut.resolve(nil, ErrClosed)
		default:
			return
		}
	}
}

func (h *Host) proposeBatch(batch []proposal) {
	data := make([][]byte, len(batch))
	for i, p := range batch {
		data[i] = p.data
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.fatal {
		for _, p := range batch {
			p.fut.resolve(nil, ErrClosed)
		}
		return
	}
	first, term, err := h.node.Propose(data)
	if err != nil {
		for _, p := range batch {
			p.fut.resolve(nil, err)
		}
		if !errors.Is(err, ErrNotLeader) {
			h.after(err)
		}
		return
	}
	// Registered under the same lock as the append, so no commit (which
	// needs this lock to process replies) can come before.
	for i, p := range batch {
		p.fut.index, p.fut.term = first+uint64(i), term
		h.pending[p.fut.index] = p.fut
	}
	h.after(nil)
}

// applyLoop hands committed entries to Apply, in order, without holding
// mu while Apply runs, then resolves their futures.
func (h *Host) applyLoop() {
	defer h.wg.Done()
	for {
		select {
		case <-h.stop:
			return
		case <-h.applyWake:
		}
		for h.applyBatch() {
		}
	}
}

// applyBatch applies up to 256 committed entries; false when there is
// nothing left (or the host stopped).
func (h *Host) applyBatch() bool {
	h.mu.Lock()
	if h.closed || h.fatal {
		h.mu.Unlock()
		return false
	}
	from, commit := h.applied+1, h.node.Status().Commit
	if from > commit {
		h.mu.Unlock()
		return false
	}
	entries, err := h.node.Entries(from, min(commit, from+255))
	if err != nil {
		h.node.fail(err)
		h.after(h.node.err)
		h.mu.Unlock()
		return false
	}
	h.mu.Unlock()

	results := make([]any, len(entries))
	for i, e := range entries {
		results[i] = h.cfg.Apply(e.Index, e.Data)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	for i, e := range entries {
		h.applied = e.Index
		if f := h.pending[e.Index]; f != nil {
			delete(h.pending, e.Index)
			if f.term == e.Term {
				f.resolve(results[i], nil)
			} else {
				f.resolve(nil, ErrLeadershipLost) // another leader's entry took the index
			}
		}
	}
	return true
}
