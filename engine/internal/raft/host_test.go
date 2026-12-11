package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// memNet connects Hosts in one process: each message is delivered on its
// own goroutine (so order is not guaranteed, as on a real network), unless
// its sender or receiver is cut off.
type memNet struct {
	mu    sync.Mutex
	hosts map[string]*Host
	cut   map[string]bool
}

type memTransport struct {
	net  *memNet
	from string
}

func (t memTransport) Send(m Message) {
	t.net.mu.Lock()
	h, cut := t.net.hosts[m.To], t.net.cut[m.From] || t.net.cut[m.To]
	t.net.mu.Unlock()
	if h == nil || cut {
		return
	}
	go h.Step(m)
}

func (n *memNet) setCut(id string, cut bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[id] = cut
}

// testCluster is three Hosts on memNet whose Apply records every entry.
type testCluster struct {
	t   *testing.T
	net *memNet
	ids []string
	h   map[string]*Host

	mu      sync.Mutex
	applied map[string][]string // per node, data of applied entries (no-ops as "")
}

func newTestCluster(t *testing.T, mutate func(*HostConfig)) *testCluster {
	c := &testCluster{t: t, net: &memNet{hosts: map[string]*Host{}, cut: map[string]bool{}}, ids: []string{"n1", "n2", "n3"},
		h: map[string]*Host{}, applied: map[string][]string{}}
	for _, id := range c.ids {
		var peers []string
		for _, p := range c.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		cfg := HostConfig{
			ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, CheckQuorum: true,
			TickInterval: 5 * time.Millisecond, CommitTimeout: 5 * time.Second,
			Storage: NewMemStorage(), Transport: memTransport{net: c.net, from: id},
			Apply: func(index uint64, data []byte) any {
				c.mu.Lock()
				defer c.mu.Unlock()
				if uint64(len(c.applied[id]))+1 != index {
					t.Errorf("%s applied index %d after %d entries: out of order", id, index, len(c.applied[id]))
				}
				c.applied[id] = append(c.applied[id], string(data))
				return "applied " + string(data)
			},
			OnFatal: func(err error) { t.Errorf("%s stopped: %v", id, err) },
		}
		if mutate != nil {
			mutate(&cfg)
		}
		h, err := NewHost(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.h[id] = h
		c.net.hosts[id] = h
	}
	for _, h := range c.h {
		h.Start()
	}
	t.Cleanup(func() {
		for _, h := range c.h {
			h.Close()
		}
	})
	return c
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen within 5 s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// servingLeader waits for a leader that has applied its term's no-op.
func (c *testCluster) servingLeader() string {
	c.t.Helper()
	var l string
	waitFor(c.t, "a serving leader", func() bool {
		for _, id := range c.ids {
			if c.h[id].Status().Serving {
				l = id
				return true
			}
		}
		return false
	})
	return l
}

func (c *testCluster) appliedOf(id string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.applied[id]...)
}

func TestHostProposeReturnsApplyResultAndAllNodesApply(t *testing.T) {
	c := newTestCluster(t, nil)
	l := c.servingLeader()
	for i := 0; i < 20; i++ {
		res, err := c.h[l].Propose(context.Background(), []byte(fmt.Sprintf("e%d", i)))
		if err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
		if res != fmt.Sprintf("applied e%d", i) {
			t.Fatalf("propose %d returned %v", i, res)
		}
	}
	want := fmt.Sprint(c.appliedOf(l))
	for _, id := range c.ids {
		waitFor(t, id+" to apply everything", func() bool { return fmt.Sprint(c.appliedOf(id)) == want })
	}
}

// Many proposals at once are batched by the host, and each caller still
// gets its own entry's result.
func TestHostConcurrentProposals(t *testing.T) {
	c := newTestCluster(t, nil)
	l := c.servingLeader()
	var wg sync.WaitGroup
	errs := make(chan error, 200)
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := c.h[l].Propose(context.Background(), []byte(fmt.Sprintf("p%d", i)))
			if err == nil && res != fmt.Sprintf("applied p%d", i) {
				err = fmt.Errorf("p%d got %v", i, res)
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestHostProposeOnFollowerIsNotLeader(t *testing.T) {
	c := newTestCluster(t, nil)
	l := c.servingLeader()
	for _, id := range c.ids {
		if id == l {
			continue
		}
		_, err := c.h[id].Propose(context.Background(), []byte("x"))
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("propose on follower %s: %v, want ErrNotLeader", id, err)
		}
		if st := c.h[id].Status(); st.Leader != l || st.Serving {
			t.Fatalf("follower status %+v", st)
		}
	}
}

// A write in flight when the leader loses its majority has an unknown
// outcome: the proposer gets ErrLeadershipLost, not success and not a
// hang.
func TestHostLostLeadershipFailsPendingProposal(t *testing.T) {
	c := newTestCluster(t, nil)
	l := c.servingLeader()
	c.net.setCut(l, true)
	_, err := c.h[l].Propose(context.Background(), []byte("in flight"))
	if !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("propose on a leader that lost its majority: %v, want ErrLeadershipLost", err)
	}
}

func TestHostCommitTimeout(t *testing.T) {
	c := newTestCluster(t, func(cfg *HostConfig) {
		cfg.CheckQuorum = false // stays leader while cut off
		cfg.CommitTimeout = 100 * time.Millisecond
	})
	l := c.servingLeader()
	c.net.setCut(l, true)
	start := time.Now()
	_, err := c.h[l].Propose(context.Background(), []byte("never commits"))
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want ErrTimeout", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("timeout took far too long")
	}
}

// After the leader is cut off, the other two elect a new one, which serves
// once it has applied its no-op; an entry committed before is applied on
// it.
func TestHostFailover(t *testing.T) {
	c := newTestCluster(t, nil)
	old := c.servingLeader()
	if _, err := c.h[old].Propose(context.Background(), []byte("before")); err != nil {
		t.Fatal(err)
	}
	c.net.setCut(old, true)
	var nl string
	waitFor(t, "a new serving leader", func() bool {
		for _, id := range c.ids {
			if id != old && c.h[id].Status().Serving {
				nl = id
				return true
			}
		}
		return false
	})
	got := c.appliedOf(nl)
	found := false
	for _, d := range got {
		found = found || d == "before"
	}
	if !found {
		t.Fatalf("new leader %s applied %v; the committed entry is missing", nl, got)
	}
	if _, err := c.h[nl].Propose(context.Background(), []byte("after")); err != nil {
		t.Fatalf("propose on the new leader: %v", err)
	}
}

// Hosts created in the same instant must still draw different election
// timeouts; with a clock-based seed they did not, and split every vote.
func TestHostsCreatedTogetherDrawDifferentTimeouts(t *testing.T) {
	mk := func() *Host {
		h, err := NewHost(HostConfig{ID: "a", Peers: []string{"b"}, Storage: NewMemStorage(),
			Transport: memTransport{}, Apply: func(uint64, []byte) any { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	a, b := mk(), mk()
	same := 0
	for i := 0; i < 20; i++ {
		if a.cfg.Rand.Uint64() == b.cfg.Rand.Uint64() {
			same++
		}
	}
	if same > 0 {
		t.Fatalf("two hosts drew the same random numbers %d times out of 20", same)
	}
}

// Review fix, stage 6: a proposal still queued when the host closes was
// never resolved. Its caller waited CommitTimeout and got ErrTimeout
// ("outcome unknown") for an entry that was never appended. It must get
// ErrClosed at once.
func TestHostCloseResolvesQueuedProposals(t *testing.T) {
	h, err := NewHost(HostConfig{ID: "a", Peers: []string{"b", "c"}, Storage: NewMemStorage(),
		Transport: memTransport{}, Apply: func(uint64, []byte) any { return nil }, CommitTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	// Not started: nothing takes proposals off the queue, as if the batcher
	// had already exited.
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() {
			_, err := h.Propose(context.Background(), []byte("x"))
			errs <- err
		}()
	}
	waitFor(t, "3 queued proposals", func() bool { return len(h.proposals) == 3 })
	h.Close()
	for i := 0; i < 3; i++ {
		select {
		case err := <-errs:
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("proposal %d: %v, want ErrClosed", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("proposal %d still waiting after Close", i)
		}
	}
}

// The batcher resolves what is left in its queue when it exits, so no
// caller learns it only from the stop signal racing its result.
func TestHostBatcherDrainsItsQueueOnExit(t *testing.T) {
	h, err := NewHost(HostConfig{ID: "a", Peers: []string{"b", "c"}, Storage: NewMemStorage(),
		Transport: memTransport{}, Apply: func(uint64, []byte) any { return nil }, CommitTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	p := proposal{data: []byte("x"), fut: newFuture()}
	h.proposals <- p
	h.mu.Lock()
	h.closed = true // as Close does, before it closes stop
	h.mu.Unlock()
	close(h.stop)
	h.wg.Add(1)
	h.batchLoop() // returns at once: stop is closed
	select {
	case r := <-p.fut.done:
		if !errors.Is(r.err, ErrClosed) {
			t.Fatalf("queued proposal: %v, want ErrClosed", r.err)
		}
	default:
		t.Fatal("queued proposal left unresolved when the batcher exited")
	}
}
