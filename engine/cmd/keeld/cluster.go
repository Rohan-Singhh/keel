package main

import (
	"context"
	"fmt"
	"net/url"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/chaos"
	"github.com/Rohan-Singhh/keel/engine/internal/raft"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// parsePeers reads -peers "n1=http://127.0.0.1:7070,n2=...,n3=...": every
// node of the cluster, this one included. It returns this node's URL and
// the others by id. The cluster has an odd number of nodes, at least 3: a
// majority of 2 out of 2 would stop at the first failure, and an even
// count adds a node without adding a failure it survives.
func parsePeers(self, spec string) (selfURL string, others map[string]string, err error) {
	others = map[string]string{}
	for _, part := range strings.Split(spec, ",") {
		id, u, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || id == "" {
			return "", nil, fmt.Errorf("-peers: %q is not id=url", part)
		}
		if p, err := url.Parse(u); err != nil || (p.Scheme != "http" && p.Scheme != "https") || p.Host == "" {
			return "", nil, fmt.Errorf("-peers: %q is not an http URL", u)
		}
		u = strings.TrimRight(u, "/")
		if _, dup := others[id]; dup || (id == self && selfURL != "") {
			return "", nil, fmt.Errorf("-peers: %s listed twice", id)
		}
		if id == self {
			selfURL = u
		} else {
			others[id] = u
		}
	}
	if selfURL == "" {
		return "", nil, fmt.Errorf("-peers must list this node (-id %s)", self)
	}
	if n := len(others) + 1; n < 3 || n%2 == 0 {
		return "", nil, fmt.Errorf("-peers lists %d nodes; a cluster needs an odd number, at least 3", n)
	}
	return selfURL, others, nil
}

// clusterNode is everything keeld runs on a cluster besides the services.
type clusterNode struct {
	Store     *store.Store
	Host      *raft.Host
	Transport *raft.HTTPTransport
	Cluster   *raft.Cluster
	Chaos     *chaos.Switches
	storage   *raft.WALStorage
}

type clusterConfig struct {
	ID            string
	SelfURL       string
	Peers         map[string]string
	Data          string
	NoSync        bool
	Tick          time.Duration
	ElectionTicks int
	OnFatal       func(error)
}

// openCluster opens the Raft log in <data>/raft and a replicated store on
// it. Call start once the HTTP server is up, and close at shutdown.
func openCluster(c clusterConfig) (*clusterNode, error) {
	sw := chaos.New()
	storage, err := raft.OpenWALStorage(filepath.Join(c.Data, "raft"), raft.WALOptions{NoSync: c.NoSync, DiskDelay: sw.DiskDelay})
	if err != nil {
		return nil, err
	}
	st := store.NewReplicated()
	tr := raft.NewHTTPTransport(c.ID, c.Peers, sw.Blocked)
	var ids []string
	for id := range c.Peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	host, err := raft.NewHost(raft.HostConfig{
		ID: c.ID, Peers: ids, ElectionTicks: c.ElectionTicks, HeartbeatTicks: 2, CheckQuorum: true,
		TickInterval: c.Tick, Storage: storage, Transport: tr, Apply: st.ApplyEntry, OnFatal: c.OnFatal,
	})
	if err != nil {
		tr.Close()
		storage.Close()
		return nil, err
	}
	st.Replicate(host)
	return &clusterNode{
		Store: st, Host: host, Transport: tr, Chaos: sw, storage: storage,
		Cluster: &raft.Cluster{Host: host, Transport: tr, SelfURL: c.SelfURL},
	}, nil
}

func (n *clusterNode) close() {
	n.Host.Close()
	n.Transport.Close()
	n.Store.Close()
	n.storage.Close()
}

// waitForParent returns a channel closed when process ppid exits (0: never).
func waitForParent(ctx context.Context, ppid int) <-chan struct{} {
	done := make(chan struct{})
	if ppid <= 0 {
		return done
	}
	go func() {
		watchParent(ctx, ppid)
		close(done)
	}()
	return done
}
