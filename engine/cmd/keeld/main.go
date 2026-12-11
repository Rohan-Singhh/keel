// Command keeld runs one Keel node: the store, the queue and workflow
// services and the HTTP API, wired together. No logic lives here.
//
//	keeld [-addr 127.0.0.1:7070] [-data data/node1] [-id n1]
//	      [-retry-base 1s] [-retry-cap 5m] [-timer-tick 100ms] [-nosync]
//	      [-peers n1=http://127.0.0.1:7070,n2=...,n3=...] [-lab [-block n2,n3]]
//	      [-raft-tick 50ms] [-election-ticks 10] [-parent-pid N]
//
// Without -peers it is a single node (its log in <data>/wal). With -peers
// it is one node of a Raft cluster (its log in <data>/raft): see
// docs/design/05-cluster.md. -lab adds the chaos endpoints under /lab/.
// -parent-pid makes it exit when that process does (keellab uses it, so a
// killed keellab never leaves nodes behind).
//
// It prints "keeld listening on http://HOST:PORT" once the port is open
// (with -addr HOST:0 the system picks a free port) and stops cleanly on
// Ctrl-C.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/api"
	"github.com/Rohan-Singhh/keel/engine/internal/chaos"
	"github.com/Rohan-Singhh/keel/engine/internal/procwatch"
	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/raft"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/wal"
	"github.com/Rohan-Singhh/keel/engine/internal/workflow"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "keeld:", err)
		os.Exit(1)
	}
}

// run starts the node and blocks until ctx is cancelled, then shuts down:
// HTTP first (so no request is mid-commit), then the workflow ticker and
// the queue service, then the store.
func run(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("keeld", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:7070", "listen address; port 0 picks a free port")
	data := fs.String("data", "data/node1", "data directory (the log lives in <data>/wal)")
	id := fs.String("id", "n1", "node id shown in /v1/cluster")
	retryBase := fs.Duration("retry-base", time.Second, "first retry delay after a nack")
	retryCap := fs.Duration("retry-cap", 5*time.Minute, "longest retry delay")
	timerTick := fs.Duration("timer-tick", workflow.DefaultTick, "how often due workflow timers are fired (a timer fires up to this late)")
	noSync := fs.Bool("nosync", false, "skip disk sync: NOT durable, for tests only")
	peers := fs.String("peers", "", "every cluster node, this one included: n1=http://host:port,n2=...; empty runs a single node")
	lab := fs.Bool("lab", false, "serve the chaos endpoints under /lab/ (cluster only)")
	block := fs.String("block", "", "with -lab: peers to cut off from the start, comma separated (keellab restarts a cut node this way)")
	raftTick := fs.Duration("raft-tick", 50*time.Millisecond, "Raft clock tick")
	electionTicks := fs.Int("election-ticks", 10, "election timeout in ticks; each timeout is drawn from [n, 2n)")
	parentPID := fs.Int("parent-pid", 0, "exit when this process exits (0: never)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *retryBase <= 0 || *retryCap < *retryBase {
		return errors.New("need 0 < -retry-base <= -retry-cap")
	}
	if *timerTick <= 0 {
		return errors.New("need -timer-tick > 0")
	}
	if *raftTick <= 0 || *electionTicks < 3 {
		return errors.New("need -raft-tick > 0 and -election-ticks >= 3")
	}
	if *lab && *peers == "" {
		return errors.New("-lab needs -peers: the chaos switches act on cluster traffic")
	}
	if *block != "" && !*lab {
		return errors.New("-block needs -lab")
	}

	// A storage error in the Raft log stops the node: it can no longer keep
	// its promises (doc.go in internal/raft). Exit and let it be restarted.
	ctx, fatal := context.WithCancelCause(ctx)
	defer fatal(nil)

	var (
		st       *store.Store
		cluster  *clusterNode
		apiURL   string
		isLeader func() bool
	)
	if *peers != "" {
		selfURL, others, err := parsePeers(*id, *peers)
		if err != nil {
			return err
		}
		cluster, err = openCluster(clusterConfig{
			ID: *id, SelfURL: selfURL, Peers: others, Data: *data, NoSync: *noSync,
			Tick: *raftTick, ElectionTicks: *electionTicks,
			OnFatal: func(err error) { fatal(fmt.Errorf("raft log: %w", err)) },
		})
		if err != nil {
			return err
		}
		defer cluster.close()
		if *block != "" {
			for _, p := range strings.Split(*block, ",") {
				if _, ok := others[p]; !ok {
					return fmt.Errorf("-block: %q is not a peer of %s", p, *id)
				}
				cluster.Chaos.Block(p)
			}
		}
		st, apiURL, isLeader = cluster.Store, selfURL, cluster.Cluster.IsLeader
	} else {
		var err error
		st, err = store.Open(*data, store.Options{WAL: wal.Options{NoSync: *noSync}})
		if err != nil {
			return err
		}
		defer st.Close()
	}
	svc := queue.New(st, queue.Options{RetryBase: *retryBase, RetryCap: *retryCap})
	defer svc.Close()
	wf := workflow.New(st, workflow.Options{TickEvery: *timerTick, IsLeader: isLeader})
	defer wf.Close()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	url := "http://" + ln.Addr().String()
	if apiURL == "" {
		apiURL = url
	}
	apiCfg := api.Config{Queue: svc, Workflow: wf, Store: st, NodeID: *id, URL: apiURL}
	mux := http.NewServeMux()
	if cluster != nil {
		apiCfg.Cluster = cluster.Cluster
		mux.Handle("/raft/", raft.Handler(cluster.Host, cluster.Chaos.Blocked))
		if *lab {
			mux.Handle("/lab/", chaos.Handler(cluster.Chaos))
		}
	}
	mux.Handle("/", api.New(apiCfg))

	// Long polls and event streams run on this context. Cancelling it at
	// shutdown ends them; otherwise Shutdown would wait for them.
	base, endRequests := context.WithCancel(context.Background())
	defer endRequests()
	srv := &http.Server{
		Handler: mux,
		// No WriteTimeout: a long poll may legitimately take 30 s and an
		// event stream stays open for as long as the client wants.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		BaseContext:       func(net.Listener) context.Context { return base },
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	if cluster != nil {
		cluster.Host.Start()
	}
	fmt.Fprintf(out, "keeld listening on %s\n", url)

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	case <-procwatch.Done(ctx, *parentPID):
		fmt.Fprintln(out, "keeld: parent process exited; stopping")
	}
	endRequests()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause // a fatal Raft error, not Ctrl-C
	}
	return err
}
