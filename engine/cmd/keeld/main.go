// Command keeld runs one Keel node: the store, the queue and workflow
// services and the HTTP API, wired together. No logic lives here.
//
//	keeld [-addr 127.0.0.1:7070] [-data data/node1] [-id n1]
//	      [-retry-base 1s] [-retry-cap 5m] [-timer-tick 100ms] [-nosync]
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
	"syscall"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/api"
	"github.com/Rohan-Singhh/keel/engine/internal/queue"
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
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *retryBase <= 0 || *retryCap < *retryBase {
		return errors.New("need 0 < -retry-base <= -retry-cap")
	}
	if *timerTick <= 0 {
		return errors.New("need -timer-tick > 0")
	}

	st, err := store.Open(*data, store.Options{WAL: wal.Options{NoSync: *noSync}})
	if err != nil {
		return err
	}
	defer st.Close()
	svc := queue.New(st, queue.Options{RetryBase: *retryBase, RetryCap: *retryCap})
	defer svc.Close()
	wf := workflow.New(st, workflow.Options{TickEvery: *timerTick})
	defer wf.Close()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	url := "http://" + ln.Addr().String()

	// Long polls and event streams run on this context. Cancelling it at
	// shutdown ends them; otherwise Shutdown would wait for them.
	base, endRequests := context.WithCancel(context.Background())
	defer endRequests()
	srv := &http.Server{
		Handler: api.New(api.Config{Queue: svc, Workflow: wf, Store: st, NodeID: *id, URL: url}),
		// No WriteTimeout: a long poll may legitimately take 30 s and an
		// event stream stays open for as long as the client wants.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		BaseContext:       func(net.Listener) context.Context { return base },
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	fmt.Fprintf(out, "keeld listening on %s\n", url)

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	endRequests()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
