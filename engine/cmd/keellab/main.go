// Command keellab runs Keel's three-node lab on one machine: it supervises
// three keeld processes, lets the control room kill, restart, cut and heal
// them, and serves the control room.
//
//	keellab start    [-bin bin/keeld] [-data data/lab] [-base-port 7070]
//	                 [-addr 127.0.0.1:5173] [-dashboard dashboard/dist]
//	                 [-shop http://127.0.0.1:3000]
//	keellab demo     [-root .] [-fresh] [-addr 127.0.0.1:5173] [-public]
//	                 [-base-port 7070] [-app-port 3000]
//	keellab build    [-root .]
//	keellab failover [-runs 10] [-bin bin/keeld] [-base-port 7070]
//	keellab chaos    [-seed N] [-orders 10000] [-rate 50] [-workers 2]
//	                 [-faults=true] [-fault-every 4s] [-json FILE]
//	keellab bench    [-nodes 1|3] [-clients 1,8,64] [-n 20000] [-runs 3]
//
// start: the three nodes (n1-n3 on base-port..base-port+2) and the lab
// server. demo: build everything, then start the nodes, the order app, the
// order workers and the lab server, and print the URL (npm run demo);
// with -public, safe enough to put on the internet (public.go). build:
// only the demo's build step.
// failover: kill the leader again and again and print how long each
// failover took (docs/design/05-cluster.md, "Tests"). chaos: place orders
// while killing and cutting nodes and killing workers, then run the
// checker. bench: submit throughput on one node or three. (Both in
// docs/design/06-proof.md.)
//
// Every child is stopped on Ctrl-C, on SIGTERM, and when the process that
// started keellab disappears (a killed parent sends no signal on Windows).
// Each child also gets keellab's pid and exits if keellab itself is
// killed outright.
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
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/procwatch"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Stop with the program that started us, even if it was killed outright.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		procwatch.Wait(ctx, os.Getppid())
		cancel()
	}()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "keellab:", err)
		os.Exit(1)
	}
}

const usage = "usage: keellab start|demo|build|failover|chaos|bench [flags]  (keellab <command> -h for flags)"

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "start":
		return runStart(ctx, args[1:], out)
	case "demo":
		return runDemo(ctx, args[1:], out)
	case "build":
		return runBuild(ctx, args[1:], out)
	case "failover":
		return runFailover(ctx, args[1:], out)
	case "chaos":
		return runChaos(ctx, args[1:], out)
	case "bench":
		return runBench(ctx, args[1:], out)
	default:
		return fmt.Errorf("unknown command %q; %s", args[0], usage)
	}
}

func exe(name string) string {
	if runtime.GOOS == "windows" {
		return name + ".exe"
	}
	return name
}

// specs are the three lab nodes: n1..n3 on base..base+2, data in dir/n1..n3.
func specs(dir string, base int) []NodeSpec {
	var out []NodeSpec
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("n%d", i+1)
		out = append(out, NodeSpec{ID: id, Addr: fmt.Sprintf("127.0.0.1:%d", base+i), Data: filepath.Join(dir, id)})
	}
	return out
}

// checkPortsFree fails early, with a clear message, if a port is taken (an
// earlier lab still running, for example).
func checkPortsFree(addrs ...string) error {
	for _, a := range addrs {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			return fmt.Errorf("%s is in use (is another keellab or keeld running?): %w", a, err)
		}
		ln.Close()
	}
	return nil
}

type labFlags struct {
	bin, data, addr, dist, shop string
	base                        int
	public                      bool // keellab demo -public
}

func runStart(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("keellab start", flag.ContinueOnError)
	var f labFlags
	fs.StringVar(&f.bin, "bin", filepath.Join("bin", exe("keeld")), "keeld binary")
	fs.StringVar(&f.data, "data", filepath.Join("data", "lab"), "data directory; node n has <data>/n")
	fs.IntVar(&f.base, "base-port", 7070, "n1 listens here, n2 and n3 on the next two ports")
	fs.StringVar(&f.addr, "addr", "127.0.0.1:5173", "where keellab serves the control room and the lab API")
	fs.StringVar(&f.dist, "dashboard", filepath.Join("dashboard", "dist"), "built control room (npm run build -w dashboard)")
	fs.StringVar(&f.shop, "shop", "http://127.0.0.1:3000", "order app to proxy under /shop (empty: none)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return serveLab(ctx, f, nil, out)
}

// serveLab starts the nodes and the lab server, then runs extra (the demo's
// app and workers, may be nil) and blocks until ctx ends or a child the
// demo needs exits. Every child is stopped before it returns.
func serveLab(ctx context.Context, f labFlags, extra func(*Supervisor, []string) (<-chan string, error), out io.Writer) error {
	nodes := specs(f.data, f.base)
	addrs := []string{f.addr}
	for _, n := range nodes {
		addrs = append(addrs, n.Addr)
	}
	if err := checkPortsFree(addrs...); err != nil {
		return err
	}
	if _, err := os.Stat(f.bin); err != nil {
		return fmt.Errorf("keeld binary: %w (build it: cd engine && go build -o ../bin/%s ./cmd/keeld)", err, exe("keeld"))
	}
	sup := NewSupervisor(SupervisorConfig{Bin: f.bin, Nodes: nodes, Out: out})
	defer sup.Close()
	fmt.Fprintln(out, "starting n1, n2, n3…")
	if err := sup.StartAll(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx) // ends the lab's and the healer's loops on any return
	defer cancel()
	lab := NewLab(sup, 100*time.Millisecond)
	lab.public = f.public
	go lab.Run(ctx)
	var handler http.Handler = NewServer(sup, lab, f.dist, f.shop)
	if f.public {
		handler = newPublicGuard(time.Now).wrap(handler)
		go runHealer(ctx, sup, &healer{after: healAfter}, healEvery, time.Now, out)
	}

	ln, err := net.Listen("tcp", f.addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	defer srv.Close()

	var urls []string
	for _, n := range nodes {
		urls = append(urls, "http://"+n.Addr)
	}
	var died <-chan string
	if extra != nil {
		if died, err = extra(sup, urls); err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "\nControl room: http://%s\n", f.addr)
	if f.shop != "" && extra != nil {
		fmt.Fprintf(out, "Shop:         %s\n", f.shop)
	}
	fmt.Fprintf(out, "Nodes:        %s, %s, %s\n", urls[0], urls[1], urls[2])
	if f.public {
		fmt.Fprintf(out, "Public mode:  /v1 read-only, buttons rate limited, broken nodes mended after %.0f s, load runs capped\n", healAfter.Seconds())
	}
	fmt.Fprint(out, "Press Ctrl-C to stop everything.\n\n")

	select {
	case <-ctx.Done():
		fmt.Fprintln(out, "stopping…")
		return nil
	case name := <-died:
		return fmt.Errorf("%s exited; stopped everything", name)
	case err := <-served:
		return err
	}
}
