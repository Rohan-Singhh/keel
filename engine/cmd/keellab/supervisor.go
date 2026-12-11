package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// NodeSpec is one keeld node of the lab.
type NodeSpec struct {
	ID   string // n1
	Addr string // 127.0.0.1:7070
	Data string // its data directory
}

// SupervisorConfig sets up a Supervisor.
type SupervisorConfig struct {
	Bin       string // the keeld binary
	Nodes     []NodeSpec
	Out       io.Writer // children's output, each line prefixed with its name
	ExtraArgs []string  // more keeld flags for every node
}

// Supervisor starts, kills, restarts, cuts and heals the lab's keeld
// processes, and starts any other program the demo needs. Every process
// it starts is its child, gets -parent-pid / PARENT_PID (so it exits when
// keellab disappears, even killed outright), and is stopped by Close.
//
// Lessons kept from scripts/demo-one.mjs (stage 4 review): never start a
// child once stopping has begun, and stop in a loop until no child runs.
type Supervisor struct {
	cfg   SupervisorConfig
	peers string // the -peers flag every node gets
	out   *prefixer
	nodes []*labNode

	mu       sync.Mutex
	stopping bool
	children []*child
}

// labNode is one keeld process slot. Its mutex serializes the buttons on
// one node (a double click on Restart must not start two processes).
type labNode struct {
	NodeSpec
	url string

	mu         sync.Mutex
	proc       *child // nil when stopped
	starting   bool
	cut        bool
	lastAction string // "killed" or "cut": why it may have lost leadership
	lastAt     time.Time
}

// child is one running process.
type child struct {
	name   string
	cmd    *exec.Cmd
	exited chan struct{} // closed once the process has exited and was reaped
}

func (c *child) running() bool {
	select {
	case <-c.exited:
		return false
	default:
		return true
	}
}

var errStopping = errors.New("keellab is stopping")

// NewSupervisor prepares the lab; StartAll starts the nodes.
func NewSupervisor(cfg SupervisorConfig) *Supervisor {
	if cfg.Out == nil {
		cfg.Out = io.Discard
	}
	s := &Supervisor{cfg: cfg, out: &prefixer{w: cfg.Out}}
	var peers []string
	for _, n := range cfg.Nodes {
		s.nodes = append(s.nodes, &labNode{NodeSpec: n, url: "http://" + n.Addr})
		peers = append(peers, n.ID+"=http://"+n.Addr)
	}
	s.peers = strings.Join(peers, ",")
	return s
}

func (s *Supervisor) node(id string) (*labNode, bool) {
	for _, n := range s.nodes {
		if n.ID == id {
			return n, true
		}
	}
	return nil, false
}

// StartAll starts every node and returns once each says it is listening.
func (s *Supervisor) StartAll() error {
	for _, n := range s.nodes {
		if err := s.Restart(n.ID); err != nil {
			return err
		}
	}
	return nil
}

var keeldReady = regexp.MustCompile(`keeld listening on`)

// Restart starts the node's process on its data directory if it is not
// running. A node that is cut starts already cut (keeld -block), so it
// never hears its peers before the cut is in place.
func (s *Supervisor) Restart(id string) error {
	n, ok := s.node(id)
	if !ok {
		return fmt.Errorf("no node %s", id)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.proc != nil && n.proc.running() {
		return nil
	}
	args := []string{"-id", n.ID, "-addr", n.Addr, "-data", n.Data, "-peers", s.peers, "-lab", "-parent-pid", strconv.Itoa(os.Getpid())}
	if n.cut {
		args = append(args, "-block", strings.Join(s.othersOf(n.ID), ","))
	}
	args = append(args, s.cfg.ExtraArgs...)
	n.starting = true
	c, err := s.Spawn(n.ID, s.cfg.Bin, args, nil, keeldReady)
	n.starting = false
	if err != nil {
		return err
	}
	n.proc = c
	return nil
}

// Kill ends the node's process at once: TerminateProcess on Windows,
// SIGKILL elsewhere. No shutdown code runs in keeld, like a crash.
func (s *Supervisor) Kill(id string) error {
	n, ok := s.node(id)
	if !ok {
		return fmt.Errorf("no node %s", id)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.proc == nil || !n.proc.running() {
		return nil
	}
	n.lastAction, n.lastAt = "killed", time.Now()
	n.proc.cmd.Process.Kill()
	<-n.proc.exited
	n.proc = nil
	return nil
}

// Cut drops all traffic between the node and every other node: the target
// blocks its peers and each peer blocks the target, so the cut holds from
// both sides (and still holds if either side restarts).
func (s *Supervisor) Cut(id string) error { return s.setCut(id, true) }

// Heal undoes Cut for the node (other cut nodes stay cut).
func (s *Supervisor) Heal(id string) error { return s.setCut(id, false) }

func (s *Supervisor) setCut(id string, cut bool) error {
	n, ok := s.node(id)
	if !ok {
		return fmt.Errorf("no node %s", id)
	}
	n.mu.Lock()
	n.cut = cut
	if cut {
		n.lastAction, n.lastAt = "cut", time.Now()
	}
	n.mu.Unlock()
	return s.applyCuts()
}

// applyCuts tells every running node which peers to block: x blocks y if
// either is cut. Block first, unblock second, so no message slips through
// in between. A node that is down is skipped; it starts with -block.
func (s *Supervisor) applyCuts() error {
	cut := map[string]bool{}
	for _, n := range s.nodes {
		n.mu.Lock()
		cut[n.ID] = n.cut
		n.mu.Unlock()
	}
	var errs []error
	for _, n := range s.nodes {
		var block, unblock []string
		for _, p := range s.othersOf(n.ID) {
			if cut[n.ID] || cut[p] {
				block = append(block, p)
			} else {
				unblock = append(unblock, p)
			}
		}
		if len(block) > 0 {
			errs = append(errs, s.labPost(n, "/lab/partition", block))
		}
		if len(unblock) > 0 {
			errs = append(errs, s.labPost(n, "/lab/heal", unblock))
		}
	}
	return errors.Join(errs...)
}

var labClient = &http.Client{Timeout: time.Second}

func (s *Supervisor) labPost(n *labNode, path string, peers []string) error {
	n.mu.Lock()
	up := n.proc != nil && n.proc.running()
	n.mu.Unlock()
	if !up {
		return nil
	}
	body, _ := json.Marshal(map[string][]string{"peers": peers})
	res, err := labClient.Post(n.url+path, "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%s %s: %w", n.ID, path, err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s: %d", n.ID, path, res.StatusCode)
	}
	return nil
}

func (s *Supervisor) othersOf(id string) []string {
	var out []string
	for _, n := range s.nodes {
		if n.ID != id {
			out = append(out, n.ID)
		}
	}
	return out
}

// Spawn starts a program as keellab's child, relays its output with a
// [name] prefix, and returns once a line matches ready (nil: at once).
// env entries are added to keellab's environment, plus PARENT_PID.
func (s *Supervisor) Spawn(name, path string, args, env []string, ready *regexp.Regexp) (*child, error) {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return nil, errStopping
	}
	cmd := exec.Command(path, args...)
	cmd.Env = append(append(os.Environ(), env...), "PARENT_PID="+strconv.Itoa(os.Getpid()))
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	cmd.Stderr = cmd.Stdout // one pipe, so lines keep their order
	if err := cmd.Start(); err != nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	c := &child{name: name, cmd: cmd, exited: make(chan struct{})}
	s.children = append(s.children, c)
	s.mu.Unlock()

	readyCh := make(chan struct{})
	go func() {
		sc := bufio.NewScanner(stdout)
		said := ready == nil
		if said {
			close(readyCh)
		}
		for sc.Scan() {
			line := sc.Text()
			s.out.line(name, line)
			if !said && ready.MatchString(stripANSI(line)) {
				said = true
				close(readyCh)
			}
		}
		cmd.Wait()
		close(c.exited)
	}()
	select {
	case <-readyCh:
		return c, nil
	case <-c.exited:
		return nil, fmt.Errorf("%s exited before it was ready", name)
	case <-time.After(30 * time.Second):
		c.cmd.Process.Kill()
		<-c.exited
		return nil, fmt.Errorf("%s did not get ready within 30 s", name)
	}
}

// Close stops every child (newest first) and waits until each has exited.
// It loops until none is running, so a child that started while it was
// stopping the others is stopped too. Nothing starts afterwards.
func (s *Supervisor) Close() {
	s.mu.Lock()
	s.stopping = true
	s.mu.Unlock()
	for {
		s.mu.Lock()
		var left []*child
		for _, c := range s.children {
			if c.running() {
				left = append(left, c)
			}
		}
		s.mu.Unlock()
		if len(left) == 0 {
			return
		}
		for _, c := range slices.Backward(left) {
			stop(c)
		}
	}
}

// stop ends one child: SIGTERM and up to 3 s to exit on Unix, then a kill;
// on Windows a kill at once (there is no SIGTERM to send another process).
// keeld syncs before it acknowledges anything, so a kill loses nothing.
func stop(c *child) {
	if runtime.GOOS != "windows" {
		c.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-c.exited:
			return
		case <-time.After(3 * time.Second):
		}
	}
	c.cmd.Process.Kill()
	<-c.exited
}

// nodeProcess reports a node's process state: running, starting, stopped.
func (n *labNode) process() (state string, cut bool, lastAction string, lastAt time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.starting:
		state = "starting"
	case n.proc != nil && n.proc.running():
		state = "running"
	default:
		state = "stopped"
	}
	return state, n.cut, n.lastAction, n.lastAt
}

// prefixer writes "[name] line" lines, one at a time.
type prefixer struct {
	mu sync.Mutex
	w  io.Writer
}

func (p *prefixer) line(name, line string) {
	if strings.TrimSpace(line) == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintf(p.w, "[%s] %s\n", name, line)
}

var ansi = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func stripANSI(s string) string { return ansi.ReplaceAllString(s, "") }

// waitCtx is a small helper: true if ctx ended within d.
func waitCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(d):
		return false
	}
}
