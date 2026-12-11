package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// This file runs real keeld processes: built from this package, started
// with fixed peers, killed with a hard process kill (no shutdown code
// runs), restarted on the same data.

func buildKeeld(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "keeld")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	gobin := filepath.Join(runtime.GOROOT(), "bin", "go")
	out, err := exec.Command(gobin, "build", "-o", bin, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

type proc struct {
	id, url string
	args    []string
	cmd     *exec.Cmd
}

func (p *proc) start(t *testing.T, bin string) {
	t.Helper()
	cmd := exec.Command(bin, p.args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan bool, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		said := false
		for sc.Scan() {
			if !said && strings.HasPrefix(sc.Text(), "keeld listening on") {
				said = true
				ready <- true
			}
		}
		if !said {
			ready <- false
		}
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatalf("%s exited before it was ready", p.id)
		}
	case <-time.After(15 * time.Second):
		cmd.Process.Kill()
		t.Fatalf("%s did not start", p.id)
	}
	p.cmd = cmd
}

// kill is a hard kill: TerminateProcess on Windows, SIGKILL elsewhere.
func (p *proc) kill() {
	if p.cmd != nil {
		p.cmd.Process.Kill()
		p.cmd.Wait()
		p.cmd = nil
	}
}

// leaderClient submits jobs the way the SDK does: follow 421 to the named
// leader, try the next node on a network error or 503, and retry an
// unknown outcome (500 commit_failed) with the same idempotency key.
type leaderClient struct {
	urls   []string
	mu     sync.Mutex
	leader string
	next   int
	http   *http.Client
}

var errGaveUp = errors.New("no node accepted the job in time")

func (c *leaderClient) target() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		return c.leader
	}
	c.next = (c.next + 1) % len(c.urls)
	return c.urls[c.next]
}

func (c *leaderClient) setLeader(u string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leader = u
}

func (c *leaderClient) submit(key string, within time.Duration) (string, error) {
	deadline := time.Now().Add(within)
	body := fmt.Sprintf(`{"queue":"q","payload":%q,"idempotency_key":%q}`, key, key)
	for time.Now().Before(deadline) {
		u := c.target()
		res, err := c.http.Post(u+"/v1/jobs", "application/json", strings.NewReader(body))
		if err != nil {
			c.setLeader("")
			time.Sleep(50 * time.Millisecond)
			continue
		}
		var r struct {
			Job    struct{ ID string }
			Code   string
			Leader string
		}
		json.NewDecoder(res.Body).Decode(&r)
		res.Body.Close()
		switch {
		case res.StatusCode == 201 || res.StatusCode == 200:
			return r.Job.ID, nil
		case res.StatusCode == 421 && r.Leader != "":
			c.setLeader(r.Leader)
		default: // 503 no leader yet, or 500 commit_failed: outcome unknown, same key
			c.setLeader("")
			time.Sleep(50 * time.Millisecond)
		}
	}
	return "", errGaveUp
}

func waitServing(t *testing.T, procs []*proc, skip *proc, within time.Duration) *proc {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		for _, p := range procs {
			if p == skip || p.cmd == nil {
				continue
			}
			var st struct{ Serving bool }
			res, err := http.Get(p.url + "/raft/status")
			if err != nil {
				continue
			}
			json.NewDecoder(res.Body).Decode(&st)
			res.Body.Close()
			if st.Serving {
				return p
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no serving leader within %s", within)
	return nil
}

func TestRealProcessesKillTheLeader(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real processes")
	}
	bin := buildKeeld(t)
	addrs := freeAddrs(t, 3)
	var peers []string
	for i, a := range addrs {
		peers = append(peers, fmt.Sprintf("n%d=http://%s", i+1, a))
	}
	dir := t.TempDir()
	var procs []*proc
	for i, a := range addrs {
		id := fmt.Sprintf("n%d", i+1)
		p := &proc{id: id, url: "http://" + a, args: []string{"-id", id, "-addr", a, "-data", filepath.Join(dir, id), "-peers", strings.Join(peers, ",")}}
		p.start(t, bin)
		procs = append(procs, p)
	}
	t.Cleanup(func() {
		for _, p := range procs {
			p.kill()
		}
	})
	leader := waitServing(t, procs, nil, 10*time.Second)

	urls := []string{procs[0].url, procs[1].url, procs[2].url}
	c := &leaderClient{urls: urls, http: &http.Client{Timeout: 3 * time.Second}}

	// A submitter runs the whole time, before, during and after the kill.
	var mu sync.Mutex
	acked := map[string]string{} // key -> job id
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			key := fmt.Sprintf("k%05d", i)
			id, err := c.submit(key, 15*time.Second)
			if err != nil {
				done <- fmt.Errorf("%s: %w", key, err)
				return
			}
			mu.Lock()
			acked[key] = id
			mu.Unlock()
		}
	}()
	countAcked := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(acked)
	}
	for countAcked() < 50 {
		time.Sleep(10 * time.Millisecond)
	}

	before := countAcked()
	killed := time.Now()
	leader.kill()
	newLeader := waitServing(t, procs, leader, 10*time.Second)
	elected := time.Since(killed)
	for countAcked() <= before {
		if time.Since(killed) > 15*time.Second {
			t.Fatal("no write acknowledged after the kill")
		}
		time.Sleep(5 * time.Millisecond)
	}
	firstWrite := time.Since(killed)
	t.Logf("killed leader %s; %s serving after %s; first acknowledged write after %s",
		leader.id, newLeader.id, elected.Round(time.Millisecond), firstWrite.Round(time.Millisecond))

	for countAcked() < before+50 {
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	// No acknowledged job is lost: every one is on the new leader.
	mu.Lock()
	keys := acked
	mu.Unlock()
	for key, id := range keys {
		res, err := http.Get(newLeader.url + "/v1/jobs/" + id)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatalf("acknowledged job %s (%s) missing on the new leader: %d", key, id, res.StatusCode)
		}
	}

	// The old leader comes back as a follower and catches up.
	var want struct {
		Queues map[string]map[string]int
	}
	getJSON(t, newLeader.url+"/v1/stats", &want)
	leader.start(t, bin)
	deadline := time.Now().Add(10 * time.Second)
	for {
		var got struct {
			Queues map[string]map[string]int
		}
		getJSON(t, leader.url+"/v1/stats", &got)
		if got.Queues["q"]["pending"] >= want.Queues["q"]["pending"] && want.Queues["q"]["pending"] == len(keys) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted %s did not catch up: has %v, leader had %v (acked %d)", leader.id, got.Queues, want.Queues, len(keys))
		}
		time.Sleep(20 * time.Millisecond)
	}
	var st struct{ Role, Leader string }
	getJSON(t, leader.url+"/raft/status", &st)
	if st.Role != "follower" || st.Leader != newLeader.id {
		t.Fatalf("restarted old leader: %+v, want follower of %s", st, newLeader.id)
	}
}
