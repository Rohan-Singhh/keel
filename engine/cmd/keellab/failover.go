package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// runFailover measures failover on real processes: kill the leader, and
// time how long until a new leader serves and until a client's write is
// acknowledged again. Each run restarts the killed node and waits for it
// to catch up before the next.
func runFailover(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("keellab failover", flag.ContinueOnError)
	runs := fs.Int("runs", 10, "how many times to kill the leader")
	bin := fs.String("bin", filepath.Join("bin", exe("keeld")), "keeld binary")
	base := fs.Int("base-port", 7070, "n1 listens here, n2 and n3 on the next two ports")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *runs < 1 {
		return errors.New("-runs must be at least 1")
	}
	dir, err := os.MkdirTemp("", "keellab-failover-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	nodes := specs(dir, *base)
	var addrs, urls []string
	for _, n := range nodes {
		addrs = append(addrs, n.Addr)
		urls = append(urls, "http://"+n.Addr)
	}
	if err := checkPortsFree(addrs...); err != nil {
		return err
	}
	sup := NewSupervisor(SupervisorConfig{Bin: *bin, Nodes: nodes, Out: io.Discard})
	defer sup.Close()
	if err := sup.StartAll(); err != nil {
		return err
	}
	lab := NewLab(sup, 10*time.Millisecond)
	labCtx, stopLab := context.WithCancel(ctx)
	defer stopLab()
	go lab.Run(labCtx)
	client := newLeaderClient(urls)

	fmt.Fprintf(out, "keeld defaults: 50 ms tick, election timeout 500-1000 ms, heartbeat 100 ms; data synced to disk\n")
	var elected, written []time.Duration
	for i := 1; i <= *runs; i++ {
		// Steady state: a serving leader that has just acknowledged a write.
		if _, err := client.submit(ctx, fmt.Sprintf("warm-%d", i), 15*time.Second); err != nil {
			return fmt.Errorf("run %d, before the kill: %w", i, err)
		}
		st := lab.State()
		for wait := time.Now(); st.Leader == "" && time.Since(wait) < 5*time.Second; st = lab.State() {
			time.Sleep(5 * time.Millisecond) // the lab's next poll sees the leader
		}
		old := st.Leader
		if old == "" {
			return fmt.Errorf("run %d: no leader to kill", i)
		}
		killed := time.Now()
		if err := sup.Kill(old); err != nil {
			return err
		}
		// Writes start at once, following the leader as the SDK does.
		if _, err := client.submit(ctx, fmt.Sprintf("after-%d", i), 15*time.Second); err != nil {
			return fmt.Errorf("run %d, after the kill: %w", i, err)
		}
		w := time.Since(killed)
		var e time.Duration
		for {
			st = lab.State()
			if st.Leader != "" && st.Leader != old && st.Change != nil && st.Change.To == st.Leader {
				e = time.Duration(st.Change.ElectedAt-killed.UnixMilli()) * time.Millisecond
				break
			}
			if time.Since(killed) > 15*time.Second {
				return fmt.Errorf("run %d: the lab saw no new leader", i)
			}
			time.Sleep(5 * time.Millisecond)
		}
		elected, written = append(elected, e), append(written, w)
		fmt.Fprintf(out, "run %2d: killed %s; %s serving after %4d ms; first write acknowledged after %4d ms\n",
			i, old, st.Leader, e.Milliseconds(), w.Milliseconds())

		if err := sup.Restart(old); err != nil {
			return err
		}
		if err := waitCaughtUp(ctx, lab, old); err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}
		if ctx.Err() != nil {
			return nil
		}
	}
	// "Serving" is when keellab's poll (every 10 ms, three HTTP status
	// requests) first saw the new leader serve, so it can trail the first
	// acknowledged write by a poll; the write time is the exact one.
	fmt.Fprintf(out, "\nnew leader seen serving:  %s\n", summary(elected))
	fmt.Fprintf(out, "first write acknowledged: %s\n", summary(written))
	return nil
}

// waitCaughtUp waits until node id follows the leader and has applied
// everything the leader had committed when the wait began.
func waitCaughtUp(ctx context.Context, lab *Lab, id string) error {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		st := lab.State()
		var commit uint64
		for _, n := range st.Nodes {
			if n.ID == st.Leader && n.Status != nil {
				commit = n.Status.CommitIndex
			}
		}
		for _, n := range st.Nodes {
			if n.ID == id && n.Status != nil && n.Status.Role == "follower" && commit > 0 && n.Status.AppliedIndex >= commit {
				return nil
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("%s did not catch up after its restart", id)
}

func summary(ds []time.Duration) string {
	s := slices.Clone(ds)
	slices.Sort(s)
	// The median of an even count is the mean of the middle two.
	mid := float64(s[len(s)/2].Milliseconds())
	if len(s)%2 == 0 {
		mid = float64(s[len(s)/2-1].Milliseconds()+s[len(s)/2].Milliseconds()) / 2
	}
	return fmt.Sprintf("min %d ms, median %s ms, max %d ms (%d runs)",
		s[0].Milliseconds(), strconv.FormatFloat(mid, 'f', -1, 64), s[len(s)-1].Milliseconds(), len(s))
}

// leaderClient submits jobs as the SDK does: follow 421 to the named
// leader, try the next node on a network error or 503, retry an unknown
// outcome with the same idempotency key.
type leaderClient struct {
	urls   []string
	http   *http.Client
	mu     sync.Mutex
	leader string
	next   int
}

func newLeaderClient(urls []string) *leaderClient {
	return &leaderClient{urls: urls, http: &http.Client{Timeout: 3 * time.Second}}
}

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

func (c *leaderClient) submit(ctx context.Context, key string, within time.Duration) (string, error) {
	deadline := time.Now().Add(within)
	body := fmt.Sprintf(`{"queue":"failover","idempotency_key":%q}`, key)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		req, _ := http.NewRequestWithContext(ctx, "POST", c.target()+"/v1/jobs", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		res, err := c.http.Do(req)
		if err != nil {
			c.setLeader("")
			time.Sleep(10 * time.Millisecond)
			continue
		}
		var r struct {
			Job    struct{ ID string }
			Leader string
		}
		json.NewDecoder(res.Body).Decode(&r)
		res.Body.Close()
		switch {
		case res.StatusCode == 201 || res.StatusCode == 200:
			return r.Job.ID, nil
		case res.StatusCode == 421 && r.Leader != "":
			c.setLeader(r.Leader)
		default:
			c.setLeader("")
			time.Sleep(10 * time.Millisecond)
		}
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return "", errors.New("no node acknowledged the write in time")
}
