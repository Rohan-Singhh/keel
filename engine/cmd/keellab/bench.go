package main

import (
	"bytes"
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
	"sync/atomic"
	"time"
)

// runBench measures submit throughput over HTTP (docs/design/06-proof.md):
// one keeld on the single-node path, or three with Raft; fsync on; for
// each client count, that many concurrent clients each submit jobs one
// after another until n are acknowledged.
func runBench(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("keellab bench", flag.ContinueOnError)
	nodes := fs.Int("nodes", 3, "1 (single-node path, no Raft) or 3 (a Raft cluster)")
	clientsFlag := fs.String("clients", "1,8,64", "concurrent clients, one measurement per value")
	n := fs.Int("n", 20000, "jobs per measurement (with 1 client: at most 5000)")
	runs := fs.Int("runs", 3, "how many times to measure each client count")
	bin := fs.String("bin", filepath.Join("bin", exe("keeld")), "keeld binary")
	base := fs.Int("base-port", 7270, "first node's port")
	if err := fs.Parse(args); err != nil {
		return err
	}
	clients, err := parseClients(*clientsFlag)
	if err != nil {
		return err
	}
	if *nodes != 1 && *nodes != 3 {
		return errors.New("-nodes must be 1 or 3")
	}
	if *n < 1 || *runs < 1 {
		return errors.New("-n and -runs must be at least 1")
	}
	dir, err := os.MkdirTemp("", "keellab-bench-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	sup, target, err := startBenchNodes(ctx, *bin, dir, *nodes, *base)
	if sup != nil {
		defer sup.Close()
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "keellab bench: %d node(s), fsync on, %s\n", *nodes, time.Now().Format("2006-01-02 15:04"))
	fmt.Fprintf(out, "%-4s %-8s %-7s %-8s %-8s %-8s %-8s\n", "run", "clients", "jobs", "seconds", "jobs/s", "p50 ms", "p99 ms")
	rates := map[int][]float64{}
	for r := 1; r <= *runs; r++ {
		for _, c := range clients {
			jobs := *n
			if c == 1 && jobs > 5000 {
				jobs = 5000
			}
			res, err := benchSubmit(ctx, target, c, jobs, fmt.Sprintf("r%d-c%d", r, c))
			if err != nil {
				return err
			}
			rate := float64(jobs) / res.elapsed.Seconds()
			rates[c] = append(rates[c], rate)
			fmt.Fprintf(out, "%-4d %-8d %-7d %-8.2f %-8.0f %-8.1f %-8.1f\n", r, c, jobs, res.elapsed.Seconds(), rate,
				ms(percentile(res.lat, 50)), ms(percentile(res.lat, 99)))
		}
	}
	fmt.Fprintf(out, "\nrange over %d runs:\n", *runs)
	for _, c := range clients {
		s := slices.Clone(rates[c])
		slices.Sort(s)
		fmt.Fprintf(out, "  %3d clients: %.0f - %.0f jobs/s\n", c, s[0], s[len(s)-1])
	}
	return nil
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// startBenchNodes starts one keeld without -peers, or a three-node lab,
// and returns where to send writes.
func startBenchNodes(ctx context.Context, bin, dir string, nodes, base int) (*Supervisor, *benchTarget, error) {
	if !fileExists(bin) {
		return nil, nil, fmt.Errorf("keeld binary %s is missing (cd engine && go build -o ../bin/%s ./cmd/keeld)", bin, exe("keeld"))
	}
	specs := specs(dir, base)[:nodes]
	var addrs, urls []string
	for _, s := range specs {
		addrs = append(addrs, s.Addr)
		urls = append(urls, "http://"+s.Addr)
	}
	if err := checkPortsFree(addrs...); err != nil {
		return nil, nil, err
	}
	sup := NewSupervisor(SupervisorConfig{Bin: bin, Nodes: specs})
	if nodes == 1 {
		args := []string{"-addr", specs[0].Addr, "-data", specs[0].Data, "-parent-pid", strconv.Itoa(os.Getpid())}
		if _, err := sup.Spawn("n1", bin, args, nil, keeldReady); err != nil {
			return sup, nil, err
		}
		return sup, newBenchTarget(urls[0]), nil
	}
	if err := sup.StartAll(); err != nil {
		return sup, nil, err
	}
	lab := NewLab(sup, 20*time.Millisecond)
	labCtx, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	go lab.Run(labCtx)
	if err := waitLeader(ctx, lab, 15*time.Second); err != nil {
		return sup, nil, err
	}
	return sup, newBenchTarget(lab.LeaderURL()), nil
}

// benchTarget is the node writes go to; a 421 moves it to the named leader.
type benchTarget struct {
	url  atomic.Value // string
	http *http.Client
}

func newBenchTarget(url string) *benchTarget {
	t := &benchTarget{http: &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512},
	}}
	t.url.Store(url)
	return t
}

type benchResult struct {
	elapsed time.Duration
	lat     []time.Duration
}

// benchSubmit has `clients` goroutines submit `jobs` jobs in total, each
// with its own idempotency key, and records every request's latency.
func benchSubmit(ctx context.Context, t *benchTarget, clients, jobs int, tag string) (benchResult, error) {
	var next atomic.Int64
	lats := make([][]time.Duration, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	start := time.Now()
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > int64(jobs) {
					return
				}
				body := fmt.Sprintf(`{"queue":"bench","payload":{"order":%d,"amount":4999},"idempotency_key":"%s-%d"}`, i, tag, i)
				t0 := time.Now()
				if err := t.submit(ctx, body); err != nil {
					errs <- err
					return
				}
				lats[c] = append(lats[c], time.Since(t0))
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(errs)
	if err := <-errs; err != nil {
		return benchResult{}, err
	}
	var all []time.Duration
	for _, l := range lats {
		all = append(all, l...)
	}
	return benchResult{elapsed: elapsed, lat: all}, nil
}

func (t *benchTarget) submit(ctx context.Context, body string) error {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, "POST", t.url.Load().(string)+"/v1/jobs", strings.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := t.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		data, _ := io.ReadAll(res.Body)
		res.Body.Close()
		switch {
		case res.StatusCode == http.StatusCreated || res.StatusCode == http.StatusOK:
			return nil
		case res.StatusCode == http.StatusMisdirectedRequest:
			var r struct{ Leader string }
			if json.Unmarshal(data, &r) == nil && r.Leader != "" {
				t.url.Store(r.Leader)
			}
		case res.StatusCode >= 500:
			time.Sleep(10 * time.Millisecond)
		default:
			return fmt.Errorf("submit: %d %s", res.StatusCode, bytes.TrimSpace(data))
		}
	}
	return errors.New("submit: no node acknowledged the job within 15 s")
}

// percentile is the nearest-rank p-th percentile (0 < p <= 100) of ds.
func percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	rank := int(p/100*float64(len(s)) + 0.999999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(s) {
		rank = len(s)
	}
	return s[rank-1]
}

// parseClients reads "1,8,64".
func parseClients(s string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n < 1 {
			return nil, fmt.Errorf("-clients: %q is not a positive whole number", f)
		}
		out = append(out, n)
	}
	return out, nil
}
