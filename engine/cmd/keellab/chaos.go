package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The chaos run (docs/design/06-proof.md): three nodes, the order app and
// worker processes; place many orders while nodes are killed, restarted
// and cut off and workers are killed; settle; run the checker.

// FaultKind is one kind of fault the chaos run injects.
type FaultKind string

const (
	KillLeader   FaultKind = "kill-leader"
	KillFollower FaultKind = "kill-follower"
	CutLeader    FaultKind = "cut-leader"
	CutFollower  FaultKind = "cut-follower"
	LoseMajority FaultKind = "lose-majority" // kill the leader and a follower
	KillWorker   FaultKind = "kill-worker"
)

// Fault is one planned fault: wait Gap after the previous one, inject
// Kind, hold it for Hold, then undo it. Pick chooses among the candidates
// that exist when it fires (the followers, the workers), so the plan does
// not depend on which node happens to lead.
type Fault struct {
	Gap  time.Duration
	Kind FaultKind
	Hold time.Duration
	Pick float64 // in [0, 1)
}

var faultWeights = []struct {
	kind   FaultKind
	weight int
}{
	{KillLeader, 25}, {KillFollower, 10}, {CutLeader, 15}, {CutFollower, 10}, {LoseMajority, 5}, {KillWorker, 35},
}

// nodeFaultMargin is how long after a node fault's hold ends before the
// next node fault may start: the restarted node needs to start and catch
// up. With it, at most one node fault is active at a time.
const nodeFaultMargin = 2 * time.Second

// planFaults is the fault plan for seed: n faults, gaps of every times
// 0.5 to 1.5. Pure: the same seed always gives the same plan.
func planFaults(seed uint64, n int, every time.Duration) []Fault {
	rng := rand.New(rand.NewPCG(seed, seed^0x5eed))
	total := 0
	for _, w := range faultWeights {
		total += w.weight
	}
	between := func(lo, hi time.Duration) time.Duration { return lo + time.Duration(rng.Int64N(int64(hi-lo)+1)) }
	var plan []Fault
	var at, busyUntil time.Duration
	for len(plan) < n {
		f := Fault{Gap: between(every/2, every*3/2), Pick: rng.Float64()}
		r := rng.IntN(total)
		for _, w := range faultWeights {
			if r < w.weight {
				f.Kind = w.kind
				break
			}
			r -= w.weight
		}
		at += f.Gap
		if f.Kind != KillWorker && at < busyUntil {
			f.Kind = KillWorker // another node fault is still active
		}
		switch f.Kind {
		case KillWorker:
			f.Hold = between(500*time.Millisecond, 3*time.Second)
		case LoseMajority:
			f.Hold = between(time.Second, 4*time.Second)
		default:
			f.Hold = between(time.Second, 5*time.Second)
		}
		if f.Kind != KillWorker {
			busyUntil = at + f.Hold + nodeFaultMargin
		}
		plan = append(plan, f)
	}
	return plan
}

// pickIndex maps pick in [0, 1) to one of n candidates.
func pickIndex(pick float64, n int) int {
	i := int(pick * float64(n))
	if i >= n {
		i = n - 1
	}
	return i
}

// elections counts the distinct terms in which a serving leader was seen,
// after the first.
type elections struct {
	mu    sync.Mutex
	terms map[uint64]bool
}

func (e *elections) see(leader string, term uint64) {
	if leader == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.terms == nil {
		e.terms = map[uint64]bool{}
	}
	e.terms[term] = true
}

func (e *elections) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.terms) == 0 {
		return 0
	}
	return len(e.terms) - 1
}

// VerifyReport is the order app's checker answer (examples/order-flow/src/verify.ts).
type VerifyReport struct {
	Placed           int `json:"placed"`
	Submitted        int `json:"submitted"`
	FailedSubmits    int `json:"failedSubmits"`
	Completed        int `json:"completed"`
	Compensated      int `json:"compensated"`
	Lost             int `json:"lost"`
	Duplicated       int `json:"duplicated"`
	Unfinished       int `json:"unfinished"`
	Failed           int `json:"failed"`
	MissingWorkflows int `json:"missingWorkflows"`
	MissingEffects   int `json:"missingEffects"`
	ExtraEffects     int `json:"extraEffects"`
	StrayEffects     int `json:"strayEffects"`
	Redeliveries     int `json:"redeliveries"`
	BadLines         int `json:"badLines"`
	// In-stock orders that were refunded: a step exhausted its attempts.
	// Not lost, but an order not delivered; counted in Compensated.
	UnexpectedRefunds int `json:"unexpectedRefunds"`
}

// ChaosReport is what one run prints (and appends to -json).
type ChaosReport struct {
	Date        string            `json:"date"`
	Seed        uint64            `json:"seed"`
	Orders      int               `json:"orders"`
	Rate        int               `json:"rate"`
	Workers     int               `json:"workers"`
	Faults      bool              `json:"faults"`
	FaultEvery  string            `json:"fault_every"`
	WorkMs      int               `json:"work_ms"`
	OOSEvery    int               `json:"out_of_stock_every"`
	Check       VerifyReport      `json:"check"`
	PlaceFailed int               `json:"placement_failures"`
	Injected    map[FaultKind]int `json:"injected"`
	Elections   int               `json:"elections"`
	PlaceSec    float64           `json:"placing_seconds"`   // first order placed until the last placement returned
	DrainSec    float64           `json:"drained_seconds"`   // first order placed until every workflow finished
	RunSec      float64           `json:"run_seconds"`       // first order placed until the checker answered
	OrdersPerS  float64           `json:"orders_per_second"` // submitted / drained_seconds
}

type chaosFlags struct {
	seed                  uint64
	orders, rate, workers int
	faults                bool
	every                 time.Duration
	workMs, leaseMs, conc int
	oosEvery              int
	root, data, jsonOut   string
	base, appPort         int
}

func runChaos(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("keellab chaos", flag.ContinueOnError)
	var f chaosFlags
	fs.Uint64Var(&f.seed, "seed", 0, "fault plan seed (0: pick one from the clock and print it)")
	fs.IntVar(&f.orders, "orders", 10000, "orders to place")
	fs.IntVar(&f.rate, "rate", 50, "orders per second")
	fs.IntVar(&f.workers, "workers", 2, "worker processes (each runs every queue)")
	fs.BoolVar(&f.faults, "faults", true, "inject faults (false: a clean run, for throughput)")
	fs.DurationVar(&f.every, "fault-every", 4*time.Second, "mean gap between faults")
	fs.IntVar(&f.workMs, "work-ms", 50, "WORK_MS for the workers")
	fs.IntVar(&f.oosEvery, "out-of-stock-every", 20, "every nth order is out of stock, so its charge is refunded (0: none)")
	fs.IntVar(&f.leaseMs, "lease-ms", 5000, "LEASE_MS for the workers")
	fs.IntVar(&f.conc, "concurrency", 8, "CONCURRENCY (jobs at once per queue) for each worker process")
	fs.StringVar(&f.root, "root", ".", "repository root (bin/keeld and examples/order-flow/dist must be built)")
	fs.StringVar(&f.data, "data", "", "data directory (default: a new temp directory, removed afterwards)")
	fs.StringVar(&f.jsonOut, "json", "", "append the report as one JSON line to this file")
	fs.IntVar(&f.base, "base-port", 7170, "n1 listens here, n2 and n3 on the next two ports")
	fs.IntVar(&f.appPort, "app-port", 3170, "the order app's port")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if f.orders < 1 || f.rate < 1 || f.rate > 500 || f.workers < 1 {
		return errors.New("-orders and -workers must be at least 1, -rate 1 to 500")
	}
	if f.seed == 0 {
		f.seed = uint64(time.Now().UnixNano()%1_000_000) + 1
	}
	r, err := chaosRun(ctx, f, out)
	if err != nil {
		return err
	}
	printChaos(out, r)
	if f.jsonOut != "" {
		line, _ := json.Marshal(r)
		fh, err := os.OpenFile(f.jsonOut, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		defer fh.Close()
		if _, err := fh.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	if p := chaosProblems(r.Check); len(p) > 0 {
		return fmt.Errorf("the checker found problems: %s", strings.Join(p, ", "))
	}
	return nil
}

// chaosProblems lists what makes a run fail: anything lost, duplicated,
// stray, unreadable, or an in-stock order refunded. Empty: a clean run.
func chaosProblems(c VerifyReport) []string {
	var p []string
	for _, x := range []struct {
		name string
		n    int
	}{
		{"lost", c.Lost}, {"duplicated", c.Duplicated}, {"stray effects", c.StrayEffects},
		{"bad lines", c.BadLines}, {"unexpected refunds", c.UnexpectedRefunds},
	} {
		if x.n > 0 {
			p = append(p, fmt.Sprintf("%s %d", x.name, x.n))
		}
	}
	return p
}

func chaosRun(ctx context.Context, f chaosFlags, out io.Writer) (ChaosReport, error) {
	rep := ChaosReport{
		Date: time.Now().Format("2006-01-02 15:04"), Seed: f.seed, Orders: f.orders, Rate: f.rate, Workers: f.workers,
		Faults: f.faults, FaultEvery: f.every.String(), WorkMs: f.workMs, OOSEvery: f.oosEvery, Injected: map[FaultKind]int{},
	}
	root, err := filepath.Abs(f.root)
	if err != nil {
		return rep, err
	}
	bin := filepath.Join(root, "bin", exe("keeld"))
	appJS := filepath.Join(root, "examples", "order-flow", "dist", "app.js")
	workersJS := filepath.Join(root, "examples", "order-flow", "dist", "workers.js")
	for _, p := range []string{bin, appJS, workersJS} {
		if !fileExists(p) {
			return rep, fmt.Errorf("%s is missing: build first (npm run demo builds everything, or go build keeld and npm run build -w @keel/order-flow)", p)
		}
	}
	node, err := exec.LookPath("node")
	if err != nil {
		return rep, fmt.Errorf("node is needed for the order app: %w", err)
	}
	dir := f.data
	if dir == "" {
		if dir, err = os.MkdirTemp("", "keellab-chaos-"); err != nil {
			return rep, err
		}
		defer os.RemoveAll(dir)
	} else if err := os.RemoveAll(dir); err != nil {
		return rep, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return rep, err
	}
	nodes := specs(dir, f.base)
	appAddr := fmt.Sprintf("127.0.0.1:%d", f.appPort)
	addrs := []string{appAddr}
	var urls []string
	for _, n := range nodes {
		addrs = append(addrs, n.Addr)
		urls = append(urls, "http://"+n.Addr)
	}
	if err := checkPortsFree(addrs...); err != nil {
		return rep, err
	}
	logf, err := os.Create(filepath.Join(dir, "chaos.log"))
	if err != nil {
		return rep, err
	}
	defer logf.Close()

	sup := NewSupervisor(SupervisorConfig{Bin: bin, Nodes: nodes, Out: logf})
	defer sup.Close()
	fmt.Fprintf(out, "chaos: seed %d, %d orders at %d/s (every %dth out of stock), %d worker processes, faults %v (every ~%v); logs in %s\n",
		f.seed, f.orders, f.rate, f.oosEvery, f.workers, f.faults, f.every, logf.Name())
	if err := sup.StartAll(); err != nil {
		return rep, err
	}
	lab := NewLab(sup, 50*time.Millisecond)
	labCtx, stopLab := context.WithCancel(ctx)
	defer stopLab()
	go lab.Run(labCtx)
	if err := waitLeader(ctx, lab, 15*time.Second); err != nil {
		return rep, err
	}
	var seen elections
	go func() {
		for !waitCtx(labCtx, 50*time.Millisecond) {
			st := lab.State()
			seen.see(st.Leader, st.Term)
		}
	}()

	env := []string{
		"KEEL_URLS=" + strings.Join(urls, ","),
		"DATA_DIR=" + filepath.Join(dir, "order-flow"),
		"WORK_MS=" + strconv.Itoa(f.workMs),
		"LEASE_MS=" + strconv.Itoa(f.leaseMs),
		"CONCURRENCY=" + strconv.Itoa(f.conc),
	}
	if _, err := sup.Spawn("app", node, []string{appJS}, append(env, "PORT="+strconv.Itoa(f.appPort)), regexp.MustCompile(`listening on`)); err != nil {
		return rep, err
	}
	pool := &workerPool{sup: sup, node: node, js: workersJS, env: env}
	for i := 0; i < f.workers; i++ {
		if err := pool.start(i); err != nil {
			return rep, err
		}
	}
	app := "http://" + appAddr

	start := time.Now()
	if err := postJSON(ctx, app+"/load/start", map[string]int{"total": f.orders, "perSecond": f.rate, "outOfStockEvery": f.oosEvery}, nil); err != nil {
		return rep, err
	}
	placed := make(chan loadStatus, 1)
	go func() {
		for {
			var st loadStatus
			if err := getJSON(ctx, app+"/load", &st); err == nil && !st.Running {
				placed <- st
				return
			}
			if waitCtx(ctx, 500*time.Millisecond) {
				return
			}
		}
	}()

	inj := &injector{sup: sup, lab: lab, pool: pool, out: out, start: start, injected: rep.Injected}
	var load loadStatus
	if f.faults {
		plan := planFaults(f.seed, 100_000, f.every)
	faults:
		for _, flt := range plan {
			select {
			case load = <-placed:
				break faults
			case <-ctx.Done():
				return rep, ctx.Err()
			case <-time.After(flt.Gap):
			}
			inj.inject(flt)
		}
	} else {
		select {
		case load = <-placed:
		case <-ctx.Done():
			return rep, ctx.Err()
		}
	}
	rep.PlaceSec = time.Since(start).Seconds()
	rep.PlaceFailed = load.Failed
	fmt.Fprintf(out, "%6.1fs  all %d orders placed (%d placements got no answer within 15 s); settling\n", rep.PlaceSec, load.Submitted+load.Failed, load.Failed)

	// Settle: undo every fault still held, bring everything back.
	inj.wait()
	for _, n := range nodes {
		if err := sup.Heal(n.ID); err != nil {
			fmt.Fprintf(out, "heal %s: %v\n", n.ID, err)
		}
		if err := sup.Restart(n.ID); err != nil {
			return rep, err
		}
	}
	if err := pool.restartDead(); err != nil {
		return rep, err
	}
	if err := waitLeader(ctx, lab, 30*time.Second); err != nil {
		return rep, err
	}
	if err := waitSettled(ctx, lab, 60*time.Second); err != nil {
		return rep, err
	}
	drainErr := waitDrained(ctx, lab, load.Submitted+load.Failed, 10*time.Minute)
	rep.DrainSec = time.Since(start).Seconds()
	if drainErr != nil {
		fmt.Fprintf(out, "%6.1fs  settled, but not every workflow finished in time: %v; running the checker (it will say which)\n", rep.DrainSec, drainErr)
	} else {
		fmt.Fprintf(out, "%6.1fs  settled; every workflow finished; running the checker\n", rep.DrainSec)
	}

	var check VerifyReport
	if err := postJSONTimeout(ctx, app+"/load/verify", map[string]int{"waitMs": 120_000}, &check, 5*time.Minute); err != nil {
		return rep, fmt.Errorf("checker: %w", err)
	}
	rep.Check = check
	rep.RunSec = time.Since(start).Seconds()
	rep.Elections = seen.count()
	if rep.DrainSec > 0 {
		rep.OrdersPerS = float64(check.Submitted) / rep.DrainSec
	}
	return rep, nil
}

func printChaos(out io.Writer, r ChaosReport) {
	c := r.Check
	fmt.Fprintf(out, "\n== chaos run, seed %d (%s) ==\n", r.Seed, r.Date)
	fmt.Fprintf(out, "placed %d   submitted %d   failed submits %d   placement failures %d\n", c.Placed, c.Submitted, c.FailedSubmits, r.PlaceFailed)
	fmt.Fprintf(out, "completed %d   compensated %d (%d not out of stock)\n", c.Completed, c.Compensated, c.UnexpectedRefunds)
	fmt.Fprintf(out, "LOST %d   (unfinished %d, failed %d, unknown to the cluster %d, missing an effect %d)\n", c.Lost, c.Unfinished, c.Failed, c.MissingWorkflows, c.MissingEffects)
	fmt.Fprintf(out, "DUPLICATED %d   stray effects %d   bad lines %d   redeliveries %d\n", c.Duplicated, c.StrayEffects, c.BadLines, c.Redeliveries)
	var parts []string
	for _, w := range faultWeights {
		parts = append(parts, fmt.Sprintf("%s %d", w.kind, r.Injected[w.kind]))
	}
	fmt.Fprintf(out, "faults: %s\n", strings.Join(parts, ", "))
	fmt.Fprintf(out, "elections observed %d\n", r.Elections)
	fmt.Fprintf(out, "placing %.1f s   all finished %.1f s   checked %.1f s   %.1f orders/s end to end\n", r.PlaceSec, r.DrainSec, r.RunSec, r.OrdersPerS)
}

// injector carries out faults and undoes them after their hold.
type injector struct {
	sup      *Supervisor
	lab      *Lab
	pool     *workerPool
	out      io.Writer
	start    time.Time
	wg       sync.WaitGroup
	mu       sync.Mutex
	nodeBusy bool
	injected map[FaultKind]int
}

func (in *injector) logf(format string, args ...any) {
	fmt.Fprintf(in.out, "%6.1fs  %s\n", time.Since(in.start).Seconds(), fmt.Sprintf(format, args...))
}

func (in *injector) inject(f Fault) {
	in.mu.Lock()
	if f.Kind != KillWorker && in.nodeBusy {
		f.Kind = KillWorker // the last node fault is not undone yet: never two at once
	}
	if f.Kind != KillWorker {
		in.nodeBusy = true
	}
	in.mu.Unlock()

	st := in.lab.State()
	leader := st.Leader
	var followers []string
	for _, n := range st.Nodes {
		if n.ID != leader && n.Process == "running" && !n.Cut {
			followers = append(followers, n.ID)
		}
	}
	if f.Kind != KillWorker && leader == "" {
		// Electing: there is no leader to target; hit a node that is up.
		switch f.Kind {
		case KillLeader, LoseMajority:
			f.Kind = KillFollower
		case CutLeader:
			f.Kind = CutFollower
		}
	}
	if (f.Kind == KillFollower || f.Kind == CutFollower) && len(followers) == 0 {
		f.Kind = KillWorker
		in.mu.Lock()
		in.nodeBusy = false
		in.mu.Unlock()
	}
	follower := ""
	if len(followers) > 0 {
		follower = followers[pickIndex(f.Pick, len(followers))]
	}

	var undo func()
	switch f.Kind {
	case KillLeader:
		in.sup.Kill(leader)
		in.logf("kill leader %s for %v", leader, f.Hold.Round(time.Millisecond))
		undo = func() { in.restart(leader) }
	case KillFollower:
		in.sup.Kill(follower)
		in.logf("kill follower %s for %v", follower, f.Hold.Round(time.Millisecond))
		undo = func() { in.restart(follower) }
	case CutLeader:
		in.sup.Cut(leader)
		in.logf("cut leader %s for %v", leader, f.Hold.Round(time.Millisecond))
		undo = func() { in.sup.Heal(leader) }
	case CutFollower:
		in.sup.Cut(follower)
		in.logf("cut follower %s for %v", follower, f.Hold.Round(time.Millisecond))
		undo = func() { in.sup.Heal(follower) }
	case LoseMajority:
		other := follower
		in.sup.Kill(leader)
		if other != "" {
			in.sup.Kill(other)
		}
		in.logf("kill leader %s and follower %s for %v (no majority)", leader, other, f.Hold.Round(time.Millisecond))
		undo = func() {
			in.restart(leader)
			if other != "" {
				in.restart(other)
			}
		}
	case KillWorker:
		i := in.pool.kill(f.Pick)
		if i < 0 {
			return // every worker is already down
		}
		in.logf("kill worker w%d for %v", i, f.Hold.Round(time.Millisecond))
		undo = func() {
			if err := in.pool.start(i); err != nil {
				in.logf("restart worker w%d: %v", i, err)
			}
		}
	}
	in.mu.Lock()
	in.injected[f.Kind]++
	in.mu.Unlock()
	in.wg.Add(1)
	go func() {
		defer in.wg.Done()
		time.Sleep(f.Hold)
		undo()
		if f.Kind != KillWorker {
			in.mu.Lock()
			in.nodeBusy = false
			in.mu.Unlock()
		}
	}()
}

func (in *injector) restart(id string) {
	if err := in.sup.Restart(id); err != nil {
		in.logf("restart %s: %v", id, err)
	}
}

// wait waits until every held fault has been undone.
func (in *injector) wait() { in.wg.Wait() }

// workerPool is the order worker processes, each in a slot.
type workerPool struct {
	sup  *Supervisor
	node string
	js   string
	env  []string

	mu    sync.Mutex
	slots []*child
}

func (p *workerPool) start(i int) error {
	c, err := p.sup.Spawn(fmt.Sprintf("w%d", i), p.node, []string{p.js}, p.env, regexp.MustCompile(`workers running`))
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.slots) <= i {
		p.slots = append(p.slots, nil)
	}
	p.slots[i] = c
	return nil
}

// kill kills one running worker, chosen by pick; -1 if none runs.
func (p *workerPool) kill(pick float64) int {
	p.mu.Lock()
	var up []int
	for i, c := range p.slots {
		if c != nil && c.running() {
			up = append(up, i)
		}
	}
	if len(up) == 0 {
		p.mu.Unlock()
		return -1
	}
	i := up[pickIndex(pick, len(up))]
	c := p.slots[i]
	p.slots[i] = nil
	p.mu.Unlock()
	c.cmd.Process.Kill()
	<-c.exited
	return i
}

func (p *workerPool) restartDead() error {
	p.mu.Lock()
	var dead []int
	for i, c := range p.slots {
		if c == nil || !c.running() {
			dead = append(dead, i)
		}
	}
	p.mu.Unlock()
	for _, i := range dead {
		if err := p.start(i); err != nil {
			return err
		}
	}
	return nil
}

type loadStatus struct {
	Running   bool `json:"running"`
	Submitted int  `json:"submitted"`
	Failed    int  `json:"failed"`
}

func waitLeader(ctx context.Context, lab *Lab, within time.Duration) error {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if lab.State().Leader != "" {
			return nil
		}
		if waitCtx(ctx, 20*time.Millisecond) {
			return ctx.Err()
		}
	}
	return errors.New("no serving leader")
}

// waitSettled waits until a leader serves and every node runs, is
// reachable and uncut, and has applied the leader's commit index.
func waitSettled(ctx context.Context, lab *Lab, within time.Duration) error {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		st := lab.State()
		var commit uint64
		for _, n := range st.Nodes {
			if n.ID == st.Leader && n.Status != nil {
				commit = n.Status.CommitIndex
			}
		}
		ok := st.Leader != "" && commit > 0
		for _, n := range st.Nodes {
			if n.Process != "running" || n.Cut || !n.Reachable || n.Status == nil || n.Status.AppliedIndex < commit {
				ok = false
			}
		}
		if ok {
			return nil
		}
		if waitCtx(ctx, 50*time.Millisecond) {
			return ctx.Err()
		}
	}
	return errors.New("the cluster did not settle: not every node caught up with the leader")
}

// waitDrained waits until the leader's stats show at least n finished
// workflows (completed, compensated or failed).
func waitDrained(ctx context.Context, lab *Lab, n int, within time.Duration) error {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if u := lab.LeaderURL(); u != "" {
			var st struct {
				Workflows map[string]int `json:"workflows"`
			}
			if err := getJSON(ctx, u+"/v1/stats", &st); err == nil {
				if st.Workflows["completed"]+st.Workflows["compensated"]+st.Workflows["failed"] >= n {
					return nil
				}
			}
		}
		if waitCtx(ctx, 100*time.Millisecond) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("fewer than %d workflows finished after %v", n, within)
}

var appClient = &http.Client{Timeout: 10 * time.Second}

func getJSON(ctx context.Context, url string, v any) error {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return err
	}
	return doJSON(appClient, req, v)
}

func postJSON(ctx context.Context, url string, body, v any) error {
	return postJSONTimeout(ctx, url, body, v, 10*time.Second)
}

func postJSONTimeout(ctx context.Context, url string, body, v any, timeout time.Duration) error {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return doJSON(&http.Client{Timeout: timeout}, req, v)
}

func doJSON(c *http.Client, req *http.Request, v any) error {
	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %d %s", req.Method, req.URL.Path, res.StatusCode, bytes.TrimSpace(data))
	}
	if v == nil {
		return nil
	}
	return json.Unmarshal(data, v)
}
