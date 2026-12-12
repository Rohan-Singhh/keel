package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPlanFaultsIsAFunctionOfTheSeed(t *testing.T) {
	a := planFaults(42, 200, 4*time.Second)
	b := planFaults(42, 200, 4*time.Second)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("the same seed gave two different plans")
	}
	if c := planFaults(43, 200, 4*time.Second); reflect.DeepEqual(a, c) {
		t.Fatal("seeds 42 and 43 gave the same plan")
	}
	if len(a) != 200 {
		t.Fatalf("plan has %d faults, want 200", len(a))
	}
}

func TestPlanFaultsRanges(t *testing.T) {
	every := 4 * time.Second
	plan := planFaults(7, 2000, every)
	counts := map[FaultKind]int{}
	for i, f := range plan {
		counts[f.Kind]++
		if f.Gap < every/2 || f.Gap > every*3/2 {
			t.Fatalf("fault %d: gap %v outside [%v, %v]", i, f.Gap, every/2, every*3/2)
		}
		lo, hi := time.Second, 5*time.Second
		switch f.Kind {
		case LoseMajority:
			hi = 4 * time.Second
		case KillWorker:
			lo, hi = 500*time.Millisecond, 3*time.Second
		}
		if f.Hold < lo || f.Hold > hi {
			t.Fatalf("fault %d (%s): hold %v outside [%v, %v]", i, f.Kind, f.Hold, lo, hi)
		}
		if f.Pick < 0 || f.Pick >= 1 {
			t.Fatalf("fault %d: pick %v outside [0, 1)", i, f.Pick)
		}
	}
	for _, k := range []FaultKind{KillLeader, KillFollower, CutLeader, CutFollower, LoseMajority, KillWorker} {
		if counts[k] == 0 {
			t.Fatalf("no %s in 2000 faults: %v", k, counts)
		}
	}
	// Worker kills: weight 35 of 100, plus node faults that would overlap
	// another node fault. So more than a third, but not most.
	if w := counts[KillWorker]; w < 2000*30/100 || w > 2000*70/100 {
		t.Fatalf("worker kills %d of 2000: %v", w, counts)
	}
}

// At most one node fault at a time: a node fault starts only after the
// previous one's hold plus a restart margin has passed.
func TestPlanFaultsNeverOverlapsNodeFaults(t *testing.T) {
	for seed := uint64(1); seed <= 50; seed++ {
		var at, busyUntil time.Duration
		for i, f := range planFaults(seed, 300, 2*time.Second) {
			at += f.Gap
			if f.Kind == KillWorker {
				continue
			}
			if at < busyUntil {
				t.Fatalf("seed %d, fault %d (%s) at %v starts before the last node fault ends at %v", seed, i, f.Kind, at, busyUntil)
			}
			busyUntil = at + f.Hold + nodeFaultMargin
		}
	}
}

func TestPickIndex(t *testing.T) {
	for _, c := range []struct {
		pick float64
		n    int
		want int
	}{{0, 3, 0}, {0.34, 3, 1}, {0.999, 3, 2}, {0.5, 1, 0}} {
		if got := pickIndex(c.pick, c.n); got != c.want {
			t.Errorf("pickIndex(%v, %d) = %d, want %d", c.pick, c.n, got, c.want)
		}
	}
}

func TestElectionsCountsNewLeaderTerms(t *testing.T) {
	var e elections
	for _, s := range []struct {
		leader string
		term   uint64
	}{{"", 0}, {"n1", 1}, {"n1", 1}, {"", 1}, {"n2", 2}, {"n2", 2}, {"", 3}, {"n2", 4}, {"n3", 5}} {
		e.see(s.leader, s.term)
	}
	if got := e.count(); got != 3 { // terms 2, 4, 5 after the first leader (term 1)
		t.Fatalf("elections = %d, want 3", got)
	}
}

// The checker's unexpected refunds (in-stock orders that were refunded)
// reach the report, decoded from the order app's JSON and printed.
func TestChaosReportCarriesUnexpectedRefunds(t *testing.T) {
	var c VerifyReport
	if err := json.Unmarshal([]byte(`{"compensated":1001,"unexpectedRefunds":1}`), &c); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	printChaos(&out, ChaosReport{Check: c, Injected: map[FaultKind]int{}})
	if !strings.Contains(out.String(), "compensated 1001 (1 not out of stock)") {
		t.Fatalf("report does not show the unexpected refund:\n%s", out.String())
	}
}

// A run whose checker found a problem must fail (non-zero exit), so a
// script or CI cannot mistake it for a clean run.
func TestChaosProblems(t *testing.T) {
	if p := chaosProblems(VerifyReport{Completed: 10}); len(p) != 0 {
		t.Fatalf("clean run reported %v", p)
	}
	got := chaosProblems(VerifyReport{Lost: 1, Duplicated: 2, StrayEffects: 3, BadLines: 4, UnexpectedRefunds: 5})
	want := []string{"lost 1", "duplicated 2", "stray effects 3", "bad lines 4", "unexpected refunds 5"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("problems = %v, want %v", got, want)
	}
}
