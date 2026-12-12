package main

import (
	"reflect"
	"testing"
	"time"
)

func TestPercentileIsNearestRank(t *testing.T) {
	var ds []time.Duration
	for i := 100; i >= 1; i-- { // unsorted on purpose
		ds = append(ds, time.Duration(i)*time.Millisecond)
	}
	for _, c := range []struct {
		p    float64
		want time.Duration
	}{{50, 50 * time.Millisecond}, {99, 99 * time.Millisecond}, {100, 100 * time.Millisecond}, {1, time.Millisecond}} {
		if got := percentile(ds, c.p); got != c.want {
			t.Errorf("p%v = %v, want %v", c.p, got, c.want)
		}
	}
	if got := percentile(nil, 50); got != 0 {
		t.Errorf("p50 of nothing = %v", got)
	}
}

func TestParseClients(t *testing.T) {
	got, err := parseClients("1, 8,64")
	if err != nil || !reflect.DeepEqual(got, []int{1, 8, 64}) {
		t.Fatalf("parseClients: %v %v", got, err)
	}
	for _, bad := range []string{"", "0", "a", "8,-1"} {
		if _, err := parseClients(bad); err == nil {
			t.Errorf("parseClients(%q) accepted", bad)
		}
	}
}

// The median of an even number of runs is the mean of the middle two
// (review fix, stage 6: summary printed the upper one, 615 ms for 20
// failover runs whose median is 604.5 ms).
func TestSummaryMedian(t *testing.T) {
	ms := func(v ...int) []time.Duration {
		var out []time.Duration
		for _, x := range v {
			out = append(out, time.Duration(x)*time.Millisecond)
		}
		return out
	}
	if got := summary(ms(615, 468, 594, 815)); got != "min 468 ms, median 604.5 ms, max 815 ms (4 runs)" {
		t.Fatalf("even: %q", got)
	}
	if got := summary(ms(3, 1, 2)); got != "min 1 ms, median 2 ms, max 3 ms (3 runs)" {
		t.Fatalf("odd: %q", got)
	}
}
