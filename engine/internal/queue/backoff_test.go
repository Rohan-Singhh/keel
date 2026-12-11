package queue

import (
	"testing"
	"time"
)

func TestBackoffDoublesThenCaps(t *testing.T) {
	base, limit := 100*time.Millisecond, time.Second
	want := []time.Duration{100, 200, 400, 800, 1000, 1000} // ms, no jitter
	for i, w := range want {
		if got := backoff(i+1, base, limit, 0); got != w*time.Millisecond {
			t.Errorf("attempt %d: got %v, want %v", i+1, got, w*time.Millisecond)
		}
	}
	// A huge attempt number must not overflow into a negative delay.
	if got := backoff(500, base, limit, 0); got != limit {
		t.Errorf("attempt 500: got %v, want the cap", got)
	}
}

func TestBackoffJitterAddsUpToHalf(t *testing.T) {
	base, limit := 100*time.Millisecond, time.Second
	if got := backoff(2, base, limit, 0.5); got != 250*time.Millisecond {
		t.Errorf("r=0.5: got %v, want 200ms + 50ms", got)
	}
	if got := backoff(2, base, limit, 0.999); got >= 300*time.Millisecond {
		t.Errorf("r near 1: got %v, want under 200ms + 100ms", got)
	}
}
