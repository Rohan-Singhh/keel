package queue

import "time"

// backoff is how long a failed job waits before its next try:
//
//	d = min(limit, base * 2^(attempt-1)),  then  d + r*d/2
//
// with r uniform in [0, 1). Doubling backs off from a dependency that is
// down; the cap stops the wait growing without bound. The jitter (up to half
// of d) spreads out jobs that failed together, so they do not all retry in
// the same millisecond and fail together again.
//
// r comes from the caller so this stays a plain function to test.
func backoff(attempt int, base, limit time.Duration, r float64) time.Duration {
	d := base
	// Double step by step and stop at the cap: base << (attempt-1) would
	// overflow for large attempt numbers.
	for i := 1; i < attempt && d < limit; i++ {
		d *= 2
	}
	if d > limit {
		d = limit
	}
	return d + time.Duration(r*float64(d)/2)
}
