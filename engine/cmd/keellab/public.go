package main

// Public mode (keellab demo -public): the demo on the internet, where
// anyone can press the buttons. The aim is not security against a
// determined attacker; it is that a visitor, or a script, cannot leave the
// demo broken or the machine buried in work for the next visitor:
//
//   - /v1 is read-only. The control room only reads (/v1/events,
//     /v1/cluster, /v1/stats, /v1/workflows/{id}); writes would let anyone
//     fill the log with jobs. Orders still come in, through the shop.
//   - The lab buttons and the shop's writes are rate limited, for the whole
//     process (not per visitor: there is no account, and an address is easy
//     to change).
//   - A node killed or cut for longer than healAfter is restarted or healed
//     by keellab itself, so "No majority" never outlives the visitor who
//     caused it.
//   - Load runs are capped by the order app (publicLoadEnv), which is where
//     the load generator lives.

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	healAfter = 60 * time.Second // how long a node may stay killed or cut
	healEvery = 2 * time.Second  // how often the healer looks
)

// publicLoadEnv caps each load run in the order app (src/load.ts): a run
// stops after 60 s, and a rate above 50 orders a second (the control
// room's fastest choice) is lowered to 50.
var publicLoadEnv = []string{"LOAD_MAX_SECONDS=60", "LOAD_MAX_RATE=50"}

// limiter is a token bucket: up to burst requests at once, then one more
// every `every`. The time is passed in, so tests need no clock of their own.
type limiter struct {
	every time.Duration
	burst int

	mu     sync.Mutex
	tokens float64
	last   time.Time // zero until the first request: the bucket starts full
}

// allow takes a token if there is one; otherwise it says how long until
// the next.
func (l *limiter) allow(now time.Time) (ok bool, wait time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.last.IsZero() {
		l.tokens = float64(l.burst)
	} else if gained := now.Sub(l.last); gained > 0 {
		l.tokens = math.Min(float64(l.burst), l.tokens+float64(gained)/float64(l.every))
	}
	l.last = now
	if l.tokens >= 1 {
		l.tokens--
		return true, 0
	}
	return false, time.Duration((1 - l.tokens) * float64(l.every))
}

// publicGuard sits in front of NewServer's handler in public mode.
type publicGuard struct {
	now    func() time.Time
	lab    *limiter // POST /lab/nodes/{id}/{action}: one press every 2 s
	verify *limiter // POST /shop/load/verify: reads every order; one per 5 s
	shop   *limiter // any other write to /shop: 5 at once, then 2 a second
}

func newPublicGuard(now func() time.Time) *publicGuard {
	return &publicGuard{
		now:    now,
		lab:    &limiter{every: 2 * time.Second, burst: 1},
		verify: &limiter{every: 5 * time.Second, burst: 1},
		shop:   &limiter{every: 500 * time.Millisecond, burst: 5},
	}
}

// wrap lets every GET and HEAD through. Other methods are refused unless
// the route is one the public may write to, and then rate limited. It is
// an allow list on purpose: a route added later is read-only here until
// someone decides otherwise. The path is cleaned first, so /lab/nodes/../
// cannot smuggle a write to /v1.
func (g *publicGuard) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			next.ServeHTTP(w, r)
			return
		}
		p := path.Clean(r.URL.Path)
		var l *limiter
		var busy string
		switch {
		case strings.HasPrefix(p, "/lab/nodes/"):
			l, busy = g.lab, "The public demo takes one button press every 2 s. Try again in a moment."
		case p == "/shop/load/verify":
			l, busy = g.verify, "A check ran a moment ago. Try again in a few seconds."
		case strings.HasPrefix(p, "/shop/"):
			l, busy = g.shop, "The public demo is busy. Try again in a moment."
		default:
			writeError(w, http.StatusForbidden, "read_only",
				"the public demo is read-only here: only GET and HEAD reach "+p)
			return
		}
		if ok, wait := l.allow(g.now()); !ok {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
			writeError(w, http.StatusTooManyRequests, "rate_limited", busy)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// nodeFault is one node's state as the healer sees it.
type nodeFault struct {
	ID        string
	Down, Cut bool
}

// healer decides which nodes to mend: those seen down or cut at every
// check for at least `after`. It goes by what it sees, not by who did it,
// so a node that crashed by itself is restarted too. No clock of its own.
type healer struct {
	after time.Duration
	since map[string]time.Time // when each node was first seen broken
}

// due returns the nodes broken for at least h.after, and forgets them (the
// caller mends them). A node seen whole again starts from zero.
func (h *healer) due(now time.Time, nodes []nodeFault) []nodeFault {
	if h.since == nil {
		h.since = map[string]time.Time{}
	}
	var out []nodeFault
	for _, n := range nodes {
		if !n.Down && !n.Cut {
			delete(h.since, n.ID)
			continue
		}
		at, seen := h.since[n.ID]
		switch {
		case !seen:
			h.since[n.ID] = now
		case now.Sub(at) >= h.after:
			out = append(out, n)
			delete(h.since, n.ID)
		}
	}
	return out
}

// faults reads every node's process and cut state. A node starting is not
// down: its Restart is under way.
func (s *Supervisor) faults() []nodeFault {
	var out []nodeFault
	for _, n := range s.nodes {
		proc, cut, _, _ := n.process()
		out = append(out, nodeFault{ID: n.ID, Down: proc == "stopped", Cut: cut})
	}
	return out
}

// runHealer checks every `every` until ctx ends and mends what h says is
// due: heal first, so a node both down and cut restarts without -block.
func runHealer(ctx context.Context, sup *Supervisor, h *healer, every time.Duration, now func() time.Time, out io.Writer) {
	for !waitCtx(ctx, every) {
		for _, n := range h.due(now(), sup.faults()) {
			var errs []string
			if n.Cut {
				if err := sup.Heal(n.ID); err != nil {
					errs = append(errs, err.Error())
				}
			}
			if n.Down {
				if err := sup.Restart(n.ID); err != nil {
					errs = append(errs, err.Error())
				}
			}
			what := "down"
			switch {
			case n.Down && n.Cut:
				what = "down and cut off"
			case n.Cut:
				what = "cut off"
			}
			if len(errs) > 0 {
				fmt.Fprintf(out, "public mode: %s was %s for %.0f s; mending it failed: %s\n", n.ID, what, h.after.Seconds(), strings.Join(errs, "; "))
			} else {
				fmt.Fprintf(out, "public mode: %s was %s for %.0f s; mended it\n", n.ID, what, h.after.Seconds())
			}
		}
	}
}
