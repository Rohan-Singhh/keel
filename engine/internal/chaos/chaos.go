package chaos

import (
	"sort"
	"sync"
	"time"
)

// Switches is one node's set of faults. Safe for concurrent use.
type Switches struct {
	mu        sync.Mutex
	blocked   map[string]bool
	diskDelay time.Duration
}

func New() *Switches { return &Switches{blocked: map[string]bool{}} }

// Block drops all traffic to and from these peers, on top of any already
// blocked.
func (s *Switches) Block(peers ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range peers {
		s.blocked[p] = true
	}
}

// Heal unblocks these peers, or every peer when none is given.
func (s *Switches) Heal(peers ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(peers) == 0 {
		s.blocked = map[string]bool{}
		return
	}
	for _, p := range peers {
		delete(s.blocked, p)
	}
}

// Blocked reports whether traffic with peer is dropped. A nil *Switches
// blocks nothing, so callers need no nil check.
func (s *Switches) Blocked(peer string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blocked[peer]
}

// BlockedPeers lists blocked peers, sorted.
func (s *Switches) BlockedPeers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []string{}
	for p := range s.blocked {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// SetDiskDelay makes every disk write wait d first (0 turns it off).
func (s *Switches) SetDiskDelay(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.diskDelay = d
}

// DiskDelay is how long each disk write waits. A nil *Switches waits 0.
func (s *Switches) DiskDelay() time.Duration {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.diskDelay
}
