package store

// Change is one applied event, as seen by a subscriber. Event and Result are
// shared between subscribers: read them, do not modify them.
type Change struct {
	Index  uint64 // log index of the event
	Event  Event
	Result Result
	// Resync means "you fell behind and some changes were thrown away;
	// re-read whatever state you care about". Event and Result are empty.
	Resync bool
}

// Subscription delivers every Change applied after Subscribe, in log order,
// on C. C is closed by Close or by Store.Close.
type Subscription struct {
	C <-chan Change
	c chan Change
	s *Store
}

// Subscribe starts delivering changes. buffer is how many changes may wait
// unread before the subscriber is considered too slow (minimum 1).
func (s *Store) Subscribe(buffer int) *Subscription {
	if buffer < 1 {
		buffer = 1
	}
	sub := &Subscription{c: make(chan Change, buffer), s: s}
	sub.C = sub.c
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		close(sub.c)
	} else {
		s.subs[sub] = struct{}{}
	}
	return sub
}

// Close stops delivery and closes C. Safe to call more than once.
func (sub *Subscription) Close() {
	sub.s.mu.Lock()
	defer sub.s.mu.Unlock()
	if _, ok := sub.s.subs[sub]; ok {
		delete(sub.s.subs, sub)
		close(sub.c)
	}
}

// publish hands a change to every subscriber. Called by Commit with s.mu
// held, right after Apply, so it must never wait.
//
// A subscriber whose buffer is full is behind. Rather than block Apply (and
// with it every Commit), publish throws away that subscriber's whole backlog
// and leaves one Resync change in its place. Only publish sends on these
// channels and it holds s.mu, so after the drain there is room for it.
func (s *Store) publish(c Change) {
	for sub := range s.subs {
		select {
		case sub.c <- c:
		default:
		drain:
			for {
				select {
				case <-sub.c:
				default:
					break drain
				}
			}
			sub.c <- Change{Index: c.Index, Resync: true}
		}
	}
}

// closeSubs ends every subscription. Called by Store.Close with s.mu held.
func (s *Store) closeSubs() {
	for sub := range s.subs {
		close(sub.c)
	}
	s.subs = nil
}
