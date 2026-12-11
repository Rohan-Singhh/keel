package store

import (
	"testing"
	"time"
)

func TestSubscribeSeesEveryChangeInOrder(t *testing.T) {
	s := mustOpenStore(t, t.TempDir(), fastOpts)
	defer s.Close()
	sub := s.Subscribe(16)
	defer sub.Close()

	mustCommit(t, s, submit("j1", 1))
	mustCommit(t, s, leaseReq("q", 1, 100, 2))
	mustCommit(t, s, ack("j1", 1, 3))

	wantTypes := []string{EventJobSubmitted, EventLeaseRequested, EventJobAcked}
	for i, want := range wantTypes {
		c := <-sub.C
		if c.Resync || c.Index != uint64(i+1) || c.Event.Type != want {
			t.Fatalf("change %d = %+v, want index %d type %s", i, c, i+1, want)
		}
	}
	if n := len(sub.C); n != 0 {
		t.Fatalf("%d unexpected extra changes", n)
	}
}

// A subscriber that never reads must not slow Commit down. When its buffer
// is full the store throws its backlog away and leaves a single Resync.
func TestSlowSubscriberGetsResyncAndNeverBlocks(t *testing.T) {
	s := mustOpenStore(t, t.TempDir(), fastOpts)
	defer s.Close()
	sub := s.Subscribe(2)
	defer sub.Close()

	done := make(chan struct{})
	go func() {
		for i := 0; i < 10; i++ {
			mustCommit(t, s, submit(NewID(), int64(i)))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Commit blocked on a subscriber that does not read")
	}

	var got []Change
	for len(sub.C) > 0 {
		got = append(got, <-sub.C)
	}
	if len(got) == 0 || !got[0].Resync {
		t.Fatalf("first change after overflow should be Resync, got %+v", got)
	}
	// After the resync, delivery continues normally.
	mustCommit(t, s, submit("after", 99))
	if c := <-sub.C; c.Resync || c.Event.ID != "after" {
		t.Fatalf("change after resync = %+v", c)
	}
}

func TestSubscriptionCloseStopsDelivery(t *testing.T) {
	s := mustOpenStore(t, t.TempDir(), fastOpts)
	defer s.Close()
	sub := s.Subscribe(4)
	sub.Close()
	sub.Close() // twice is harmless
	mustCommit(t, s, submit("j1", 1))
	if _, open := <-sub.C; open {
		t.Fatal("closed subscription still delivers")
	}
}

func TestStoreCloseEndsSubscriptions(t *testing.T) {
	s := mustOpenStore(t, t.TempDir(), fastOpts)
	sub := s.Subscribe(4)
	s.Close()
	if _, open := <-sub.C; open {
		t.Fatal("subscription channel still open after Store.Close")
	}
	sub.Close() // after the store closed it: harmless
}
