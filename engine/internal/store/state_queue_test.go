package store

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

// Event builders for the queue tests. Times are plain numbers: Apply only
// ever compares them, so "ms since the test began" is as good as Unix ms.

func submitTo(queue, id string, at int64) Event {
	return Event{Type: EventJobSubmitted, ID: id, Queue: queue, Payload: json.RawMessage(`{"n":1}`), At: at}
}

func leaseReq(queue string, max int, leaseMs, at int64) Event {
	return Event{Type: EventLeaseRequested, ID: "lease", Queue: queue, Worker: "w1", Max: max, LeaseMs: leaseMs, At: at}
}

func ack(id string, attempt int, at int64) Event {
	return Event{Type: EventJobAcked, ID: id, Attempt: attempt, Result: json.RawMessage(`"ok"`), At: at}
}

func nack(id string, attempt int, retryAt, at int64) Event {
	return Event{Type: EventJobNacked, ID: id, Attempt: attempt, Error: "boom", RetryAt: retryAt, At: at}
}

func heartbeat(id string, attempt int, leaseMs, at int64) Event {
	return Event{Type: EventJobHeartbeat, ID: id, Attempt: attempt, LeaseMs: leaseMs, At: at}
}

func requeue(id string, at int64) Event {
	return Event{Type: EventJobRequeued, ID: id, At: at}
}

func requeueAt(id string, attempt int, at int64) Event {
	e := requeue(id, at)
	e.Attempt = attempt
	return e
}

func ids(jobs []Job) []string {
	out := []string{}
	for _, j := range jobs {
		out = append(out, j.ID)
	}
	return out
}

func TestSubmitDefaults(t *testing.T) {
	s := NewState()
	r := s.Apply(submit("j1", 10))
	j := r.Job
	if r.Err != nil || r.Duplicate || j.Status != StatusPending || j.Attempt != 0 ||
		j.MaxAttempts != DefaultMaxAttempts || j.AvailableAt != 10 || j.SubmittedAt != 10 {
		t.Fatalf("submit: %+v", r)
	}
}

func TestSubmitIdempotencyKey(t *testing.T) {
	s := NewState()
	first := submitTo("q", "j1", 1)
	first.Key = "order-7"
	s.Apply(first)

	again := submitTo("q", "j2", 2)
	again.Key = "order-7"
	r := s.Apply(again)
	if r.Err != nil || !r.Duplicate || r.Job.ID != "j1" {
		t.Fatalf("same key, same queue: %+v", r)
	}
	if _, ok := s.Job("j2"); ok {
		t.Fatal("duplicate submit created a second job")
	}

	other := submitTo("other", "j3", 3)
	other.Key = "order-7"
	if r := s.Apply(other); r.Duplicate || r.Job.ID != "j3" {
		t.Fatalf("keys are per queue, got %+v", r)
	}
}

func TestLeasePicksByReadyTimeThenID(t *testing.T) {
	s := NewState()
	s.Apply(submitTo("q", "c", 1))
	s.Apply(submitTo("q", "b", 1))
	late := submitTo("q", "a", 2)
	late.AvailableAt = 5
	s.Apply(late)
	s.Apply(submitTo("elsewhere", "x", 0))
	delayed := submitTo("q", "d", 3)
	delayed.AvailableAt = 100
	s.Apply(delayed)

	r := s.Apply(leaseReq("q", 2, 1000, 10))
	if got := ids(r.Jobs); !reflect.DeepEqual(got, []string{"b", "c"}) {
		t.Fatalf("first lease got %v, want [b c]", got)
	}
	r = s.Apply(leaseReq("q", 10, 1000, 10))
	if got := ids(r.Jobs); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("second lease got %v, want [a] (d is delayed, x is another queue)", got)
	}
	r = s.Apply(leaseReq("q", 10, 1000, 100))
	if got := ids(r.Jobs); !reflect.DeepEqual(got, []string{"d"}) {
		t.Fatalf("at 100 got %v, want [d]", got)
	}
}

func TestLeaseSetsAttemptAndDeadline(t *testing.T) {
	s := NewState()
	s.Apply(submit("j1", 0))
	r := s.Apply(leaseReq("q", 1, 300, 50))
	if len(r.Jobs) != 1 {
		t.Fatalf("lease: %+v", r)
	}
	j := r.Jobs[0]
	if j.Status != StatusLeased || j.Attempt != 1 || j.LeaseUntil != 350 || j.Worker != "w1" {
		t.Fatalf("leased job: %+v", j)
	}
	if r := s.Apply(leaseReq("q", 1, 300, 349)); len(r.Jobs) != 0 {
		t.Fatalf("job leased twice while its lease is live: %+v", r.Jobs)
	}
}

func TestAckChecksTheLease(t *testing.T) {
	s := NewState()
	s.Apply(submit("j1", 0))
	if r := s.Apply(ack("j1", 0, 1)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("ack of a pending job: %v", r.Err)
	}
	s.Apply(leaseReq("q", 1, 100, 0))

	if r := s.Apply(ack("j1", 2, 10)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("wrong attempt: %v", r.Err)
	}
	if r := s.Apply(ack("j1", 1, 100)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("ack at lease_until (expired): %v", r.Err)
	}
	if r := s.Apply(ack("ghost", 1, 10)); !errors.Is(r.Err, ErrNotFound) {
		t.Fatalf("unknown job: %v", r.Err)
	}

	r := s.Apply(ack("j1", 1, 99))
	if r.Err != nil || r.Job.Status != StatusDone || string(r.Job.Result) != `"ok"` || r.Job.CompletedAt != 99 {
		t.Fatalf("ack: %+v", r)
	}
	// The same ack again (client retried after a lost reply) is fine and
	// changes nothing.
	again := ack("j1", 1, 150)
	again.Result = json.RawMessage(`"second"`)
	if r := s.Apply(again); r.Err != nil || string(r.Job.Result) != `"ok"` || r.Job.CompletedAt != 99 {
		t.Fatalf("repeated ack: %+v", r)
	}
	if r := s.Apply(ack("j1", 2, 150)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("ack of a done job with another attempt: %v", r.Err)
	}
}

func TestExpiredLeaseIsLeasedAgain(t *testing.T) {
	s := NewState()
	s.Apply(submit("j1", 0))
	s.Apply(leaseReq("q", 1, 100, 0))

	r := s.Apply(leaseReq("q", 1, 100, 100)) // lease_until <= at: expired
	if len(r.Jobs) != 1 || r.Jobs[0].Attempt != 2 {
		t.Fatalf("expired job not re-leased with attempt 2: %+v", r)
	}
	if r := s.Apply(ack("j1", 1, 101)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("first worker could still ack: %v", r.Err)
	}
	if r := s.Apply(ack("j1", 2, 101)); r.Err != nil {
		t.Fatalf("second worker ack: %v", r.Err)
	}
}

func TestHeartbeatExtendsTheLease(t *testing.T) {
	s := NewState()
	s.Apply(submit("j1", 0))
	s.Apply(leaseReq("q", 1, 100, 0))

	if r := s.Apply(heartbeat("j1", 1, 0, 50)); r.Err != nil || r.Job.LeaseUntil != 150 {
		t.Fatalf("heartbeat with lease_ms 0 should reuse 100: %+v", r)
	}
	if r := s.Apply(leaseReq("q", 1, 100, 120)); len(r.Jobs) != 0 {
		t.Fatal("job leased again although its lease was extended")
	}
	if r := s.Apply(heartbeat("j1", 1, 500, 140)); r.Err != nil || r.Job.LeaseUntil != 640 {
		t.Fatalf("heartbeat with lease_ms 500: %+v", r)
	}
	if r := s.Apply(heartbeat("j1", 9, 0, 141)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("heartbeat with wrong attempt: %v", r.Err)
	}
	if r := s.Apply(heartbeat("j1", 1, 0, 640)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("heartbeat after expiry: %v", r.Err)
	}
}

func TestNackRetriesThenDead(t *testing.T) {
	s := NewState()
	e := submit("j1", 0)
	e.MaxAttempts = 2
	s.Apply(e)
	s.Apply(leaseReq("q", 1, 100, 0))

	r := s.Apply(nack("j1", 1, 500, 10))
	if r.Err != nil || r.Job.Status != StatusPending || r.Job.AvailableAt != 500 || r.Job.LastError != "boom" {
		t.Fatalf("first nack: %+v", r)
	}
	if r := s.Apply(leaseReq("q", 1, 100, 499)); len(r.Jobs) != 0 {
		t.Fatal("leased before retry_at")
	}
	if r := s.Apply(leaseReq("q", 1, 100, 500)); len(r.Jobs) != 1 || r.Jobs[0].Attempt != 2 {
		t.Fatalf("retry lease: %+v", r)
	}
	if r := s.Apply(nack("j1", 2, 900, 510)); r.Err != nil || r.Job.Status != StatusDead {
		t.Fatalf("last nack: %+v", r)
	}
	if r := s.Apply(leaseReq("q", 1, 100, 10000)); len(r.Jobs) != 0 {
		t.Fatal("dead job leased")
	}
	if r := s.Apply(nack("j1", 2, 0, 520)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("nack of a dead job: %v", r.Err)
	}
}

func TestExpiryOnLastAttemptGoesDead(t *testing.T) {
	s := NewState()
	e := submit("j1", 0)
	e.MaxAttempts = 1
	s.Apply(e)
	s.Apply(submit("j2", 0))
	s.Apply(leaseReq("q", 1, 100, 0)) // takes j1 (same ready time, smaller id)

	r := s.Apply(leaseReq("q", 5, 100, 200))
	if got := ids(r.Jobs); !reflect.DeepEqual(got, []string{"j2"}) {
		t.Fatalf("leased %v, want [j2]", got)
	}
	if got := ids(r.Dead); !reflect.DeepEqual(got, []string{"j1"}) {
		t.Fatalf("dead %v, want [j1]", got)
	}
	if j, _ := s.Job("j1"); j.Status != StatusDead || j.LastError != "lease expired" || j.Attempt != 1 {
		t.Fatalf("j1: %+v", j)
	}
}

func TestRequeue(t *testing.T) {
	s := NewState()
	e := submit("j1", 0)
	e.MaxAttempts = 1
	s.Apply(e)
	if r := s.Apply(requeue("j1", 1)); !errors.Is(r.Err, ErrNotDead) {
		t.Fatalf("requeue of a pending job: %v", r.Err)
	}
	if r := s.Apply(requeue("ghost", 1)); !errors.Is(r.Err, ErrNotFound) {
		t.Fatalf("requeue of unknown job: %v", r.Err)
	}
	s.Apply(leaseReq("q", 1, 100, 0))
	s.Apply(nack("j1", 1, 0, 10))

	r := s.Apply(requeue("j1", 20))
	if r.Err != nil || r.Job.Status != StatusPending || r.Job.Attempt != 1 || r.Job.AttemptBase != 1 || r.Job.AvailableAt != 20 {
		t.Fatalf("requeue: %+v", r)
	}
	if r := s.Apply(leaseReq("q", 1, 100, 20)); len(r.Jobs) != 1 || r.Jobs[0].Attempt != 2 {
		t.Fatalf("lease after requeue: %+v", r)
	}
}

func TestNextReady(t *testing.T) {
	s := NewState()
	if _, ok := s.NextReady("q"); ok {
		t.Fatal("empty queue reported a ready time")
	}
	e := submit("j1", 0)
	e.AvailableAt = 100
	s.Apply(e)
	if at, ok := s.NextReady("q"); !ok || at != 100 {
		t.Fatalf("NextReady = %d %v, want 100", at, ok)
	}
	s.Apply(leaseReq("q", 1, 50, 100))
	if at, ok := s.NextReady("q"); !ok || at != 150 {
		t.Fatalf("leased job: NextReady = %d %v, want lease_until 150", at, ok)
	}
	s.Apply(ack("j1", 1, 120))
	if _, ok := s.NextReady("q"); ok {
		t.Fatal("done job still counted as ready")
	}
}

func TestQueueCountsAndDeadJobs(t *testing.T) {
	s := NewState()
	for _, id := range []string{"a", "b", "c"} {
		e := submit(id, 0)
		e.MaxAttempts = 1
		s.Apply(e)
	}
	s.Apply(submitTo("other", "x", 0))
	s.Apply(leaseReq("q", 2, 100, 0)) // a, b
	s.Apply(nack("b", 1, 0, 1))
	s.Apply(nack("a", 1, 0, 1))

	want := map[string]map[JobStatus]int{
		"q":     {StatusDead: 2, StatusPending: 1},
		"other": {StatusPending: 1},
	}
	if got := s.QueueCounts(); !reflect.DeepEqual(got, want) {
		t.Fatalf("QueueCounts = %v, want %v", got, want)
	}
	if got := ids(s.DeadJobs("q", 10)); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("DeadJobs = %v, want [a b]", got)
	}
	if got := ids(s.DeadJobs("q", 1)); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("DeadJobs limit 1 = %v", got)
	}
}

// Review fix: requeue must never reuse a lease token. Before the fix,
// requeue reset attempt to 0, so the next lease was attempt 1 again and a
// stale worker still holding attempt 1 could ack someone else's run.
func TestRequeueNeverReusesALeaseToken(t *testing.T) {
	s := NewState()
	e := submit("j1", 0)
	e.MaxAttempts = 1
	s.Apply(e)
	s.Apply(leaseReq("q", 1, 100, 0)) // worker A: attempt 1, then hangs
	// A's lease expires on its last attempt: the next lease request buries it.
	if r := s.Apply(leaseReq("q", 1, 100, 200)); len(r.Dead) != 1 {
		t.Fatalf("expected j1 dead after its last lease expired: %+v", r)
	}
	if r := s.Apply(requeue("j1", 300)); r.Err != nil {
		t.Fatalf("requeue: %v", r.Err)
	}
	r := s.Apply(leaseReq("q", 1, 1000, 300)) // worker B
	if len(r.Jobs) != 1 || r.Jobs[0].Attempt != 2 {
		t.Fatalf("lease after requeue must be attempt 2, got %+v", r.Jobs)
	}
	if r := s.Apply(ack("j1", 1, 310)); !errors.Is(r.Err, ErrLeaseLost) {
		t.Fatalf("stale worker A acked with attempt 1: %+v", r)
	}
	// B has a fresh budget of max_attempts (1): its nack buries the job.
	if r := s.Apply(nack("j1", 2, 0, 320)); r.Err != nil || r.Job.Status != StatusDead {
		t.Fatalf("B's nack: %+v", r)
	}
}

// Review fix: a requeue whose answer was lost used to be retried as safe,
// but a repeat after the job had run and died again requeued it a second
// time, with a second fresh set of attempts. A requeue that names the
// attempt the job died at does that requeue once: a repeat is answered
// with the job as it is now, and changes nothing.
func TestRequeueOfAnAttemptHappensOnce(t *testing.T) {
	s := NewState()
	e := submit("j1", 0)
	e.MaxAttempts = 1
	s.Apply(e)
	s.Apply(leaseReq("q", 1, 100, 0))
	s.Apply(nack("j1", 1, 0, 10)) // dead at attempt 1

	if r := s.Apply(requeueAt("j1", 1, 20)); r.Err != nil || r.Job.Status != StatusPending || r.Job.AttemptBase != 1 {
		t.Fatalf("requeue of attempt 1: %+v", r)
	}
	// The answer is lost; meanwhile the job runs again and dies at attempt 2.
	s.Apply(leaseReq("q", 1, 100, 30))
	s.Apply(nack("j1", 2, 0, 40))

	// The client repeats its requeue of attempt 1: already done, no change.
	r := s.Apply(requeueAt("j1", 1, 50))
	if r.Err != nil || r.Job.Status != StatusDead || r.Job.Attempt != 2 || r.Job.AttemptBase != 1 {
		t.Fatalf("repeated requeue of attempt 1: %+v", r)
	}
	// An attempt the job did not die at is refused.
	if r := s.Apply(requeueAt("j1", 3, 60)); !errors.Is(r.Err, ErrNotDead) {
		t.Fatalf("requeue of attempt 3: %+v", r)
	}
	// Requeueing the new death works, once.
	if r := s.Apply(requeueAt("j1", 2, 70)); r.Err != nil || r.Job.Status != StatusPending || r.Job.AttemptBase != 2 {
		t.Fatalf("requeue of attempt 2: %+v", r)
	}
	if r := s.Apply(requeueAt("j1", 2, 80)); r.Err != nil || r.Job.Status != StatusPending || r.Job.AttemptBase != 2 {
		t.Fatalf("repeated requeue of attempt 2: %+v", r)
	}
}
