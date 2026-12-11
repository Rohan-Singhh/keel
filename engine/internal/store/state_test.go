package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

func submit(id string, at int64) Event {
	return Event{Type: EventJobSubmitted, ID: id, Queue: "q", Payload: json.RawMessage(`{"n":1}`), At: at}
}

func TestEventRoundTrip(t *testing.T) {
	e := submit("abc", 42)
	b, err := e.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeEvent(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, e) {
		t.Fatalf("got %+v, want %+v", got, e)
	}
	if _, err := DecodeEvent([]byte(`{"t":"nope","id":"x"}`)); err == nil {
		t.Fatal("unknown type accepted")
	}
	if _, err := DecodeEvent([]byte(`{"t":"job_acked","id":""}`)); err == nil {
		t.Fatal("empty id accepted")
	}
	if _, err := DecodeEvent([]byte(`{"t":"job_completed","id":"x"}`)); err == nil {
		t.Fatal("stage 1 job_completed accepted; stage 2 replaced it with job_acked")
	}
	if _, err := DecodeEvent([]byte(`{"t":"lease_requested","id":"x"}`)); err == nil {
		t.Fatal("lease request without a queue accepted")
	}
	if _, err := DecodeEvent([]byte(`not json`)); err == nil {
		t.Fatal("bad json accepted")
	}
}

func TestNewIDUniqueAndSortable(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 10000; i++ {
		id := NewID()
		if len(id) != 32 || seen[id] {
			t.Fatalf("bad or duplicate id %q", id)
		}
		seen[id] = true
	}
	a := NewID()
	time.Sleep(2 * time.Millisecond)
	if b := NewID(); b <= a {
		t.Fatalf("later id %q sorts before %q", b, a)
	}
}

func TestApplyDuplicateSubmit(t *testing.T) {
	s := NewState()
	s.Apply(submit("j1", 10))
	dup := submit("j1", 99)
	dup.Queue = "other"
	if r := s.Apply(dup); !errors.Is(r.Err, ErrDuplicateID) {
		t.Fatalf("err = %v", r.Err)
	}
	if j, _ := s.Job("j1"); j.Queue != "q" || j.SubmittedAt != 10 {
		t.Fatalf("first job changed: %+v", j)
	}
}

// randomEvents makes a fixed pseudo-random mix of every event kind over a
// few ids and two queues, plus workflows whose steps run in those queues
// (so acks, nacks and expiries of step jobs advance, fail and compensate
// them) and timer firings. To reach the happy paths, it applies the mix to a
// scratch state as it goes and aims most acks, nacks and heartbeats at jobs
// a lease really handed out. The rest hit wrong attempts, expired leases or
// unknown ids: the failure paths must be as deterministic as the happy ones.
func randomEvents(n int, seed int64) []Event {
	rng := rand.New(rand.NewSource(seed))
	queues := []string{"a", "b"}
	scratch := NewState()
	var held []Job // every job a lease in the mix handed out
	var events []Event
	for i := 0; i < n; i++ {
		at := int64(i * 10)
		id := fmt.Sprintf("j%d", rng.Intn(n/3+1))
		attempt := 1 + rng.Intn(3)
		if len(held) > 0 && rng.Intn(4) != 0 {
			h := held[len(held)-1-rng.Intn(min(len(held), 5))] // a recent one
			id, attempt = h.ID, h.Attempt
		}
		var e Event
		switch rng.Intn(9) {
		case 0, 1:
			e = submitTo(queues[rng.Intn(2)], id, at)
			e.MaxAttempts = 1 + rng.Intn(3)
			if rng.Intn(3) == 0 {
				e.Key = fmt.Sprintf("k%d", rng.Intn(10))
			}
			if rng.Intn(4) == 0 {
				e.AvailableAt = at + int64(rng.Intn(200))
			}
		case 2:
			e = leaseReq(queues[rng.Intn(2)], 1+rng.Intn(3), int64(50+rng.Intn(250)), at)
			e.ID = fmt.Sprintf("l%d", i)
		case 3:
			e = ack(id, attempt, at)
		case 4:
			e = nack(id, attempt, at+int64(rng.Intn(100)), at)
		case 5:
			e = heartbeat(id, attempt, int64(rng.Intn(200)), at)
		case 6:
			e = requeue(id, at)
		case 7:
			e = randomWorkflow(rng, fmt.Sprintf("w%d", rng.Intn(n/10+1)), at, queues)
		case 8:
			e = Event{Type: EventTimersFire, ID: fmt.Sprintf("f%d", i), At: at}
		}
		held = append(held, scratch.Apply(e).Jobs...)
		events = append(events, e)
	}
	return events
}

// randomWorkflow starts a workflow of 1-4 random steps: tasks in the given
// queues (some with an undo queue, some with few attempts) and short sleeps.
func randomWorkflow(rng *rand.Rand, id string, at int64, queues []string) Event {
	var steps []StepDef
	for k := 0; k < 1+rng.Intn(4); k++ {
		if rng.Intn(4) == 0 {
			steps = append(steps, StepDef{Kind: StepSleep, Ms: int64(1 + rng.Intn(100))})
			continue
		}
		st := StepDef{Kind: StepTask, Name: fmt.Sprintf("s%d", k), Queue: queues[rng.Intn(2)], MaxAttempts: 1 + rng.Intn(3)}
		if rng.Intn(2) == 0 {
			st.CompensateQueue = queues[rng.Intn(2)]
		}
		steps = append(steps, st)
	}
	e := Event{Type: EventWorkflowStarted, ID: id, At: at, Name: "wf", Steps: steps, Payload: json.RawMessage(`{"n":1}`)}
	if rng.Intn(3) == 0 {
		e.Key = fmt.Sprintf("k%d", rng.Intn(5))
	}
	return e
}

func TestApplyDeterministic(t *testing.T) {
	events := randomEvents(3000, 7)
	a, b := NewState(), NewState()
	outcomes := map[string]int{}
	for _, e := range events {
		ra, rb := a.Apply(e), b.Apply(e)
		if !reflect.DeepEqual(ra, rb) {
			t.Fatalf("results differ: %+v vs %+v", ra, rb)
		}
		outcomes[fmt.Sprintf("%s/%v", e.Type, ra.Err)]++
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatal("states differ after same events")
	}
	counts := a.Counts()
	total := 0
	for _, n := range counts {
		total += n
	}
	if total != a.Len() {
		t.Fatalf("counts %v do not add up to %d", counts, a.Len())
	}
	// The mix must actually reach the interesting states, or the test
	// proves little.
	for _, st := range []JobStatus{StatusPending, StatusDone, StatusDead} {
		if counts[st] == 0 {
			t.Errorf("random mix never produced a %s job: %v", st, counts)
		}
	}
	if outcomes["job_acked/<nil>"] == 0 || outcomes["job_nacked/<nil>"] == 0 {
		t.Errorf("random mix never acked or nacked successfully: %v", outcomes)
	}
	wf := a.WorkflowCounts()
	if wf[WorkflowCompleted] == 0 || wf[WorkflowFailed]+wf[WorkflowCompensated] == 0 || wf[WorkflowCompensated]+wf[WorkflowCompensating] == 0 {
		t.Errorf("random mix never completed, failed and compensated workflows: %v", wf)
	}
}
