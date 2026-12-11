package workflow

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// Limits for start requests. Like the queue's, they keep one request from
// filling memory; none is needed for correctness.
const (
	MaxSteps         = 50
	MaxStepNameBytes = 128
	DefaultTick      = 100 * time.Millisecond
)

var name = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// Options tune a Service. Zero values mean the defaults.
type Options struct {
	Now   func() time.Time // clock for event times; default time.Now
	NewID func() string    // workflow and event ids; default store.NewID
	// TickEvery is how often the ticker looks for due timers. A timer fires
	// up to this late. Default DefaultTick; below zero turns the ticker off
	// (tests that call FireDue by hand).
	TickEvery time.Duration
	// IsLeader, on a cluster, tells the ticker whether this node is the
	// serving leader; only the leader fires timers. Nil means always
	// (a single node).
	IsLeader func() bool
}

// Service is the workflow service layer. Safe for concurrent use.
type Service struct {
	store *store.Store
	opts  Options
	stop  chan struct{}
	done  chan struct{} // closed when the ticker has exited
	once  sync.Once     // Close may be called more than once
}

// New returns a service on st and starts its ticker. Call Close when done.
func New(st *store.Store, opts Options) *Service {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.NewID == nil {
		opts.NewID = store.NewID
	}
	if opts.TickEvery == 0 {
		opts.TickEvery = DefaultTick
	}
	s := &Service{store: st, opts: opts, stop: make(chan struct{}), done: make(chan struct{})}
	go s.tick()
	return s
}

// Close stops the ticker and waits for it. It does not close the store.
// Calling it again does nothing.
func (s *Service) Close() {
	s.once.Do(func() { close(s.stop) })
	<-s.done
}

// tick calls FireDue every TickEvery until Close. A failed commit is not
// fatal: the timer is still in state and the next tick tries again.
func (s *Service) tick() {
	defer close(s.done)
	if s.opts.TickEvery < 0 {
		<-s.stop
		return
	}
	t := time.NewTicker(s.opts.TickEvery)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			s.FireDue()
		}
	}
}

// FireDue is one tick: if the earliest timer is due, commit timers_fire
// with the current time and return how many workflows it moved. Apply
// decides which timers fire (every one with fire_at <= now); the read here
// only avoids writing to the log when nothing is due.
//
// On a cluster only the leader fires: timers are replicated state, so after
// a failover the new leader's ticker fires every due timer. Two leaders
// overlapping for a moment is harmless: the old one cannot commit, and
// Apply fires only timers that are still due.
func (s *Service) FireDue() (int, error) {
	if s.opts.IsLeader != nil && !s.opts.IsLeader() {
		return 0, nil
	}
	now := s.opts.Now().UnixMilli()
	if at, ok := s.store.NextTimer(); !ok || at > now {
		return 0, nil
	}
	r, err := s.store.Commit(store.Event{Type: store.EventTimersFire, ID: s.opts.NewID(), At: now})
	if err != nil {
		return 0, fmt.Errorf("%w: %w", queue.ErrCommit, err)
	}
	return len(r.Workflows), nil
}

// StartRequest is a new workflow.
type StartRequest struct {
	Name           string
	Steps          []store.StepDef
	Input          json.RawMessage // a JSON object; nil means {}
	IdempotencyKey string          // optional; unique per workflow name
}

// Start creates a workflow and its first step. If a workflow with the same
// name already used the idempotency key, that one is returned with
// duplicate true and nothing new is created.
func (s *Service) Start(req StartRequest) (w store.Workflow, duplicate bool, err error) {
	if err := check(req); err != nil {
		return store.Workflow{}, false, err
	}
	input := req.Input
	if input == nil || string(input) == "null" {
		input = json.RawMessage("{}")
	}
	r, err := s.store.Commit(store.Event{
		Type:    store.EventWorkflowStarted,
		ID:      s.opts.NewID(),
		At:      s.opts.Now().UnixMilli(),
		Name:    req.Name,
		Steps:   req.Steps,
		Payload: input,
		Key:     req.IdempotencyKey,
	})
	if err != nil {
		return store.Workflow{}, false, fmt.Errorf("%w: %w", queue.ErrCommit, err)
	}
	return r.Workflow, r.Duplicate, r.Err
}

// Get returns one workflow with its steps and history.
func (s *Service) Get(id string) (store.Workflow, error) {
	w, ok := s.store.Workflow(id)
	if !ok {
		return store.Workflow{}, store.ErrWorkflowNotFound
	}
	return w, nil
}

// FindByKey returns the workflow started under name with idempotency key
// key, or ErrWorkflowNotFound. It answers "did my start happen?" after a
// start whose outcome was unknown.
func (s *Service) FindByKey(name, key string) (store.Workflow, error) {
	if name == "" || key == "" {
		return store.Workflow{}, invalid("name and idempotency_key are both needed")
	}
	w, ok := s.store.WorkflowByKey(name, key)
	if !ok {
		return store.Workflow{}, store.ErrWorkflowNotFound
	}
	return w, nil
}

// Counts returns how many workflows are in each status.
func (s *Service) Counts() map[store.WorkflowStatus]int { return s.store.WorkflowCounts() }

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", queue.ErrInvalid, fmt.Sprintf(format, args...))
}

// check validates a start request. Store's checkSteps checks the shape
// again when the event is encoded; this adds limits and clear messages.
func check(req StartRequest) error {
	if !name.MatchString(req.Name) {
		return invalid("name must be 1-128 characters of A-Z a-z 0-9 . _ -")
	}
	if len(req.Steps) == 0 || len(req.Steps) > MaxSteps {
		return invalid("a workflow needs 1-%d steps", MaxSteps)
	}
	for i, st := range req.Steps {
		if err := checkStep(st); err != nil {
			return invalid("step %d: %v", i, err)
		}
	}
	if req.Input != nil {
		if len(req.Input) > queue.MaxPayload {
			return invalid("input is larger than %d bytes", queue.MaxPayload)
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(req.Input, &obj); err != nil {
			return invalid("input must be a JSON object")
		}
	}
	if len(req.IdempotencyKey) > queue.MaxKeyBytes {
		return invalid("idempotency_key is longer than %d bytes", queue.MaxKeyBytes)
	}
	return nil
}

func checkStep(st store.StepDef) error {
	switch st.Kind {
	case store.StepTask:
		if st.Name == "" || len(st.Name) > MaxStepNameBytes {
			return fmt.Errorf("a task needs a name of 1-%d bytes", MaxStepNameBytes)
		}
		if err := queue.CheckQueue(st.Queue); err != nil {
			return fmt.Errorf("queue: %v", err)
		}
		if st.CompensateQueue != "" {
			if err := queue.CheckQueue(st.CompensateQueue); err != nil {
				return fmt.Errorf("compensate_queue: %v", err)
			}
		}
		if st.MaxAttempts < 0 || st.MaxAttempts > queue.MaxMaxAttempts {
			return fmt.Errorf("max_attempts must be 0 (the default, %d) to %d", store.DefaultMaxAttempts, queue.MaxMaxAttempts)
		}
		if st.Ms != 0 {
			return fmt.Errorf("ms is for sleep steps")
		}
	case store.StepSleep:
		if st.Ms < 1 || st.Ms > queue.MaxDelayMs {
			return fmt.Errorf("ms must be 1-%d", queue.MaxDelayMs)
		}
		if len(st.Name) > MaxStepNameBytes {
			return fmt.Errorf("name is longer than %d bytes", MaxStepNameBytes)
		}
		if st.Queue != "" || st.CompensateQueue != "" || st.MaxAttempts != 0 {
			return fmt.Errorf("a sleep step takes only ms (and an optional name)")
		}
	default:
		return fmt.Errorf(`kind must be "task" or "sleep"`)
	}
	return nil
}
