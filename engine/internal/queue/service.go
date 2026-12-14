package queue

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
)

// Options tune a Service. Zero values mean the defaults.
type Options struct {
	Now       func() time.Time // clock for event times; default time.Now
	Rand      func() float64   // jitter source in [0, 1); default math/rand
	NewID     func() string    // job and request ids; default store.NewID
	RetryBase time.Duration    // first retry delay; default 1 s
	RetryCap  time.Duration    // longest retry delay; default 5 min
}

// Service is the queue's service layer. Safe for concurrent use.
type Service struct {
	store *store.Store
	opts  Options
	wake  *waker
	sub   *store.Subscription
	done  chan struct{} // closed when the wake-up goroutine has exited
}

// New returns a service on st. Call Close when done.
func New(st *store.Store, opts Options) *Service {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Rand == nil {
		opts.Rand = rand.Float64
	}
	if opts.NewID == nil {
		opts.NewID = store.NewID
	}
	if opts.RetryBase <= 0 {
		opts.RetryBase = time.Second
	}
	if opts.RetryCap <= 0 {
		opts.RetryCap = 5 * time.Minute
	}
	s := &Service{
		store: st,
		opts:  opts,
		wake:  newWaker(),
		sub:   st.Subscribe(1024),
		done:  make(chan struct{}),
	}
	go func() {
		defer close(s.done)
		s.wake.follow(s.sub.C)
	}()
	return s
}

// Close stops watching the store. It does not close the store.
func (s *Service) Close() {
	s.sub.Close()
	<-s.done
}

func (s *Service) now() int64 { return s.opts.Now().UnixMilli() }

// commit commits e and returns the job the event named, or the error Apply
// reported (store.ErrNotFound, store.ErrLeaseLost, store.ErrNotDead).
func (s *Service) commit(e store.Event) (store.Result, error) {
	r, err := s.store.Commit(e)
	if err != nil {
		return store.Result{}, fmt.Errorf("%w: %w", ErrCommit, err)
	}
	return r, r.Err
}

// SubmitRequest is a new job.
type SubmitRequest struct {
	Queue          string
	Payload        json.RawMessage // any JSON value; nil means null
	IdempotencyKey string          // optional; unique per queue
	MaxAttempts    int             // 0 means store.DefaultMaxAttempts
	DelayMs        int64           // wait this long before the first lease
}

// Submit adds a job. If the queue already has a job with the same
// idempotency key, that job is returned with duplicate true and nothing new
// is created.
func (s *Service) Submit(req SubmitRequest) (job store.Job, duplicate bool, err error) {
	if err := CheckQueue(req.Queue); err != nil {
		return store.Job{}, false, err
	}
	if err := checkJSON("payload", req.Payload); err != nil {
		return store.Job{}, false, err
	}
	if len(req.IdempotencyKey) > MaxKeyBytes {
		return store.Job{}, false, invalid("idempotency_key is longer than %d bytes", MaxKeyBytes)
	}
	if req.MaxAttempts < 0 || req.MaxAttempts > MaxMaxAttempts {
		return store.Job{}, false, invalid("max_attempts must be 0 (the default, %d) to %d", store.DefaultMaxAttempts, MaxMaxAttempts)
	}
	if req.DelayMs < 0 || req.DelayMs > MaxDelayMs {
		return store.Job{}, false, invalid("delay_ms must be 0-%d", MaxDelayMs)
	}
	payload := req.Payload
	if payload == nil {
		payload = json.RawMessage("null")
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = store.DefaultMaxAttempts
	}

	now := s.now()
	r, err := s.commit(store.Event{
		Type:        store.EventJobSubmitted,
		ID:          s.opts.NewID(),
		At:          now,
		Queue:       req.Queue,
		Payload:     payload,
		Key:         req.IdempotencyKey,
		MaxAttempts: maxAttempts,
		AvailableAt: now + req.DelayMs,
	})
	return r.Job, r.Duplicate, err
}

// Get returns one job.
func (s *Service) Get(id string) (store.Job, error) {
	j, ok := s.store.Job(id)
	if !ok {
		return store.Job{}, store.ErrNotFound
	}
	return j, nil
}

// Ack reports that the worker holding lease attempt finished the job.
func (s *Service) Ack(id string, attempt int, result json.RawMessage) (store.Job, error) {
	if err := checkAttempt(attempt); err != nil {
		return store.Job{}, err
	}
	if err := checkJSON("result", result); err != nil {
		return store.Job{}, err
	}
	r, err := s.commit(store.Event{Type: store.EventJobAcked, ID: id, At: s.now(), Attempt: attempt, Result: result})
	return r.Job, err
}

// Nack reports that the worker holding lease attempt failed. The retry time
// (backoff plus jitter) is computed here and written into the event; Apply
// decides whether there will be a retry at all.
func (s *Service) Nack(id string, attempt int, msg string) (store.Job, error) {
	if err := checkAttempt(attempt); err != nil {
		return store.Job{}, err
	}
	now := s.now()
	delay := backoff(attempt, s.opts.RetryBase, s.opts.RetryCap, s.opts.Rand())
	r, err := s.commit(store.Event{
		Type:    store.EventJobNacked,
		ID:      id,
		At:      now,
		Attempt: attempt,
		Error:   cutError(msg),
		RetryAt: now + delay.Milliseconds(),
	})
	return r.Job, err
}

// Heartbeat extends the lease of attempt by leaseMs from now (0: by the
// length the lease was granted with).
func (s *Service) Heartbeat(id string, attempt int, leaseMs int64) (store.Job, error) {
	if err := checkAttempt(attempt); err != nil {
		return store.Job{}, err
	}
	if err := checkLeaseMs(leaseMs); err != nil {
		return store.Job{}, err
	}
	r, err := s.commit(store.Event{Type: store.EventJobHeartbeat, ID: id, At: s.now(), Attempt: attempt, LeaseMs: leaseMs})
	return r.Job, err
}

// Requeue moves a dead job back to pending with a fresh set of attempts.
// attempt is the attempt the job died at (its attempt in the dead list):
// with it, a repeat of the same requeue changes nothing. 0 requeues
// whatever death is current, and is not safe to repeat.
func (s *Service) Requeue(id string, attempt int) (store.Job, error) {
	if attempt < 0 {
		return store.Job{}, invalid("attempt must be the attempt the job died at, or 0")
	}
	r, err := s.commit(store.Event{Type: store.EventJobRequeued, ID: id, At: s.now(), Attempt: attempt})
	return r.Job, err
}

// DeadListLimit is how many dead jobs Dead returns at most.
const DeadListLimit = 100

// Dead lists up to DeadListLimit dead jobs of a queue, oldest first.
func (s *Service) Dead(queue string) ([]store.Job, error) {
	if err := CheckQueue(queue); err != nil {
		return nil, err
	}
	return s.store.DeadJobs(queue, DeadListLimit), nil
}

// Stats is a snapshot of job counts and log position.
type Stats struct {
	Queues    map[string]map[store.JobStatus]int
	Dead      int    // dead jobs across all queues
	Applied   uint64 // last log index applied to state
	LastIndex uint64 // last log index written
}

// Stats counts jobs per queue and status.
func (s *Service) Stats() Stats {
	st := Stats{Queues: s.store.QueueCounts(), Applied: s.store.Applied(), LastIndex: s.store.LastIndex()}
	for _, counts := range st.Queues {
		st.Dead += counts[store.StatusDead]
	}
	return st
}
