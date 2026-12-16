package store

import (
	"bytes"
	"sort"
)

// The queue rules, one function per event type. Each reads time only from
// e.At and randomness only from fields the caller filled in, so the same log
// always gives the same jobs, leases and dead letters.

// submit adds a pending job, unless the idempotency key was already used in
// this queue: then the first job is returned and nothing changes.
func (s *State) submit(e Event) Result {
	if e.Key != "" {
		if id, ok := s.keys[keyRef{e.Queue, e.Key}]; ok {
			return Result{Job: s.jobs[id].clone(), Duplicate: true}
		}
	}
	if j, ok := s.jobs[e.ID]; ok {
		return Result{Job: j.clone(), Err: ErrDuplicateID}
	}

	j := &Job{
		ID:             e.ID,
		Queue:          e.Queue,
		Payload:        bytes.Clone(e.Payload),
		IdempotencyKey: e.Key,
		Status:         StatusPending,
		MaxAttempts:    e.MaxAttempts,
		AvailableAt:    e.AvailableAt,
		SubmittedAt:    e.At,
	}
	if j.AvailableAt == 0 {
		j.AvailableAt = e.At
	}
	return Result{Job: s.addJob(j).clone()}
}

// addJob stores a new pending job and indexes it: open jobs of its queue,
// and its idempotency key. Used by submit and by the workflow rules, which
// create step jobs.
func (s *State) addJob(j *Job) *Job {
	if j.MaxAttempts < 1 {
		j.MaxAttempts = DefaultMaxAttempts
	}
	s.jobs[j.ID] = j
	s.openQueue(j.Queue)[j.ID] = j
	if j.IdempotencyKey != "" {
		if _, taken := s.keys[keyRef{j.Queue, j.IdempotencyKey}]; !taken {
			s.keys[keyRef{j.Queue, j.IdempotencyKey}] = j.ID
		}
	}
	return j
}

// readyAt is when an open job can next be handed out: a pending job at its
// available_at, a leased job once its lease runs out.
func readyAt(j *Job) int64 {
	if j.Status == StatusLeased {
		return j.LeaseUntil
	}
	return j.AvailableAt
}

// lease hands out up to e.Max available jobs of e.Queue to e.Worker.
//
// "Available" means ready at or before e.At: pending jobs whose delay or
// retry time has come, and leased jobs whose lease has expired. No event
// ever says "lease expired"; this comparison is the only place expiry
// exists. Jobs are taken in order of ready time, then id. That order is
// total, so Go's random map order cannot change which jobs a worker gets.
//
// A leased job that expired on its last attempt is not handed out again: the
// expiry counts as its final failure and it goes dead.
func (s *State) lease(e Event) Result {
	var ready []*Job
	for _, j := range s.open[e.Queue] {
		if readyAt(j) <= e.At {
			ready = append(ready, j)
		}
	}
	sort.Slice(ready, func(a, b int) bool {
		ra, rb := readyAt(ready[a]), readyAt(ready[b])
		if ra != rb {
			return ra < rb
		}
		return ready[a].ID < ready[b].ID
	})

	r := Result{Jobs: []Job{}}
	for _, j := range ready {
		if j.Status == StatusLeased && j.outOfAttempts() {
			j.LastError = "lease expired"
			s.finish(j, StatusDead)
			r.Dead = append(r.Dead, j.clone())
			s.onDead(j, e.At, &r) // a workflow step: fail it
			continue
		}
		if len(r.Jobs) >= e.Max {
			continue // keep going: later expired jobs may still need burying
		}
		expired := j.Status == StatusLeased // available because its lease ran out
		j.Status = StatusLeased
		j.Attempt++
		j.Worker = e.Worker
		j.LeaseMs = e.LeaseMs
		j.LeaseUntil = e.At + e.LeaseMs
		r.Jobs = append(r.Jobs, j.clone())
		s.onLeased(j, expired, e.At, &r) // a workflow step: record the attempt
	}
	return r
}

// TermStarted records that a leader's no-op was applied: the next event
// renews every live lease (renewAll).
func (s *State) TermStarted() { s.renewLeases = true }

// renewAll gives every leased job at least a full lease from at, the time
// of the first event of a new term, on the new leader's clock.
//
// Lease ends are times on the clock of the leader that granted them. A new
// leader whose clock is ahead would read live leases as run out and hand
// those jobs to a second worker while the first still runs them; one whose
// clock is behind is already covered by Store.stamp. Renewing at the start
// of each term measures every lease on the clock that will judge it. The
// cost: a job whose worker died waits up to one extra lease per failover.
// Every node applies the same no-op and the same next event, so every node
// renews the same leases to the same ends.
func (s *State) renewAll(at int64) {
	for _, jobs := range s.open {
		for _, j := range jobs {
			if j.Status == StatusLeased && j.LeaseUntil < at+j.LeaseMs {
				j.LeaseUntil = at + j.LeaseMs
			}
		}
	}
}

// holder returns the job if e still holds its lease: the job is leased, the
// attempt matches and the lease has not run out at e.At.
func (s *State) holder(e Event) (*Job, error) {
	j, ok := s.jobs[e.ID]
	if !ok {
		return nil, ErrNotFound
	}
	if j.Status != StatusLeased || j.Attempt != e.Attempt || j.LeaseUntil <= e.At {
		return j, ErrLeaseLost
	}
	return j, nil
}

// result wraps a job and an error, copying the job if there is one.
func result(j *Job, err error) Result {
	if j == nil {
		return Result{Err: err}
	}
	return Result{Job: j.clone(), Err: err}
}

// ack marks the job done and keeps the worker's result.
func (s *State) ack(e Event) Result {
	// A repeat of the ack that already finished the job: the worker's
	// client retried because the first reply was lost. Answer as before.
	if j, ok := s.jobs[e.ID]; ok && j.Status == StatusDone && j.Attempt == e.Attempt {
		return result(j, nil)
	}
	j, err := s.holder(e)
	if err != nil {
		return result(j, err)
	}
	j.Result = bytes.Clone(e.Result)
	j.CompletedAt = e.At
	s.finish(j, StatusDone)
	r := result(j, nil)
	// A workflow step: in this same Apply, mark it done and enter the next
	// step. The repeat-ack path above returns before this, so a retried ack
	// cannot advance a workflow twice.
	s.onAcked(j, e.At, &r)
	return r
}

// nack records a failure. The job is retried at e.RetryAt (chosen by the
// caller, jitter included), or goes dead if it has used all its attempts.
func (s *State) nack(e Event) Result {
	j, err := s.holder(e)
	if err != nil {
		return result(j, err)
	}
	j.LastError = e.Error
	if j.outOfAttempts() {
		s.finish(j, StatusDead)
		r := result(j, nil)
		s.onDead(j, e.At, &r) // a workflow step: fail it
		return r
	}
	j.Status = StatusPending
	j.LeaseUntil = 0
	j.AvailableAt = e.RetryAt
	if j.AvailableAt == 0 {
		j.AvailableAt = e.At
	}
	r := result(j, nil)
	s.onRetry(j, e.At, &r) // a workflow step: record the failed attempt
	return r
}

// heartbeat moves the lease deadline to e.At + lease length. A heartbeat
// that gives no length reuses the one the lease was granted with.
func (s *State) heartbeat(e Event) Result {
	j, err := s.holder(e)
	if err != nil {
		return result(j, err)
	}
	ms := e.LeaseMs
	if ms <= 0 {
		ms = j.LeaseMs
	}
	j.LeaseUntil = e.At + ms
	return result(j, nil)
}

// outOfAttempts reports whether the current attempt was the job's last.
func (j *Job) outOfAttempts() bool { return j.Attempt-j.AttemptBase >= j.MaxAttempts }

// requeue gives a dead job a fresh set of attempts, available now.
//
// Attempt is never lowered: it is the lease token, and a worker that hung
// on an earlier attempt may still come back with it. Resetting it to 0 (as
// stage 2 first did) let the next lease reuse attempt 1, and a stale ack
// with attempt 1 was accepted. Raising AttemptBase gives the fresh budget
// instead.
//
// e.Attempt, if set, names the attempt the job died at, and makes the
// requeue safe to repeat: once the job was requeued at or after that
// attempt, a repeat changes nothing and answers with the job as it is. A
// requeue without it (the stage 2 form) acts on whatever death is current,
// so a repeat after the job died again would requeue it a second time.
func (s *State) requeue(e Event) Result {
	j, ok := s.jobs[e.ID]
	if !ok {
		return Result{Err: ErrNotFound}
	}
	if e.Attempt > 0 && j.AttemptBase >= e.Attempt {
		return result(j, nil) // this death was already requeued
	}
	if j.Status != StatusDead || (e.Attempt > 0 && j.Attempt != e.Attempt) {
		return result(j, ErrNotDead)
	}
	j.Status = StatusPending
	j.AttemptBase = j.Attempt
	j.AvailableAt = e.At
	j.Worker = ""
	s.openQueue(j.Queue)[j.ID] = j
	return result(j, nil)
}

// finish moves a job to a final status (done or dead) and out of the open
// index. Worker is kept: it says who held the job last.
func (s *State) finish(j *Job, status JobStatus) {
	j.Status = status
	j.LeaseUntil = 0
	delete(s.open[j.Queue], j.ID)
}

// openQueue returns the open-job index of a queue, creating it if needed.
func (s *State) openQueue(queue string) map[string]*Job {
	m := s.open[queue]
	if m == nil {
		m = map[string]*Job{}
		s.open[queue] = m
	}
	return m
}
