package store

import "sort"

// Durable timers. A sleep step stores its fire_at in state (s.timers), so
// a timer survives a restart the same way a job does: replay rebuilds it.
// Nothing inside the store watches the clock. The workflow service's ticker
// reads NextTimer, and when that time has come it commits a timers_fire
// event carrying the current time; Apply then fires every timer due at that
// time. A tick with nothing due writes nothing.

// fireTimers fires every timer with fire_at <= e.At, in order of fire_at,
// then workflow id: a total order, so Go's random map order cannot change
// which job is created first.
func (s *State) fireTimers(e Event) Result {
	type due struct {
		id string
		at int64
	}
	var ready []due
	for id, at := range s.timers {
		if at <= e.At {
			ready = append(ready, due{id, at})
		}
	}
	sort.Slice(ready, func(a, b int) bool {
		if ready[a].at != ready[b].at {
			return ready[a].at < ready[b].at
		}
		return ready[a].id < ready[b].id
	})

	var r Result
	for _, d := range ready {
		delete(s.timers, d.id)
		w := s.workflows[d.id]
		if w == nil || w.Current >= len(w.Steps) || w.Steps[w.Current].Status != StepSleeping {
			continue // unreachable: a timer exists only while its step sleeps
		}
		st := &w.Steps[w.Current]
		st.Status = StepDone
		st.FinishedAt = e.At
		w.note(HistoryEntry{At: e.At, Kind: "timer_fired", Step: w.Current})
		// A sleep has no result: the next step gets the same payload.
		s.enterStep(w, w.Current+1, st.Input, e.At, &r)
		r.touched(w)
	}
	return r
}

// NextTimer returns the earliest fire_at of any timer, and false if there
// are none. Read-only: the ticker uses it to decide when to commit
// timers_fire, never which timers fire. Scans every timer.
func (s *State) NextTimer() (int64, bool) {
	var best int64
	found := false
	for _, at := range s.timers {
		if !found || at < best {
			best, found = at, true
		}
	}
	return best, found
}
