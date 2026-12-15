package store

import "time"

// The tiered store's worker runs its batch clock only while something is due
// on it: queued rows, an open repeat group or error window. A store with
// only an unsynced write or notice windows waiting sleeps until the first of
// them is due. A quiet store waits for its next admission or write and wakes
// for nothing else.

// signalBusy tells a worker whose clock slowed or stopped that work arrived.
func (t *tieredStore) signalBusy() {
	select {
	case t.busy <- struct{}{}:
	default:
	}
}

// tiersRest is the worker's next clock period after a tick: BatchInterval
// while work is due each batch, the time until the unsynced write's sync or
// the first notice window ends, or zero when nothing waits on the clock.
func (s *FileSink) tiersRest() time.Duration {
	t := s.tiered
	every := t.policy.BatchInterval
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.syncBlocked || t.unfinished.rows != 0 {
		return every
	}
	var sync time.Time
	if t.dirty {
		sync = t.syncDueLocked()
	}
	t.qmu.Lock()
	queued := len(t.queue)
	t.qmu.Unlock()
	if queued != 0 {
		return every
	}
	rest, until := t.engine.rest()
	if !rest {
		return every
	}
	if until.IsZero() || !sync.IsZero() && sync.Before(until) {
		until = sync
	}
	if until.IsZero() {
		return 0
	}
	return max(until.Sub(t.policy.Now()), every)
}

// rest reports whether no repeat group or error window waits on the clock,
// and when the first open notice window ends; zero when none is open. A
// resting engine forgets the level notice windows of applications that kept
// nothing in memory since theirs began, so their next window starts at the
// first tick after the store wakes.
func (e *tierEngine) rest() (bool, time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.windows) != 0 {
		return false, time.Time{}
	}
	var until time.Time
	due := func(at time.Time) {
		if until.IsZero() || at.Before(until) {
			until = at
		}
	}
	for _, a := range e.apps {
		if len(a.groups) != 0 {
			return false, time.Time{}
		}
		var limited int64
		for _, n := range a.limited {
			limited += n
		}
		if limited > 0 {
			every, last := e.p.LimitedNotice, a.noticeAt
			if a.limited["daily_budget"] > 0 {
				every = e.p.BudgetNotice
			}
			if last.IsZero() {
				last = a.limitedSince
			}
			due(last.Add(every))
		}
		if a.levelOnly > 0 {
			if a.levelNoticeAt.IsZero() {
				return false, time.Time{}
			}
			due(a.levelNoticeAt.Add(e.p.LevelNotice))
		}
	}
	for _, a := range e.apps {
		if a.levelOnly == 0 {
			a.levelNoticeAt = time.Time{}
		}
	}
	return true, until
}
