package scheduler

import "time"

// SetLeading marks whether this instance currently holds scheduler leadership.
// The leadership manager sets it true while the loop runs and false when it
// steps down (lost lock) or stops. Becoming leader resets the tick clock so the
// startup grace applies afresh and a stale pre-step-down heartbeat is not
// mistaken for a stall. It governs Heartbeat: only a leader is expected to tick.
func (s *Scheduler) SetLeading(on bool) {
	if on {
		s.lastTick.Store(0)
		// Stamp when leadership was acquired so the execution reaper's settling
		// gate measures from now, not from wall-clock. Clear it on loss so a
		// non-leader reports no leadership window.
		s.leaderSince.Store(time.Now().UnixNano())
	} else {
		s.leaderSince.Store(0)
	}
	s.leading.Store(on)
}

// LeaderSince reports when this instance last acquired scheduler leadership, or
// the zero time if it is not currently leading. The agent-lost reaper uses it to
// suppress reaping within a grace window after a (re-)election (#858).
func (s *Scheduler) LeaderSince() time.Time {
	ns := s.leaderSince.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// IsLeading reports whether this instance currently holds scheduler leadership.
// Background sweeps that mutate cluster state, the pod reconciler and the
// staging-volume GC, gate on this so that at replicaCount>1 only the leader
// sweeps; otherwise every replica would reconcile and delete the same pods.
func (s *Scheduler) IsLeading() bool {
	return s.leading.Load()
}

// MarkSteppingDown records that a graceful step-down has begun. The campaign
// loop calls this BEFORE canceling the scheduler's run-context, so any
// in-flight reaper/Step that returns "context canceled" inside the window logs
// at WARN (expected) instead of ERROR. It also increments the step-down
// counter labeled by reason, so operators can alert on the *rate* of churn
// (rate(...[5m])) instead of grep'ing log content. ClearSteppingDown closes
// the window; outside it, context.Canceled stays ERROR, the tripwire that
// catches an unexpected cancel a flat downgrade would silently swallow.
func (s *Scheduler) MarkSteppingDown(reason string) {
	s.steppingDown.Store(true)
	if s.recorder != nil {
		s.recorder.RecordSchedulerStepDown(reason)
	}
}

// ClearSteppingDown ends the step-down window opened by MarkSteppingDown.
// Idempotent, calling it when no step-down is active is a no-op.
func (s *Scheduler) ClearSteppingDown() { s.steppingDown.Store(false) }

// RecordReacquireSince records the time spent stepped down (#311). It is
// called by the campaign loop immediately after a successful re-acquire, with
// the timestamp captured at the moment of step-down. A zero stepDownAt (no
// prior step-down, first acquisition at boot) is ignored.
func (s *Scheduler) RecordReacquireSince(stepDownAt time.Time) {
	if stepDownAt.IsZero() || s.recorder == nil {
		return
	}
	s.recorder.ObserveSchedulerReacquire(time.Since(stepDownAt))
}

// SteppingDown exposes the current step-down state for tests and callers that
// want to classify an error themselves: the scheduler's own log sites pass it to
// logSchedulerError, and the execution reaper receives it (as the inStepDown
// callback) so an expected step-down cancel logs at WARN, not ERROR (#311).
func (s *Scheduler) SteppingDown() bool { return s.steppingDown.Load() }
