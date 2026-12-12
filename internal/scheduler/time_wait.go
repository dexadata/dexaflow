package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TimeWaitStore is the store side of time_wait tasks (ADR 0103 item 8,
// #2345). A store without it never defers such a task, so it stays in none.
type TimeWaitStore interface {
	// DeferTimeWait moves a none (or scheduled) task of a run to deferred
	// until at. It reports false when the task is in neither state.
	DeferTimeWait(ctx context.Context, runID, taskID string, at time.Time) (bool, error)
	// FailTimeWait ends a none (or scheduled) task at once in state to,
	// spending the retry budget: a target beyond the timeout, which no retry
	// can change. It reports false when the task is in neither state.
	FailTimeWait(ctx context.Context, runID, taskID string, to domain.TaskState, reason string) (bool, error)
	// SucceedTimeWaits ends, in one write, the listed deferred waits of a run
	// whose target has passed on the database's clock, and returns the ids
	// that moved.
	SucceedTimeWaits(ctx context.Context, runID string, taskIDs []string) ([]string, error)
}

// timeWaitSpec returns the time wait of the run's task, nil when the task is
// not a time_wait.
func timeWaitSpec(run RunState, taskID string) *domain.TimeWaitSpec {
	for i := range run.Tasks {
		if run.Tasks[i].TaskID == taskID && run.Tasks[i].Type == domain.TaskTypeTimeWait {
			return run.Tasks[i].TimeWait
		}
	}
	return nil
}

// timeWaitBase is what TimeDeltaSensor counts from: the run's data interval
// end, or its logical date when it has none (Airflow's run_after).
func timeWaitBase(run RunState) time.Time {
	for _, s := range []string{run.DataIntervalEnd, run.LogicalDate} {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t
		}
	}
	return time.Time{}
}

// deferTimeWait starts a time wait: its target is computed once, from this
// tick's clock, and the task sits in deferred until then. A target further
// than the sensor's timeout ends the task at once instead, in the same single
// write (ADR 0103 item 8).
func (s *Scheduler) deferTimeWait(ctx context.Context, run RunState, taskID string) error {
	store, ok := s.store.(TimeWaitStore)
	spec := timeWaitSpec(run, taskID)
	if !ok || spec == nil {
		return nil
	}
	start := s.clock()
	target, err := spec.Target(start, timeWaitBase(run))
	if err != nil {
		return fmt.Errorf("computing the target of %s: %w", taskID, err)
	}
	if timeout, has := spec.Timeout(); has && target.Sub(start) > timeout {
		s.failTimeWait(ctx, store, run, taskID, spec, timeoutReason(target, timeout, start))
		return nil
	}
	moved, err := store.DeferTimeWait(ctx, run.RunID, taskID, target.UTC())
	if err != nil {
		return fmt.Errorf("deferring %s: %w", taskID, err)
	}
	if !moved {
		s.record(string(domain.TaskStateDeferred) + "_superseded")
		return nil
	}
	s.record(string(domain.TaskStateDeferred))
	if s.recorder != nil {
		s.recorder.RecordTaskTransition(string(domain.TaskStateNone), string(domain.TaskStateDeferred), run.DagID)
	}
	return nil
}

func timeoutReason(target time.Time, timeout time.Duration, start time.Time) string {
	return fmt.Sprintf("the wait ends at %s, beyond the sensor's timeout of %s from its start at %s",
		target.UTC().Format(time.RFC3339), timeout, start.UTC().Truncate(time.Second).Format(time.RFC3339))
}

// failTimeWait ends a wait beyond its timeout: failed, or skipped under
// soft_fail. A write error leaves the task in none, so the next tick decides
// again; it never defers a wait that is past its timeout.
func (s *Scheduler) failTimeWait(ctx context.Context, store TimeWaitStore, run RunState, taskID string, spec *domain.TimeWaitSpec, reason string) {
	to := domain.TaskStateFailed
	if spec.SoftFail {
		to = domain.TaskStateSkipped
	}
	ended, err := store.FailTimeWait(ctx, run.RunID, taskID, to, reason)
	if err != nil {
		s.logger.Warn("could not end a time wait beyond its timeout; retrying next tick", "run", run.RunID, "task", taskID, "error", err)
		s.record("time_wait_error")
		return
	}
	if !ended {
		s.record("time_wait_superseded")
		return
	}
	s.record("time_wait_" + string(to))
	if s.recorder != nil {
		s.recorder.RecordTaskTransition(string(run.States[taskID]), string(to), run.DagID)
	}
}

// evaluateTimeWaits succeeds the deferred time waits of the snapshot whose
// target has come, one write per run. Waits of a suspended tenant are left,
// as external waits are. A failure is logged and retried on the next tick.
func (s *Scheduler) evaluateTimeWaits(ctx context.Context, runs []RunState) {
	store, ok := s.store.(TimeWaitStore)
	if !ok {
		return
	}
	now := s.clock()
	for i := range runs {
		r := &runs[i]
		if r.Suspension != "" {
			continue
		}
		var due []string
		for _, t := range r.Tasks {
			at := r.RescheduleAt[t.TaskID]
			if t.Type != domain.TaskTypeTimeWait || r.States[t.TaskID] != domain.TaskStateDeferred || at == nil || now.Before(*at) {
				continue
			}
			due = append(due, t.TaskID)
		}
		if len(due) == 0 {
			continue
		}
		moved, err := store.SucceedTimeWaits(ctx, r.RunID, due)
		if err != nil {
			s.logger.Warn("could not end due time waits; retrying next tick", "run", r.RunID, "error", err)
			s.record("time_wait_error")
			continue
		}
		for range moved {
			s.record("time_wait_" + string(domain.TaskStateSuccess))
			if s.recorder != nil {
				s.recorder.RecordTaskTransition(string(domain.TaskStateDeferred), string(domain.TaskStateSuccess), r.DagID)
			}
		}
	}
}
