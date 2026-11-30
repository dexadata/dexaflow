package scheduler

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// ExternalWaitStore is the store side of external_wait tasks (ADR 0103,
// #2342). A store without it never defers such a task, so it stays in none.
type ExternalWaitStore interface {
	// DeferExternalWaits moves the listed none tasks of a run to deferred and
	// returns the ids that moved.
	DeferExternalWaits(ctx context.Context, runID string, taskIDs []string) ([]string, error)
	// ExternalWaitTargets reads, in one round trip, what each waiter looks
	// at. The result is indexed like waiters.
	ExternalWaitTargets(ctx context.Context, waiters []ExternalWaiter) ([]ExternalTarget, error)
	// PollExternalWait sets when a deferred wait is looked at next.
	PollExternalWait(ctx context.Context, runID, taskID string, next time.Time) error
	// SettleExternalWait ends a deferred wait in state to. final spends the
	// retry budget, for a verdict no retry can change (a timeout).
	SettleExternalWait(ctx context.Context, runID, taskID string, to domain.TaskState, reason string, final bool) (bool, error)
}

// ExternalWaiter is one deferred external_wait task and the run it targets.
type ExternalWaiter struct {
	RunID    string
	TaskID   string
	TenantID string
	// DagID and LogicalDate name the target run (ADR 0103 item 2).
	DagID       string
	LogicalDate time.Time
	// TaskIDs are the target tasks; empty means the whole run.
	TaskIDs []string
	// CheckExistence asks for the target DAG's current task ids.
	CheckExistence bool
}

// ExternalTarget is what the store found for one waiter.
type ExternalTarget struct {
	// WaitingSince is when the waiter first deferred; nil when unknown.
	WaitingSince *time.Time
	// DagExists reports that the target DAG exists, and is active, in the
	// waiter's tenant.
	DagExists bool
	// RunFound reports a target run; RunState and TaskStates are its states.
	RunFound   bool
	RunState   domain.DagRunState
	TaskStates map[string]domain.TaskState
	// CurrentTaskIDs are the task ids of the target DAG's current version,
	// read only when the waiter checks existence.
	CurrentTaskIDs []string
}

// externalVerdict is the decision for one waiter: settle in To, or look again
// at Next.
type externalVerdict struct {
	To     domain.TaskState
	Reason string
	Final  bool
	Next   time.Time
}

// decideExternalWait applies ExternalTaskSensor's rule (ADR 0103 item 2) to
// what the store found. Existence first (check_existence), then the failed
// and skipped states (any target in one), then the allowed states (every
// target in one), then the timeout; otherwise look again after poke_interval.
func decideExternalWait(w *domain.ExternalWaitSpec, target ExternalTarget, now time.Time) externalVerdict {
	what := describeTarget(w)
	if w.CheckExistence {
		if !target.DagExists {
			return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the DAG %s does not exist", w.ExternalDagID)}
		}
		for _, id := range w.ExternalTaskIDs {
			if !slices.Contains(target.CurrentTaskIDs, id) {
				return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the task %s does not exist in the DAG %s", id, w.ExternalDagID)}
			}
		}
	}
	if target.RunFound {
		states := targetStates(w, target)
		if anyIn(states, w.FailedStates) {
			return externalVerdict{To: domain.TaskStateFailed, Reason: what + " reached a failed state"}
		}
		if anyIn(states, w.SkippedStates) {
			return externalVerdict{To: domain.TaskStateSkipped, Reason: what + " reached a skipped state"}
		}
		if len(states) > 0 && allIn(states, w.Allowed()) {
			return externalVerdict{To: domain.TaskStateSuccess}
		}
	}
	if target.WaitingSince != nil && now.Sub(*target.WaitingSince) >= w.Timeout() {
		return externalVerdict{To: domain.TaskStateFailed, Final: true,
			Reason: fmt.Sprintf("timed out after %s waiting for %s", w.Timeout(), what)}
	}
	return externalVerdict{Next: now.Add(w.PokeInterval())}
}

// targetStates lists the states the rule reads: the run's, or each target
// task's (a task with no instance in the run reads none).
func targetStates(w *domain.ExternalWaitSpec, target ExternalTarget) []string {
	if len(w.ExternalTaskIDs) == 0 {
		return []string{string(target.RunState)}
	}
	out := make([]string, len(w.ExternalTaskIDs))
	for i, id := range w.ExternalTaskIDs {
		st, ok := target.TaskStates[id]
		if !ok {
			st = domain.TaskStateNone
		}
		out[i] = string(st)
	}
	return out
}

func anyIn(states, set []string) bool {
	for _, s := range states {
		if slices.Contains(set, s) {
			return true
		}
	}
	return false
}

func allIn(states, set []string) bool {
	for _, s := range states {
		if !slices.Contains(set, s) {
			return false
		}
	}
	return true
}

func describeTarget(w *domain.ExternalWaitSpec) string {
	if len(w.ExternalTaskIDs) == 0 {
		return "the run of " + w.ExternalDagID
	}
	return fmt.Sprintf("%s in %s", strings.Join(w.ExternalTaskIDs, ", "), w.ExternalDagID)
}

// deferExternalWait starts an external wait: none to deferred, evaluated on
// the next pass.
func (s *Scheduler) deferExternalWait(ctx context.Context, run RunState, taskID string) error {
	store, ok := s.store.(ExternalWaitStore)
	if !ok {
		return nil
	}
	moved, err := store.DeferExternalWaits(ctx, run.RunID, []string{taskID})
	if err != nil {
		return fmt.Errorf("deferring %s: %w", taskID, err)
	}
	if len(moved) == 0 {
		s.record(string(domain.TaskStateDeferred) + "_superseded")
		return nil
	}
	s.record(string(domain.TaskStateDeferred))
	if s.recorder != nil {
		s.recorder.RecordTaskTransition(string(domain.TaskStateNone), string(domain.TaskStateDeferred), run.DagID)
	}
	return nil
}

// externalWaiters lists the deferred external waits of the snapshot that are
// due: those whose next look has come, and those whose target run is active in
// this snapshot, so a wait ends on the tick after its target settles instead
// of after a full poke_interval (ADR 0103 item 3).
func externalWaiters(runs []RunState, now time.Time) []ExternalWaiter {
	active := make(map[string]bool, len(runs))
	for i := range runs {
		active[targetKey(runs[i].TenantID, runs[i].DagID, runs[i].LogicalDate)] = true
	}
	var out []ExternalWaiter
	for i := range runs {
		r := &runs[i]
		for _, t := range r.Tasks {
			if t.Type != domain.TaskTypeExternalWait || t.ExternalWait == nil || r.States[t.TaskID] != domain.TaskStateDeferred {
				continue
			}
			own, err := time.Parse(time.RFC3339Nano, r.LogicalDate)
			if err != nil {
				continue
			}
			target := t.ExternalWait.TargetLogicalDate(own)
			at := r.RescheduleAt[t.TaskID]
			due := at == nil || !now.Before(*at) ||
				active[targetKey(r.TenantID, t.ExternalWait.ExternalDagID, target.UTC().Format(time.RFC3339Nano))]
			if !due {
				continue
			}
			out = append(out, ExternalWaiter{
				RunID: r.RunID, TaskID: t.TaskID, TenantID: r.TenantID,
				DagID: t.ExternalWait.ExternalDagID, LogicalDate: target,
				TaskIDs: t.ExternalWait.ExternalTaskIDs, CheckExistence: t.ExternalWait.CheckExistence,
			})
		}
	}
	return out
}

// targetKey keys a run by tenant, DAG and logical date, the date normalized
// so the snapshot's text and a computed time compare equal.
func targetKey(tenant, dag, logical string) string {
	if t, err := time.Parse(time.RFC3339Nano, logical); err == nil {
		logical = t.UTC().Format(time.RFC3339Nano)
	}
	return tenant + "\x00" + dag + "\x00" + logical
}

// evaluateExternalWaits settles or re-polls every due external wait of the
// snapshot with one read for all of them. A failure is logged and retried on
// the next tick; it never stops the tick.
func (s *Scheduler) evaluateExternalWaits(ctx context.Context, runs []RunState) {
	store, ok := s.store.(ExternalWaitStore)
	if !ok {
		return
	}
	now := s.clock()
	waiters := externalWaiters(runs, now)
	if len(waiters) == 0 {
		return
	}
	targets, err := store.ExternalWaitTargets(ctx, waiters)
	if err != nil {
		s.logger.Warn("could not read the targets of external waits; retrying next tick", "error", err)
		s.record("external_wait_error")
		return
	}
	specs := externalSpecs(runs)
	for i, w := range waiters {
		spec := specs[w.RunID+"\x00"+w.TaskID]
		if spec == nil || i >= len(targets) {
			continue
		}
		v := decideExternalWait(spec, targets[i], now)
		if v.To == "" {
			if err := store.PollExternalWait(ctx, w.RunID, w.TaskID, v.Next); err != nil {
				s.logger.Warn("could not re-poll an external wait", "run", w.RunID, "task", w.TaskID, "error", err)
			}
			continue
		}
		settled, err := store.SettleExternalWait(ctx, w.RunID, w.TaskID, v.To, v.Reason, v.Final)
		if err != nil {
			s.logger.Warn("could not settle an external wait", "run", w.RunID, "task", w.TaskID, "error", err)
			continue
		}
		if !settled {
			s.record("external_wait_superseded")
			continue
		}
		s.record("external_wait_" + string(v.To))
		if s.recorder != nil {
			s.recorder.RecordTaskTransition(string(domain.TaskStateDeferred), string(v.To), w.DagID)
		}
	}
}

func externalSpecs(runs []RunState) map[string]*domain.ExternalWaitSpec {
	out := map[string]*domain.ExternalWaitSpec{}
	for i := range runs {
		for _, t := range runs[i].Tasks {
			if t.ExternalWait != nil {
				out[runs[i].RunID+"\x00"+t.TaskID] = t.ExternalWait
			}
		}
	}
	return out
}
