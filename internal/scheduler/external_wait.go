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
	// PollExternalWaits sets, in one write, when each deferred wait is looked
	// at next. A wait whose attempt epoch moved is left alone.
	PollExternalWaits(ctx context.Context, polls []ExternalWaitPoll) error
	// SettleExternalWait ends a deferred wait of attempt epoch in state to.
	// final spends the retry budget, for a verdict no retry can change (a
	// timeout). It reports false when a clear or a mark came first.
	SettleExternalWait(ctx context.Context, runID, taskID string, epoch int32, to domain.TaskState, reason string, final bool) (bool, error)
}

// ExternalWaitPoll is one deferred wait to look at again at Next.
type ExternalWaitPoll struct {
	RunID  string
	TaskID string
	Epoch  int32
	Next   time.Time
}

// Caps on the external waits one tick evaluates (security review of #2342).
// The waiters left over stay due and go first on the next tick, so a tenant
// with many waits slows its own waits, not the tick.
const (
	maxExternalWaitsPerTick   = 1000
	maxExternalWaitsPerTenant = 200
)

// ExternalWaiter is one deferred external_wait task and the run it targets.
type ExternalWaiter struct {
	RunID    string
	TaskID   string
	TenantID string
	// OwnDagID is the DAG of the waiting run, the label of its metrics.
	OwnDagID string
	// DagID and LogicalDate name the target run (ADR 0103 item 2).
	DagID       string
	LogicalDate time.Time
	// TaskIDs are the target tasks; empty means the whole run.
	TaskIDs []string
	// CheckExistence asks for the target DAG's current task ids.
	CheckExistence bool
	// Woken marks a waiter due only because the snapshot shows its target
	// settled; one the store finds not met is not re-polled, so its own
	// poke_interval schedule stands.
	Woken bool
	// dueAt orders the waiters when a cap holds some back: oldest first.
	dueAt time.Time
}

// ExternalTarget is what the store found for one waiter.
type ExternalTarget struct {
	// AttemptEpoch is the waiter's attempt epoch as read, the fence of the
	// write that follows.
	AttemptEpoch int32
	// ExistenceChecked reports that this read checked check_existence: only
	// the first look of a wait does.
	ExistenceChecked bool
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
	if w.CheckExistence && target.ExistenceChecked {
		if !target.DagExists {
			return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the DAG %s does not exist", w.ExternalDagID)}
		}
		for _, id := range w.ExternalTaskIDs {
			if !slices.Contains(target.CurrentTaskIDs, id) {
				return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the task %s does not exist in the DAG %s", truncateID(id), w.ExternalDagID)}
			}
		}
	}
	if target.RunFound {
		if to := ruleOutcome(w, targetStates(w, target.RunState, target.TaskStates)); to != "" {
			v := externalVerdict{To: to}
			if to != domain.TaskStateSuccess {
				v.Reason = fmt.Sprintf("%s reached a %s state", what, to)
			}
			return v
		}
	}
	if target.WaitingSince != nil && now.Sub(*target.WaitingSince) >= w.Timeout() {
		return externalVerdict{To: domain.TaskStateFailed, Final: true,
			Reason: fmt.Sprintf("timed out after %s waiting for %s", w.Timeout(), what)}
	}
	return externalVerdict{Next: now.Add(w.PokeInterval())}
}

// ruleOutcome is the state the target's states settle the wait in: failed
// when any is a failed state, skipped when any is a skipped state, success
// when every one is allowed; empty while none of these holds.
func ruleOutcome(w *domain.ExternalWaitSpec, states []string) domain.TaskState {
	switch {
	case anyIn(states, w.FailedStates):
		return domain.TaskStateFailed
	case anyIn(states, w.SkippedStates):
		return domain.TaskStateSkipped
	case len(states) > 0 && allIn(states, w.Allowed()):
		return domain.TaskStateSuccess
	}
	return ""
}

// targetStates lists the states the rule reads: the run's, or each target
// task's (a task with no instance in the run reads none).
func targetStates(w *domain.ExternalWaitSpec, runState domain.DagRunState, taskStates map[string]domain.TaskState) []string {
	if len(w.ExternalTaskIDs) == 0 {
		return []string{string(runState)}
	}
	out := make([]string, len(w.ExternalTaskIDs))
	for i, id := range w.ExternalTaskIDs {
		st, ok := taskStates[id]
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

// describeTarget names the target in a reason: at most the first
// describedTaskIDs task ids, then how many more, so error_message stays short
// however many tasks the wait names.
func describeTarget(w *domain.ExternalWaitSpec) string {
	if len(w.ExternalTaskIDs) == 0 {
		return "the run of " + w.ExternalDagID
	}
	ids := w.ExternalTaskIDs
	more := ""
	if len(ids) > describedTaskIDs {
		more = fmt.Sprintf(" and %d more", len(ids)-describedTaskIDs)
		ids = ids[:describedTaskIDs]
	}
	named := make([]string, len(ids))
	for i, id := range ids {
		named[i] = truncateID(id)
	}
	return fmt.Sprintf("%s%s in %s", strings.Join(named, ", "), more, w.ExternalDagID)
}

const describedTaskIDs = 5

// truncateID bounds one id in a reason; ids are validated short already, so
// this only guards the message.
func truncateID(id string) string {
	const maxID = 250
	if len(id) > maxID {
		return id[:maxID] + "..."
	}
	return id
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
// due: those whose next look has come, and those whose target run in this
// snapshot already shows the states that settle them, so a wait ends on the
// tick after its target settles instead of after a full poke_interval (ADR
// 0103 item 3). A target that is only active wakes nothing. Waits of a
// suspended tenant are not evaluated. The caps hold back the newest due waits.
func externalWaiters(runs []RunState, now time.Time) []ExternalWaiter {
	byTarget := make(map[string]*RunState, len(runs))
	for i := range runs {
		byTarget[targetKey(runs[i].TenantID, runs[i].DagID, runs[i].LogicalDate)] = &runs[i]
	}
	var out []ExternalWaiter
	for i := range runs {
		r := &runs[i]
		if r.Suspension != "" {
			continue
		}
		for _, t := range r.Tasks {
			if t.Type != domain.TaskTypeExternalWait || t.ExternalWait == nil || r.States[t.TaskID] != domain.TaskStateDeferred {
				continue
			}
			own, err := time.Parse(time.RFC3339Nano, r.LogicalDate)
			if err != nil {
				continue
			}
			target := t.ExternalWait.TargetLogicalDate(own)
			w := ExternalWaiter{
				RunID: r.RunID, TaskID: t.TaskID, TenantID: r.TenantID, OwnDagID: r.DagID,
				DagID: t.ExternalWait.ExternalDagID, LogicalDate: target,
				TaskIDs: t.ExternalWait.ExternalTaskIDs, CheckExistence: t.ExternalWait.CheckExistence,
			}
			at := r.RescheduleAt[t.TaskID]
			switch {
			case at == nil:
				w.dueAt = time.Time{}
			case !now.Before(*at):
				w.dueAt = *at
			case settledInSnapshot(t.ExternalWait, byTarget[targetKey(r.TenantID, t.ExternalWait.ExternalDagID, target.UTC().Format(time.RFC3339Nano))]):
				w.Woken, w.dueAt = true, now
			default:
				continue
			}
			out = append(out, w)
		}
	}
	return capExternalWaiters(out)
}

// settledInSnapshot reports that the snapshot's copy of the target run already
// shows states that settle the wait. A whole-run wait reads the state the run
// finalizes in this tick, since a finished run leaves the next snapshot; the
// store read that follows sees it written, the advance loop having run first.
func settledInSnapshot(w *domain.ExternalWaitSpec, target *RunState) bool {
	if target == nil {
		return false
	}
	runState := target.State
	if len(w.ExternalTaskIDs) == 0 {
		if final, done := FinalizeRun(*target); done {
			runState = final
		}
	}
	return ruleOutcome(w, targetStates(w, runState, target.States)) != ""
}

// capExternalWaiters keeps the oldest due waits within the per-tick and
// per-tenant caps.
func capExternalWaiters(ws []ExternalWaiter) []ExternalWaiter {
	if len(ws) <= maxExternalWaitsPerTenant {
		return ws
	}
	slices.SortStableFunc(ws, func(a, b ExternalWaiter) int { return a.dueAt.Compare(b.dueAt) })
	perTenant := map[string]int{}
	out := ws[:0]
	for _, w := range ws {
		if len(out) == maxExternalWaitsPerTick {
			break
		}
		if perTenant[w.TenantID] == maxExternalWaitsPerTenant {
			continue
		}
		perTenant[w.TenantID]++
		out = append(out, w)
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
// snapshot with one read for all of them and one write for all the re-polls.
// A failure, a panic included, is logged and retried on the next tick; it
// never stops the tick.
func (s *Scheduler) evaluateExternalWaits(ctx context.Context, runs []RunState) {
	store, ok := s.store.(ExternalWaitStore)
	if !ok {
		return
	}
	defer func() {
		if p := recover(); p != nil {
			s.logger.Error("external wait evaluation panicked; retrying next tick", "panic", p)
			s.record("external_wait_error")
		}
	}()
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
	var polls []ExternalWaitPoll
	for i, w := range waiters {
		spec := specs[w.RunID+"\x00"+w.TaskID]
		if spec == nil || i >= len(targets) {
			continue
		}
		v := decideExternalWait(spec, targets[i], now)
		if v.To == "" {
			if !w.Woken {
				polls = append(polls, ExternalWaitPoll{RunID: w.RunID, TaskID: w.TaskID, Epoch: targets[i].AttemptEpoch, Next: v.Next})
			}
			continue
		}
		s.settleExternalWait(ctx, store, w, targets[i].AttemptEpoch, v, "external_wait")
	}
	if len(polls) > 0 {
		if err := store.PollExternalWaits(ctx, polls); err != nil {
			s.logger.Warn("could not re-poll external waits", "count", len(polls), "error", err)
		}
	}
}

// settleExternalWait ends a deferred task the scheduler evaluates; kind
// prefixes its decision metrics (external_wait, trigger_dag_run).
func (s *Scheduler) settleExternalWait(ctx context.Context, store ExternalWaitStore, w ExternalWaiter, epoch int32, v externalVerdict, kind string) {
	settled, err := store.SettleExternalWait(ctx, w.RunID, w.TaskID, epoch, v.To, v.Reason, v.Final)
	if err != nil {
		s.logger.Warn("could not settle a deferred task", "kind", kind, "run", w.RunID, "task", w.TaskID, "error", err)
		return
	}
	if !settled {
		s.record(kind + "_superseded")
		return
	}
	s.record(kind + "_" + string(v.To))
	if s.recorder != nil {
		s.recorder.RecordTaskTransition(string(domain.TaskStateDeferred), string(v.To), w.OwnDagID)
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
