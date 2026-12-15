package scheduler

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// RunSettle is one write of a run's state by the leader: from the state the
// tick read to the next one, inside the run's tenant. ClaimCallback asks the
// same statement to claim the run's DAG-level callback and create its
// callback attempt (ADR 0113, section 2).
type RunSettle struct {
	RunID    string
	TenantID string
	From     domain.DagRunState
	To       domain.DagRunState
	// ClaimCallback is set only when the run settles in success or failed, its
	// version declares the matching callback and the capability gate is open.
	ClaimCallback bool
}

// DagCallbackAttempt is a callback attempt that waits to start (ADR 0113):
// a row of the dispatch page, which the settled-run dispatch step dispatches,
// or of the deadline sweep, which it fails.
type DagCallbackAttempt struct {
	RunID        string
	TenantID     string
	DagID        string
	DagVersionID string
	State        domain.TaskState
	TryNumber    int
	// DispatchAttempts and NextDispatchAt back a failed dispatch off as for a
	// task (ADR 0031 Amendment A).
	DispatchAttempts int
	NextDispatchAt   *time.Time
	// ClaimedAt is when the settle claimed the callback, zero when the run
	// has no claim time; StartWithin is the DAG's callbacks.start_within.
	ClaimedAt   time.Time
	StartWithin time.Duration
	// Suspension is the tenant's suspension mode, empty when it is not
	// suspended. The dispatch page holds no suspended tenant's callback; the
	// step still holds one it is handed.
	Suspension domain.SuspensionMode
	// Task is the synthetic spec the dispatcher launches (DAGSpec.CallbackTask).
	Task domain.TaskSpec
}

// ClaimedRun is a settled run whose callback is claimed, by its id and tenant.
type ClaimedRun struct {
	RunID    string
	TenantID string
}

// DagCallbackStore is what the scheduler reads and writes for callback
// attempts. internal/storage implements it. Each read is bounded and judges
// time by the database's clock.
type DagCallbackStore interface {
	// DispatchableDagCallbacks lists up to limit callback attempts that can
	// start now: scheduled, of a tenant that is not suspended, past their
	// dispatch backoff, oldest claim first.
	DispatchableDagCallbacks(ctx context.Context, limit int) ([]DagCallbackAttempt, error)
	// DagCallbacksPastStartDeadline lists up to limit callback attempts in
	// none, scheduled or queued that waited past their start deadline since
	// their claim. A run with no claim time is never listed.
	DagCallbacksPastStartDeadline(ctx context.Context, limit int) ([]DagCallbackAttempt, error)
	// FailDagCallbackNotStarted fails cb with reason when it is still waiting
	// on the try the caller read, and reports whether it did.
	FailDagCallbackNotStarted(ctx context.Context, cb DagCallbackAttempt, reason string) (bool, error)
	// ClaimedRunsWithoutCallback lists up to limit recently settled runs whose
	// callback is claimed and that have no live callback attempt.
	ClaimedRunsWithoutCallback(ctx context.Context, limit int) ([]ClaimedRun, error)
}

// CallbackGate reports whether every control plane replica seen recently
// handles callback attempts (ADR 0113, section 6). Until it does, runs settle
// with no callback.
type CallbackGate interface {
	CallbacksEnabled(ctx context.Context) (bool, error)
}

// maxDagCallbacksPerTick bounds each of the tick's callback reads, the
// dispatch page and the deadline sweep, as maxCatchupSlotsPerTick bounds run
// creation: the rest wait for the next tick.
const maxDagCallbacksPerTick = 100

// CallbackInvariantEvery is how often the dispatch step checks that every
// claimed run has its callback attempt (ADR 0113, section 2).
const CallbackInvariantEvery = 5 * time.Minute

// callbackInvariantEvery is CallbackInvariantEvery, for this package's tests.
const callbackInvariantEvery = CallbackInvariantEvery

// SetDagCallbacks wires DAG-level callbacks (ADR 0113): store lists and fails
// callback attempts, gate says whether every replica handles them. Unset, the
// default, a settle claims no callback and the tick dispatches none.
func (s *Scheduler) SetDagCallbacks(store DagCallbackStore, gate CallbackGate) {
	s.callbackStore, s.callbackGate = store, gate
}

// callbackKind is the DAG-level callback a run settled in state runs, "" for
// a state that runs none.
func callbackKind(state domain.DagRunState) string {
	switch state {
	case domain.DagRunStateFailed:
		return domain.DagCallbackOnFailure
	case domain.DagRunStateSuccess:
		return domain.DagCallbackOnSuccess
	case domain.DagRunStateQueued, domain.DagRunStateRunning:
		return ""
	}
	return ""
}

// claimsCallback reports whether the settle of run in state claims its
// DAG-level callback: callbacks are wired, the run's version declares the
// callback of that state, and the capability gate is open.
func (s *Scheduler) claimsCallback(ctx context.Context, run RunState, state domain.DagRunState) bool {
	if s.callbackStore == nil || s.callbackGate == nil {
		return false
	}
	kind := callbackKind(state)
	if kind == "" || !slices.Contains(run.DagCallbacks, kind) {
		return false
	}
	return s.callbacksOpen(ctx)
}

// callbacksOpen reads the capability gate once a tick. A gate that cannot be
// read is closed: the run settles with no callback, which is what a run of
// the previous release gets.
func (s *Scheduler) callbacksOpen(ctx context.Context) bool {
	if s.gateRead {
		return s.gateOpen
	}
	s.gateRead = true
	open, err := s.callbackGate.CallbacksEnabled(ctx)
	if err != nil {
		s.logger.Warn("reading the callback capability gate; settling with no callback this tick", "error", err)
		open = false
	}
	s.gateOpen = open
	return open
}

// stepDagCallbacks is the settled-run dispatch step (ADR 0113): it fails the
// callback attempts past their start deadline, dispatches the ones that can
// start now, and on an interval checks that every claimed run has its
// attempt. Planning dispatches only the task instances of running runs, so a
// callback attempt, which belongs to a settled run, starts here. The deadline
// sweep and the dispatch page are separate bounded reads, so callbacks that
// cannot start never hold back the ones that can.
func (s *Scheduler) stepDagCallbacks(ctx context.Context) {
	if s.callbackStore == nil {
		return
	}
	s.failLateDagCallbacks(ctx)
	page, err := s.callbackStore.DispatchableDagCallbacks(ctx, maxDagCallbacksPerTick)
	if err != nil {
		s.logger.Error("listing dispatchable callbacks", "error", err)
	} else {
		now := s.clock()
		for _, cb := range page {
			s.dispatchDagCallback(ctx, cb, now)
		}
	}
	s.checkClaimedRuns(ctx)
}

// failLateDagCallbacks fails every callback attempt the deadline sweep lists.
func (s *Scheduler) failLateDagCallbacks(ctx context.Context) {
	late, err := s.callbackStore.DagCallbacksPastStartDeadline(ctx, maxDagCallbacksPerTick)
	if err != nil {
		s.logger.Error("listing callbacks past their start deadline", "error", err)
		return
	}
	for _, cb := range late {
		reason := "the callback did not start within " + shortDuration(cb.StartWithin)
		if _, err := s.callbackStore.FailDagCallbackNotStarted(ctx, cb, reason); err != nil {
			s.logger.Error("failing a callback past its start deadline", "run", cb.RunID, "error", err)
		}
	}
}

// checkClaimedRuns logs each recently settled run whose callback is claimed
// and has no attempt, at most once every CallbackInvariantEvery. The settle
// writes the two in one statement, so a line here means something else
// broke the pair: nothing runs that run's callback.
func (s *Scheduler) checkClaimedRuns(ctx context.Context) {
	now := s.clock()
	if !s.invariantCheckedAt.IsZero() && now.Sub(s.invariantCheckedAt) < CallbackInvariantEvery {
		return
	}
	s.invariantCheckedAt = now
	runs, err := s.callbackStore.ClaimedRunsWithoutCallback(ctx, maxDagCallbacksPerTick)
	if err != nil {
		s.logger.Warn("checking claimed runs for their callback attempt", "error", err)
		return
	}
	for _, r := range runs {
		s.logger.Error("claimed run has no callback attempt; its DAG callback will not run",
			"run", r.RunID, "tenant", r.TenantID)
	}
}

// dispatchDagCallback dispatches cb when it is scheduled and its tenant is
// not suspended. The page holds only such rows, past their backoff by the
// database's clock; the checks here keep a row handed in any other state
// from starting. A dispatch failure is handled as for a task; a callback
// attempt has one try, so a failure that fails it is final.
func (s *Scheduler) dispatchDagCallback(ctx context.Context, cb DagCallbackAttempt, now time.Time) {
	taskID := domain.DagCallbackTaskID
	if cb.State != domain.TaskStateScheduled {
		return
	}
	run := RunState{
		RunID: cb.RunID, TenantID: cb.TenantID, DagID: cb.DagID, DagVersionID: cb.DagVersionID,
		State: domain.DagRunStateSuccess, Suspension: cb.Suspension, Now: now,
		States:           map[string]domain.TaskState{taskID: cb.State},
		NextDispatchAt:   map[string]*time.Time{taskID: cb.NextDispatchAt},
		DispatchAttempts: map[string]int{taskID: cb.DispatchAttempts},
	}
	if s.dispatcher == nil {
		if err := s.store.FailDispatchRefused(ctx, cb.RunID, taskID, "no executor available to run the callback"); err != nil {
			s.logger.Error("failing an undispatchable callback", "run", cb.RunID, "error", err)
		}
		return
	}
	if s.holdDispatch(run) {
		return
	}
	s.tenantDispatches[run.TenantID]++
	disp, err := s.dispatcher.Dispatch(ctx, cb.RunID, cb.DagID, cb.DagVersionID, cb.Task)
	if err != nil {
		_ = s.handleDispatchFailure(ctx, run, taskID, disp, err) //nolint:errcheck // it records the failure and returns nil
		return
	}
	if err := s.recordQueued(ctx, run, taskID); err != nil {
		s.logger.Error("recording a dispatched callback queued", "run", cb.RunID, "error", err)
	}
}

// shortDuration writes d the way dexaflow.yaml does: 30m, 2h, 90s.
func shortDuration(d time.Duration) string {
	switch {
	case d%time.Hour == 0:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	case d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	}
	return d.String()
}
