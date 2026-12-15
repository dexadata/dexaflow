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
// the row the settled-run dispatch step dispatches or fails past its start
// deadline.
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
	// ClaimedAt is when the settle claimed the callback; StartWithin is the
	// DAG's callbacks.start_within.
	ClaimedAt   time.Time
	StartWithin time.Duration
	// Suspension is the tenant's suspension mode, empty when it is not
	// suspended: a suspended tenant's callbacks wait.
	Suspension domain.SuspensionMode
	// Task is the synthetic spec the dispatcher launches (DAGSpec.CallbackTask).
	Task domain.TaskSpec
}

// DagCallbackStore is what the scheduler reads and writes for callback
// attempts. internal/storage implements it.
type DagCallbackStore interface {
	// WaitingDagCallbacks lists up to limit callback attempts in none,
	// scheduled or queued, oldest claim first.
	WaitingDagCallbacks(ctx context.Context, limit int) ([]DagCallbackAttempt, error)
	// FailDagCallbackNotStarted fails cb with reason when it is still waiting
	// on the try the caller read, and reports whether it did.
	FailDagCallbackNotStarted(ctx context.Context, cb DagCallbackAttempt, reason string) (bool, error)
}

// CallbackGate reports whether every control plane replica seen recently
// handles callback attempts (ADR 0113, section 6). Until it does, runs settle
// with no callback.
type CallbackGate interface {
	CallbacksEnabled(ctx context.Context) (bool, error)
}

// maxDagCallbacksPerTick bounds the callback attempts one tick reads, as
// maxCatchupSlotsPerTick bounds run creation: the rest wait for the next tick.
const maxDagCallbacksPerTick = 100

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

// stepDagCallbacks is the settled-run dispatch step (ADR 0113): it dispatches
// the callback attempts waiting in scheduled and fails the ones past their
// start deadline. Planning dispatches only the task instances of running
// runs, so a callback attempt, which belongs to a settled run, starts here.
func (s *Scheduler) stepDagCallbacks(ctx context.Context) {
	if s.callbackStore == nil {
		return
	}
	waiting, err := s.callbackStore.WaitingDagCallbacks(ctx, maxDagCallbacksPerTick)
	if err != nil {
		s.logger.Error("listing waiting callbacks", "error", err)
		return
	}
	now := s.clock()
	for _, cb := range waiting {
		s.stepDagCallback(ctx, cb, now)
	}
}

// stepDagCallback fails cb past its start deadline, or dispatches it when it
// is scheduled, its tenant is not suspended and its dispatch backoff is over.
// A dispatch failure is handled as for a task; a callback attempt has one try,
// so a failure that fails it is final.
func (s *Scheduler) stepDagCallback(ctx context.Context, cb DagCallbackAttempt, now time.Time) {
	taskID := domain.DagCallbackTaskID
	if now.Sub(cb.ClaimedAt) > cb.StartWithin {
		reason := "the callback did not start within " + shortDuration(cb.StartWithin)
		if _, err := s.callbackStore.FailDagCallbackNotStarted(ctx, cb, reason); err != nil {
			s.logger.Error("failing a callback past its start deadline", "run", cb.RunID, "error", err)
		}
		return
	}
	if cb.State != domain.TaskStateScheduled || (cb.NextDispatchAt != nil && now.Before(*cb.NextDispatchAt)) {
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
