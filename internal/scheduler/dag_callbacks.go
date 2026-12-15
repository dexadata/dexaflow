package scheduler

import (
	"context"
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
