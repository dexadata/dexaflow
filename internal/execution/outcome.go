package execution

import (
	"context"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// PendingSettle is what a Pending bound's settle found.
type PendingSettle int

const (
	// PendingSettled means the attempt had not started and is now failed.
	PendingSettled PendingSettle = iota
	// PendingStarted means the same attempt is running, or may be starting
	// (a start committed while the settle ran), so its pod may be its live
	// execution (placed, or its pull succeeded, since the snapshot) and must
	// be left alone.
	PendingStarted
	// PendingGone means the attempt was superseded or settled already; its pod is
	// a leftover the bound may still collect.
	PendingGone
)

// PendingOutcomeReporter fails an attempt only while it has not started
// (scheduled or queued), as infra when infra is set, and reports what it
// found. The reconciler uses it for the Pending bounds when its reporter
// implements it; storage.ExecutionStore does.
type PendingOutcomeReporter interface {
	FailPendingTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string, infra bool) (PendingSettle, error)
}

// OutcomeReporter records a terminal task-instance outcome the reconciler
// recovered from a pod (its durable outcome record, or its phase). Every method is
// guarded by the attempt (try_number and attempt_epoch, from the pod's labels) so
// a stale reconciler acting on a previous attempt's pod never clobbers a live
// retry or re-place (#1130), and is idempotent: a settle on an already-terminal
// or superseded instance is a no-op, not an error.
type OutcomeReporter interface {
	FailTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error
	SucceedTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) error
	RescheduleTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, at time.Time) error
	// FailTaskInfra records the attempt as failed for an infrastructure reason
	// (last_failure_kind 'infra', confirmed at once: the terminal pod is the
	// confirmation), so the planner re-places it on the infra budget instead of
	// spending a task retry (ADR 0051, #1595).
	FailTaskInfra(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error
}

// BranchOutcomeReporter settles a branch task's recovered success with its
// decision, guarded like SucceedTaskIfActive (ADR 0064 D6). A reporter that is
// not one leaves such a success to the reapers rather than settle it without
// its decision.
type BranchOutcomeReporter interface {
	SucceedBranchTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, decision domain.BranchDecision) (bool, error)
}

// SkipOutcomeReporter settles a task whose code skipped itself (#2347) from
// its recovered record, guarded like SucceedTaskIfActive. A reporter that is
// not one leaves such an attempt to the reapers.
type SkipOutcomeReporter interface {
	SkipTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error)
}

// FinalFailureReporter settles a recovered failure whose record is final
// (AirflowFailException, or a sensor's AirflowSensorTimeout) and spends the
// retry budget, guarded like FailTask. A reporter that is not one settles it
// with FailTask, and the task keeps its retries.
type FinalFailureReporter interface {
	FailTaskFinal(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error
}

// AttemptState is what the database holds for one task instance: the attempt
// it is on and whether that attempt may still run (state queued or running).
type AttemptState struct {
	TryNumber    int
	AttemptEpoch int
	Live         bool
}

// RunRef names a run in its tenant, as the pod labels carry them.
type RunRef struct {
	Tenant string
	Run    string
}
