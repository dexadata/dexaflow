package execution

import "context"

// ProvisionalInfraFailure is one infra mark (agent_lost, pod_lost,
// dispatch_lost) the reconciler has not confirmed yet (ADR 0052 amendment,
// part 2), with the attempt it names.
type ProvisionalInfraFailure struct {
	TaskInstanceID string
	DagRunID       string
	TaskID         string
	TryNumber      int
	AttemptEpoch   int
	// WarmWorkerID is the pod name of the warm worker the attempt was bound
	// to, empty for a dedicated attempt. A warm-bound mark waits for that
	// worker's evidence before it is confirmed (ADR 0116).
	WarmWorkerID string
	// WarmWorkerIdentity is the authenticated identity of the stream that
	// bound the attempt, empty when it was bound without one. Only that
	// identity's heartbeats on that pod count as the worker's evidence.
	WarmWorkerIdentity string
}

// Attempt is the execution the mark names, for matching its pods.
func (p ProvisionalInfraFailure) Attempt() Attempt {
	return Attempt{RunID: p.DagRunID, TaskID: p.TaskID, TryNumber: p.TryNumber, AttemptEpoch: p.AttemptEpoch}
}

// InfraOverride describes a durable SUCCESS settled over a reaper's infra
// mark: the mark it overrode (agent_lost, pod_lost or dispatch_lost) and the
// attempt's log location, for the system line that records it.
type InfraOverride struct {
	Mark     string
	TenantID string
	DagID    string
	DagRunID string
	TaskID   string
}

// InfraOverrideReporter is implemented by an OutcomeReporter that can tell a
// SUCCESS settle that changed no row apart, and settle a durable SUCCESS over
// a provisional infra mark of the same attempt (ADR 0052 amendment, part 1).
// The reconciler uses it when the reporter implements it.
type InfraOverrideReporter interface {
	SucceedTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error)
	SucceedTaskOverInfraMark(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (InfraOverride, bool, error)
}
