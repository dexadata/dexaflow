package executor

import "github.com/dexadata/dexaflow/internal/execution"

// The execution contract moved to internal/execution (#2516) so the
// scheduler and the stores do not link the Kubernetes client. These aliases
// keep the old names working for one minor release; new code imports
// internal/execution.

type (
	// PodSecurity is execution.PodSecurity.
	PodSecurity = execution.PodSecurity
	// Request is execution.Request.
	Request = execution.Request
	// Executor is execution.Executor.
	Executor = execution.Executor
	// Disposition is execution.Disposition.
	Disposition = execution.Disposition
	// Attempt is execution.Attempt.
	Attempt = execution.Attempt
	// ReapCursor is execution.ReapCursor.
	ReapCursor = execution.ReapCursor
	// ReapCandidate is execution.ReapCandidate.
	ReapCandidate = execution.ReapCandidate
	// AgentLostCandidate is execution.AgentLostCandidate.
	AgentLostCandidate = execution.AgentLostCandidate
	// PodLostCandidate is execution.PodLostCandidate.
	PodLostCandidate = execution.PodLostCandidate
	// StaleQueuedCandidate is execution.StaleQueuedCandidate.
	StaleQueuedCandidate = execution.StaleQueuedCandidate
	// ProvisionalInfraFailure is execution.ProvisionalInfraFailure.
	ProvisionalInfraFailure = execution.ProvisionalInfraFailure
	// InfraOverride is execution.InfraOverride.
	InfraOverride = execution.InfraOverride
	// InfraOverrideReporter is execution.InfraOverrideReporter.
	InfraOverrideReporter = execution.InfraOverrideReporter
	// PendingSettle is execution.PendingSettle.
	PendingSettle = execution.PendingSettle
	// PendingOutcomeReporter is execution.PendingOutcomeReporter.
	PendingOutcomeReporter = execution.PendingOutcomeReporter
	// OutcomeReporter is execution.OutcomeReporter.
	OutcomeReporter = execution.OutcomeReporter
	// BranchOutcomeReporter is execution.BranchOutcomeReporter.
	BranchOutcomeReporter = execution.BranchOutcomeReporter
	// SkipOutcomeReporter is execution.SkipOutcomeReporter.
	SkipOutcomeReporter = execution.SkipOutcomeReporter
	// FinalFailureReporter is execution.FinalFailureReporter.
	FinalFailureReporter = execution.FinalFailureReporter
	// AttemptState is execution.AttemptState.
	AttemptState = execution.AttemptState
	// RunRef is execution.RunRef.
	RunRef = execution.RunRef
	// HeartbeatFleet is execution.HeartbeatFleet.
	HeartbeatFleet = execution.HeartbeatFleet
	// HeartbeatFleetCounter is execution.HeartbeatFleetCounter.
	HeartbeatFleetCounter = execution.HeartbeatFleetCounter
	// WarmBoundTI is execution.WarmBoundTI.
	WarmBoundTI = execution.WarmBoundTI
	// WarmTarget is execution.WarmTarget.
	WarmTarget = execution.WarmTarget
	// WarmTargetSource is execution.WarmTargetSource.
	WarmTargetSource = execution.WarmTargetSource
	// BusyWarmWorkerSource is execution.BusyWarmWorkerSource.
	BusyWarmWorkerSource = execution.BusyWarmWorkerSource
)

const (
	// Dispatched is execution.Dispatched.
	Dispatched = execution.Dispatched
	// Backpressure is execution.Backpressure.
	Backpressure = execution.Backpressure
	// Rejected is execution.Rejected.
	Rejected = execution.Rejected
	// Deferred is execution.Deferred.
	Deferred = execution.Deferred
	// Refused is execution.Refused.
	Refused = execution.Refused
	// Unavailable is execution.Unavailable.
	Unavailable = execution.Unavailable

	// PendingSettled is execution.PendingSettled.
	PendingSettled = execution.PendingSettled
	// PendingStarted is execution.PendingStarted.
	PendingStarted = execution.PendingStarted
	// PendingGone is execution.PendingGone.
	PendingGone = execution.PendingGone

	// ReapPageSize is execution.ReapPageSize.
	ReapPageSize = execution.ReapPageSize
)

// StagingClaimName is execution.StagingClaimName.
func StagingClaimName(dagID, runID string) string { return execution.StagingClaimName(dagID, runID) }

// SanitizeLabel is execution.SanitizeLabel.
func SanitizeLabel(s string) string { return execution.SanitizeLabel(s) }
