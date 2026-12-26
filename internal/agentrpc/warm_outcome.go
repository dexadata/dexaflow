package agentrpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// AttemptKey names one execution of a task: its run, task, try and the
// attempt epoch of that try (ADR 0051 amendment). A held outcome and its
// acknowledgement are keyed by it (ADR 0116).
type AttemptKey struct {
	RunID        string
	TaskID       string
	TryNumber    int
	AttemptEpoch int
}

// attemptRefKey reads an AttemptRef off the wire; ok is false when it names
// no attempt.
func attemptRefKey(ref *agentv1.AttemptRef) (AttemptKey, bool) {
	k := AttemptKey{
		RunID: ref.GetDagRunId(), TaskID: ref.GetTaskId(),
		TryNumber: int(ref.GetTryNumber()), AttemptEpoch: int(ref.GetAttemptEpoch()),
	}
	return k, k.RunID != "" && k.TaskID != "" && k.TryNumber > 0
}

// ref is k on the wire.
func (k AttemptKey) ref() *agentv1.AttemptRef {
	return &agentv1.AttemptRef{
		DagRunId: k.RunID, TaskId: k.TaskID,
		TryNumber: int32(k.TryNumber), AttemptEpoch: int64(k.AttemptEpoch), //nolint:gosec // G115: read off the wire as these widths
	}
}

// WarmOutcome is a terminal outcome a warm worker held because its report did
// not land, with the identity of the stream it arrived on (ADR 0116, section
// 5): the token's tenant, WorkerID and pool, and the pod name the stream
// registered with. The store applies it only when all of them match the
// attempt's binding.
type WarmOutcome struct {
	Attempt      AttemptKey
	TenantID     string
	WorkerID     string
	PodName      string
	DagVersionID string
	// State is domain.TaskStateSuccess or domain.TaskStateFailed.
	State        domain.TaskState
	ExitCode     int
	ErrorMessage string
	// Branch is the decision of a branch task's SUCCESS, nil otherwise.
	Branch *domain.BranchDecision
	// Final marks a FAILED whose task asked to fail without a retry, so the
	// write spends the retry budget (FinalFailureReporter).
	Final bool
	// Judge, when set, is what the store runs on the outcome once the row
	// passed every guard and before it writes: it judges a branch task's
	// decision against the task's spec, as ReportState does. An error
	// wrapping ErrWarmOutcomeGone drops the outcome; any other is a store
	// error.
	Judge func(context.Context, WarmOutcome) (WarmOutcome, error)
}

// ErrWarmOutcomeGone is what a WarmOutcome's Judge answers when the task the
// outcome names is no longer in its run's spec: the outcome can never be
// applied, so it is dropped rather than left not settled.
var ErrWarmOutcomeGone = errors.New("the held outcome's task is no longer in its run's spec")

// WarmOutcomeResult is what applying a held outcome did, when the store
// answered.
type WarmOutcomeResult int

const (
	// WarmOutcomeApplied means the attempt is settled with the outcome: this
	// write, or an earlier copy or the report itself, landed.
	WarmOutcomeApplied WarmOutcomeResult = iota + 1
	// WarmOutcomeDropped means a guard refused it or the attempt moved on (a
	// user's mark, a confirmed re-place, a later epoch).
	WarmOutcomeDropped
)

// WarmOutcomeStore applies a held warm outcome with the attempt's guards
// (ADR 0116, section 5). Every production store implements it; with a store
// that does not, held outcomes are left alone and their infra marks are
// confirmed as before.
type WarmOutcomeStore interface {
	ApplyWarmOutcome(ctx context.Context, o WarmOutcome) (WarmOutcomeResult, error)
}

// maxOutcomeReasonBytes caps a held outcome's failure reason (ADR 0116,
// section 2). The worker cuts it; the control plane cuts it again.
const maxOutcomeReasonBytes = 4 << 10

// maxHeldOutcomes is the most outcomes a worker holds (ADR 0116, section 2);
// a heartbeat carrying more has the rest ignored.
const maxHeldOutcomes = 16

// outcomeAckQueue is how many acknowledgements wait for the stream. A worker
// holds at most maxHeldOutcomes, and each heartbeat produces at most one
// acknowledgement for each, so the queue fills only when the stream is not
// being sent on; a dropped acknowledgement is answered again on the next
// heartbeat.
const outcomeAckQueue = 4 * maxHeldOutcomes

// heldOutcomes reads a heartbeat's pending outcomes, keeping only those that
// name an attempt and end in SUCCESS or FAILED, at most maxHeldOutcomes.
func heldOutcomes(reg *agentv1.WorkerRegister) []WarmOutcome {
	var out []WarmOutcome
	for _, p := range reg.GetPendingOutcomes() {
		if len(out) == maxHeldOutcomes {
			break
		}
		key, ok := attemptRefKey(p.GetAttempt())
		if !ok {
			continue
		}
		var state domain.TaskState
		switch p.GetState() {
		case agentv1.TaskState_TASK_STATE_SUCCESS:
			state = domain.TaskStateSuccess
		case agentv1.TaskState_TASK_STATE_FAILED:
			state = domain.TaskStateFailed
		default:
			continue
		}
		out = append(out, WarmOutcome{
			Attempt: key, State: state, ExitCode: int(p.GetExitCode()),
			ErrorMessage: cutReason(p.GetErrorMessage()),
			Final:        state == domain.TaskStateFailed && p.GetFinal(),
		})
		if b := p.GetBranch(); b != nil {
			out[len(out)-1].Branch = &domain.BranchDecision{FollowTaskIDs: b.GetFollowTaskIds(), ShortCircuitFalsy: b.GetShortCircuitFalsy()}
		}
	}
	return out
}

// cutReason cuts a failure reason to maxOutcomeReasonBytes.
func cutReason(s string) string {
	if len(s) <= maxOutcomeReasonBytes {
		return s
	}
	return s[:maxOutcomeReasonBytes]
}

// outcomeApplier applies one worker's held outcomes off the stream's receive
// loop (ADR 0116, section 5): each write runs on its own goroutine, at most
// one per attempt, and a copy of an outcome whose write is in flight is
// ignored. The acknowledgement goes on the worker's own queue once the write
// committed or a guard refused it; a store error sends a not-settled notice.
type outcomeApplier struct {
	ctx   context.Context
	apply func(context.Context, WarmOutcome) (WarmOutcomeResult, error)
	acks  chan<- *agentv1.WorkAssignment

	mu       sync.Mutex
	inflight map[AttemptKey]bool
	wg       sync.WaitGroup
}

// newOutcomeApplier builds the applier of one stream: writes run on ctx (the
// stream's), and acknowledgements go to acks.
func newOutcomeApplier(ctx context.Context, apply func(context.Context, WarmOutcome) (WarmOutcomeResult, error), acks chan<- *agentv1.WorkAssignment) *outcomeApplier {
	return &outcomeApplier{ctx: ctx, apply: apply, acks: acks, inflight: map[AttemptKey]bool{}}
}

// offer starts the write of o unless one for its attempt is in flight.
func (a *outcomeApplier) offer(o WarmOutcome) {
	a.mu.Lock()
	if a.inflight[o.Attempt] {
		a.mu.Unlock()
		return
	}
	a.inflight[o.Attempt] = true
	a.mu.Unlock()
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		kind := a.write(o)
		a.mu.Lock()
		delete(a.inflight, o.Attempt)
		a.mu.Unlock()
		a.ack(o.Attempt, kind)
	}()
}

// write applies o and names the acknowledgement it earns.
func (a *outcomeApplier) write(o WarmOutcome) agentv1.OutcomeAckKind {
	res, err := a.apply(a.ctx, o)
	switch {
	case err != nil:
		slog.Warn("applying a warm worker's held outcome failed; the worker keeps it and re-sends it",
			"run", o.Attempt.RunID, "task", o.Attempt.TaskID, "try", o.Attempt.TryNumber,
			"attempt_epoch", o.Attempt.AttemptEpoch, "pod_name", o.PodName, "error", err)
		return agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_NOT_SETTLED
	case res == WarmOutcomeApplied:
		return agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED
	default:
		return agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_DROPPED
	}
}

// ack queues the acknowledgement without blocking: a full queue drops it,
// and the worker's next heartbeat earns another.
func (a *outcomeApplier) ack(k AttemptKey, kind agentv1.OutcomeAckKind) {
	msg := &agentv1.WorkAssignment{OutcomeAcks: []*agentv1.OutcomeAck{{Attempt: k.ref(), Kind: kind}}}
	select {
	case a.acks <- msg:
	default:
		slog.Debug("warm outcome acknowledgement queue full; the next heartbeat answers again",
			"run", k.RunID, "task", k.TaskID)
	}
}

// wait blocks until every write started has finished.
func (a *outcomeApplier) wait() { a.wg.Wait() }

// applyWarmOutcome is the write the applier runs for one held outcome on a
// stream authenticated as id: the store applies it with the stream's
// identity, and a SUCCESS carries the judge that reads the task's spec, which
// the store runs only for a row that passed its guards. A row of another
// tenant, a missing run or a moved-on row is so dropped without the spec
// being read.
func (s *Server) applyWarmOutcome(ctx context.Context, store WarmOutcomeStore, id *auth.AgentIdentity, podName string, o WarmOutcome) (WarmOutcomeResult, error) {
	o.TenantID, o.WorkerID, o.DagVersionID, o.PodName = id.TenantID, id.WorkerID, id.DagVersionID, podName
	if o.State == domain.TaskStateSuccess {
		o.Judge = s.judgeHeldOutcome
	}
	return store.ApplyWarmOutcome(ctx, o)
}

// judgeHeldOutcome judges a held SUCCESS against its task's spec, as
// ReportState judges a report (judgeHeldBranch). A task its run's spec no
// longer declares answers ErrWarmOutcomeGone.
func (s *Server) judgeHeldOutcome(ctx context.Context, o WarmOutcome) (WarmOutcome, error) {
	attempt := auth.AgentIdentity{
		TenantID: o.TenantID, RunID: o.Attempt.RunID, TaskID: o.Attempt.TaskID,
		TryNumber: o.Attempt.TryNumber, AttemptEpoch: o.Attempt.AttemptEpoch, HasAttemptEpoch: true,
	}
	spec, err := s.xcomSpec(ctx, &attempt)
	if errors.Is(err, domain.ErrNotFound) {
		return o, fmt.Errorf("%w: %w", ErrWarmOutcomeGone, err)
	}
	if err != nil {
		return o, err
	}
	s.attemptSpecs.drop(attempt)
	return judgeHeldBranch(spec, o, &attempt), nil
}

// judgeHeldBranch applies judgeBranch to a held SUCCESS: a branch task's
// decision that the spec refuses turns it into the FAILED the report would
// have recorded, and a non-branch task's decision is dropped.
func judgeHeldBranch(spec attemptSpec, o WarmOutcome, id *auth.AgentIdentity) WarmOutcome {
	var reported *agentv1.BranchDecision
	if o.Branch != nil {
		reported = &agentv1.BranchDecision{FollowTaskIds: o.Branch.FollowTaskIDs, ShortCircuitFalsy: o.Branch.ShortCircuitFalsy}
	}
	v := judgeBranch(spec, reported, id)
	switch {
	case v.failure != "":
		o.State, o.ErrorMessage, o.Branch = domain.TaskStateFailed, v.failure, nil
	case v.decision != nil:
		o.Branch = v.decision
	default:
		o.Branch = nil
	}
	return o
}
