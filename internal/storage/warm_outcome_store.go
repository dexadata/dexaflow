package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// overMarkTarget names the attempt an outcome is applied over a provisional
// infra mark of (ADR 0116, section 1): the task instance, the exact try and
// epoch, and the tenant the caller's token belongs to.
type overMarkTarget struct {
	tenant pgtype.UUID
	id     pgtype.UUID
	try    int32
	epoch  int32
}

// overMarkTargetOf is the target of a late report: the token's task
// instance, try and epoch (a token without the epoch claim is read as epoch
// 0, as the report itself reads it). ok is false when the token names no
// task instance, so the report keeps today's stale answer.
func overMarkTargetOf(id auth.AgentIdentity, tenant pgtype.UUID) (overMarkTarget, bool) {
	if id.TaskInstanceID == "" {
		return overMarkTarget{}, false
	}
	ti, err := parseUUID(id.TaskInstanceID)
	if err != nil {
		return overMarkTarget{}, false
	}
	var epoch int32
	if e := attemptEpochArg(id); e != nil {
		epoch = *e
	}
	return overMarkTarget{tenant: tenant, id: ti, try: toInt32(id.TryNumber), epoch: epoch}, true
}

// applyOverInfraMark settles a terminal outcome over an unconfirmed
// provisional infra mark of exactly its own attempt (ADR 0116, section 1): a
// SUCCESS through SucceedTaskInstanceOverInfraMark (its branch variant when
// the outcome carries a decision), a FAILED through
// FailTaskInstanceOverInfraMark, which only a warm-bound attempt admits. It
// reports whether the row changed and, when it did, the mark it overrode.
// Any other state changes nothing.
func (s *ExecutionStore) applyOverInfraMark(ctx context.Context, t overMarkTarget, state domain.TaskState, exitCode int, errMsg string, branch []byte, final bool) (mark string, applied bool, err error) {
	wait := scheduler.InfraConfirmMaxWait.Seconds()
	switch {
	case state == domain.TaskStateSuccess && branch != nil:
		var row queries.SucceedBranchTaskInstanceOverInfraMarkRow
		row, err = s.q.SucceedBranchTaskInstanceOverInfraMark(ctx, queries.SucceedBranchTaskInstanceOverInfraMarkParams{
			BranchDecision: branch, ID: t.id, TryNumber: t.try, AttemptEpoch: t.epoch,
			ConfirmMaxWaitSeconds: wait, TenantID: t.tenant,
		})
		mark = row.Mark
	case state == domain.TaskStateSuccess:
		var row queries.SucceedTaskInstanceOverInfraMarkRow
		row, err = s.q.SucceedTaskInstanceOverInfraMark(ctx, queries.SucceedTaskInstanceOverInfraMarkParams{
			ID: t.id, TryNumber: t.try, AttemptEpoch: t.epoch, ConfirmMaxWaitSeconds: wait, TenantID: t.tenant,
		})
		mark = row.Mark
	case state == domain.TaskStateFailed:
		code := toInt32(exitCode)
		var msg *string
		if errMsg != "" {
			msg = &errMsg
		}
		mark, err = s.q.FailTaskInstanceOverInfraMark(ctx, queries.FailTaskInstanceOverInfraMarkParams{
			ExitCode: &code, ErrorMessage: msg, ID: t.id, TryNumber: t.try, AttemptEpoch: t.epoch,
			ConfirmMaxWaitSeconds: wait, TenantID: t.tenant, Final: final,
		})
	default:
		return "", false, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("settling %s over an infra mark: %w", state, err)
	}
	return mark, true, nil
}

// ApplyWarmOutcome applies an outcome a warm worker held because its report
// did not land (ADR 0116, section 5). It reads the attempt inside the worker
// token's tenant and applies the outcome only when the attempt is bound to
// the pod the stream registered with, under the token's WorkerID and pool, on
// the same try and epoch, and the row is running or carries an unconfirmed
// provisional infra mark of exactly that attempt. Only then does it run the
// outcome's Judge (a branch task's decision against its spec), dropping an
// outcome whose task is gone. A running row takes it as
// its report would have; a marked row through the over-mark writes. A row
// already in the outcome's terminal state for that attempt counts as applied
// (an earlier copy, or the report itself, landed). Anything else is dropped
// and logged. Only a store error is returned, and the worker keeps the
// outcome then. It implements agentrpc.WarmOutcomeStore.
func (s *ExecutionStore) ApplyWarmOutcome(ctx context.Context, o agentrpc.WarmOutcome) (agentrpc.WarmOutcomeResult, error) {
	tenant, terr := parseUUID(o.TenantID)
	run, rerr := parseUUID(o.Attempt.RunID)
	if terr != nil || rerr != nil {
		return dropWarmOutcome(ctx, o, "the outcome names no valid tenant or run")
	}
	row, err := s.q.WarmOutcomeTarget(ctx, queries.WarmOutcomeTargetParams{TenantID: tenant, DagRunID: run, TaskID: o.Attempt.TaskID})
	if errors.Is(err, pgx.ErrNoRows) {
		return dropWarmOutcome(ctx, o, "no such task instance in the token's tenant")
	}
	if err != nil {
		return 0, fmt.Errorf("reading the attempt of a held warm outcome: %w", err)
	}
	if reason := warmOutcomeGuard(row, o); reason != "" {
		return dropWarmOutcome(ctx, o, reason)
	}
	if sameWarmOutcome(row, o) {
		return agentrpc.WarmOutcomeApplied, nil
	}
	if row.State != string(domain.TaskStateRunning) && !provisionallyMarked(row) {
		return dropWarmOutcome(ctx, o, "the attempt moved on to "+row.State)
	}
	if o.Judge != nil {
		judged, jerr := o.Judge(ctx, o)
		if errors.Is(jerr, agentrpc.ErrWarmOutcomeGone) {
			return dropWarmOutcome(ctx, o, "its task is no longer in its run's spec")
		}
		if jerr != nil {
			return 0, fmt.Errorf("judging a held warm outcome: %w", jerr)
		}
		o = judged
	}
	return s.writeWarmOutcome(ctx, o, row)
}

// writeWarmOutcome writes a guarded outcome onto a running or marked row
// through the report's own guarded write, which falls back to the over-mark
// writes (reportState).
func (s *ExecutionStore) writeWarmOutcome(ctx context.Context, o agentrpc.WarmOutcome, row queries.WarmOutcomeTargetRow) (agentrpc.WarmOutcomeResult, error) {
	var branch []byte
	if o.State == domain.TaskStateSuccess && o.Branch != nil {
		raw, err := json.Marshal(*o.Branch)
		if err != nil {
			return dropWarmOutcome(ctx, o, "its branch decision does not encode")
		}
		branch = raw
	}
	id := auth.AgentIdentity{
		TenantID: o.TenantID, TaskInstanceID: uuidToString(row.ID), RunID: o.Attempt.RunID, TaskID: o.Attempt.TaskID,
		TryNumber: o.Attempt.TryNumber, AttemptEpoch: o.Attempt.AttemptEpoch, HasAttemptEpoch: true,
	}
	err := s.reportState(ctx, id, o.State, o.ExitCode, o.ErrorMessage, branch, reportFlags{held: true, final: o.Final})
	if errors.Is(err, agentrpc.ErrStaleReport) {
		return dropWarmOutcome(ctx, o, "the attempt moved on before the write")
	}
	if err != nil {
		return 0, err
	}
	slog.InfoContext(ctx, "applied a warm worker's held outcome",
		"run", o.Attempt.RunID, "task", o.Attempt.TaskID, "try", o.Attempt.TryNumber,
		"attempt_epoch", o.Attempt.AttemptEpoch, "state", o.State, "pod_name", o.PodName)
	return agentrpc.WarmOutcomeApplied, nil
}

// warmOutcomeGuard names why a held outcome may not touch row, or "" when the
// attempt is bound to the outcome's stream and is the outcome's attempt.
func warmOutcomeGuard(row queries.WarmOutcomeTargetRow, o agentrpc.WarmOutcome) string {
	switch {
	case o.PodName == "" || row.WarmWorkerID != o.PodName:
		return "the attempt is not bound to this worker's pod"
	case o.WorkerID == "" || row.WarmWorkerIdentity != o.WorkerID:
		return "the attempt was bound under another worker identity"
	case uuidToString(row.DagVersionID) != o.DagVersionID:
		return "the attempt belongs to another pool"
	case int(row.TryNumber) != o.Attempt.TryNumber || int(row.AttemptEpoch) != o.Attempt.AttemptEpoch:
		return "the task instance is on another try or epoch"
	}
	return ""
}

// provisionallyMarked reports whether row carries an unconfirmed provisional
// infra mark.
func provisionallyMarked(row queries.WarmOutcomeTargetRow) bool {
	return row.State == string(domain.TaskStateFailed) && row.LastFailureKind == "infra" && row.Unconfirmed
}

// sameWarmOutcome reports whether row, already on the outcome's attempt,
// already ended the way the outcome says: an earlier copy, or the report
// itself, landed. An infra mark is never the same as a FAILED outcome, and
// neither is a FAILED row without the outcome's exit code: a user who marked
// the attempt failed wrote none, so the outcome is dropped and logged.
func sameWarmOutcome(row queries.WarmOutcomeTargetRow, o agentrpc.WarmOutcome) bool {
	if row.State != string(o.State) {
		return false
	}
	if o.State == domain.TaskStateSuccess {
		return true
	}
	appFailure := row.LastFailureKind == "" || row.LastFailureKind == failureKindFinal
	return appFailure && row.ExitCode != nil && int(*row.ExitCode) == o.ExitCode
}

// dropWarmOutcome logs a held outcome the control plane drops, and answers
// it as dropped.
func dropWarmOutcome(ctx context.Context, o agentrpc.WarmOutcome, reason string) (agentrpc.WarmOutcomeResult, error) {
	slog.WarnContext(ctx, "dropping a warm worker's held outcome: "+reason,
		"run", o.Attempt.RunID, "task", o.Attempt.TaskID, "try", o.Attempt.TryNumber,
		"attempt_epoch", o.Attempt.AttemptEpoch, "state", o.State, "pod_name", o.PodName)
	return agentrpc.WarmOutcomeDropped, nil
}

// The agent RPC server applies held warm outcomes through this store.
var _ agentrpc.WarmOutcomeStore = (*ExecutionStore)(nil)
