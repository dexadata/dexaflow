package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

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
func (s *ExecutionStore) applyOverInfraMark(ctx context.Context, t overMarkTarget, state domain.TaskState, exitCode int, errMsg string, branch []byte) (string, bool, error) {
	wait := scheduler.InfraConfirmMaxWait.Seconds()
	var mark string
	var err error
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
			ConfirmMaxWaitSeconds: wait, TenantID: t.tenant,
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
