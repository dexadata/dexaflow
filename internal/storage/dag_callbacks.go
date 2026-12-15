package storage

import (
	"context"
	"fmt"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// WaitingDagCallbacks lists up to limit callback attempts that wait to start
// (ADR 0113), oldest claim first, each with its version's start deadline and
// the synthetic spec the dispatcher launches. A version whose spec cannot be
// read keeps the default deadline and an empty spec, which the dispatcher
// refuses, so the attempt fails instead of waiting forever.
func (s *SchedulerStore) WaitingDagCallbacks(ctx context.Context, limit int) ([]scheduler.DagCallbackAttempt, error) {
	rows, err := s.q.ListWaitingDagCallbacks(ctx, toInt32(limit))
	if err != nil {
		return nil, fmt.Errorf("listing waiting callbacks: %w", err)
	}
	out := make([]scheduler.DagCallbackAttempt, 0, len(rows))
	for _, row := range rows {
		cb := scheduler.DagCallbackAttempt{
			RunID:            uuidToString(row.DagRunID),
			TenantID:         uuidToString(row.TenantID),
			DagID:            row.DagID,
			DagVersionID:     uuidToString(row.DagVersionID),
			State:            domain.TaskState(row.State),
			TryNumber:        int(row.TryNumber),
			DispatchAttempts: int(row.DispatchAttempts),
			NextDispatchAt:   timePtr(row.NextDispatchAt),
			ClaimedAt:        row.CallbackClaimedAt.Time,
			StartWithin:      domain.DefaultCallbackStartWithin,
			Suspension:       domain.SuspensionMode(row.SuspensionMode),
			Task:             domain.TaskSpec{TaskID: domain.DagCallbackTaskID, Type: domain.TaskTypeDagCallback},
		}
		if _, spec, serr := s.specs.get(ctx, s.q, row.DagVersionID); serr == nil {
			cb.StartWithin = spec.CallbackStartWithin()
			cb.Task = spec.CallbackTask()
		}
		out = append(out, cb)
	}
	return out, nil
}

// FailDagCallbackNotStarted fails a callback attempt past its start deadline
// with reason, guarded to the try the caller read and to the states before a
// start, inside the attempt's tenant (ADR 0113). It reports whether it failed
// the attempt.
func (s *SchedulerStore) FailDagCallbackNotStarted(ctx context.Context, cb scheduler.DagCallbackAttempt, reason string) (bool, error) {
	rid, err := parseUUID(cb.RunID)
	if err != nil {
		return false, err
	}
	tid, err := parseUUID(cb.TenantID)
	if err != nil {
		return false, err
	}
	n, err := s.q.FailDagCallbackNotStarted(ctx, queries.FailDagCallbackNotStartedParams{
		TenantID: tid, DagRunID: rid, TryNumber: toInt32(cb.TryNumber), Reason: reason,
	})
	if err != nil {
		return false, fmt.Errorf("failing a callback past its start deadline: %w", err)
	}
	return n > 0, nil
}

// parkDagCallback parks the run's callback attempt inside a transaction that
// re-opens the run (ADR 0113, section 7).
func parkDagCallback(ctx context.Context, q *queries.Queries, run queries.DagRun) error {
	if _, err := q.ParkDagCallback(ctx, queries.ParkDagCallbackParams{TenantID: run.TenantID, DagRunID: run.ID}); err != nil {
		return fmt.Errorf("parking the run's callback attempt: %w", err)
	}
	return nil
}
