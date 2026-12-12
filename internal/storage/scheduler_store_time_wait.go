package storage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

var _ scheduler.TimeWaitStore = (*SchedulerStore)(nil)

// DeferTimeWait starts a time wait of a run until at (ADR 0103 item 8).
func (s *SchedulerStore) DeferTimeWait(ctx context.Context, runID, taskID string, at time.Time) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	n, err := s.q.DeferTimeWait(ctx, queries.DeferTimeWaitParams{
		DagRunID: rid, TaskID: taskID, RescheduleAt: pgtype.Timestamptz{Time: at, Valid: true}})
	return n > 0, err
}

// EndTimeWait ends the deferred wait whose target is at, spending the retry
// budget.
func (s *SchedulerStore) EndTimeWait(ctx context.Context, runID, taskID string, at time.Time, to domain.TaskState, reason string) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	var msg *string
	if reason != "" {
		msg = &reason
	}
	n, err := s.q.EndTimeWait(ctx, queries.EndTimeWaitParams{
		State: queries.TaskState(to), ErrorMessage: msg, DagRunID: rid, TaskID: taskID,
		RescheduleAt: pgtype.Timestamptz{Time: at, Valid: true}})
	return n > 0, err
}

// SucceedTimeWaits ends the listed deferred waits of a run whose target has
// passed, and returns the ids that moved.
func (s *SchedulerStore) SucceedTimeWaits(ctx context.Context, runID string, taskIDs []string) ([]string, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return nil, err
	}
	return s.q.SucceedTimeWaits(ctx, queries.SucceedTimeWaitsParams{DagRunID: rid, TaskIds: taskIDs})
}
