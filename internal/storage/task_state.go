package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// The task state store (ADR 0124, #2854): JSON values a task keeps across its
// retries, scoped to its task instance row and wiped when it is cleared.

// GetTaskState reads one unexpired key of the task instance the credential
// names. found is false when the key is absent or expired.
func (s *ExecutionStore) GetTaskState(ctx context.Context, id auth.AgentIdentity, key string) (value []byte, found bool, err error) {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return nil, false, err
	}
	row, err := s.q.GetTaskState(ctx, queries.GetTaskStateParams{TenantID: tid, DagRunID: rid, TaskID: id.TaskID, Key: key})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("reading task state: %w", err)
	}
	return row.Value, true, nil
}

// SetTaskState writes one key for the live attempt the credential names.
// expiresAt nil never expires.
func (s *ExecutionStore) SetTaskState(ctx context.Context, id auth.AgentIdentity, key string, value []byte, expiresAt *time.Time) error {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return err
	}
	var exp pgtype.Timestamptz
	if expiresAt != nil {
		exp = pgtype.Timestamptz{Time: *expiresAt, Valid: true}
	}
	n, err := s.q.SetTaskStateIfLive(ctx, queries.SetTaskStateIfLiveParams{
		Key: key, Value: value, ExpiresAt: exp,
		TenantID: tid, DagRunID: rid, TaskID: id.TaskID,
		TryNumber: toInt32(id.TryNumber), AttemptEpoch: attemptEpochArg(id),
		MaxKeys: domain.TaskStateMaxKeys,
	})
	if err != nil {
		return fmt.Errorf("writing task state: %w", err)
	}
	if n > 0 {
		return nil
	}
	return s.notWritten(ctx, id, domain.ErrTaskStateFull)
}

// DeleteTaskState deletes one key for the live attempt the credential names.
// A missing key is not an error.
func (s *ExecutionStore) DeleteTaskState(ctx context.Context, id auth.AgentIdentity, key string) error {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return err
	}
	n, err := s.q.DeleteTaskStateKeyIfLive(ctx, queries.DeleteTaskStateKeyIfLiveParams{
		Key: key, TenantID: tid, DagRunID: rid, TaskID: id.TaskID,
		TryNumber: toInt32(id.TryNumber), AttemptEpoch: attemptEpochArg(id),
	})
	if err != nil {
		return fmt.Errorf("deleting task state: %w", err)
	}
	if n > 0 {
		return nil
	}
	return s.notWritten(ctx, id, nil)
}

// ClearTaskState deletes every key for the live attempt the credential names.
func (s *ExecutionStore) ClearTaskState(ctx context.Context, id auth.AgentIdentity) error {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return err
	}
	n, err := s.q.ClearTaskStateIfLive(ctx, queries.ClearTaskStateIfLiveParams{
		TenantID: tid, DagRunID: rid, TaskID: id.TaskID,
		TryNumber: toInt32(id.TryNumber), AttemptEpoch: attemptEpochArg(id),
	})
	if err != nil {
		return fmt.Errorf("clearing task state: %w", err)
	}
	if n > 0 {
		return nil
	}
	return s.notWritten(ctx, id, nil)
}

// notWritten explains a write that changed no row: the attempt is not live,
// or else live is returned (nil for a delete of a missing key).
func (s *ExecutionStore) notWritten(ctx context.Context, id auth.AgentIdentity, live error) error {
	ok, err := s.IsTaskInstanceLive(ctx, id)
	if err != nil {
		return fmt.Errorf("checking the attempt after a task state write: %w", err)
	}
	if !ok {
		return domain.ErrTaskStateNotLive
	}
	return live
}

// TaskStateRepo serves the task state store to the REST API, by the names
// the API carries, and purges expired keys.
type TaskStateRepo struct {
	q *queries.Queries
}

// NewTaskStateRepo builds a TaskStateRepo over the given Postgres connection.
func NewTaskStateRepo(pg *Postgres) *TaskStateRepo { return &TaskStateRepo{q: pg.Queries} }

// ListTaskState returns every unexpired key of the task instance, by key.
func (r *TaskStateRepo) ListTaskState(ctx context.Context, tenant, dagID, runID, taskID string) ([]domain.TaskStateEntry, error) {
	rows, err := r.q.ListTaskState(ctx, queries.ListTaskStateParams{Tenant: tenant, DagID: dagID, RunID: runID, TaskID: taskID})
	if err != nil {
		return nil, fmt.Errorf("listing task state: %w", err)
	}
	out := make([]domain.TaskStateEntry, 0, len(rows))
	for _, row := range rows {
		e := domain.TaskStateEntry{Key: row.Key, Value: row.Value, UpdatedAt: row.UpdatedAt.Time}
		if row.ExpiresAt.Valid {
			t := row.ExpiresAt.Time
			e.ExpiresAt = &t
		}
		out = append(out, e)
	}
	return out, nil
}

// DeleteTaskState deletes one key of the task instance, or all of them when
// key is nil, and returns how many it deleted.
func (r *TaskStateRepo) DeleteTaskState(ctx context.Context, tenant, dagID, runID, taskID string, key *string) (int64, error) {
	n, err := r.q.DeleteTaskStateByName(ctx, queries.DeleteTaskStateByNameParams{Tenant: tenant, DagID: dagID, RunID: runID, TaskID: taskID, Key: key})
	if err != nil {
		return 0, fmt.Errorf("deleting task state: %w", err)
	}
	return n, nil
}

// PurgeExpired deletes the keys past their retention, for the cleanup.
func (r *TaskStateRepo) PurgeExpired(ctx context.Context) error {
	if _, err := r.q.DeleteExpiredTaskState(ctx); err != nil {
		return fmt.Errorf("purging expired task state: %w", err)
	}
	return nil
}
