package storage

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// DeleteTaskInstance removes one task instance (one map index) of a run, the
// Delete Task Instance action of the UI (#2909). Its attempt history, state
// store and usage rows go with it. When it was the task's last map index in
// the run, the task's XCom goes too, index and stored values.
//
// Airflow deletes the row whatever the run is doing and lets its scheduler
// create a missing task instance again. Here only a finished run (success or
// failed) gives one up, with domain.ErrConflict otherwise: a queued or running
// run that lost a task instance would never schedule that task, nor the tasks
// downstream of it. A clear of the run brings the deleted task back
// (restoreDeletedTaskInstances), as Airflow's does.
func (r *Repository) DeleteTaskInstance(ctx context.Context, tenant, dagID, runID, taskID string, mapIndex int) error {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return err
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning task instance delete tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	run, err := qtx.LockDagRunStateForTaskDelete(ctx, queries.LockDagRunStateForTaskDeleteParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return mapNotFound(err)
	}
	if run.State != queries.DagRunStateSuccess && run.State != queries.DagRunStateFailed {
		return domain.Safef(domain.ErrConflict,
			"the run is %s; a task instance is deleted only from a finished run, so mark the run failed or wait for it to finish, then retry", run.State)
	}
	state, err := qtx.DeleteTaskInstanceOfRun(ctx, queries.DeleteTaskInstanceOfRunParams{
		TenantID: dag.TenantID, DagRunID: run.ID, TaskID: taskID, MapIndex: int32(mapIndex), //nolint:gosec // map indexes are small; the API parsed it as an int
	})
	if err != nil {
		return mapNotFound(err)
	}
	if state == queries.TaskStateRunning || state == queries.TaskStateQueued {
		// A finished run keeps a live task instance only when it was marked
		// while the task ran; its process may still report to this row.
		return domain.Safef(domain.ErrConflict,
			"the task instance is still %s; mark it failed or wait for it to finish, then retry", state)
	}
	if err := r.deleteTaskXComWhenGone(ctx, qtx, dag.TenantID, run.ID, taskID); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing task instance delete tx: %w", err)
	}
	return nil
}

// deleteTaskXComWhenGone removes the XCom of taskID in the run once the run
// holds no task instance of it: the XCom index has no map index, so the XCom
// of a mapped task stays while one of its map indexes does.
func (r *Repository) deleteTaskXComWhenGone(ctx context.Context, q *queries.Queries, tenantID, runID pgtype.UUID, taskID string) error {
	left, err := q.CountTaskInstancesOfTask(ctx, queries.CountTaskInstancesOfTaskParams{TenantID: tenantID, DagRunID: runID, TaskID: taskID})
	if err != nil {
		return fmt.Errorf("counting the task's task instances: %w", err)
	}
	if left > 0 {
		return nil
	}
	keys, err := q.DeleteXComIndexForTasks(ctx, queries.DeleteXComIndexForTasksParams{TenantID: tenantID, DagRunID: runID, TaskIds: []string{taskID}})
	if err != nil {
		return fmt.Errorf("deleting the task's xcom index: %w", err)
	}
	vctx, cancel := context.WithTimeout(ctx, xcomDeleteTimeout)
	defer cancel()
	if err := deleteXComValues(vctx, r.xcomValues, keys); err != nil {
		return fmt.Errorf("deleting the task's xcom values: %w", err)
	}
	return nil
}

// restoreDeletedTaskInstances gives a finished run that a clear re-opens a
// fresh task instance for every task of its version it no longer holds, one
// a user deleted (DeleteTaskInstance), so the re-run executes it and the
// tasks downstream of it, as Airflow's scheduler does when it finds a task
// instance missing. It runs after the reset, so a restored task starts at
// try 1. A run that holds no task instance at all was never materialized
// and is left to the scheduler; a re-bind to another version aligns the
// task instances itself (alignTaskInstances).
func restoreDeletedTaskInstances(ctx context.Context, q *queries.Queries, run queries.DagRun, budget clearRetryBudget) error {
	if !finished(run) || len(budget.tasks) == 0 {
		return nil
	}
	tis, err := q.ListTaskInstancesByRun(ctx, queries.ListTaskInstancesByRunParams{TenantID: run.TenantID, DagRunID: run.ID})
	if err != nil {
		return fmt.Errorf("listing the task instances of the cleared run: %w", err)
	}
	if len(tis) == 0 {
		return nil
	}
	have := make(map[string]bool, len(tis))
	for _, ti := range tis {
		have[ti.TaskID] = true
	}
	missing := make([]domain.TaskSpec, 0)
	for _, t := range budget.tasks {
		if !have[t.TaskID] {
			missing = append(missing, t)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if _, err := q.CreateTaskInstances(ctx, taskInstanceRows(run.TenantID, run.ID, missing)); err != nil {
		return fmt.Errorf("restoring the deleted task instances: %w", err)
	}
	return nil
}
