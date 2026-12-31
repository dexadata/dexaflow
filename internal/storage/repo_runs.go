package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// ListDagRuns returns a page of runs for a DAG and the total count.
func (r *Repository) ListDagRuns(ctx context.Context, tenant, dagID string, limit, offset int) ([]domain.DagRun, int, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, 0, err
	}
	out, err := r.listDagRunsPage(ctx, dag, dagID, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	total, err := r.q.CountDagRunsByDag(ctx, queries.CountDagRunsByDagParams{DagID: dag.ID, TenantID: dag.TenantID})
	if err != nil {
		return nil, 0, fmt.Errorf("counting dag runs: %w", err)
	}
	return out, int(total), nil
}

// ListDagRunsWithFilter returns a page of runs for a DAG matching the given filter
// criteria, and the matching total count.
func (r *Repository) ListDagRunsWithFilter(ctx context.Context, tenant, dagID string, filter domain.DagRunFilter) (runs []domain.DagRun, total int, err error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, 0, err
	}
	states := filter.States
	if states == nil {
		states = []string{}
	}
	rows, err := r.q.ListDagRunsFiltered(ctx, queries.ListDagRunsFilteredParams{
		TenantID:           dag.TenantID,
		DagID:              dag.ID,
		States:             states,
		RowLimit:           toInt32(filter.Limit),
		RowOffset:          toInt32(filter.Offset),
		RunIDPattern:       strPtr(filter.RunIDPattern),
		RunIDPrefixPattern: strPtr(filter.RunIDPrefixPattern),
		RunType:            strPtr(filter.RunType),
		StartDateGte:       ptrTimestamptz(filter.StartDateGte),
		StartDateLte:       ptrTimestamptz(filter.StartDateLte),
		EndDateGte:         ptrTimestamptz(filter.EndDateGte),
		EndDateLte:         ptrTimestamptz(filter.EndDateLte),
		OrderBy:            strPtr(filter.OrderBy),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing filtered dag runs: %w", err)
	}
	cnt, err := r.q.CountDagRunsFiltered(ctx, queries.CountDagRunsFilteredParams{
		TenantID:           dag.TenantID,
		DagID:              dag.ID,
		States:             states,
		RunIDPattern:       strPtr(filter.RunIDPattern),
		RunIDPrefixPattern: strPtr(filter.RunIDPrefixPattern),
		RunType:            strPtr(filter.RunType),
		StartDateGte:       ptrTimestamptz(filter.StartDateGte),
		StartDateLte:       ptrTimestamptz(filter.StartDateLte),
		EndDateGte:         ptrTimestamptz(filter.EndDateGte),
		EndDateLte:         ptrTimestamptz(filter.EndDateLte),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("counting filtered dag runs: %w", err)
	}
	out := make([]domain.DagRun, 0, len(rows))
	for _, run := range rows {
		out = append(out, mapDagRunWithVersion(queries.GetDagRunWithVersionRow(run), dagID))
	}
	return out, int(cnt), nil
}

// ListDagRunsPage is ListDagRuns without the total: it skips the COUNT over
// every run of the DAG, for callers that never use it (the grid, the latest
// run header, the in-memory run scans).
func (r *Repository) ListDagRunsPage(ctx context.Context, tenant, dagID string, limit, offset int) ([]domain.DagRun, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, err
	}
	return r.listDagRunsPage(ctx, dag, dagID, limit, offset)
}

func (r *Repository) listDagRunsPage(ctx context.Context, dag queries.Dag, dagID string, limit, offset int) ([]domain.DagRun, error) {
	rows, err := r.q.ListDagRunsByDagWithVersion(ctx, queries.ListDagRunsByDagWithVersionParams{
		TenantID: dag.TenantID, DagID: dag.ID, Limit: toInt32(limit), Offset: toInt32(offset),
	})
	if err != nil {
		return nil, fmt.Errorf("listing dag runs: %w", err)
	}
	out := make([]domain.DagRun, 0, len(rows))
	for _, run := range rows {
		out = append(out, mapDagRunWithVersion(queries.GetDagRunWithVersionRow(run), dagID))
	}
	return out, nil
}

// ListDagRunsAfter returns up to limit of a DAG's runs strictly before the
// cursor, newest first, and the number of runs matching states (all runs when
// states is empty): the cursor's Total when it carries one, else a COUNT. It
// is the keyset form of ListDagRuns: the same order, but a
// deep page is an index range scan instead of a scan past every skipped row.
func (r *Repository) ListDagRunsAfter(ctx context.Context, tenant, dagID string, states []string, after domain.PageCursor, limit int) ([]domain.DagRun, int, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, 0, err
	}
	if states == nil {
		states = []string{}
	}
	rows, err := r.q.ListDagRunsByDagAfter(ctx, queries.ListDagRunsByDagAfterParams{
		TenantID: dag.TenantID, DagID: dag.ID, States: states, AfterLogicalDate: pgtype.Timestamptz{Time: after.At, Valid: true},
		AfterRunID: after.Key, RowLimit: toInt32(limit),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing dag runs: %w", err)
	}
	total := int64(after.Total)
	switch {
	case total > 0:
		// The cursor carries the total its first page counted (#1612).
	case len(states) == 0:
		total, err = r.q.CountDagRunsByDag(ctx, queries.CountDagRunsByDagParams{DagID: dag.ID, TenantID: dag.TenantID})
	default:
		total, err = r.q.CountDagRunsByDagStates(ctx, queries.CountDagRunsByDagStatesParams{TenantID: dag.TenantID, DagID: dag.ID, States: states})
	}
	if err != nil {
		return nil, 0, fmt.Errorf("counting dag runs: %w", err)
	}
	out := make([]domain.DagRun, 0, len(rows))
	for _, run := range rows {
		out = append(out, mapDagRunWithVersion(queries.GetDagRunWithVersionRow(run), dagID))
	}
	return out, int(total), nil
}

// GetDagRun returns a single run by its run id.
func (r *Repository) GetDagRun(ctx context.Context, tenant, dagID, runID string) (domain.DagRun, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return domain.DagRun{}, err
	}
	run, err := r.q.GetDagRunWithVersion(ctx, queries.GetDagRunWithVersionParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return domain.DagRun{}, mapNotFound(err)
	}
	return mapDagRunWithVersion(run, dagID), nil
}

// DagRunVersionLabels returns the label of the version each of runIDs is
// pinned to, keyed by run id, in one query. A run id with no run is absent; a
// run whose version row is gone maps to "".
func (r *Repository) DagRunVersionLabels(ctx context.Context, tenant, dagID string, runIDs []string) (map[string]string, error) {
	if len(runIDs) == 0 {
		return map[string]string{}, nil
	}
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.DagRunVersionLabels(ctx, queries.DagRunVersionLabelsParams{TenantID: dag.TenantID, DagID: dag.ID, RunIds: runIDs})
	if err != nil {
		return nil, fmt.Errorf("dag run version labels: %w", err)
	}
	out := make(map[string]string, len(rows))
	for _, row := range rows {
		label := ""
		if row.DagVersionLabel != nil {
			label = *row.DagVersionLabel
		}
		out[row.RunID] = label
	}
	return out, nil
}

// DeleteDagRun removes one run (and, by cascade, its task instances) with its
// XCom: the index rows and the stored values, which would otherwise stay in
// Redis until their TTL (#2360). The run row is locked first, as retention
// does, and the values go before the statement that locks the DAG row, under
// xcomDeleteTimeout, so a slow store holds as little as it can; a store that
// refuses the delete leaves the run in place for a retry. It returns
// domain.ErrNotFound when no run with that id exists for the DAG, so the API
// can answer 404 rather than a silent 204 for a bad id, and ErrConflict while
// a task instance of the run is running.
func (r *Repository) DeleteDagRun(ctx context.Context, tenant, dagID, runID string) error {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return err
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning run delete tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	run, err := qtx.LockDagRunForDelete(ctx, queries.LockDagRunForDeleteParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return mapNotFound(err)
	}
	running, err := qtx.CountRunningTaskInstancesOfRun(ctx, queries.CountRunningTaskInstancesOfRunParams{TenantID: dag.TenantID, DagRunID: run})
	if err != nil {
		return fmt.Errorf("counting the run's running task instances: %w", err)
	}
	if running > 0 {
		return domain.Safef(domain.ErrConflict,
			"%d task instance(s) of this run are still running; wait for them to finish or mark the run failed, then retry", running)
	}
	keys, err := qtx.DeleteXComIndexOfRun(ctx, queries.DeleteXComIndexOfRunParams{TenantID: dag.TenantID, DagRunID: run})
	if err != nil {
		return fmt.Errorf("deleting the run's xcom index: %w", err)
	}
	vctx, cancel := context.WithTimeout(ctx, xcomDeleteTimeout)
	err = deleteXComValues(vctx, r.xcomValues, keys)
	cancel()
	if err != nil {
		return fmt.Errorf("deleting the run's xcom values: %w", err)
	}
	n, err := qtx.DeleteDagRun(ctx, queries.DeleteDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return fmt.Errorf("deleting dag run: %w", err)
	}
	if n == 0 {
		return domain.ErrNotFound
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing run delete tx: %w", err)
	}
	return nil
}

// CreateDagRun inserts a new run for a DAG at its current version. It does not
// count the DAG's max_active_runs (#2426): as in Airflow, a manual trigger,
// a scripted backfill or any other caller of the repository is accepted
// whatever the number of active runs, and a queued run waits until the
// scheduler's start stage has a free slot under the cap (#1766). Only
// scheduled creation stops at the cap (`Scheduler.hasHeadroom`). The
// tenant's own limits stay refusals: max_runs_per_day, when set, is charged
// exactly (createRunWithinDailyLimit), and a suspended tenant is refused.
func (r *Repository) CreateDagRun(ctx context.Context, tenant, dagID string, run domain.DagRun) (domain.DagRun, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return domain.DagRun{}, err
	}
	// Persist an explicit empty object when the run carries no conf (or an
	// explicit JSON null), so the column is never NULL and downstream params
	// readers see a valid object.
	conf := []byte(run.Conf)
	if len(conf) == 0 || string(conf) == "null" {
		conf = []byte("{}")
	}
	var created queries.DagRun
	err = createRunWithinDailyLimit(ctx, r.q, r.pool, dag.TenantID, runCreation{
		insert: func(q *queries.Queries) (bool, error) {
			var ierr error
			created, ierr = q.CreateDagRun(ctx, queries.CreateDagRunParams{
				TenantID:     dag.TenantID,
				DagID:        dag.ID,
				DagVersionID: dag.CurrentVersionID,
				RunID:        run.RunID,
				LogicalDate:  pgtype.Timestamptz{Time: run.LogicalDate, Valid: true},
				State:        queries.DagRunState(run.State),
				Trigger:      queries.DagRunTrigger(run.RunType),
				Note:         strPtr(run.Note),
				Conf:         conf,
			})
			if ierr != nil {
				return false, fmt.Errorf("creating dag run: %w", mapConflict(ierr))
			}
			return true, nil
		},
		exists: func(q *queries.Queries) (bool, error) {
			return q.DagRunExistsByDagID(ctx, queries.DagRunExistsByDagIDParams{TenantID: dag.TenantID, DagID: dag.DagID, RunID: run.RunID})
		},
		// The answer a duplicate run id gets from the insert (dag_runs_unique).
		existsErr: fmt.Errorf("creating dag run: %w", domain.ErrConflict),
	})
	if err != nil {
		return domain.DagRun{}, err
	}
	// The trigger's audit entry is written by the API handler, where the acting
	// user is known (so the Audit Log shows the owner).
	return mapDagRun(created, dagID), nil
}

// ListTaskInstanceAttempts returns every attempt for (run, task), oldest first,
// the current task_instances row UNIONed with all archived task_instance_history
// rows. The UI's /tries endpoint needs this to render one navigable tab per
// attempt; without history, a cleared task shows only the latest attempt and the
// user cannot inspect prior failures (Lima bug #241).
func (r *Repository) ListTaskInstanceAttempts(ctx context.Context, tenant, dagID, runID, taskID string) ([]domain.TaskInstance, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return nil, mapNotFound(err)
	}
	rows, err := r.q.ListTaskInstanceAttempts(ctx, queries.ListTaskInstanceAttemptsParams{
		TenantID: run.TenantID, DagRunID: run.ID, TaskID: taskID,
	})
	if err != nil {
		return nil, fmt.Errorf("listing task instance attempts: %w", err)
	}
	out := make([]domain.TaskInstance, 0, len(rows))
	for _, row := range rows {
		out = append(out, closeArchivedAttempt(row.ArchivedAt, domain.TaskInstance{
			DagID:       dagID,
			RunID:       runID,
			TaskID:      taskID,
			MapIndex:    int(row.MapIndex),
			TryNumber:   int(row.TryNumber),
			MaxTries:    int(row.MaxTries),
			State:       domain.TaskState(row.State),
			Operator:    row.Operator,
			ScheduledAt: timePtr(row.ScheduledAt),
			QueuedAt:    timePtr(row.QueuedAt),
			StartedAt:   timePtr(row.StartedAt),
			EndedAt:     timePtr(row.EndedAt),
			Duration:    row.DurationSeconds,
			Hostname:    strOrEmpty(row.Hostname),
			Note:        strOrEmpty(row.Note),
			Pool:        poolName(row.Pool),
			PoolSlots:   int(row.PoolSlots),
			// The attempts view is where an operator opens a specific failed try, so
			// it must carry the same cause the run-level list does. The UNION already
			// selects error_message from both history and the live row.
			FailureReason: strOrEmpty(row.ErrorMessage),
		}))
	}
	return out, nil
}

// closeArchivedAttempt reports an archived try that did not finish (up_for_retry
// on the retry rail, running or queued when a clear archived it) as failed,
// ended when it was archived, as Airflow's TaskInstanceHistory.record_ti
// archives it. The Airflow SPA draws a pending state up to now, so a retried
// try stored as up_for_retry covered the next try's bar in the Gantt (#2851).
// The current row (archivedAt not valid) is returned as is.
func closeArchivedAttempt(archivedAt pgtype.Timestamptz, ti domain.TaskInstance) domain.TaskInstance {
	if !archivedAt.Valid || ti.State.IsTerminal() {
		return ti
	}
	ti.State = domain.TaskStateFailed
	if ti.EndedAt == nil {
		end := archivedAt.Time
		ti.EndedAt = &end
	}
	if ti.Duration == nil && ti.StartedAt != nil {
		d := ti.EndedAt.Sub(*ti.StartedAt).Seconds()
		ti.Duration = &d
	}
	return ti
}

// ListTaskInstances returns the task instances of a run.
func (r *Repository) ListTaskInstances(ctx context.Context, tenant, dagID, runID string, _, _ int) ([]domain.TaskInstance, int, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, 0, err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return nil, 0, mapNotFound(err)
	}
	rows, err := r.q.ListTaskInstancesByRun(ctx, queries.ListTaskInstancesByRunParams{TenantID: run.TenantID, DagRunID: run.ID})
	if err != nil {
		return nil, 0, fmt.Errorf("listing task instances: %w", err)
	}
	out := make([]domain.TaskInstance, 0, len(rows))
	for _, ti := range rows {
		out = append(out, mapTaskInstance(ti, dagID, runID))
	}
	return out, len(out), nil
}

// ListTaskInstancesWithFilter returns the task instances of a run matching the given filter.
func (r *Repository) ListTaskInstancesWithFilter(ctx context.Context, tenant, dagID, runID string, filter domain.TaskInstanceFilter) (tis []domain.TaskInstance, total int, err error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, 0, err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return nil, 0, mapNotFound(err)
	}
	states := filter.States
	if states == nil {
		states = []string{}
	}
	rows, err := r.q.ListTaskInstancesFiltered(ctx, queries.ListTaskInstancesFilteredParams{
		TenantID:            run.TenantID,
		DagRunID:            run.ID,
		States:              states,
		TaskIDPattern:       strPtr(filter.TaskIDPattern),
		TaskIDPrefixPattern: strPtr(filter.TaskIDPrefixPattern),
		Pool:                strPtr(filter.Pool),
		RowOffset:           toInt32(filter.Offset),
		RowLimit:            toInt32(filter.Limit),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing filtered task instances: %w", err)
	}
	cnt, err := r.q.CountTaskInstancesFiltered(ctx, queries.CountTaskInstancesFilteredParams{
		TenantID:            run.TenantID,
		DagRunID:            run.ID,
		States:              states,
		TaskIDPattern:       strPtr(filter.TaskIDPattern),
		TaskIDPrefixPattern: strPtr(filter.TaskIDPrefixPattern),
		Pool:                strPtr(filter.Pool),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("counting filtered task instances: %w", err)
	}
	out := make([]domain.TaskInstance, 0, len(rows))
	for _, ti := range rows {
		out = append(out, mapTaskInstance(ti, dagID, runID))
	}
	return out, int(cnt), nil
}

// ClearTaskInstances resets tasks to none for re-run. When onlyFailed is true,
// only tasks currently in a failed-ish state (failed, upstream_failed,
// up_for_retry) are reset; with an empty taskIDs and onlyFailed, every failed
// task in the run is cleared, and with an empty taskIDs without onlyFailed,
// every task of the run is. It returns the number of task instances actually
// reset.
//
// opts carries the two independent run-level decisions, whether to re-open the
// run, and which version the re-run executes (see domain.ClearOptions).
//
// A clear that asks for the current version (opts.RunOnLatestVersion with
// opts.ResetDagRun) moves the run to it only when the run has finished and
// none of its task instances is queued or running, decided inside the
// clear's transaction on the locked run (decideMove, ADR 0086). The move
// brings the run's task instances to that version's tasks
// (alignTaskInstances). Any other run keeps its version, and the clear
// applies on it; RunsKeepingVersion reports why. Either way the clear resets
// only tasks the version the re-run executes declares, so a task instance
// left removed by an earlier move stays removed.
//
// Each cleared task instance gets its retry budget back and starts without the
// XCom of the attempt it replaces (#1131). The whole clear is one transaction,
// and the stored XCom values are deleted before it commits: a backend failure
// rolls the clear back rather than re-queueing a task whose previous values are
// still readable.
func (r *Repository) ClearTaskInstances(ctx context.Context, tenant, dagID, runID string, taskIDs []string, onlyFailed bool, opts domain.ClearOptions) (int, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return 0, err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return 0, mapNotFound(err)
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("beginning clear tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	cleared, err := r.clearInTx(ctx, qtx, dag, run, taskIDs, onlyFailed, opts)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("committing clear tx: %w", err)
	}
	return len(cleared), nil
}

// clearInTx is ClearTaskInstances on run, inside the clear's transaction q.
// It returns the ids of the task instances it reset.
func (r *Repository) clearInTx(ctx context.Context, q *queries.Queries, dag queries.Dag, run queries.DagRun, taskIDs []string, onlyFailed bool, opts domain.ClearOptions) ([]string, error) {
	run, tis, moves, err := decideMove(ctx, q, dag, run, opts)
	if err != nil {
		return nil, err
	}
	versionID := run.DagVersionID
	if moves {
		versionID = dag.CurrentVersionID
	}
	budget, err := loadClearRetryBudget(ctx, q, dag.TenantID, versionID)
	if err != nil {
		return nil, err
	}
	var restored []string
	if moves {
		if restored, err = alignTaskInstances(ctx, q, run, tis, budget); err != nil {
			return nil, err
		}
	}
	taskIDs, onlyFailed, err = clearTargets(ctx, q, run, taskIDs, onlyFailed, versionID.Valid, budget, restored)
	if err != nil {
		return nil, err
	}
	cleared, err := resetTaskInstances(ctx, q, run, taskIDs, onlyFailed, budget)
	if err != nil {
		return nil, err
	}
	cleared = append(cleared, restored...)
	if err := r.deleteClearedXComAndState(ctx, q, run, cleared); err != nil {
		return nil, err
	}
	if !moves && opts.ResetDagRun {
		if err := restoreDeletedTaskInstances(ctx, q, run, budget); err != nil {
			return nil, err
		}
	}
	if opts.ResetDagRun {
		if err := reopenClearedRun(ctx, q, dag, run, moves); err != nil {
			return nil, err
		}
	}
	return cleared, nil
}

// clearTargets is the task list and only-failed flag a clear of run resets.
// versioned says whether the run executes a recorded DAG version, whose
// declared tasks bound the list; restored are the ids a move already brought
// back.
func clearTargets(ctx context.Context, q *queries.Queries, run queries.DagRun, taskIDs []string, onlyFailed, versioned bool, budget clearRetryBudget, restored []string) (targets []string, failedOnly bool, err error) {
	if len(taskIDs) == 0 && !onlyFailed {
		// No task named and not only the failed ones: the whole run, as
		// Airflow's "Clear existing tasks" resets every task instance of
		// the run, successes included.
		if taskIDs, err = runTaskIDs(ctx, q, run); err != nil {
			return nil, false, err
		}
	}
	if !versioned {
		return taskIDs, onlyFailed, nil
	}
	// Only a task the version the re-run executes declares is reset,
	// whether or not the run moves: a task instance a past move left
	// removed, reset to none, would never be planned and the finished
	// run would never settle again (ADR 0086).
	listed := len(taskIDs) > 0
	taskIDs = declaredOnly(taskIDs, budget, restored)
	if listed && len(taskIDs) == 0 {
		// Every listed task was dropped or already brought back: an
		// empty list would mean "every failed task" below.
		onlyFailed = false
	}
	return taskIDs, onlyFailed, nil
}

// reopenClearedRun re-opens a cleared run so the scheduler looks at it again,
// re-binding it to the DAG's current version when moves is set.
//
// The re-opened run settles again through the scheduler, which claims its
// next callback; the one it has is parked (ADR 0113, section 7). The run is
// written first and the callback parked after: the write waits for a settle
// of the run still in flight, so the park then sees the callback attempt
// that settle committed, and a settle that comes later finds the run
// re-opened and claims nothing.
func reopenClearedRun(ctx context.Context, q *queries.Queries, dag queries.Dag, run queries.DagRun, moves bool) error {
	if err := reopenRun(ctx, q, dag, run, moves); err != nil {
		return err
	}
	return parkDagCallback(ctx, q, run)
}

// reopenRun moves a cleared run back to queued, re-binding it to the DAG's
// current version when moves is set.
func reopenRun(ctx context.Context, q *queries.Queries, dag queries.Dag, run queries.DagRun, moves bool) error {
	if moves {
		// Re-bind the run to the DAG's current version so a clear after a
		// code/yaml fix re-runs against the newest image + config (ADR 0020).
		// In dev the current version is the last hot-reload; in prod, the last
		// deploy. When the version is unchanged this is equivalent to a plain
		// state reset.
		if err := q.ResetDagRunToVersion(ctx, queries.ResetDagRunToVersionParams{
			ID:           run.ID,
			DagVersionID: dag.CurrentVersionID,
			TenantID:     run.TenantID,
		}); err != nil {
			return fmt.Errorf("re-binding dag run to current version: %w", err)
		}
		return nil
	}
	// The run is re-opened but keeps its pinned version, so the re-run
	// executes the image that produced the original attempt.
	if err := q.ReopenDagRunKeepingVersion(ctx, queries.ReopenDagRunKeepingVersionParams{ID: run.ID, TenantID: run.TenantID}); err != nil {
		return fmt.Errorf("re-opening dag run: %w", err)
	}
	return nil
}

// deleteClearedXComAndState removes the XCom and the task state of the cleared
// task instances. XCom: their index
// rows inside the clear transaction, then their stored values. XCom carries no
// try number, so without this the new attempt's downstream reads the previous
// attempt's values for every key the new attempt does not overwrite (#1131).
// Airflow likewise never lets an attempt see another attempt's XCom.
func (r *Repository) deleteClearedXComAndState(ctx context.Context, q *queries.Queries, run queries.DagRun, taskIDs []string) error {
	if len(taskIDs) == 0 {
		return nil
	}
	keys, err := q.DeleteXComIndexForTasks(ctx, queries.DeleteXComIndexForTasksParams{
		TenantID: run.TenantID, DagRunID: run.ID, TaskIds: taskIDs,
	})
	if err != nil {
		return fmt.Errorf("deleting the cleared tasks' xcom index: %w", err)
	}
	if err := deleteXComValues(ctx, r.xcomValues, keys); err != nil {
		return fmt.Errorf("deleting the cleared tasks' xcom values: %w", err)
	}
	// A cleared task starts without the state its earlier tries kept, as on
	// Airflow; a retry keeps it (ADR 0124).
	if err := q.DeleteTaskStateForTasks(ctx, queries.DeleteTaskStateForTasksParams{
		TenantID: run.TenantID, DagRunID: run.ID, TaskIds: taskIDs,
	}); err != nil {
		return fmt.Errorf("deleting the cleared tasks' state: %w", err)
	}
	return nil
}

// runTaskIDs lists the task ids of every task instance of run, read through
// q inside the clear's transaction.
func runTaskIDs(ctx context.Context, q *queries.Queries, run queries.DagRun) ([]string, error) {
	tis, err := q.ListTaskInstancesByRun(ctx, queries.ListTaskInstancesByRunParams{TenantID: run.TenantID, DagRunID: run.ID})
	if err != nil {
		return nil, fmt.Errorf("listing the task instances of the cleared run: %w", err)
	}
	ids := make([]string, 0, len(tis))
	for _, ti := range tis {
		ids = append(ids, ti.TaskID)
	}
	return ids, nil
}

// resetTaskInstances applies the clear semantics: a specific task list, or (with
// an empty list and onlyFailed) every failed task in the run. clearInTx turns
// an empty list without onlyFailed into the run's whole task list first; an
// empty list without onlyFailed reaching here resets nothing. Each reset restores
// the task's retry budget from budget. It returns the ids of the task instances
// it reset.
func resetTaskInstances(ctx context.Context, q *queries.Queries, run queries.DagRun, taskIDs []string, onlyFailed bool, budget clearRetryBudget) ([]string, error) {
	if len(taskIDs) == 0 {
		if !onlyFailed {
			return nil, nil
		}
		ids, err := q.ResetAllFailedTaskInstances(ctx, queries.ResetAllFailedTaskInstancesParams{
			TenantID: run.TenantID, DagRunID: run.ID, SpecTaskIds: budget.taskIDs, SpecRetries: budget.retries, SpecPoolSlots: budget.poolSlots, SpecPools: budget.pools,
		})
		if err != nil {
			return nil, fmt.Errorf("clearing failed tasks: %w", err)
		}
		return ids, nil
	}
	cleared := make([]string, 0, len(taskIDs))
	for _, taskID := range taskIDs {
		if onlyFailed {
			n, err := q.ResetFailedTaskInstance(ctx, queries.ResetFailedTaskInstanceParams{
				TenantID: run.TenantID, DagRunID: run.ID, TaskID: taskID, SpecTaskIds: budget.taskIDs, SpecRetries: budget.retries, SpecPoolSlots: budget.poolSlots, SpecPools: budget.pools,
			})
			if err != nil {
				return nil, fmt.Errorf("clearing failed task %q: %w", taskID, err)
			}
			if n > 0 {
				cleared = append(cleared, taskID)
			}
			continue
		}
		if err := q.ResetTaskInstanceToNone(ctx, budget.resetToNone(run, taskID)); err != nil {
			return nil, fmt.Errorf("clearing task %q: %w", taskID, err)
		}
		cleared = append(cleared, taskID)
	}
	return cleared, nil
}

// SetDagRunState sets a DAG run's state directly, backing the UI's mark run
// success/failed actions. Terminal states stamp ended_at; re-opening to a
// non-terminal state clears it. started_at is preserved. A terminal state is a
// verdict on the run's work too: in the same transaction its unfinished task
// instances are settled as Airflow 3 does, so a running attempt is told to
// stop and no task is left waiting forever (#2425).
func (r *Repository) SetDagRunState(ctx context.Context, tenant, dagID, runID, state string) error {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return mapNotFound(err)
	}
	ended := pgtype.Timestamptz{}
	if domain.DagRunState(state).IsTerminal() {
		ended = pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}
	}
	// A run set back to queued waits for the scheduler to start it again, as
	// after a clear: its start is cleared so the next start stamps a new one.
	started := run.StartedAt
	if domain.DagRunState(state) == domain.DagRunStateQueued {
		started = pgtype.Timestamptz{}
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning run state tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	if _, err := qtx.UpdateDagRunState(ctx, queries.UpdateDagRunStateParams{
		ID: run.ID, State: queries.DagRunState(state), StartedAt: started, EndedAt: ended, TenantID: run.TenantID,
	}); err != nil {
		return fmt.Errorf("setting dag run state: %w", err)
	}
	if err := settleOrParkForMark(ctx, qtx, run, state); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing run state tx: %w", err)
	}
	return nil
}

// settleOrParkForMark is what a user's mark of run to state does to its task
// instances, in the mark's transaction: a terminal verdict settles the
// unfinished ones (#2425) and leaves a callback attempt the scheduler claimed
// to run to its end; a mark back to queued or running re-opens the run, so
// its callback attempt is parked (ADR 0113, section 7).
func settleOrParkForMark(ctx context.Context, q *queries.Queries, run queries.DagRun, state string) error {
	if !domain.DagRunState(state).IsTerminal() {
		return parkDagCallback(ctx, q, run)
	}
	if _, err := q.SettleTaskInstancesForRunVerdict(ctx, queries.SettleTaskInstancesForRunVerdictParams{
		Verdict: state, TenantID: run.TenantID, DagRunID: run.ID,
	}); err != nil {
		return fmt.Errorf("settling the task instances of the run: %w", err)
	}
	return nil
}

// SetTaskInstanceState sets a task instance's state directly, backing the UI's
// "mark success"/"mark failed" actions. It does not run the task. A user's
// state is a verdict, so it clears an infra failure kind and confirms the row:
// a reaped task marked failed is neither re-placed nor overridden by a late
// SUCCESS record (ADR 0052 amendment).
//
// As on Airflow, whose set_task_instance_state clears the downstream after
// the write (#3108), the mark also clears the marked task's downstream task
// instances that are failed or upstream_failed, in the same transaction, so
// they run again once their trigger rule is met; when it cleared one and the
// run had finished, the run goes back to queued. The marked task itself and
// its upstream are never cleared.
func (r *Repository) SetTaskInstanceState(ctx context.Context, tenant, dagID, runID, taskID, state string) error {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return mapNotFound(err)
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning task state tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	if err := qtx.SetTaskInstanceStateByUser(ctx, queries.SetTaskInstanceStateByUserParams{
		State: queries.TaskState(state), TenantID: run.TenantID, DagRunID: run.ID, TaskID: taskID,
	}); err != nil {
		return fmt.Errorf("setting task %q state: %w", taskID, err)
	}
	if err := r.resumeDownstreamOfMark(ctx, qtx, dag, run, taskID); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing task state tx: %w", err)
	}
	return nil
}

// resumeDownstreamOfMark clears the failed and upstream_failed task instances
// downstream of taskID in run, the version the run executes giving the edges,
// and re-opens the run when it had finished and something was cleared. A run
// with no recorded version has no edges to follow and is left as it is.
func (r *Repository) resumeDownstreamOfMark(ctx context.Context, q *queries.Queries, dag queries.Dag, run queries.DagRun, taskID string) error {
	budget, err := loadClearRetryBudget(ctx, q, dag.TenantID, run.DagVersionID)
	if err != nil {
		return err
	}
	downstream := downstreamTaskIDs(budget.tasks, taskID)
	if len(downstream) == 0 {
		return nil
	}
	cleared, err := resetTaskInstances(ctx, q, run, downstream, true, budget)
	if err != nil {
		return err
	}
	if len(cleared) == 0 {
		return nil
	}
	if derr := r.deleteClearedXComAndState(ctx, q, run, cleared); derr != nil {
		return derr
	}
	// Airflow re-opens only a finished run; a run still going keeps its
	// state and its start, and the scheduler plans the cleared tasks there.
	// run was read before this transaction, and the scheduler may have
	// settled it since, so the decision is taken on the run as it is now,
	// locked, after a settle in flight commits.
	locked, err := q.LockDagRunAfterMark(ctx, queries.LockDagRunAfterMarkParams{ID: run.ID, TenantID: run.TenantID})
	if err != nil {
		return fmt.Errorf("locking the marked run: %w", mapNotFound(err))
	}
	if !domain.DagRunState(locked.State).IsTerminal() {
		return nil
	}
	return reopenClearedRun(ctx, q, dag, locked, false)
}

// downstreamTaskIDs lists every task that depends on taskID, directly or
// through others, in tasks; taskID itself is not listed.
func downstreamTaskIDs(tasks []domain.TaskSpec, taskID string) []string {
	children := make(map[string][]string, len(tasks))
	for _, t := range tasks {
		for _, up := range t.DependsOn {
			children[up] = append(children[up], t.TaskID)
		}
	}
	seen := map[string]bool{taskID: true}
	var out []string
	queue := []string{taskID}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, child := range children[id] {
			if !seen[child] {
				seen[child] = true
				out = append(out, child)
				queue = append(queue, child)
			}
		}
	}
	return out
}

// SetDagRunNote stores a user's note on a run, from the UI's note editor
// (#2755); a nil note clears it.
func (r *Repository) SetDagRunNote(ctx context.Context, tenant, dagID, runID string, note *string) error {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return mapNotFound(err)
	}
	if _, err := r.q.SetDagRunNoteByUser(ctx, queries.SetDagRunNoteByUserParams{
		Note: note, TenantID: run.TenantID, ID: run.ID,
	}); err != nil {
		return fmt.Errorf("setting dag run note: %w", err)
	}
	return nil
}

// SetTaskInstanceNote stores a user's note on a task instance, from the UI's
// note editor (#2755): on the map index given, or on every map index of the
// task when mapIndex is nil. A nil note clears it. A task the run does not
// have is domain.ErrNotFound.
func (r *Repository) SetTaskInstanceNote(ctx context.Context, tenant, dagID, runID, taskID string, mapIndex *int, note *string) error {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return mapNotFound(err)
	}
	var idx *int32
	if mapIndex != nil {
		v := int32(*mapIndex) //nolint:gosec // a map index is far below the int32 range
		idx = &v
	}
	n, err := r.q.SetTaskInstanceNoteByUser(ctx, queries.SetTaskInstanceNoteByUserParams{
		Note: note, TenantID: run.TenantID, DagRunID: run.ID, TaskID: taskID, MapIndex: idx,
	})
	if err != nil {
		return fmt.Errorf("setting task %q note: %w", taskID, err)
	}
	if n == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// TaskInstancesForRuns returns the task instances of the given runs of a DAG in
// one query, ordered by run_id, task_id, try_number, for the grid summaries.
func (r *Repository) TaskInstancesForRuns(ctx context.Context, tenant, dagID string, runIDs []string) ([]domain.TaskInstance, error) {
	if len(runIDs) == 0 {
		return nil, nil
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.TaskInstancesForDagRuns(ctx, queries.TaskInstancesForDagRunsParams{
		TenantID: tid, DagID: dagID, Column3: runIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("task instances for runs: %w", err)
	}
	out := make([]domain.TaskInstance, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.TaskInstance{
			DagID:     dagID,
			RunID:     row.RunID,
			TaskID:    row.TaskID,
			TryNumber: int(row.TryNumber),
			State:     domain.TaskState(row.State),
			StartedAt: timePtr(row.StartedAt),
			EndedAt:   timePtr(row.EndedAt),
		})
	}
	return out, nil
}
