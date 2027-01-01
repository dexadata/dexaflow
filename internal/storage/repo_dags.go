package storage

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// ListDags returns a page of DAGs for the tenant and the total count.
func (r *Repository) ListDags(ctx context.Context, tenant string, limit, offset int) ([]domain.DAG, int, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, 0, err
	}
	rows, err := r.q.ListDagsWithVersion(ctx, queries.ListDagsWithVersionParams{TenantID: tid, Limit: toInt32(limit), Offset: toInt32(offset)})
	if err != nil {
		return nil, 0, fmt.Errorf("listing dags: %w", err)
	}
	total, err := r.q.CountDags(ctx, tid)
	if err != nil {
		return nil, 0, fmt.Errorf("counting dags: %w", err)
	}
	out := make([]domain.DAG, 0, len(rows))
	for _, d := range rows {
		out = append(out, mapDagWithVersion(queries.GetDagWithVersionRow(d)))
	}
	return out, int(total), nil
}

// GetDag returns a single DAG by its user-facing id.
func (r *Repository) GetDag(ctx context.Context, tenant, dagID string) (domain.DAG, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return domain.DAG{}, err
	}
	d, err := r.q.GetDagWithVersion(ctx, queries.GetDagWithVersionParams{TenantID: tid, DagID: dagID})
	if err != nil {
		return domain.DAG{}, mapNotFound(err)
	}
	return mapDagWithVersion(d), nil
}

// SetPaused toggles the paused flag of a DAG.
func (r *Repository) SetPaused(ctx context.Context, tenant, dagID string, paused bool) (domain.DAG, error) {
	return r.SetPausedBy(ctx, tenant, "", dagID, paused)
}

// SetPausedBy is SetPaused on behalf of the user actorUserID: a change of
// is_paused is audited as dag.pause or dag.unpause in the same transaction;
// a request for the state the DAG is already in records nothing.
func (r *Repository) SetPausedBy(ctx context.Context, tenant, actorUserID, dagID string, paused bool) (domain.DAG, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return domain.DAG{}, err
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.DAG{}, fmt.Errorf("beginning pause tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	before, err := qtx.LockDagByDagID(ctx, queries.LockDagByDagIDParams{TenantID: tid, DagID: dagID})
	if err != nil {
		return domain.DAG{}, mapNotFound(err)
	}
	d, err := qtx.SetDagPaused(ctx, queries.SetDagPausedParams{TenantID: tid, DagID: dagID, IsPaused: paused})
	if err != nil {
		return domain.DAG{}, mapNotFound(err)
	}
	if before.IsPaused != paused {
		actor, aerr := tenantActor(ctx, qtx, tid, actorUUID(actorUserID))
		if aerr != nil {
			return domain.DAG{}, aerr
		}
		if werr := writePauseAudit(ctx, qtx, tid, actor, dagID, paused, map[string]any{"via": "api"}); werr != nil {
			return domain.DAG{}, werr
		}
	}
	if cerr := tx.Commit(ctx); cerr != nil {
		return domain.DAG{}, fmt.Errorf("committing pause tx: %w", cerr)
	}
	return mapDag(d), nil
}

// writePauseAudit records a change of is_paused on dagID as dag.pause or
// dag.unpause, with fields added to the metadata.
func writePauseAudit(ctx context.Context, qtx *queries.Queries, tid, actor pgtype.UUID, dagID string, paused bool, fields map[string]any) error {
	action := "dag.unpause"
	if paused {
		action = "dag.pause"
	}
	fields["is_paused"] = paused
	return writeDagAudit(ctx, qtx, tid, actor, action, dagID, fields)
}

func (r *Repository) resolveDag(ctx context.Context, tenant, dagID string) (queries.Dag, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return queries.Dag{}, err
	}
	d, err := r.q.GetDagByDagID(ctx, queries.GetDagByDagIDParams{TenantID: tid, DagID: dagID})
	if err != nil {
		return queries.Dag{}, mapNotFound(err)
	}
	return d, nil
}

// LatestRunsForDags returns up to perDag most-recent runs for each named DAG,
// keyed by dag_id, in a single windowed query (no per-DAG round trips).
func (r *Repository) LatestRunsForDags(ctx context.Context, tenant string, dagIDs []string, perDag int) (map[string][]domain.DagRun, error) {
	if len(dagIDs) == 0 {
		return map[string][]domain.DagRun{}, nil
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.LatestRunsForDags(ctx, queries.LatestRunsForDagsParams{
		TenantID: tid, Column2: dagIDs, Limit: toInt32(perDag),
	})
	if err != nil {
		return nil, fmt.Errorf("latest runs for dags: %w", err)
	}
	out := make(map[string][]domain.DagRun, len(dagIDs))
	for _, row := range rows {
		out[row.DagIDText] = append(out[row.DagIDText], domain.DagRun{
			DagID:       row.DagIDText,
			RunID:       row.RunID,
			LogicalDate: timeVal(row.LogicalDate),
			State:       domain.DagRunState(row.State),
			RunType:     string(row.Trigger),
			QueuedAt:    timeVal(row.QueuedAt),
			StartedAt:   timePtr(row.StartedAt),
			EndedAt:     timePtr(row.EndedAt),
		})
	}
	return out, nil
}

// DeleteDag removes a DAG and (via ON DELETE CASCADE) its versions, runs, task
// instances, and XCom index rows, with the stored XCom values of its runs. It
// returns ErrNotFound when no DAG matched, and ErrConflict while a task
// instance of the DAG is running, as Airflow's DAG delete does.
func (r *Repository) DeleteDag(ctx context.Context, tenant, dagID string) error {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return err
	}
	// The cascade covers every version, run and task instance of the DAG, so
	// it runs without the API statement timeout.
	var rows int64
	err = withoutStatementTimeout(ctx, r.pool, r.q, func(q *queries.Queries) error {
		if perr := r.prepareDagRemoval(ctx, q, dag); perr != nil {
			return perr
		}
		var derr error
		rows, derr = q.DeleteDag(ctx, queries.DeleteDagParams{TenantID: dag.TenantID, DagID: dagID})
		return derr
	})
	if err != nil {
		return fmt.Errorf("deleting dag: %w", err)
	}
	if rows == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// prepareDagRemoval runs inside the transaction of a history clear or a
// deregister, before the delete. It locks the DAG's runs, refuses with
// ErrConflict while one of their task instances is running (the rows would go
// while the task keeps running until its next heartbeat, with its pool slot
// already freed), and removes the runs' XCom index rows and stored values
// (#2360), so a store that refuses the delete rolls the whole removal back.
func (r *Repository) prepareDagRemoval(ctx context.Context, q *queries.Queries, dag queries.Dag) error {
	if _, err := q.LockDagRunsForDelete(ctx, queries.LockDagRunsForDeleteParams{TenantID: dag.TenantID, DagID: dag.ID}); err != nil {
		return fmt.Errorf("locking the dag's runs: %w", err)
	}
	running, err := q.CountRunningTaskInstancesOfDag(ctx, queries.CountRunningTaskInstancesOfDagParams{TenantID: dag.TenantID, DagID: dag.ID})
	if err != nil {
		return fmt.Errorf("counting the dag's running task instances: %w", err)
	}
	if running > 0 {
		return domain.Safef(domain.ErrConflict,
			"%d task instance(s) of this DAG are still running; wait for them to finish or mark their runs failed, then retry", running)
	}
	keys, err := q.DeleteXComIndexOfDag(ctx, queries.DeleteXComIndexOfDagParams{TenantID: dag.TenantID, DagID: dag.ID})
	if err != nil {
		return fmt.Errorf("deleting the dag's xcom index: %w", err)
	}
	vctx, cancel := context.WithTimeout(ctx, xcomDeleteTimeout)
	defer cancel()
	if err := deleteXComValues(vctx, r.xcomValues, keys); err != nil {
		return fmt.Errorf("deleting the dag's xcom values: %w", err)
	}
	return nil
}

// ListDagsFiltered returns a page of active DAGs for the tenant, optionally
// filtered by paused state and/or latest-run state, with the matching total.
// An empty runState or nil paused disables that filter.
func (r *Repository) ListDagsFiltered(ctx context.Context, tenant, runState string, paused *bool, limit, offset int) ([]domain.DAG, int, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, 0, err
	}
	var rs *queries.DagRunState
	if runState != "" {
		s := queries.DagRunState(runState)
		rs = &s
	}
	rows, err := r.q.ListDagsFiltered(ctx, queries.ListDagsFilteredParams{
		TenantID: tid, Limit: toInt32(limit), Offset: toInt32(offset), Paused: paused, RunState: rs,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing filtered dags: %w", err)
	}
	total, err := r.q.CountDagsFiltered(ctx, queries.CountDagsFilteredParams{TenantID: tid, Paused: paused, RunState: rs})
	if err != nil {
		return nil, 0, fmt.Errorf("counting filtered dags: %w", err)
	}
	out := make([]domain.DAG, 0, len(rows))
	for _, d := range rows {
		out = append(out, mapDag(d))
	}
	return out, int(total), nil
}

// ListDagsWithFilter returns a page of active DAGs matching the given filter
// criteria and the total count of matching DAGs.
func (r *Repository) ListDagsWithFilter(ctx context.Context, tenant string, filter domain.DagFilter) ([]domain.DAG, int, error) {
	if filter.LastDagRunState != "" && !domain.DagRunState(filter.LastDagRunState).Valid() {
		return nil, 0, domain.Safef(domain.ErrValidation, "last_dag_run_state must be one of queued, running, success or failed")
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, 0, err
	}
	var rs *queries.DagRunState
	if filter.LastDagRunState != "" {
		s := queries.DagRunState(filter.LastDagRunState)
		rs = &s
	}
	rows, err := r.q.ListDagsWithFilter(ctx, queries.ListDagsWithFilterParams{
		TenantID:                    tid,
		Limit:                       toInt32(filter.Limit),
		Offset:                      toInt32(filter.Offset),
		Paused:                      filter.Paused,
		RunState:                    rs,
		DagIDPattern:                strPtr(filter.DagIDPattern),
		DagIDPrefixPattern:          strPtr(filter.DagIDPrefixPattern),
		DagDisplayNamePattern:       strPtr(filter.DagDisplayNamePattern),
		DagDisplayNamePrefixPattern: strPtr(filter.DagDisplayNamePrefixPattern),
		Owners:                      filter.Owners,
		TimetableTypes:              filter.TimetableTypes,
		Tags:                        filter.Tags,
		TagsMatchMode:               strPtr(filter.TagsMatchMode),
		IsFavorite:                  filter.IsFavorite,
		UserID:                      strPtr(filter.UserID),
		OrderBy:                     strPtr(filter.OrderBy),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing dags with filter: %w", err)
	}
	total, err := r.q.CountDagsWithFilter(ctx, queries.CountDagsWithFilterParams{
		TenantID:                    tid,
		Paused:                      filter.Paused,
		RunState:                    rs,
		DagIDPattern:                strPtr(filter.DagIDPattern),
		DagIDPrefixPattern:          strPtr(filter.DagIDPrefixPattern),
		DagDisplayNamePattern:       strPtr(filter.DagDisplayNamePattern),
		DagDisplayNamePrefixPattern: strPtr(filter.DagDisplayNamePrefixPattern),
		Owners:                      filter.Owners,
		TimetableTypes:              filter.TimetableTypes,
		Tags:                        filter.Tags,
		TagsMatchMode:               strPtr(filter.TagsMatchMode),
		IsFavorite:                  filter.IsFavorite,
		UserID:                      strPtr(filter.UserID),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("counting dags with filter: %w", err)
	}
	out := make([]domain.DAG, 0, len(rows))
	for _, d := range rows {
		out = append(out, mapDagWithFilter(d))
	}
	return out, int(total), nil
}

// ListDagTags returns a page of the tenant's distinct DAG tags, narrowed by an
// optional pattern (anywhere in the name) and prefix pattern, and the total.
func (r *Repository) ListDagTags(ctx context.Context, tenant, pattern, prefixPattern string, limit, offset int) (tags []string, total int, err error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, 0, err
	}
	tList, err := r.q.ListTenantDagTags(ctx, queries.ListTenantDagTagsParams{
		TenantID:             tid,
		Limit:                toInt32(limit),
		Offset:               toInt32(offset),
		TagNamePattern:       strPtr(pattern),
		TagNamePrefixPattern: strPtr(prefixPattern),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing dag tags: %w", err)
	}
	count, err := r.q.CountTenantDagTags(ctx, queries.CountTenantDagTagsParams{
		TenantID:             tid,
		TagNamePattern:       strPtr(pattern),
		TagNamePrefixPattern: strPtr(prefixPattern),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("counting dag tags: %w", err)
	}
	return tList, int(count), nil
}

// AddFavorite marks a DAG as a favorite for the user (idempotent).
func (r *Repository) AddFavorite(ctx context.Context, tenant, userID, dagID string) error {
	if err := r.q.AddFavorite(ctx, queries.AddFavoriteParams{Tenant: tenant, UserID: userID, DagID: dagID}); err != nil {
		return fmt.Errorf("adding favorite: %w", err)
	}
	return nil
}

// RemoveFavorite clears a DAG's favorite mark for the user (idempotent).
func (r *Repository) RemoveFavorite(ctx context.Context, tenant, userID, dagID string) error {
	if err := r.q.RemoveFavorite(ctx, queries.RemoveFavoriteParams{Tenant: tenant, UserID: userID, DagID: dagID}); err != nil {
		return fmt.Errorf("removing favorite: %w", err)
	}
	return nil
}

// FavoriteDagIDs returns the set of DAG ids the user has favorited.
func (r *Repository) FavoriteDagIDs(ctx context.Context, tenant, userID string) (map[string]bool, error) {
	ids, err := r.q.ListFavoriteDagIDs(ctx, queries.ListFavoriteDagIDsParams{Tenant: tenant, UserID: userID})
	if err != nil {
		return nil, fmt.Errorf("listing favorites: %w", err)
	}
	set := make(map[string]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return set, nil
}

// ClearDagHistory deletes a DAG's runs (cascading task instances and XCom index
// rows) while keeping the DAG and its versions registered, the safe "clear"
// the UI trash maps to (ADR 0020), and the stored XCom values of those runs.
// Returns ErrNotFound when the DAG is absent, and ErrConflict while a task
// instance of the DAG is running. resetSchedule decides whether the schedule
// starts over (true) or keeps its place after the newest cleared run (false,
// #2872); nil leaves it to dag_clear_keeps_schedule (WithClearKeepsSchedule).
// It reports whether the schedule kept its place.
func (r *Repository) ClearDagHistory(ctx context.Context, tenant, dagID string, resetSchedule *bool) (kept bool, err error) {
	keep := r.clearKeepsSchedule
	if resetSchedule != nil {
		keep = !*resetSchedule
	}
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return false, err
	}
	// Like DeleteDag, the cascade covers every run and task instance of the
	// DAG, so it runs without the API statement timeout.
	err = withoutStatementTimeout(ctx, r.pool, r.q, func(q *queries.Queries) error {
		if perr := r.prepareDagRemoval(ctx, q, dag); perr != nil {
			return perr
		}
		_, cerr := q.ClearDagRuns(ctx, queries.ClearDagRunsParams{TenantID: dag.TenantID, DagID: dag.ID, KeepSchedule: keep})
		return cerr
	})
	if err != nil {
		return false, fmt.Errorf("clearing dag history: %w", err)
	}
	return keep, nil
}

// DagRunStateCounts counts each DAG's runs per state for the Dags list,
// reading at most limit runs per DAG and state (Airflow 3.4 run_state_counts).
// Every state of every DAG found is present, zero filled; a DAG id the tenant
// does not have is left out.
func (r *Repository) DagRunStateCounts(ctx context.Context, tenant string, dagIDs []string, limit int) (map[string]map[string]int, error) {
	out := map[string]map[string]int{}
	if len(dagIDs) == 0 {
		return out, nil
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.DagRunStateCountsCapped(ctx, queries.DagRunStateCountsCappedParams{
		Cap: toInt32(limit), TenantID: tid, DagIds: dagIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("dag run state counts: %w", err)
	}
	for _, row := range rows {
		if out[row.DagIDText] == nil {
			out[row.DagIDText] = map[string]int{}
		}
		out[row.DagIDText][row.State] = int(row.Runs)
	}
	return out, nil
}

// LatestRunPerDag maps every DAG of the tenant that has a run to its newest
// run_id, ordered as /ui/dags orders latest_dag_runs.
func (r *Repository) LatestRunPerDag(ctx context.Context, tenant string) (map[string]string, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.LatestRunPerDag(ctx, tid)
	if err != nil {
		return nil, fmt.Errorf("latest run per dag: %w", err)
	}
	out := make(map[string]string, len(rows))
	for _, row := range rows {
		out[row.DagIDText] = row.RunID
	}
	return out, nil
}

// RecentRunTaskStates counts the task instances (newest try of each task)
// per state of the running runs of dagIDs and of the runs named in runKeys
// ("dag_id/run_id"). A run without task instances has one row with an empty
// state and a zero count. Rows come per DAG, oldest run first.
func (r *Repository) RecentRunTaskStates(ctx context.Context, tenant string, dagIDs, runKeys []string) ([]domain.RunTaskStateCount, error) {
	if len(dagIDs) == 0 {
		return nil, nil
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.RecentRunTaskStateCounts(ctx, queries.RecentRunTaskStateCountsParams{
		TenantID: tid, DagIds: dagIDs, RunKeys: runKeys,
	})
	if err != nil {
		return nil, fmt.Errorf("recent run task states: %w", err)
	}
	out := make([]domain.RunTaskStateCount, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.RunTaskStateCount{
			DagID: row.DagIDText, RunID: row.RunID, RunState: domain.DagRunState(row.RunState),
			TaskState: domain.TaskState(row.TiState), Count: int(row.Tis),
		})
	}
	return out, nil
}

// ListDagTimetableTypes lists the timetable class names of the tenant's active
// DAGs, sorted (Airflow 3.4 /ui/dags/timetable_types).
func (r *Repository) ListDagTimetableTypes(ctx context.Context, tenant string) ([]string, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	types, err := r.q.ListDagTimetableTypes(ctx, tid)
	if err != nil {
		return nil, fmt.Errorf("dag timetable types: %w", err)
	}
	return types, nil
}
