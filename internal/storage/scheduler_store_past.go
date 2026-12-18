package storage

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// pastCandidate is an active run with a task that waits on its past and is
// still in none (#2350): index into the tick's runs, its ids, and its
// version's catchup and start_date.
type pastCandidate struct {
	index     int
	runID     pgtype.UUID
	tenantID  pgtype.UUID
	catchup   bool
	startDate pgtype.Timestamptz
}

// waitsOnPastNow reports whether a run has a task that depends on its past
// and is still in none: only such a run needs its previous run read. A task
// in up_for_retry or up_for_reschedule reads it on the tick after it is back
// in none; the planner does not start it in the tick that releases it.
func waitsOnPastNow(run scheduler.RunState) bool {
	for _, t := range run.Tasks {
		if t.WaitsOnPast() && run.States[t.TaskID] == domain.TaskStateNone {
			return true
		}
	}
	return false
}

// pastTaskIDs is the set of tasks whose previous instance the candidates
// read: each waiting task, and the direct downstream tasks of one with
// wait_for_downstream. One pass over each candidate's tasks and edges.
func pastTaskIDs(runs []scheduler.RunState, cands []pastCandidate) []string {
	seen := map[string]bool{}
	var ids []string
	add := func(id string) {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	for _, c := range cands {
		tasks := runs[c.index].Tasks
		var downstreamOf map[string]bool
		for _, t := range tasks {
			if !t.WaitsOnPast() {
				continue
			}
			add(t.TaskID)
			if t.WaitForDownstream {
				if downstreamOf == nil {
					downstreamOf = map[string]bool{}
				}
				downstreamOf[t.TaskID] = true
			}
		}
		if downstreamOf == nil {
			continue
		}
		for _, d := range tasks {
			for _, u := range d.DependsOn {
				if downstreamOf[u] {
					add(d.TaskID)
					break
				}
			}
		}
	}
	return ids
}

// loadPastRuns sets Past on each candidate run that has a previous run
// (#2350), in three reads per tick at most whatever the number of
// candidates: the previous runs, their instances of the tasks read, and the
// earlier instances ignore_first_depends_on_past asks about. A run with no
// previous run keeps a nil Past, which holds nothing; so does a run of a DAG
// with catchup on whose previous run is before the DAG's start_date, as in
// Airflow, where the task was not active back then.
func (s *SchedulerStore) loadPastRuns(ctx context.Context, q *queries.Queries, runs []scheduler.RunState, cands []pastCandidate) error {
	if len(cands) == 0 {
		return nil
	}
	params := queries.ListPreviousDagRunsParams{
		RunIds:    make([]pgtype.UUID, len(cands)),
		TenantIds: make([]pgtype.UUID, len(cands)),
		Catchup:   make([]bool, len(cands)),
	}
	byRun := make(map[pgtype.UUID]pastCandidate, len(cands))
	for i, c := range cands {
		params.RunIds[i], params.TenantIds[i], params.Catchup[i] = c.runID, c.tenantID, c.catchup
		byRun[c.runID] = c
	}
	all, err := q.ListPreviousDagRuns(ctx, params)
	if err != nil {
		return fmt.Errorf("listing previous runs: %w", err)
	}
	prev := sinceStartDate(all, byRun)
	if len(prev) == 0 {
		return nil
	}
	states := queries.ListPastTaskStatesParams{
		RunIds:    make([]pgtype.UUID, len(prev)),
		TenantIds: make([]pgtype.UUID, len(prev)),
		TaskIds:   pastTaskIDs(runs, cands),
	}
	for i, p := range prev {
		states.RunIds[i], states.TenantIds[i] = p.PreviousID, p.TenantID
	}
	rows, err := q.ListPastTaskStates(ctx, states)
	if err != nil {
		return fmt.Errorf("listing previous task states: %w", err)
	}
	byPrev := statesByRun(rows, len(prev))
	var earlier queries.ListTasksWithEarlierInstanceParams
	for _, p := range prev {
		c := byRun[p.RunID]
		past := &scheduler.PastRun{
			States: byPrev[p.PreviousID],
			Queued: p.PreviousState == queries.DagRunStateQueued,
		}
		if past.States == nil {
			past.States = map[string]domain.TaskState{}
		}
		runs[c.index].Past = past
		for _, id := range firstInstanceAsks(runs[c.index], past) {
			earlier.RunIds = append(earlier.RunIds, c.runID)
			earlier.TenantIds = append(earlier.TenantIds, c.tenantID)
			earlier.TaskIds = append(earlier.TaskIds, id)
		}
	}
	return s.loadEarlier(ctx, q, runs, byRun, earlier)
}

// sinceStartDate drops a previous run before the DAG's start_date when the
// DAG catches up: Airflow passes the task then, as it was not active back
// then.
func sinceStartDate(all []queries.ListPreviousDagRunsRow, byRun map[pgtype.UUID]pastCandidate) []queries.ListPreviousDagRunsRow {
	prev := all[:0]
	for _, p := range all {
		c := byRun[p.RunID]
		if c.catchup && c.startDate.Valid && p.PreviousLogicalDate.Time.Before(c.startDate.Time) {
			continue
		}
		prev = append(prev, p)
	}
	return prev
}

// statesByRun groups previous task states by run.
func statesByRun(rows []queries.ListPastTaskStatesRow, runs int) map[pgtype.UUID]map[string]domain.TaskState {
	byPrev := make(map[pgtype.UUID]map[string]domain.TaskState, runs)
	for _, r := range rows {
		m := byPrev[r.DagRunID]
		if m == nil {
			m = map[string]domain.TaskState{}
			byPrev[r.DagRunID] = m
		}
		m[r.TaskID] = domain.TaskState(r.State)
	}
	return byPrev
}

// firstInstanceAsks lists the run's waiting tasks with
// ignore_first_depends_on_past that have no instance in the previous run:
// the only ones whose earlier instances matter. A queued previous run holds
// them anyway, so they ask nothing then.
func firstInstanceAsks(run scheduler.RunState, past *scheduler.PastRun) []string {
	if past.Queued {
		return nil
	}
	var ask []string
	for _, t := range run.Tasks {
		if !t.WaitsOnPast() || !t.IgnoreFirstDependsOnPast || run.States[t.TaskID] != domain.TaskStateNone {
			continue
		}
		if _, ok := past.States[t.TaskID]; !ok {
			ask = append(ask, t.TaskID)
		}
	}
	return ask
}

// loadEarlier fills Past.Earlier from one read for every (run, task) pair
// asked. Most ticks ask nothing.
func (s *SchedulerStore) loadEarlier(ctx context.Context, q *queries.Queries, runs []scheduler.RunState, byRun map[pgtype.UUID]pastCandidate, ask queries.ListTasksWithEarlierInstanceParams) error {
	if len(ask.RunIds) == 0 {
		return nil
	}
	found, err := q.ListTasksWithEarlierInstance(ctx, ask)
	if err != nil {
		return fmt.Errorf("listing earlier task instances: %w", err)
	}
	for _, f := range found {
		past := runs[byRun[f.RunID].index].Past
		if past.Earlier == nil {
			past.Earlier = map[string]bool{}
		}
		past.Earlier[f.TaskID] = true
	}
	return nil
}
