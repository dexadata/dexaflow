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
// still in none (#2350): index into the tick's runs, its ids and its
// version's catchup.
type pastCandidate struct {
	index    int
	runID    pgtype.UUID
	tenantID pgtype.UUID
	catchup  bool
}

// waitsOnPastNow reports whether a run has a task that depends on its past
// and is still in none: only such a run needs its previous run read.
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
// wait_for_downstream.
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
		for _, t := range tasks {
			if !t.WaitsOnPast() {
				continue
			}
			add(t.TaskID)
			if t.WaitForDownstream {
				for _, d := range tasks {
					for _, u := range d.DependsOn {
						if u == t.TaskID {
							add(d.TaskID)
						}
					}
				}
			}
		}
	}
	return ids
}

// loadPastRuns sets Past on each candidate run that has a previous run
// (#2350): three reads per tick at most, whatever the number of candidates,
// plus one per run whose waiting task with ignore_first_depends_on_past has
// no instance in the previous run. A run with no previous run keeps a nil
// Past, which holds nothing.
func (s *SchedulerStore) loadPastRuns(ctx context.Context, runs []scheduler.RunState, cands []pastCandidate) error {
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
	prev, err := s.q.ListPreviousDagRuns(ctx, params)
	if err != nil {
		return fmt.Errorf("listing previous runs: %w", err)
	}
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
	rows, err := s.q.ListPastTaskStates(ctx, states)
	if err != nil {
		return fmt.Errorf("listing previous task states: %w", err)
	}
	byPrev := make(map[pgtype.UUID]map[string]domain.TaskState, len(prev))
	for _, r := range rows {
		m := byPrev[r.DagRunID]
		if m == nil {
			m = map[string]domain.TaskState{}
			byPrev[r.DagRunID] = m
		}
		m[r.TaskID] = domain.TaskState(r.State)
	}
	for _, p := range prev {
		c := byRun[p.RunID]
		past := &scheduler.PastRun{States: byPrev[p.PreviousID]}
		if past.States == nil {
			past.States = map[string]domain.TaskState{}
		}
		if err := s.loadEarlier(ctx, runs[c.index], c, past); err != nil {
			return err
		}
		runs[c.index].Past = past
	}
	return nil
}

// loadEarlier fills Past.Earlier for the run's waiting tasks with
// ignore_first_depends_on_past that have no instance in the previous run: the
// only case that reads it. Most ticks ask nothing.
func (s *SchedulerStore) loadEarlier(ctx context.Context, run scheduler.RunState, c pastCandidate, past *scheduler.PastRun) error {
	var ask []string
	for _, t := range run.Tasks {
		if !t.WaitsOnPast() || !t.IgnoreFirstDependsOnPast || run.States[t.TaskID] != domain.TaskStateNone {
			continue
		}
		if _, ok := past.States[t.TaskID]; !ok {
			ask = append(ask, t.TaskID)
		}
	}
	if len(ask) == 0 {
		return nil
	}
	found, err := s.q.ListTasksWithEarlierInstance(ctx, queries.ListTasksWithEarlierInstanceParams{
		TaskIds: ask, RunID: c.runID, TenantID: c.tenantID,
	})
	if err != nil {
		return fmt.Errorf("listing earlier task instances: %w", err)
	}
	if len(found) > 0 {
		past.Earlier = make(map[string]bool, len(found))
		for _, id := range found {
			past.Earlier[id] = true
		}
	}
	return nil
}
