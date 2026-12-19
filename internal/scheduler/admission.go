package scheduler

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// waitsForUnpause reports whether the tick must leave the run untouched: a
// queued run of a paused DAG is not started until the DAG is unpaused (#1705),
// nor one of a tenant suspended in drain or stop mode until it is resumed
// (#2181). It stays in the snapshot the caps are computed from (see
// RunState.Held).
func (r RunState) waitsForUnpause() bool {
	return (r.Held || r.Suspension.HoldsDispatch()) && r.State == domain.DagRunStateQueued
}

// startableQueuedRuns returns the queued runs this tick moves to running, by
// RunID. Like Airflow's _start_queued_dagruns (#1766), it takes the queued
// runs of unpaused DAGs oldest logical date first and starts one only while
// its DAG has fewer than max_active_runs runs in running; the count starts
// from the running runs in the snapshot, held ones included, and grows with
// each start. A queued run left out waits, untouched, for a later tick: it is
// not planned and nothing of it is dispatched. A non-positive max_active_runs
// is unlimited, as in hasHeadroom.
func (s *Scheduler) startableQueuedRuns(runs []RunState) map[string]bool {
	startable, capped := startableQueued(runs)
	for range capped {
		s.record("max_active_runs_start_cap")
	}
	return startable
}

// startableQueued is startableQueuedRuns without the metric: the runs it
// starts, and how many queued runs their DAG's max_active_runs held.
func startableQueued(runs []RunState) (startable map[string]bool, capped int) {
	// queued holds an index into runs (so no RunState is copied) and the
	// run's logical date, parsed once.
	type candidate struct {
		idx     int
		logical time.Time
	}
	var queued []candidate
	running := map[dagRef]int{}
	for i := range runs {
		switch {
		case runs[i].State == domain.DagRunStateRunning:
			running[dagRef{runs[i].TenantID, runs[i].DagID}]++
		case runs[i].State == domain.DagRunStateQueued && !runs[i].waitsForUnpause():
			queued = append(queued, candidate{i, runs[i].logicalTime()})
		}
	}
	if len(queued) == 0 {
		return nil, 0
	}
	sort.SliceStable(queued, func(i, j int) bool { return queued[i].logical.Before(queued[j].logical) })
	startable = make(map[string]bool, len(queued))
	for _, c := range queued {
		run := &runs[c.idx]
		key := dagRef{run.TenantID, run.DagID}
		if run.MaxActiveRuns > 0 && running[key] >= run.MaxActiveRuns {
			capped++
			continue
		}
		running[key]++
		startable[run.RunID] = true
	}
	return startable, capped
}

// logicalTime parses the run's logical date. A run without one, or with one
// that does not parse, sorts first, keeping its snapshot order (queued_at).
func (r RunState) logicalTime() time.Time {
	t, err := time.Parse(time.RFC3339Nano, r.LogicalDate)
	if err != nil {
		return time.Time{}
	}
	return t
}

// openDispatchWindow starts the tick's dispatch accounting: the deadline the
// dispatch budget sets and the per-tenant dispatch counts.
func (s *Scheduler) openDispatchWindow() {
	s.dispatchDeadline = time.Time{}
	if s.dispatchTickBudget > 0 {
		s.dispatchDeadline = s.clock().Add(s.dispatchTickBudget)
	}
	clear(s.tenantDispatches)
}

// holdDispatch reports whether the tick must leave run's next ready task
// scheduled instead of dispatching it: the run's tenant is suspended in drain
// or stop mode, an earlier dispatch this tick was
// deferred, the tick's dispatch budget is spent, or the run's tenant used its
// dispatches for this tick. A held task is not touched, so it costs no dispatch
// attempt and no backoff, and the next tick offers it again. When the budget
// runs out, run is remembered so the next tick starts after it.
func (s *Scheduler) holdDispatch(run RunState) bool {
	// A tenant suspended in drain or stop mode gets no dispatch (#2181). The
	// task stays scheduled and is offered again once the tenant is resumed.
	if run.Suspension.HoldsDispatch() {
		s.holds++
		return true
	}
	if s.deferredRun != "" {
		s.holds++
		return true
	}
	if !s.dispatchDeadline.IsZero() && !s.clock().Before(s.dispatchDeadline) {
		s.deferredRun = run.RunID
		s.logger.Debug("dispatch budget for this tick spent; the remaining tasks wait for the next tick",
			"run", run.RunID, "budget", s.dispatchTickBudget)
		s.record("dispatch_budget_spent")
		s.holds++
		return true
	}
	if s.dispatchTenantLimit > 0 && s.tenantDispatches[run.TenantID] >= s.dispatchTenantLimit {
		s.holds++
		return true
	}
	if s.overShare(run.TenantID) {
		s.holds++
		return true
	}
	return false
}

// rotateAfter returns the index the tick starts advancing runs at: right after
// the run whose dispatch was deferred last tick, or 0 when none was (or it is no
// longer active), which keeps the store's order whenever the buffer kept up.
func rotateAfter(runs []RunState, deferredRun string) int {
	if deferredRun == "" {
		return 0
	}
	for i := range runs {
		if runs[i].RunID == deferredRun {
			return (i + 1) % len(runs)
		}
	}
	return 0
}

// runActiveTasks counts the run's task instances that occupy a
// max_active_tasks slot, those queued or running. It is what the admission
// gate subtracts from the run's cap (ADR 0053 Stage 1, per run since #2427).
// It reads the states Step already loaded, so it adds no per-tick query.
func runActiveTasks(run RunState) int {
	active := 0
	for _, st := range run.States {
		if st == domain.TaskStateQueued || st == domain.TaskStateRunning {
			active++
		}
	}
	return active
}

// activeCappedTasks counts, per DAG, the queued or running instances of each
// task that declares max_active_tis_per_dag (#2428), across every active run
// in the snapshot. A DAG without a capped task gets no entry, so the gate
// costs nothing where it is not used. It reads the runs Step already loaded.
func activeCappedTasks(runs []RunState) map[dagRef]map[string]int {
	var out map[dagRef]map[string]int
	for i := range runs {
		for _, t := range runs[i].Tasks {
			if t.MaxActiveTisPerDag <= 0 {
				continue
			}
			ref := dagRef{runs[i].TenantID, runs[i].DagID}
			if out == nil {
				out = map[dagRef]map[string]int{}
			}
			m := out[ref]
			if m == nil {
				m = map[string]int{}
				out[ref] = m
			}
			if st := runs[i].States[t.TaskID]; st == domain.TaskStateQueued || st == domain.TaskStateRunning {
				m[t.TaskID]++
			}
		}
	}
	return out
}

// foldTaskAdmissions adds a run's admissions of capped tasks to its DAG's
// counts, so the DAG's later runs in the tick see them.
func foldTaskAdmissions(active map[dagRef]map[string]int, ref dagRef, admitted map[string]int) {
	if len(admitted) == 0 {
		return
	}
	m := active[ref]
	if m == nil {
		// Unreachable while only capped tasks are charged: a capped task gives
		// its DAG an entry. Kept so a fold never writes to a nil map.
		return
	}
	for id, n := range admitted {
		m[id] += n
	}
}

// dagRef identifies a DAG across tenants. A dag_id is unique only within its
// tenant, so the per-DAG caps (max_active_runs) and the
// once-per-schedule warnings key on the (tenant, dag_id) pair: two tenants that
// both own an "etl" DAG never share a budget (#209). A struct key costs no
// allocation per lookup and cannot collide the way a joined string could.
type dagRef struct{ tenantID, dagID string }

// loadPoolBudget prepares the cross-DAG named-pool admission state for a tick
// (ADR 0053 Stage 3): the per-pool slot caps (queried once) and the current
// per-pool occupancy (derived from the runs already loaded). It is a strict
// no-op on the Lite/non-Pro path, it returns nil maps and issues NO pool query,
// so a Lite tick is byte-identical to the pre-pool behavior. A query error is
// returned so the tick surfaces it rather than silently disabling the gate.
func (s *Scheduler) loadPoolBudget(ctx context.Context, runs []RunState) (budgets, occupied map[string]int, err error) {
	if !s.poolsEnabled {
		return nil, nil, nil
	}
	budgets, err = s.store.PoolBudgets(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("loading pool budgets: %w", err)
	}
	return budgets, activePoolCounts(runs, budgets, s.confineUndefinedPools), nil
}

// activePoolCounts tallies, per pool (keyed by PoolKey), the slots already
// occupied: the pool_slots of every task instance queued or running across
// every active run, cross-DAG (ADR 0053 Stage 3, weighted by ADR 0066). A task instance's pool is its spec pool, or the
// implicit default pool. Reuses the runs Step already loaded, so it adds no
// per-tick query. Only built on the Pro path (see loadPoolBudget). With confine
// set, an undefined pool is charged to default_pool, the same pool admission
// charges it to.
func activePoolCounts(runs []RunState, budgets map[string]int, confine bool) map[string]int {
	counts := make(map[string]int, len(runs))
	for i := range runs {
		for _, t := range runs[i].Tasks {
			if st := runs[i].States[t.TaskID]; st == domain.TaskStateQueued || st == domain.TaskStateRunning {
				counts[effectivePoolKey(runs[i].TenantID, t.Pool, budgets, confine)] += t.EffectivePoolSlots()
			}
		}
	}
	return counts
}
