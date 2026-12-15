package scheduler

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// Kinds of dexaflow_scheduler_shadow_drift_total.
const (
	// shadowPlanMissed: the full tick plans a run the incremental tick would
	// have left alone.
	shadowPlanMissed = "plan_missed"
	// shadowPlanDiffers: both ticks plan the run, differently.
	shadowPlanDiffers = "plan_differs"
	// shadowPlanExtra: the incremental tick plans a write the full tick
	// does not.
	shadowPlanExtra = "plan_extra"
	// shadowView: a run of the kept view differs from the fresh read.
	shadowView = "view"
)

// resync compares the kept view with a fresh read of every active run,
// handed over a page at a time inside the feed's snapshot (ADR 0115 section
// 3). It keeps only the fresh copies of the runs that differ, so it never
// holds a second view.
type resync struct {
	kept  *keptView
	seen  map[string]bool
	fresh []RunState
}

func newResync(kept *keptView) *resync {
	return &resync{kept: kept, seen: map[string]bool{}}
}

// page compares one page of fresh runs with the kept view as it was before
// the feed's changes were folded in; finishResync leaves out the runs the
// feed named.
func (r *resync) page(runs []RunState) error {
	for _, f := range runs {
		r.seen[f.RunID] = true
		i, ok := r.kept.pos[f.RunID]
		if !ok || len(diffRun(r.kept.runs[i], f)) > 0 {
			r.fresh = append(r.fresh, f)
		}
	}
	return nil
}

// finishResync settles a resync once the feed's changes are in the view:
// every difference left, except on the runs the feed named, which the read
// in the same snapshot reloaded, is drift; it is logged, counted, and the
// fresh value replaces the kept one. The totals are then rebuilt from the
// view and compared with the kept ones.
func (s *Scheduler) finishResync(ctx context.Context, rs *resync, set ChangeSet) error {
	named := make(map[string]bool, len(set.Runs)+len(set.Gone))
	for _, r := range set.Runs {
		named[r.RunID] = true
	}
	for _, id := range set.Gone {
		named[id] = true
	}
	s.repairView(rs, named, "")
	budgets, err := s.viewBudgets(ctx)
	if err != nil {
		return err
	}
	s.compareTotals(rs.kept, budgets, "")
	return nil
}

// repairView replaces the kept runs that differ from the fresh read, drops
// the kept runs the read did not see, and counts each difference, as shadow
// drift too when shadowKind is set.
func (s *Scheduler) repairView(rs *resync, named map[string]bool, shadowKind string) {
	kept := rs.kept
	reorder := false
	for _, f := range rs.fresh {
		if named[f.RunID] {
			continue
		}
		fields := []string{"run_missing"}
		if i, ok := kept.pos[f.RunID]; ok {
			if fields = diffRun(kept.runs[i], f); len(fields) == 0 {
				continue
			}
		}
		s.viewDrift(f.RunID, fields, shadowKind)
		reorder = kept.upsert(f) || reorder
	}
	var extra []string
	for id := range kept.pos {
		if !rs.seen[id] && !named[id] {
			extra = append(extra, id)
		}
	}
	slices.Sort(extra)
	for _, id := range extra {
		s.viewDrift(id, []string{"run_extra"}, shadowKind)
		reorder = kept.remove(id) || reorder
	}
	if reorder {
		kept.reorder()
	}
}

// viewDrift logs and counts the drifted fields of one run.
func (s *Scheduler) viewDrift(runID string, fields []string, shadowKind string) {
	s.logger.Warn("the scheduler's kept view drifted from the database; the fresh value replaces it",
		"run", runID, "fields", strings.Join(fields, ","))
	rec, ok := s.recorder.(ViewDriftRecorder)
	if !ok {
		return
	}
	for _, f := range fields {
		rec.RecordSchedulerResyncDrift(f)
	}
	if shadowKind != "" {
		rec.RecordSchedulerShadowDrift(shadowKind)
	}
}

// compareTotals rebuilds the totals from the kept runs and the fresh pool
// budgets, compares them with the kept ones, and replaces them on drift.
func (s *Scheduler) compareTotals(kept *keptView, budgets map[string]int, shadowKind string) {
	var drifted []string
	if !reflect.DeepEqual(nonEmpty(kept.budgets), nonEmpty(budgets)) {
		drifted = append(drifted, "pool_budgets")
	}
	if kept.poolsOn && !reflect.DeepEqual(nonZero(kept.poolTotal), nonZero(activePoolCounts(kept.runs, budgets, kept.confine))) {
		drifted = append(drifted, "pool_occupancy")
	}
	if !equalCapped(kept.capTotal, activeCappedTasks(kept.runs)) {
		drifted = append(drifted, "task_caps")
	}
	fresh := newKeptView(kept.runs, kept.poolsOn, kept.confine, budgets)
	if !reflect.DeepEqual(kept.waiters, fresh.waiters) || !reflect.DeepEqual(kept.keyed, fresh.keyed) {
		drifted = append(drifted, "external_waiters")
	}
	if len(drifted) == 0 {
		return
	}
	s.viewDrift("", drifted, shadowKind)
	kept.budgets = budgets
	kept.poolBy, kept.poolTotal = fresh.poolBy, fresh.poolTotal
	kept.capBy, kept.capTotal = fresh.capBy, fresh.capTotal
	kept.waitTargets, kept.waiters, kept.keyed = fresh.waitTargets, fresh.waiters, fresh.keyed
	kept.pastReaders = fresh.pastReaders
}

func nonEmpty(m map[string]int) map[string]int {
	if len(m) == 0 {
		return nil
	}
	return m
}

func nonZero(m map[string]int) map[string]int {
	out := map[string]int{}
	for k, n := range m {
		if n != 0 {
			out[k] = n
		}
	}
	return out
}

// equalCapped compares capped task counts, a zero count and an absent one
// alike (both admit the same).
func equalCapped(a, b map[dagRef]map[string]int) bool {
	norm := func(m map[dagRef]map[string]int) map[dagRef]map[string]int {
		out := map[dagRef]map[string]int{}
		for ref, counts := range m {
			if c := nonZero(counts); len(c) > 0 {
				out[ref] = c
			}
		}
		return out
	}
	return reflect.DeepEqual(norm(a), norm(b))
}

// compareShadow is shadow mode's comparison (ADR 0115 section 4), made with
// one now and one run order before the full tick is applied: the plan the
// incremental tick would make (the selected runs of the kept view, against
// its kept totals) against the full tick's (every run of the fresh read,
// against totals rebuilt from it), then the kept view against the fresh
// read, which then replaces it. The plans are pure signatures (purePlan):
// the tenant turns, the dispatch caps and budget, the deferred run's
// rotation, materialization, eager promotion, pool reservations and external
// waits are not compared here. TestIncrementalTickWritesWhatTheFullTickWrites
// compares the writes of both ticks with each of them on.
func (s *Scheduler) compareShadow(ctx context.Context, kept *keptView, sel *tickRuns, full []RunState, now time.Time) error {
	fullPlans := s.purePlans(full, nil, now, kept.budgets, activePoolCounts(full, kept.budgets, kept.confine), activeCappedTasks(full))
	_, occupied := kept.pools()
	incPlans := s.purePlans(kept.runs, sel.only, now, kept.budgets, occupied, kept.cappedCopy())
	s.comparePlans(fullPlans, incPlans, sel.only)
	rs := newResync(kept)
	if err := rs.page(full); err != nil {
		return err
	}
	s.repairView(rs, nil, shadowView)
	budgets, err := s.viewBudgets(ctx)
	if err != nil {
		return err
	}
	s.compareTotals(kept, budgets, shadowView)
	return nil
}

// comparePlans counts the runs whose plans differ.
func (s *Scheduler) comparePlans(full, inc map[string]string, only map[string]bool) {
	ids := slices.Collect(maps.Keys(full))
	for id := range inc {
		if _, ok := full[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		f, i := full[id], inc[id]
		if f == i {
			continue
		}
		kind := shadowPlanDiffers
		switch {
		case i == "" && !only[id]:
			kind = shadowPlanMissed
		case f == "":
			kind = shadowPlanExtra
		}
		s.logger.Warn("the incremental tick plans a run differently from the full tick",
			"run", id, "kind", kind, "full", f, "incremental", i)
		if rec, ok := s.recorder.(ViewDriftRecorder); ok {
			rec.RecordSchedulerShadowDrift(kind)
		}
	}
}

// purePlans is the plan of each run of runs (every one, or those in only)
// with nothing applied: whether a queued run starts, its task transitions
// and the state it finalizes in, as a signature. Runs with nothing to do
// are left out.
func (s *Scheduler) purePlans(runs []RunState, only map[string]bool, now time.Time, budgets, occupied map[string]int, capped map[dagRef]map[string]int) map[string]string {
	startable, _ := startableQueued(runs)
	out := map[string]string{}
	for i := range runs {
		r := runs[i]
		if only != nil && !only[r.RunID] {
			continue
		}
		if sig := s.purePlan(r, startable[r.RunID], now, budgets, occupied, capped); sig != "" {
			out[r.RunID] = sig
		}
	}
	return out
}

// purePlan is one run's plan signature.
func (s *Scheduler) purePlan(r RunState, startable bool, now time.Time, budgets, occupied map[string]int, capped map[dagRef]map[string]int) string {
	if r.State != domain.DagRunStateRunning {
		if startable {
			return "start"
		}
		return ""
	}
	r.Now = now
	r.ActiveTaskCount = runActiveTasks(r)
	r.PoolsEnabled = s.poolsEnabled
	r.ConfineUndefinedPools = s.confineUndefinedPools
	r.PoolBudgets, r.PoolActive = budgets, occupied
	r.PoolReservations = s.poolReservations
	r.DagTaskActive = capped[dagRef{r.TenantID, r.DagID}]
	planned, _ := planRun(r)
	parts := make([]string, 0, len(planned)+1)
	for _, t := range planned {
		parts = append(parts, t.TaskID+">"+string(t.To))
	}
	slices.Sort(parts)
	if state, done := FinalizeRun(r); done {
		parts = append(parts, "run>"+string(state))
	}
	return strings.Join(parts, ";")
}

// diffRun lists the fields the store projects in which a and b differ. The
// fields that follow from the DAG version (the tasks, their retry settings,
// the schedule, the alerts) are compared through DagVersionID, and the
// fields the tick sets itself (Now, the limits) are left out.
func diffRun(a, b RunState) []string {
	var out []string
	check := func(name string, equal bool) {
		if !equal {
			out = append(out, name)
		}
	}
	check("display_run_id", a.DisplayRunID == b.DisplayRunID)
	check("logical_date", a.LogicalDate == b.LogicalDate)
	check("trigger", a.Trigger == b.Trigger)
	check("dag_version_id", a.DagVersionID == b.DagVersionID && a.DagID == b.DagID)
	check("queued_at", a.QueuedAt.Equal(b.QueuedAt))
	check("tenant_id", a.TenantID == b.TenantID)
	check("state", a.State == b.State)
	check("held", a.Held == b.Held)
	check("suspension", a.Suspension == b.Suspension)
	check("max_active_runs", a.MaxActiveRuns == b.MaxActiveRuns)
	check("states", maps.Equal(a.States, b.States))
	check("tries", maps.Equal(a.Tries, b.Tries) && maps.Equal(a.MaxTries, b.MaxTries))
	check("ended_at", equalTimes(a.EndedAt, b.EndedAt))
	check("reschedule_at", equalTimes(a.RescheduleAt, b.RescheduleAt))
	check("next_dispatch_at", equalTimes(a.NextDispatchAt, b.NextDispatchAt))
	check("dispatch_attempts", maps.Equal(a.DispatchAttempts, b.DispatchAttempts))
	check("infra", maps.Equal(a.InfraFailed, b.InfraFailed) && maps.Equal(a.InfraProvisional, b.InfraProvisional) &&
		maps.Equal(a.InfraAttempts, b.InfraAttempts))
	check("branch_decision", reflect.DeepEqual(nonEmptyMap(a.BranchDecision), nonEmptyMap(b.BranchDecision)))
	check("past", reflect.DeepEqual(a.Past, b.Past))
	return out
}

func nonEmptyMap[K comparable, V any](m map[K]V) map[K]V {
	if len(m) == 0 {
		return nil
	}
	return m
}

// equalTimes compares two maps of optional times by instant.
func equalTimes(a, b map[string]*time.Time) bool {
	if len(a) != len(b) {
		return false
	}
	for k, x := range a {
		y, ok := b[k]
		if !ok || (x == nil) != (y == nil) || (x != nil && !x.Equal(*y)) {
			return false
		}
	}
	return true
}
