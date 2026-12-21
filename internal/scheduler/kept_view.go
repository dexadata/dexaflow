package scheduler

import (
	"container/heap"
	"maps"
	"slices"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// keptView is the leader's view of the active runs between ticks (ADR 0115
// section 2): the runs in the store's order, the runs the next tick must
// plan, the times it must look at the others again, the totals the tick
// threads across runs (pool occupancy, the instances of capped tasks) and
// the index from an external wait's target to its waiters. Tick goroutine
// only.
type keptView struct {
	runs []RunState
	pos  map[string]int
	// pending are the runs the next tick plans: changed, due, waiting on a
	// shared limit, passed over, or failed. A run leaves the set only once a
	// tick advanced it and nothing in it can move without a change.
	pending map[string]bool
	// pastReaders are the runs whose planning reads their previous run
	// (depends_on_past, #2350). That run may be settled, so the view does not
	// hold it and the feed's rows for it name no run of the view: these runs
	// are read again on every tick while they wait on it.
	pastReaders map[string]bool
	// timers holds when each run must be looked at again for a rule that
	// reads the clock (a retry delay, reschedule_at, next_dispatch_at, the
	// infra re-place backoff, the infra confirmation valve); due is the
	// current time per run, so a stale heap entry is skipped.
	timers timerHeap
	due    map[string]time.Time

	poolsOn, confine bool
	budgets          map[string]int
	// poolBy and poolTotal are the slots each run's queued and running task
	// instances take per pool, and their sum (activePoolCounts, kept).
	poolBy    map[string]map[string]int
	poolTotal map[string]int
	// capBy and capTotal count the queued and running instances of each task
	// with max_active_tis_per_dag, per run and per DAG (activeCappedTasks,
	// kept). A DAG with a capped task keeps an entry, as activeCappedTasks
	// gives one.
	capBy    map[string]map[string]int
	capTotal map[dagRef]map[string]int
	// waitTargets is the target key of each deferred external wait of a run;
	// waiters is the reverse, target key to waiting runs; keyed holds the
	// runs of the view by their own target key (ADR 0115 section 2: a change
	// to run B marks every run that waits on B).
	waitTargets map[string][]string
	waiters     map[string]map[string]bool
	keyed       map[string]map[string]bool
}

// newKeptView builds the view of runs, every run pending.
func newKeptView(runs []RunState, poolsOn, confine bool, budgets map[string]int) *keptView {
	v := &keptView{poolsOn: poolsOn, confine: confine}
	v.reset(runs, budgets)
	return v
}

// reset makes runs, in their order, the whole view; every run is pending.
func (v *keptView) reset(runs []RunState, budgets map[string]int) {
	v.runs = slices.Clone(runs)
	v.pos = make(map[string]int, len(runs))
	v.pending = make(map[string]bool, len(runs))
	v.pastReaders = map[string]bool{}
	v.timers, v.due = nil, map[string]time.Time{}
	v.budgets = budgets
	v.poolBy, v.poolTotal = map[string]map[string]int{}, map[string]int{}
	v.capBy, v.capTotal = map[string]map[string]int{}, map[dagRef]map[string]int{}
	v.waitTargets, v.waiters, v.keyed = map[string][]string{}, map[string]map[string]bool{}, map[string]map[string]bool{}
	for i := range v.runs {
		v.pos[v.runs[i].RunID] = i
		v.pending[v.runs[i].RunID] = true
		v.index(&v.runs[i])
	}
}

// index adds a run's share of the totals and its entries in the indexes.
func (v *keptView) index(r *RunState) {
	if v.poolsOn {
		if c := runPoolCounts(*r, v.budgets, v.confine); len(c) > 0 {
			v.poolBy[r.RunID] = c
			for k, n := range c {
				v.poolTotal[k] += n
			}
		}
	}
	if c, capped := runCappedCounts(*r); capped {
		v.capBy[r.RunID] = c
		ref := dagRef{r.TenantID, r.DagID}
		m := v.capTotal[ref]
		if m == nil {
			m = map[string]int{}
			v.capTotal[ref] = m
		}
		for id, n := range c {
			m[id] += n
		}
	}
	key := targetKey(r.TenantID, r.DagID, r.LogicalDate)
	addTo(v.keyed, key, r.RunID)
	if targets := waitTargetKeys(*r); len(targets) > 0 {
		v.waitTargets[r.RunID] = targets
		for _, t := range targets {
			addTo(v.waiters, t, r.RunID)
		}
	}
	if readsPast(*r) {
		v.pastReaders[r.RunID] = true
	} else {
		delete(v.pastReaders, r.RunID)
	}
}

// unindex removes what index added for r.
func (v *keptView) unindex(r *RunState) {
	for k, n := range v.poolBy[r.RunID] {
		v.poolTotal[k] -= n
		if v.poolTotal[k] == 0 {
			delete(v.poolTotal, k)
		}
	}
	delete(v.poolBy, r.RunID)
	if c, ok := v.capBy[r.RunID]; ok {
		m := v.capTotal[dagRef{r.TenantID, r.DagID}]
		for id, n := range c {
			m[id] -= n
			if m[id] == 0 {
				delete(m, id)
			}
		}
		delete(v.capBy, r.RunID)
	}
	removeFrom(v.keyed, targetKey(r.TenantID, r.DagID, r.LogicalDate), r.RunID)
	for _, t := range v.waitTargets[r.RunID] {
		removeFrom(v.waiters, t, r.RunID)
	}
	delete(v.waitTargets, r.RunID)
	delete(v.pastReaders, r.RunID)
}

func addTo(m map[string]map[string]bool, key, id string) {
	set := m[key]
	if set == nil {
		set = map[string]bool{}
		m[key] = set
	}
	set[id] = true
}

func removeFrom(m map[string]map[string]bool, key, id string) {
	if set := m[key]; set != nil {
		delete(set, id)
		if len(set) == 0 {
			delete(m, key)
		}
	}
}

// apply folds a change set into the view: every reloaded run replaces its
// kept copy or joins the view in the store's order, every gone run leaves
// it, and each is pending with the runs that wait on it.
func (v *keptView) apply(set ChangeSet) {
	reorder := false
	for _, r := range set.Runs {
		reorder = v.upsert(r) || reorder
	}
	for _, id := range set.Gone {
		reorder = v.remove(id) || reorder
	}
	if reorder {
		v.reorder()
	}
}

// upsert replaces or adds run and reports whether the order must be rebuilt.
func (v *keptView) upsert(run RunState) bool {
	v.markWaiters(run)
	v.pending[run.RunID] = true
	i, ok := v.pos[run.RunID]
	if !ok {
		v.runs = append(v.runs, run)
		v.pos[run.RunID] = len(v.runs) - 1
		v.index(&v.runs[len(v.runs)-1])
		return true
	}
	old := &v.runs[i]
	moved := !old.QueuedAt.Equal(run.QueuedAt)
	v.unindex(old)
	v.runs[i] = run
	v.index(&v.runs[i])
	return moved
}

// remove drops a run and reports whether it was in the view.
func (v *keptView) remove(id string) bool {
	i, ok := v.pos[id]
	if !ok {
		delete(v.pending, id)
		return false
	}
	v.markWaiters(v.runs[i])
	v.unindex(&v.runs[i])
	delete(v.pending, id)
	delete(v.due, id)
	delete(v.pos, id)
	v.runs[i].RunID = ""
	return true
}

// markWaiters marks pending the runs that wait on run.
func (v *keptView) markWaiters(run RunState) {
	for id := range v.waiters[targetKey(run.TenantID, run.DagID, run.LogicalDate)] {
		v.pending[id] = true
	}
}

// reorder drops removed runs and sorts the rest by queued_at, the store's
// order; runs with the same queued_at keep their relative order, a new one
// after the others.
func (v *keptView) reorder() {
	kept := v.runs[:0]
	for _, r := range v.runs {
		if r.RunID != "" {
			kept = append(kept, r)
		}
	}
	clear(v.runs[len(kept):])
	v.runs = kept
	slices.SortStableFunc(v.runs, func(a, b RunState) int { return a.QueuedAt.Compare(b.QueuedAt) })
	clear(v.pos)
	for i := range v.runs {
		v.pos[v.runs[i].RunID] = i
	}
}

// setBudgets replaces the pool budgets and recounts each run's pool share,
// whose key depends on them when undefined pools are confined.
func (v *keptView) setBudgets(budgets map[string]int) {
	v.budgets = budgets
	if !v.poolsOn {
		return
	}
	v.poolBy, v.poolTotal = map[string]map[string]int{}, map[string]int{}
	for i := range v.runs {
		r := &v.runs[i]
		if c := runPoolCounts(*r, budgets, v.confine); len(c) > 0 {
			v.poolBy[r.RunID] = c
			for k, n := range c {
				v.poolTotal[k] += n
			}
		}
	}
}

// selection is what the view hands one tick: the runs, the ones to plan,
// and copies of the totals the tick folds its admissions into.
func (v *keptView) selection(now time.Time) *tickRuns {
	v.popDue(now)
	only := make(map[string]bool, len(v.pending)+len(v.pastReaders))
	for id := range v.pending {
		only[id] = true
	}
	for id := range v.pastReaders {
		only[id] = true
	}
	for i := range v.runs {
		v.runs[i].Now = now
	}
	in := &tickRuns{runs: v.runs, only: only, kept: v}
	return in
}

// popDue marks pending every run whose timer has come.
func (v *keptView) popDue(now time.Time) {
	for len(v.timers) > 0 && !now.Before(v.timers[0].at) {
		t, isTimer := heap.Pop(&v.timers).(runTimer)
		if !isTimer {
			continue
		}
		if at, ok := v.due[t.runID]; ok && at.Equal(t.at) {
			delete(v.due, t.runID)
			v.pending[t.runID] = true
		}
	}
}

// settle is the view's side of a finished tick: a run the tick advanced
// without error leaves the pending set unless it still has something to do
// now, and registers when its clock rules next need it. A run the tick
// passed over, or failed on, stays pending.
func (v *keptView) settle(in *tickRuns, now time.Time) {
	for id := range in.only {
		if !in.advanced[id] || in.failed[id] {
			continue
		}
		i, ok := v.pos[id]
		if !ok {
			continue
		}
		run := v.runs[i]
		run.Now = now
		again, at := lookAgain(run)
		if again {
			continue
		}
		delete(v.pending, id)
		v.schedule(id, at)
	}
}

// schedule registers a run's next look, replacing an earlier one.
func (v *keptView) schedule(id string, at time.Time) {
	if at.IsZero() {
		delete(v.due, id)
		return
	}
	if cur, ok := v.due[id]; ok && cur.Equal(at) {
		return
	}
	v.due[id] = at
	heap.Push(&v.timers, runTimer{runID: id, at: at})
}

// reloadIDs lists the runs read again every tick.
func (v *keptView) reloadIDs() []string {
	if len(v.pastReaders) == 0 {
		return nil
	}
	ids := slices.Collect(maps.Keys(v.pastReaders))
	slices.Sort(ids)
	return ids
}

// pools returns the pool budgets and a copy of the occupancy the tick folds
// its admissions into; nil maps with the pool gate off, as loadPoolBudget.
func (v *keptView) pools() (budgets, occupied map[string]int) {
	if !v.poolsOn {
		return nil, nil
	}
	occupied = make(map[string]int, len(v.poolTotal))
	maps.Copy(occupied, v.poolTotal)
	return v.budgets, occupied
}

// cappedCopy is activeCappedTasks over the view, from the kept totals.
func (v *keptView) cappedCopy() map[dagRef]map[string]int {
	if len(v.capTotal) == 0 {
		return nil
	}
	out := make(map[dagRef]map[string]int, len(v.capTotal))
	for ref, m := range v.capTotal {
		out[ref] = maps.Clone(m)
	}
	return out
}

// waitRuns is the part of the view external waits are evaluated over: the
// runs with a deferred external wait and every run one of them targets, in
// the view's order, which yields the waiters externalWaiters finds over the
// whole view.
func (v *keptView) waitRuns() []RunState {
	if len(v.waitTargets) == 0 {
		return nil
	}
	idx := make([]int, 0, 2*len(v.waitTargets))
	seen := map[string]bool{}
	add := func(id string) {
		if i, ok := v.pos[id]; ok && !seen[id] {
			seen[id] = true
			idx = append(idx, i)
		}
	}
	for id, targets := range v.waitTargets {
		add(id)
		for _, t := range targets {
			for target := range v.keyed[t] {
				add(target)
			}
		}
	}
	slices.Sort(idx)
	out := make([]RunState, len(idx))
	for j, i := range idx {
		out[j] = v.runs[i]
	}
	return out
}

// runPoolCounts is activePoolCounts for one run.
func runPoolCounts(r RunState, budgets map[string]int, confine bool) map[string]int {
	var counts map[string]int
	for _, t := range r.Tasks {
		if st := r.States[t.TaskID]; st == domain.TaskStateQueued || st == domain.TaskStateRunning {
			if counts == nil {
				counts = map[string]int{}
			}
			counts[effectivePoolKey(r.TenantID, t.Pool, budgets, confine)] += t.EffectivePoolSlots()
		}
	}
	return counts
}

// runCappedCounts is activeCappedTasks for one run: the active instances of
// its capped tasks, and whether it has a capped task at all.
func runCappedCounts(r RunState) (map[string]int, bool) {
	capped := false
	counts := map[string]int{}
	for _, t := range r.Tasks {
		if t.MaxActiveTisPerDag <= 0 {
			continue
		}
		capped = true
		if st := r.States[t.TaskID]; st == domain.TaskStateQueued || st == domain.TaskStateRunning {
			counts[t.TaskID]++
		}
	}
	return counts, capped
}

// waitTargetKeys lists the target keys of a run's deferred external waits,
// as externalWaiters computes them.
func waitTargetKeys(r RunState) []string {
	var out []string
	for _, t := range r.Tasks {
		if t.Type != domain.TaskTypeExternalWait || t.ExternalWait == nil || r.States[t.TaskID] != domain.TaskStateDeferred {
			continue
		}
		own, err := time.Parse(time.RFC3339Nano, r.LogicalDate)
		if err != nil {
			continue
		}
		target := t.ExternalWait.TargetLogicalDate(own)
		out = append(out, targetKey(r.TenantID, t.ExternalWait.ExternalDagID, target.UTC().Format(time.RFC3339Nano)))
	}
	return out
}

// readsPast reports whether planning the run reads its previous run: a task
// that depends on its past is still in none (the store's waitsOnPastNow).
func readsPast(r RunState) bool {
	for _, t := range r.Tasks {
		if t.WaitsOnPast() && r.States[t.TaskID] == domain.TaskStateNone {
			return true
		}
	}
	return false
}

// lookAgain decides when a run the tick advanced, with nothing written,
// needs planning again without a change: again when something in it can
// move now (a queued run to start, a ready scheduled task a shared limit or
// the dispatch budget held, a retry or reschedule due, a run to finalize),
// else at, the earliest time a rule that reads the clock changes its
// decision, zero for none. It reads the same predicates the planner does.
func lookAgain(run RunState) (again bool, at time.Time) {
	if run.State == domain.DagRunStateQueued {
		return true, time.Time{}
	}
	if _, done := FinalizeRun(run); done {
		return true, time.Time{}
	}
	for _, t := range run.Tasks {
		next, now := taskLookAgain(run, t)
		if now {
			return true, time.Time{}
		}
		if !next.IsZero() && (at.IsZero() || next.Before(at)) {
			at = next
		}
	}
	return false, at
}

// taskLookAgain is lookAgain for one task.
func taskLookAgain(run RunState, t domain.TaskSpec) (at time.Time, now bool) {
	id := t.TaskID
	switch run.States[id] { //nolint:exhaustive // the other states have no clock rule
	case domain.TaskStateScheduled:
		if t.Type == domain.TaskTypeLatestOnly || t.Type == domain.TaskTypeTimeBranch || readyToDispatch(run, id) {
			return time.Time{}, true
		}
		return *run.NextDispatchAt[id], false
	case domain.TaskStateUpForRetry:
		if readyToRetry(run, id) {
			return time.Time{}, true
		}
		return run.EndedAt[id].Add(RetryDelay(run, id)), false
	case domain.TaskStateUpForReschedule:
		if readyToReschedule(run, id) {
			return time.Time{}, true
		}
		return *run.RescheduleAt[id], false
	case domain.TaskStateFailed:
		return failedLookAgain(run, id)
	case domain.TaskStateDeferred:
		return timeWaitLookAgain(run, t)
	}
	return time.Time{}, false
}

// timeWaitLookAgain covers a deferred time wait and a deferred run trigger:
// the run comes due when the wait's target time or the trigger's next poke
// does, so the tick ends the wait (evaluateTimeWaits) or checks the triggered
// run (evaluateTriggers). Other deferred tasks wait on their trigger or on
// the external wait index.
func timeWaitLookAgain(run RunState, t domain.TaskSpec) (at time.Time, now bool) {
	due := run.RescheduleAt[t.TaskID]
	if t.Type == domain.TaskTypeTriggerDagRun && due == nil {
		// Not looked at yet: the first look creates the run.
		return time.Time{}, true
	}
	if (t.Type != domain.TaskTypeTimeWait && t.Type != domain.TaskTypeTriggerDagRun) || due == nil {
		return time.Time{}, false
	}
	if !run.Now.Before(*due) {
		return time.Time{}, true
	}
	return *due, false
}

// failedLookAgain covers a failed task: an app retry is planned now, an
// infra fault waits on the confirmation valve or the re-place backoff.
func failedLookAgain(run RunState, id string) (at time.Time, now bool) {
	if !run.InfraFailed[id] {
		return time.Time{}, retriable(run, id)
	}
	if awaitingInfraConfirmation(run, id) {
		return run.EndedAt[id].Add(InfraConfirmMaxWait), false
	}
	if !infraReplaceable(run, id) {
		return time.Time{}, false
	}
	if readyToInfraReplace(run, id) {
		return time.Time{}, true
	}
	delay := dispatchBackoff(run.InfraAttempts[id]+1) + infraReplaceJitter(run.RunID, id)
	return run.EndedAt[id].Add(delay), false
}

// runTimer is one entry of the timer heap.
type runTimer struct {
	runID string
	at    time.Time
}

// timerHeap orders run timers by time.
type timerHeap []runTimer

func (h timerHeap) Len() int           { return len(h) }
func (h timerHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h timerHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

// Push implements heap.Interface.
func (h *timerHeap) Push(x any) {
	if t, ok := x.(runTimer); ok {
		*h = append(*h, t)
	}
}

// Pop implements heap.Interface.
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
