package scheduler

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// lookAgain registers the time each clock rule of the planner next changes
// its decision, and asks for a plan now when one already has (ADR 0115
// section 2: the heap of the rules that read the clock).
func TestLookAgainFollowsTheClockRules(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	ended := now.Add(-time.Second)
	base := func(state domain.TaskState) RunState {
		return RunState{RunID: "r", State: domain.DagRunStateRunning, Now: now,
			Tasks:  []domain.TaskSpec{{TaskID: "a"}, {TaskID: "z"}},
			States: map[string]domain.TaskState{"a": state, "z": domain.TaskStateRunning},
			Tries:  map[string]int{"a": 1}, MaxTries: map[string]int{"a": 1},
			EndedAt: map[string]*time.Time{"a": &ended}, RetryDelaySeconds: map[string]int{"a": 10},
			InfraFailed: map[string]bool{}, InfraProvisional: map[string]bool{}, InfraAttempts: map[string]int{}}
	}
	retry := base(domain.TaskStateUpForRetry)
	reschedule := base(domain.TaskStateUpForReschedule)
	reschedule.RescheduleAt = map[string]*time.Time{"a": ptime(now.Add(5 * time.Second))}
	backoff := base(domain.TaskStateScheduled)
	backoff.NextDispatchAt = map[string]*time.Time{"a": ptime(now.Add(7 * time.Second))}
	ready := base(domain.TaskStateScheduled)
	provisional := base(domain.TaskStateFailed)
	provisional.InfraFailed["a"], provisional.InfraProvisional["a"] = true, true
	replace := base(domain.TaskStateFailed)
	replace.InfraFailed["a"] = true
	retriableFail := base(domain.TaskStateFailed)
	retriableFail.MaxTries["a"] = 2
	queued := base(domain.TaskStateNone)
	queued.State = domain.DagRunStateQueued
	finished := base(domain.TaskStateSuccess)
	finished.States["z"] = domain.TaskStateSuccess
	running := base(domain.TaskStateRunning)
	cases := map[string]struct {
		run   RunState
		again bool
		at    time.Time
	}{
		"retry delay":            {run: retry, at: ended.Add(10 * time.Second)},
		"reschedule_at":          {run: reschedule, at: now.Add(5 * time.Second)},
		"next_dispatch_at":       {run: backoff, at: now.Add(7 * time.Second)},
		"ready to dispatch":      {run: ready, again: true},
		"infra confirmation":     {run: provisional, at: ended.Add(InfraConfirmMaxWait)},
		"infra re-place backoff": {run: replace, at: ended.Add(dispatchBackoff(1) + infraReplaceJitter("r", "a"))},
		"app retry":              {run: retriableFail, again: true},
		"queued run":             {run: queued, again: true},
		"run to finalize":        {run: finished, again: true},
		"nothing to do":          {run: running},
	}
	for name, c := range cases {
		again, at := lookAgain(c.run)
		if again != c.again || !at.Equal(c.at) {
			t.Errorf("%s: lookAgain = %v, %v; want %v, %v", name, again, at, c.again, c.at)
		}
		if c.at.IsZero() || c.again {
			continue
		}
		// At its time, the planner does act on the run, and a moment
		// earlier it does not: the registered time is the rule's.
		before, at2 := c.run, c.run
		before.Now, at2.Now = c.at.Add(-time.Millisecond), c.at
		if len(PlanRun(before)) != 0 {
			t.Errorf("%s: the planner acts before the registered time", name)
		}
		if _, done := FinalizeRun(at2); len(PlanRun(at2)) == 0 && !done && name != "infra confirmation" {
			t.Errorf("%s: the planner does not act at the registered time", name)
		}
	}
}

func viewRunN(id string, queued time.Time, states map[string]domain.TaskState) RunState {
	return RunState{RunID: id, DagID: "d", TenantID: "t", State: domain.DagRunStateRunning, QueuedAt: queued,
		LogicalDate: queued.Format(time.RFC3339Nano),
		Tasks: []domain.TaskSpec{
			{TaskID: "a", Pool: "p", PoolSlots: 2},
			{TaskID: "b", MaxActiveTisPerDag: 1},
		},
		States: states}
}

// The view keeps the store's order through reloads, new runs and gone runs,
// and keeps the totals the full tick would rebuild from it.
func TestKeptViewKeepsOrderAndTotals(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	active := map[string]domain.TaskState{"a": domain.TaskStateRunning, "b": domain.TaskStateQueued}
	idle := map[string]domain.TaskState{"a": domain.TaskStateNone, "b": domain.TaskStateNone}
	budgets := map[string]int{PoolKey("t", "p"): 4}
	v := newKeptView([]RunState{viewRunN("r1", t0, active), viewRunN("r3", t0.Add(3*time.Second), idle)}, true, false, budgets)
	v.apply(ChangeSet{
		Runs: []RunState{viewRunN("r2", t0.Add(2*time.Second), active), viewRunN("r3", t0.Add(3*time.Second), active)},
		Gone: []string{"r1", "missing"},
	})
	ids := make([]string, 0, len(v.runs))
	for _, r := range v.runs {
		ids = append(ids, r.RunID)
	}
	if !slices.Equal(ids, []string{"r2", "r3"}) {
		t.Errorf("order = %v, want [r2 r3]", ids)
	}
	if got, want := v.poolTotal, activePoolCounts(v.runs, budgets, false); !reflect.DeepEqual(got, want) {
		t.Errorf("pool totals = %v, rebuilt %v", got, want)
	}
	if !equalCapped(v.capTotal, activeCappedTasks(v.runs)) {
		t.Errorf("capped totals = %v, rebuilt %v", v.capTotal, activeCappedTasks(v.runs))
	}
	_, occupied := v.pools()
	occupied[PoolKey("t", "p")] += 10
	if v.poolTotal[PoolKey("t", "p")] == occupied[PoolKey("t", "p")] {
		t.Error("the tick's admissions wrote through to the kept totals")
	}
}

// A run that waits on its past is read again on every tick, since the run
// it reads may be settled and out of the view (depends_on_past, #2350).
func TestKeptViewReloadsTheRunsThatReadTheirPast(t *testing.T) {
	run := RunState{RunID: "r1", State: domain.DagRunStateRunning,
		Tasks:  []domain.TaskSpec{{TaskID: "a", DependsOnPast: true}},
		States: map[string]domain.TaskState{"a": domain.TaskStateNone}}
	v := newKeptView([]RunState{run}, false, false, nil)
	if got := v.reloadIDs(); !slices.Equal(got, []string{"r1"}) {
		t.Errorf("reloadIDs = %v, want [r1]", got)
	}
	in := v.selection(time.Now())
	if !in.only["r1"] {
		t.Error("a run that reads its past is not planned every tick")
	}
	run.States = map[string]domain.TaskState{"a": domain.TaskStateRunning}
	v.apply(ChangeSet{Runs: []RunState{run}})
	if got := v.reloadIDs(); len(got) != 0 {
		t.Errorf("reloadIDs = %v after the task started, want none", got)
	}
}

// External waits are evaluated over the waiters and their targets only, and
// find what they find over the whole view; a change to a target marks its
// waiters (ADR 0115 section 2).
func TestKeptViewIndexesExternalWaiters(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	logical := now.Add(-time.Hour)
	target := RunState{RunID: "target", TenantID: "t", DagID: "up", State: domain.DagRunStateRunning,
		LogicalDate: logical.Format(time.RFC3339Nano), QueuedAt: now.Add(-3 * time.Minute),
		Tasks:  []domain.TaskSpec{{TaskID: "x"}},
		States: map[string]domain.TaskState{"x": domain.TaskStateSuccess}}
	waiter := RunState{RunID: "waiter", TenantID: "t", DagID: "down", State: domain.DagRunStateRunning,
		LogicalDate: logical.Format(time.RFC3339Nano), QueuedAt: now.Add(-2 * time.Minute),
		Tasks: []domain.TaskSpec{{TaskID: "w", Type: domain.TaskTypeExternalWait,
			ExternalWait: &domain.ExternalWaitSpec{ExternalDagID: "up", ExternalTaskIDs: []string{"x"}}}},
		States:       map[string]domain.TaskState{"w": domain.TaskStateDeferred},
		RescheduleAt: map[string]*time.Time{"w": ptime(now.Add(time.Hour))}}
	other := RunState{RunID: "other", TenantID: "t", DagID: "elsewhere", State: domain.DagRunStateRunning,
		LogicalDate: logical.Format(time.RFC3339Nano), QueuedAt: now.Add(-time.Minute),
		Tasks: []domain.TaskSpec{{TaskID: "y"}}, States: map[string]domain.TaskState{"y": domain.TaskStateRunning}}
	all := []RunState{target, waiter, other}
	v := newKeptView(all, false, false, nil)
	sub := v.waitRuns()
	if len(sub) != 2 || sub[0].RunID != "target" || sub[1].RunID != "waiter" {
		t.Fatalf("waitRuns = %v, want the target and the waiter in order", sub)
	}
	if got, want := externalWaiters(sub, now), externalWaiters(all, now); !reflect.DeepEqual(got, want) || len(want) != 1 {
		t.Errorf("waiters over the subset = %+v, over the view %+v", got, want)
	}
	clear(v.pending)
	target.States = map[string]domain.TaskState{"x": domain.TaskStateFailed}
	v.apply(ChangeSet{Runs: []RunState{target}})
	if !v.pending["waiter"] || v.pending["other"] {
		t.Errorf("pending = %v, want the waiter marked by its target's change", v.pending)
	}
}

// A shadow tick over a view that lost a feed row counts the drift of the
// view and of the plan, and the full tick it applies still writes what the
// full tick writes.
func TestShadowCountsDriftWhenTheViewIsStale(t *testing.T) {
	w := newSimWorld(3)
	drift := newDriftCounter()
	s := simScheduler(w, IncrementalShadow, drift)
	w.create("dag0")
	for range 3 {
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		w.now = w.now.Add(time.Second)
	}
	id := w.active[0]
	w.setTask(id, "a", domain.TaskStateSuccess)
	w.dropFeed = true
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if drift.shadow[shadowView] == 0 || drift.shadow[shadowPlanMissed]+drift.shadow[shadowPlanDiffers] == 0 {
		t.Errorf("shadow drift = %v, want the stale view and the missed plan counted", drift.shadow)
	}
	if w.runs[id].States["b"] == domain.TaskStateNone {
		t.Error("shadow did not apply the full tick's plan")
	}
}

// A run whose advance failed stays pending after the tick, though nothing in
// its state asks for another look: its writes may not have happened, so the
// next tick plans it again. The same run advanced without error leaves the
// pending set.
func TestSettleKeepsARunWhoseAdvanceFailedPending(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	run := RunState{RunID: "r", State: domain.DagRunStateRunning,
		Tasks:  []domain.TaskSpec{{TaskID: "a"}},
		States: map[string]domain.TaskState{"a": domain.TaskStateRunning}}
	if again, at := lookAgain(run); again || !at.IsZero() {
		t.Fatalf("lookAgain = %v, %v; the run must have nothing to do", again, at)
	}
	for _, failed := range []bool{true, false} {
		v := newKeptView([]RunState{run}, false, false, nil)
		in := v.selection(now)
		in.note("r", failed)
		v.settle(in, now)
		if v.pending["r"] != failed {
			t.Errorf("advance failed=%v: pending = %v, want %v", failed, v.pending["r"], failed)
		}
	}
}

// A deferred time wait brings its run back when its target comes, since the
// tick, not a trigger, ends it; a deferred task of another kind does not.
func TestLookAgainWakesADeferredTimeWaitAtItsTarget(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	run := func(typ domain.TaskType, at time.Time) RunState {
		return RunState{RunID: "r", State: domain.DagRunStateRunning, Now: now,
			Tasks:        []domain.TaskSpec{{TaskID: "w", Type: typ}},
			States:       map[string]domain.TaskState{"w": domain.TaskStateDeferred},
			RescheduleAt: map[string]*time.Time{"w": ptime(at)}}
	}
	if again, at := lookAgain(run(domain.TaskTypeTimeWait, now.Add(time.Minute))); again || !at.Equal(now.Add(time.Minute)) {
		t.Errorf("time wait ahead: lookAgain = %v, %v; want false, its target", again, at)
	}
	if again, _ := lookAgain(run(domain.TaskTypeTimeWait, now)); !again {
		t.Error("time wait at its target: lookAgain = false; want true")
	}
	if again, at := lookAgain(run(domain.TaskTypeExternalWait, now.Add(time.Minute))); again || !at.IsZero() {
		t.Errorf("external wait: lookAgain = %v, %v; want false, no timer", again, at)
	}
}

// A deferred run trigger comes due at its next poke, and at once before its
// first look, which creates the triggered run (#2343).
func TestLookAgainWakesADeferredRunTriggerAtItsPoke(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	run := RunState{RunID: "r", State: domain.DagRunStateRunning, Now: now,
		Tasks:        []domain.TaskSpec{{TaskID: "tr", Type: domain.TaskTypeTriggerDagRun}},
		States:       map[string]domain.TaskState{"tr": domain.TaskStateDeferred},
		RescheduleAt: map[string]*time.Time{}}
	if again, _ := lookAgain(run); !again {
		t.Error("trigger never looked at: lookAgain = false; want true")
	}
	run.RescheduleAt["tr"] = ptime(now.Add(time.Minute))
	if again, at := lookAgain(run); again || !at.Equal(now.Add(time.Minute)) {
		t.Errorf("trigger polling: lookAgain = %v, %v; want false, its next poke", again, at)
	}
	run.RescheduleAt["tr"] = ptime(now)
	if again, _ := lookAgain(run); !again {
		t.Error("trigger at its poke: lookAgain = false; want true")
	}
}

// With a view, time waits are evaluated over the runs the tick plans only;
// without one, over every run read.
func TestTimeWaitRunsFollowTheSelection(t *testing.T) {
	runs := []RunState{{RunID: "a"}, {RunID: "b"}}
	full := &tickRuns{runs: runs}
	if got := full.timeWaitRuns(); len(got) != 2 {
		t.Errorf("full tick: %d runs, want 2", len(got))
	}
	kept := &tickRuns{runs: runs, only: map[string]bool{"b": true}, kept: &keptView{}}
	if got := kept.timeWaitRuns(); len(got) != 1 || got[0].RunID != "b" {
		t.Errorf("kept view: %v, want only b", got)
	}
}
