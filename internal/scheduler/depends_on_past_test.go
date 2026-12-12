package scheduler

import (
	"context"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// pastRun is a run of a DAG whose task "load" depends on its past (#2350),
// followed by "report". prev is the previous run's view; nil means there is
// no previous run.
func pastRun(load domain.TaskSpec, prev *PastRun) RunState {
	load.TaskID = "load"
	if load.Type == "" {
		load.Type = domain.TaskTypePython
	}
	return RunState{
		RunID: "r2", DagID: "etl", TenantID: "t", State: domain.DagRunStateRunning,
		Tasks: []domain.TaskSpec{
			load,
			{TaskID: "report", Type: domain.TaskTypePython, DependsOn: []string{"load"}},
		},
		States: map[string]domain.TaskState{"load": domain.TaskStateNone, "report": domain.TaskStateNone},
		Past:   prev,
	}
}

// planned maps each planned task to its target state.
func planned(run RunState) map[string]domain.TaskState {
	out := map[string]domain.TaskState{}
	for _, p := range PlanRun(run) {
		out[p.TaskID] = p.To
	}
	return out
}

func prevStates(states map[string]domain.TaskState) *PastRun {
	return &PastRun{States: states}
}

func TestDependsOnPastStartsWithNoPreviousRun(t *testing.T) {
	got := planned(pastRun(domain.TaskSpec{DependsOnPast: true}, nil))
	if got["load"] != domain.TaskStateScheduled {
		t.Errorf("load planned %q, want scheduled: the first run has no past to wait for", got["load"])
	}
}

func TestDependsOnPastStartsAfterAPreviousSuccessOrSkip(t *testing.T) {
	for _, st := range []domain.TaskState{domain.TaskStateSuccess, domain.TaskStateSkipped} {
		got := planned(pastRun(domain.TaskSpec{DependsOnPast: true},
			prevStates(map[string]domain.TaskState{"load": st})))
		if got["load"] != domain.TaskStateScheduled {
			t.Errorf("previous load %s: planned %q, want scheduled", st, got["load"])
		}
	}
}

func TestDependsOnPastHoldsUntilThePreviousInstanceSucceeds(t *testing.T) {
	for _, st := range []domain.TaskState{
		domain.TaskStateNone, domain.TaskStateScheduled, domain.TaskStateQueued,
		domain.TaskStateRunning, domain.TaskStateFailed, domain.TaskStateUpstreamFailed,
		domain.TaskStateUpForRetry, domain.TaskStateUpForReschedule, domain.TaskStateDeferred,
	} {
		got := planned(pastRun(domain.TaskSpec{DependsOnPast: true},
			prevStates(map[string]domain.TaskState{"load": st})))
		if to, ok := got["load"]; ok {
			t.Errorf("previous load %s: planned %q, want held in none", st, to)
		}
	}
}

func TestATaskWithoutDependsOnPastIgnoresThePreviousRun(t *testing.T) {
	got := planned(pastRun(domain.TaskSpec{},
		prevStates(map[string]domain.TaskState{"load": domain.TaskStateFailed})))
	if got["load"] != domain.TaskStateScheduled {
		t.Errorf("load planned %q, want scheduled: it does not depend on its past", got["load"])
	}
}

// A previous run with no instance of the task (the task was added in a later
// version, or the previous run never materialized) holds it, as Airflow does,
// unless ignore_first_depends_on_past is set and no earlier run has one.
func TestDependsOnPastWithNoPreviousInstance(t *testing.T) {
	prev := prevStates(map[string]domain.TaskState{"other": domain.TaskStateSuccess})
	if to, ok := planned(pastRun(domain.TaskSpec{DependsOnPast: true}, prev))["load"]; ok {
		t.Errorf("no previous instance: planned %q, want held", to)
	}
	first := domain.TaskSpec{DependsOnPast: true, IgnoreFirstDependsOnPast: true}
	if got := planned(pastRun(first, prev))["load"]; got != domain.TaskStateScheduled {
		t.Errorf("ignore_first with no earlier instance: planned %q, want scheduled", got)
	}
	prev.Earlier = map[string]bool{"load": true}
	if to, ok := planned(pastRun(first, prev))["load"]; ok {
		t.Errorf("ignore_first with an earlier instance: planned %q, want held", to)
	}
}

// ignore_first_depends_on_past only matters when the previous run has no
// instance: a failed previous instance holds the task anyway.
func TestIgnoreFirstDoesNotPassAFailedPreviousInstance(t *testing.T) {
	first := domain.TaskSpec{DependsOnPast: true, IgnoreFirstDependsOnPast: true}
	got := planned(pastRun(first, prevStates(map[string]domain.TaskState{"load": domain.TaskStateFailed})))
	if to, ok := got["load"]; ok {
		t.Errorf("planned %q, want held: the previous instance failed", to)
	}
}

func TestWaitForDownstreamWaitsForThePreviousDownstream(t *testing.T) {
	wait := domain.TaskSpec{DependsOnPast: true, WaitForDownstream: true}
	cases := []struct {
		report domain.TaskState
		start  bool
	}{
		{domain.TaskStateSuccess, true},
		{domain.TaskStateSkipped, true},
		{domain.TaskStateRunning, false},
		{domain.TaskStateNone, false},
		{domain.TaskStateFailed, false},
		{domain.TaskStateUpstreamFailed, false},
	}
	for _, c := range cases {
		prev := prevStates(map[string]domain.TaskState{"load": domain.TaskStateSuccess, "report": c.report})
		to, ok := planned(pastRun(wait, prev))["load"]
		if c.start && to != domain.TaskStateScheduled {
			t.Errorf("previous report %s: planned %q, want scheduled", c.report, to)
		}
		if !c.start && ok {
			t.Errorf("previous report %s: planned %q, want held", c.report, to)
		}
	}
	// A downstream with no instance in the previous run does not hold it.
	prev := prevStates(map[string]domain.TaskState{"load": domain.TaskStateSuccess})
	if got := planned(pastRun(wait, prev))["load"]; got != domain.TaskStateScheduled {
		t.Errorf("no previous report: planned %q, want scheduled", got)
	}
	// Without wait_for_downstream the previous downstream does not matter.
	prev = prevStates(map[string]domain.TaskState{"load": domain.TaskStateSuccess, "report": domain.TaskStateFailed})
	if got := planned(pastRun(domain.TaskSpec{DependsOnPast: true}, prev))["load"]; got != domain.TaskStateScheduled {
		t.Errorf("depends_on_past only: planned %q, want scheduled", got)
	}
}

// wait_for_downstream implies depends_on_past, also in a dag.json written by
// hand that sets only it.
func TestWaitForDownstreamAloneDependsOnPast(t *testing.T) {
	prev := prevStates(map[string]domain.TaskState{"load": domain.TaskStateFailed})
	if to, ok := planned(pastRun(domain.TaskSpec{WaitForDownstream: true}, prev))["load"]; ok {
		t.Errorf("planned %q, want held: wait_for_downstream implies depends_on_past", to)
	}
}

// Only the start waits: a task whose upstream failed is marked
// upstream_failed and a task a branch did not follow is skipped, whatever the
// previous run did (Airflow's default wait_for_past_depends_before_skipping
// of False).
func TestDependsOnPastDoesNotHoldASkipOrUpstreamFailed(t *testing.T) {
	prev := prevStates(map[string]domain.TaskState{"report": domain.TaskStateFailed})
	run := pastRun(domain.TaskSpec{}, prev)
	run.Tasks[1].DependsOnPast = true
	run.States["load"] = domain.TaskStateFailed
	if got := planned(run)["report"]; got != domain.TaskStateUpstreamFailed {
		t.Errorf("report planned %q, want upstream_failed", got)
	}
	run.States["load"] = domain.TaskStateSkipped
	if got := planned(run)["report"]; got != domain.TaskStateSkipped {
		t.Errorf("report planned %q, want skipped", got)
	}
	run.States["load"] = domain.TaskStateSuccess
	if to, ok := planned(run)["report"]; ok {
		t.Errorf("report planned %q, want held: its previous instance failed", to)
	}
}

// A task the scheduler settles without a pod waits as well: an
// external_wait that depends on its past does not start waiting before the
// previous run's instance succeeded.
func TestDependsOnPastHoldsASchedulerSettledTask(t *testing.T) {
	wait := domain.TaskSpec{
		Type: domain.TaskTypeExternalWait, DependsOnPast: true,
		ExternalWait: &domain.ExternalWaitSpec{ExternalDagID: "up"},
	}
	prev := prevStates(map[string]domain.TaskState{"load": domain.TaskStateRunning})
	if to, ok := planned(pastRun(wait, prev))["load"]; ok {
		t.Errorf("external_wait planned %q, want held", to)
	}
	prev.States["load"] = domain.TaskStateSuccess
	if _, ok := planned(pastRun(wait, prev))["load"]; !ok {
		t.Error("external_wait not planned after its previous instance succeeded")
	}
}

func TestTaskSpecDependsOnPastAny(t *testing.T) {
	cases := []struct {
		spec domain.TaskSpec
		want bool
	}{
		{domain.TaskSpec{}, false},
		{domain.TaskSpec{IgnoreFirstDependsOnPast: true}, false},
		{domain.TaskSpec{DependsOnPast: true}, true},
		{domain.TaskSpec{WaitForDownstream: true}, true},
	}
	for _, c := range cases {
		if got := c.spec.WaitsOnPast(); got != c.want {
			t.Errorf("%+v WaitsOnPast = %v, want %v", c.spec, got, c.want)
		}
	}
}

// pastAllowsStart answers for a task that does not wait on its past on its
// own, whatever the previous run did, so no caller depends on the planner's
// guard for it.
func TestPastAllowsStartIgnoresATaskThatDoesNotWait(t *testing.T) {
	run := pastRun(domain.TaskSpec{}, prevStates(map[string]domain.TaskState{"load": domain.TaskStateFailed}))
	if !pastAllowsStart(&run, &run.Tasks[0]) {
		t.Error("pastAllowsStart = false for a task without depends_on_past")
	}
}

// A queued previous run has no task instances yet in Dexaflow, where Airflow
// already has them in none: the task waits, ignore_first_depends_on_past or
// not, as it would on Airflow.
func TestDependsOnPastHoldsOnAQueuedPreviousRun(t *testing.T) {
	prev := &PastRun{States: map[string]domain.TaskState{}, Queued: true}
	for _, spec := range []domain.TaskSpec{
		{DependsOnPast: true},
		{DependsOnPast: true, IgnoreFirstDependsOnPast: true},
	} {
		if to, ok := planned(pastRun(spec, prev))["load"]; ok {
			t.Errorf("%+v: planned %q, want held behind the queued previous run", spec, to)
		}
	}
}

// Eager promotion replans the run in the same tick: a task its upstream just
// released still waits for its past there.
func TestEagerPromotionKeepsADependsOnPastTaskHeld(t *testing.T) {
	run := diamondAfterRoot()
	run.Tasks[1].DependsOnPast = true
	run.Past = &PastRun{States: map[string]domain.TaskState{"b": domain.TaskStateFailed}}
	store := newFakeStore(run)
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	s.EnableEagerPromotion()
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasTransition(store.transitions, "b", domain.TaskStateScheduled) {
		t.Errorf("b was scheduled, want held: its previous instance failed (%v)", store.transitions)
	}
	if !hasTransition(store.transitions, "c", domain.TaskStateQueued) {
		t.Errorf("c should still be queued in the same tick, got %v", store.transitions)
	}
}
