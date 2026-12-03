package scheduler

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

type tenantTickRec struct {
	fakeRecorder
	tis map[string]int
}

func (r *tenantTickRec) RecordSchedulerTenantTick(tenant string, _ time.Duration, n int) {
	if r.tis == nil {
		r.tis = map[string]int{}
	}
	r.tis[tenant] += n
}

// A tenant holding most active runs is planned a few runs per tick, in turn,
// and the other tenants' ready tasks are dispatched on the first tick (#2327).
func TestStepCapsRunsPlannedPerTenant(t *testing.T) {
	var runs []RunState
	for i := 1; i <= 6; i++ {
		runs = append(runs, readyRun(fmt.Sprintf("a%d", i), "big", 1))
	}
	runs = append(runs, readyRun("b", "small", 1))
	store := newFakeStore(runs...)
	clock := &fakeClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	disp := &slowDispatcher{clock: clock}
	rec := &tenantTickRec{}
	s := newScheduler(store)
	s.clock = clock.Now
	s.SetDispatcher(disp)
	s.SetRecorder(rec)
	s.SetPlanTenantLimit(2)

	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if countRun(disp.runs, "b") != 1 {
		t.Fatalf("the small tenant's task waited behind the big tenant: dispatched %v", disp.runs)
	}
	if n := len(disp.runs) - 1; n != 2 {
		t.Errorf("the big tenant had %d runs planned in one tick, want 2 (%v)", n, disp.runs)
	}
	if rec.tis["big"] != 2 || rec.tis["small"] != 1 {
		t.Errorf("task instance rows per tenant = %v, want big 2 and small 1", rec.tis)
	}
	for range 2 {
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 6; i++ {
		if got := countRun(disp.runs, fmt.Sprintf("a%d", i)); got != 1 {
			t.Errorf("run a%d dispatched %d times in three ticks, want once (%v)", i, got, disp.runs)
		}
	}
}

// Without a cap every run is planned on every tick, as before.
func TestStepPlansEveryRunWithoutATenantCap(t *testing.T) {
	var runs []RunState
	for i := 1; i <= 6; i++ {
		runs = append(runs, readyRun(fmt.Sprintf("a%d", i), "big", 1))
	}
	store := newFakeStore(runs...)
	clock := &fakeClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	disp := &slowDispatcher{clock: clock}
	s := newScheduler(store)
	s.clock = clock.Now
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(disp.runs) != 6 {
		t.Errorf("dispatched %v, want all six runs", disp.runs)
	}
}

func planIDs(planned map[string]bool) []string {
	ids := make([]string, 0, len(planned))
	for id := range planned {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// When the last run a rotation advanced finishes, the next tick goes on with
// the runs the rotation has not reached, not back to the tenant's first run.
func TestTenantPlanRotationSurvivesAFinishedRun(t *testing.T) {
	var runs []RunState
	for i := 1; i <= 6; i++ {
		runs = append(runs, readyRun(fmt.Sprintf("a%d", i), "big", 1))
	}
	s := newScheduler(newFakeStore())
	s.SetPlanTenantLimit(2)
	planned := s.tenantPlan(runs, nil)
	if got := planIDs(planned); fmt.Sprint(got) != "[a1 a2]" {
		t.Fatalf("first tick planned %v, want [a1 a2]", got)
	}
	for _, r := range runs[:2] {
		s.markServed(r)
	}
	runs = append(runs[:1], runs[2:]...) // a2 finished
	if got := planIDs(s.tenantPlan(runs, nil)); fmt.Sprint(got) != "[a3 a4]" {
		t.Fatalf("after a2 finished the tick planned %v, want [a3 a4]", got)
	}
}

// A run whose task instances are all finished is planned past the cap, so it
// is finalized on time.
func TestTenantPlanPlansAFinishedRunPastTheCap(t *testing.T) {
	var runs []RunState
	for i := 1; i <= 4; i++ {
		runs = append(runs, readyRun(fmt.Sprintf("a%d", i), "big", 1))
	}
	for tid := range runs[3].States {
		runs[3].States[tid] = domain.TaskStateSuccess
	}
	s := newScheduler(newFakeStore())
	s.SetPlanTenantLimit(2)
	if got := planIDs(s.tenantPlan(runs, nil)); fmt.Sprint(got) != "[a1 a2 a4]" {
		t.Fatalf("planned %v, want [a1 a2 a4]", got)
	}
}

// A run the dispatch budget cut is not counted as advanced, so the rotation
// plans it again.
func TestTenantPlanDoesNotServeARunTheBudgetCut(t *testing.T) {
	var runs []RunState
	for i := 1; i <= 4; i++ {
		runs = append(runs, readyRun(fmt.Sprintf("a%d", i), "big", 1))
	}
	store := newFakeStore(runs...)
	clock := &fakeClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	disp := &slowDispatcher{clock: clock, cost: 2 * time.Second}
	s := newScheduler(store)
	s.clock = clock.Now
	s.SetDispatcher(disp)
	s.SetDispatchTickBudget(time.Second)
	s.SetPlanTenantLimit(2)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	served := s.tenantServed["big"]
	if !served["a1"] || served["a2"] {
		t.Fatalf("served = %v, want a1 only (a2 was cut by the budget)", served)
	}
}

// A tenant that drops to the cap or goes idle loses its rotation.
func TestTenantPlanForgetsTenantsWithinTheCap(t *testing.T) {
	runs := []RunState{readyRun("a1", "big", 1), readyRun("a2", "big", 1), readyRun("a3", "big", 1)}
	s := newScheduler(newFakeStore())
	s.SetPlanTenantLimit(2)
	s.tenantPlan(runs, nil)
	if _, ok := s.tenantServed["big"]; !ok {
		t.Fatal("a tenant over the cap must keep a rotation")
	}
	s.tenantPlan(runs[:2], nil)
	if _, ok := s.tenantServed["big"]; ok {
		t.Error("a tenant within the cap must lose its rotation")
	}
}

// A pool reservation of a run the cap left out this tick stands (ADR 0066).
func TestPoolReservationOfASkippedRunStands(t *testing.T) {
	s := newScheduler(newFakeStore())
	s.poolReservations = map[string]PoolReservation{"p": {RunID: "a3", TaskID: "x"}}
	runs := []RunState{readyRun("a3", "big", 1)}
	s.recordPoolWaits(time.Now(), runs, map[string][]PoolWait{}, map[string]int{"p": 1}, map[string]bool{"a1": true})
	if _, ok := s.poolReservations["p"]; !ok {
		t.Error("the reservation of a run the cap skipped was dropped")
	}
	s.recordPoolWaits(time.Now(), runs, map[string][]PoolWait{}, map[string]int{"p": 1}, map[string]bool{"a3": true})
	if _, ok := s.poolReservations["p"]; ok {
		t.Error("the reservation of a run advanced without holding its task must go")
	}
}

// Without a cap no per tenant series is recorded.
func TestNoTenantTicksWithoutACap(t *testing.T) {
	store := newFakeStore(readyRun("a1", "big", 1))
	rec := &tenantTickRec{}
	s := newScheduler(store)
	s.SetDispatcher(&fakeDispatcher{})
	s.SetRecorder(rec)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(rec.tis) != 0 {
		t.Errorf("recorded %v without a cap", rec.tis)
	}
}
