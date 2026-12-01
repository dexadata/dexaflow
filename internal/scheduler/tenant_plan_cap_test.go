package scheduler

import (
	"context"
	"fmt"
	"testing"
	"time"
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
