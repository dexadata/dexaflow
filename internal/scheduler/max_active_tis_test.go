package scheduler

import (
	"context"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// capped is one task with max_active_tis_per_dag set to n.
func capped(n int) []domain.TaskSpec {
	return []domain.TaskSpec{{TaskID: "load", Type: domain.TaskTypePython, MaxActiveTisPerDag: n}}
}

func cappedRun(id string, n int, st domain.TaskState) RunState {
	return RunState{
		RunID: id, DagID: "etl", TenantID: "t", State: domain.DagRunStateRunning,
		Tasks: capped(n), States: map[string]domain.TaskState{"load": st},
	}
}

// TestPlanRunMaxActiveTisPerDagHoldsAtCap: the task's instances active in the
// DAG's other runs (DagTaskActive) count against its cap (#2428).
func TestPlanRunMaxActiveTisPerDagHoldsAtCap(t *testing.T) {
	run := cappedRun("r2", 1, domain.TaskStateScheduled)
	run.DagTaskActive = map[string]int{"load": 1}
	if got := countQueued(PlanRun(run)); got != 0 {
		t.Errorf("promoted %d, want 0: load is already active in another run under max_active_tis_per_dag=1", got)
	}
	run.DagTaskActive = map[string]int{"load": 1}
	run.Tasks = capped(2)
	if got := countQueued(PlanRun(run)); got != 1 {
		t.Errorf("promoted %d, want 1 under max_active_tis_per_dag=2 with one active", got)
	}
}

// TestPlanRunMaxActiveTisPerDagUnsetIsUnlimited: no cap, no gate, whatever the
// other runs hold.
func TestPlanRunMaxActiveTisPerDagUnsetIsUnlimited(t *testing.T) {
	run := cappedRun("r2", 0, domain.TaskStateScheduled)
	run.DagTaskActive = map[string]int{"load": 7}
	if got := countQueued(PlanRun(run)); got != 1 {
		t.Errorf("promoted %d, want 1 with no max_active_tis_per_dag", got)
	}
}

// TestPlanRunMaxActiveTisPerDagDoesNotReservePool: a task held by its own cap
// is not waiting on its pool, so it never ages into a pool reservation and
// never freezes a pool for the other tasks (ADR 0066).
func TestPlanRunMaxActiveTisPerDagDoesNotReservePool(t *testing.T) {
	run := cappedRun("r2", 1, domain.TaskStateScheduled)
	run.Tasks[0].PoolSlots = 4
	run.PoolsEnabled = true
	run.PoolBudgets = map[string]int{PoolKey("t", defaultPoolName): 2}
	run.DagTaskActive = map[string]int{"load": 1}
	if _, waits := planRun(run); len(waits) != 0 {
		t.Errorf("pool waits = %v, want none for a task held by max_active_tis_per_dag", waits)
	}
}

// TestStepMaxActiveTisPerDagAcrossRuns: three runs of the DAG each have load
// ready under max_active_tis_per_dag=1; one tick admits one in total, and the
// next is admitted once it finishes (#2428).
func TestStepMaxActiveTisPerDagAcrossRuns(t *testing.T) {
	store := newFakeStore(
		cappedRun("r1", 1, domain.TaskStateScheduled),
		cappedRun("r2", 1, domain.TaskStateScheduled),
		cappedRun("r3", 1, domain.TaskStateScheduled),
	)
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(disp.dispatched) != 1 {
		t.Fatalf("dispatched %v, want exactly one load across the three runs", disp.dispatched)
	}

	// The admitted one is running in the next snapshot: still nothing else.
	store2 := newFakeStore(
		cappedRun("r1", 1, domain.TaskStateRunning),
		cappedRun("r2", 1, domain.TaskStateScheduled),
		cappedRun("r3", 1, domain.TaskStateScheduled),
	)
	disp2 := &fakeDispatcher{}
	s2 := newScheduler(store2)
	s2.SetDispatcher(disp2)
	if err := s2.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(disp2.dispatched) != 0 {
		t.Fatalf("dispatched %v while load runs in r1, want none", disp2.dispatched)
	}

	// It finished: the next one goes.
	store3 := newFakeStore(
		cappedRun("r1", 1, domain.TaskStateSuccess),
		cappedRun("r2", 1, domain.TaskStateScheduled),
		cappedRun("r3", 1, domain.TaskStateScheduled),
	)
	disp3 := &fakeDispatcher{}
	s3 := newScheduler(store3)
	s3.SetDispatcher(disp3)
	if err := s3.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(disp3.dispatched) != 1 {
		t.Errorf("dispatched %v after r1's load finished, want one", disp3.dispatched)
	}
}

// TestStepMaxActiveTisPerDagIsPerDAG: the count is per (tenant, DAG): the same
// task id in another DAG, or another tenant's DAG of the same id, does not
// count.
func TestStepMaxActiveTisPerDagIsPerDAG(t *testing.T) {
	other := cappedRun("o1", 1, domain.TaskStateRunning)
	other.DagID = "other"
	tenant := cappedRun("x1", 1, domain.TaskStateRunning)
	tenant.TenantID = "u"
	store := newFakeStore(other, tenant, cappedRun("r1", 1, domain.TaskStateScheduled))
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(disp.dispatched) != 1 {
		t.Errorf("dispatched %v, want r1's load: other DAGs and tenants do not count", disp.dispatched)
	}
}

// TestEagerPromotionHonorsMaxActiveTisPerDag: a task scheduled by a same-tick
// re-plan sees what earlier runs of the tick admitted.
func TestEagerPromotionHonorsMaxActiveTisPerDag(t *testing.T) {
	first := cappedRun("r1", 1, domain.TaskStateScheduled)
	second := RunState{
		RunID: "r2", DagID: "etl", TenantID: "t", State: domain.DagRunStateRunning,
		Tasks: []domain.TaskSpec{
			{TaskID: "root", Type: domain.TaskTypePython},
			{TaskID: "load", Type: domain.TaskTypePython, MaxActiveTisPerDag: 1, DependsOn: []string{"root"}},
		},
		States: map[string]domain.TaskState{"root": domain.TaskStateSuccess, "load": domain.TaskStateNone},
	}
	store := newFakeStore(first, second)
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	s.EnableEagerPromotion()
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(disp.dispatched) != 1 {
		t.Errorf("dispatched %v, want only r1's load under max_active_tis_per_dag=1", disp.dispatched)
	}
}
