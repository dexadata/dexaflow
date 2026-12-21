package scheduler

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// timeBranchRun is up -> gate -> {day, night}, night -> after, with gate a
// time_branch whose upstream already succeeded: day between 09:00 and 17:00
// UTC, night otherwise.
func timeBranchRun(logical string, now time.Time) RunState {
	return RunState{
		RunID: "r1", DagID: "etl", TenantID: "t", State: domain.DagRunStateRunning,
		Trigger: "scheduled", LogicalDate: logical, Schedule: "0 * * * *", Now: now,
		Tasks: []domain.TaskSpec{
			{TaskID: "up", Type: domain.TaskTypePython},
			{TaskID: "gate", Type: domain.TaskTypeTimeBranch, DependsOn: []string{"up"}, TimeBranch: &domain.TimeBranchSpec{
				Kind: domain.TimeBranchDateTime, LowerTime: "09:00:00", UpperTime: "17:00:00",
				FollowIfTrue: []string{"day"}, FollowIfFalse: []string{"night"},
			}},
			{TaskID: "day", Type: domain.TaskTypePython, DependsOn: []string{"gate"}},
			{TaskID: "night", Type: domain.TaskTypePython, DependsOn: []string{"gate"}},
			{TaskID: "after", Type: domain.TaskTypePython, DependsOn: []string{"night"}},
		},
		States: map[string]domain.TaskState{
			"up": domain.TaskStateSuccess, "gate": domain.TaskStateNone,
			"day": domain.TaskStateNone, "night": domain.TaskStateNone, "after": domain.TaskStateNone,
		},
	}
}

func TestTimeBranchSucceedsWithoutDispatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		now     time.Time
		logical bool
		follow  []string
	}{
		{"inside the window", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC), false, []string{"day"}},
		{"outside the window", time.Date(2026, 12, 1, 20, 0, 0, 0, time.UTC), false, []string{"night"}},
		// The logical date is 10:00, inside, whatever the clock says.
		{"on the logical date", time.Date(2026, 12, 1, 20, 0, 0, 0, time.UTC), true, []string{"day"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := timeBranchRun("2026-12-01T10:00:00Z", tc.now)
			run.Tasks[1].TimeBranch.UseLogicalDate = tc.logical
			got := PlanRun(run)
			want := []PlannedTransition{{TaskID: "gate", To: domain.TaskStateSuccess, Decision: &domain.BranchDecision{FollowTaskIDs: tc.follow}}}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("plan = %+v, want %+v", got, want)
			}
		})
	}
}

// With no logical date, use_task_logical_date falls back to the run's
// run_after, its queued time here, as Airflow does.
func TestTimeBranchWithoutLogicalDateUsesRunAfter(t *testing.T) {
	run := timeBranchRun("", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	run.Tasks[1].TimeBranch.UseLogicalDate = true
	run.QueuedAt = time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
	got := PlanRun(run)
	if len(got) != 1 || !reflect.DeepEqual(got[0].Decision.FollowTaskIDs, []string{"night"}) {
		t.Fatalf("plan = %+v, want night from the 03:00 run_after", got)
	}
}

// A spec that cannot be read follows nothing rather than both sides.
func TestUnreadableTimeBranchFollowsNothing(t *testing.T) {
	run := timeBranchRun("2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	run.Tasks[1].TimeBranch.Timezone = "Mars/Olympus"
	got := PlanRun(run)
	if len(got) != 1 || got[0].Decision == nil || len(got[0].Decision.FollowTaskIDs) != 0 {
		t.Fatalf("plan = %+v, want a success that follows nothing", got)
	}
	run.Tasks[1].TimeBranch = nil
	if got := PlanRun(run); len(got) != 1 || len(got[0].Decision.FollowTaskIDs) != 0 {
		t.Fatalf("plan with no spec = %+v, want a success that follows nothing", got)
	}
}

func TestTimeBranchDecisionSkipsTheOtherSide(t *testing.T) {
	run := timeBranchRun("2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	run.States["gate"] = domain.TaskStateSuccess
	run.BranchDecision = map[string]*domain.BranchDecision{"gate": {FollowTaskIDs: []string{"day"}}}
	got := map[string]domain.TaskState{}
	for _, p := range PlanRun(run) {
		got[p.TaskID] = p.To
	}
	want := map[string]domain.TaskState{"day": domain.TaskStateScheduled, "night": domain.TaskStateSkipped}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plan = %v, want %v", got, want)
	}
}

func TestStepSettlesTimeBranchWithItsDecision(t *testing.T) {
	store := newFakeStore(timeBranchRun("2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 20, 0, 0, 0, time.UTC)))
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !hasTransition(store.transitions, "gate", domain.TaskStateSuccess) {
		t.Fatalf("gate should settle success, got %v", store.transitions)
	}
	if len(disp.dispatched) != 0 {
		t.Errorf("a time_branch task is never dispatched, got %v", disp.dispatched)
	}
	if _, ok := store.latestOnly["gate"]; !ok {
		t.Error("the decision must be written with the success")
	}
}

// A time_branch an older replica already scheduled during a rolling upgrade
// is settled, never dispatched.
func TestScheduledTimeBranchIsSettledNotDispatched(t *testing.T) {
	run := timeBranchRun("2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	run.States["gate"] = domain.TaskStateScheduled
	got := PlanRun(run)
	want := []PlannedTransition{{TaskID: "gate", To: domain.TaskStateSuccess, Decision: &domain.BranchDecision{FollowTaskIDs: []string{"day"}}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plan = %+v, want %+v", got, want)
	}
}

// The incremental tick looks again at once at a time_branch an older replica
// scheduled, whatever its dispatch time says: it is settled, not dispatched.
func TestKeptViewLooksAtAScheduledTimeBranchNow(t *testing.T) {
	run := timeBranchRun("2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	run.States["gate"] = domain.TaskStateScheduled
	later := run.Now.Add(time.Hour)
	run.NextDispatchAt = map[string]*time.Time{"gate": &later}
	if _, now := taskLookAgain(run, run.Tasks[1]); !now {
		t.Fatal("a scheduled time_branch must be looked at now")
	}
}
