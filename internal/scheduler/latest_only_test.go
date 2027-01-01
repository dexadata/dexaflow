package scheduler

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// latestOnlyRun is gate -> {a, b}, b -> c, with gate a latest_only task whose
// upstream already succeeded, on an hourly schedule.
func latestOnlyRun(trigger, logical string, now time.Time) RunState {
	return RunState{
		RunID: "r1", DagID: "etl", TenantID: "t", State: domain.DagRunStateRunning,
		Trigger: trigger, LogicalDate: logical, Schedule: "0 * * * *", Now: now,
		Tasks: []domain.TaskSpec{
			{TaskID: "up", Type: domain.TaskTypePython},
			{TaskID: "gate", Type: domain.TaskTypeLatestOnly, DependsOn: []string{"up"}},
			{TaskID: "a", Type: domain.TaskTypePython, DependsOn: []string{"gate"}},
			{TaskID: "b", Type: domain.TaskTypePython, DependsOn: []string{"gate"}},
			{TaskID: "c", Type: domain.TaskTypePython, DependsOn: []string{"b"}},
		},
		States: map[string]domain.TaskState{
			"up": domain.TaskStateSuccess, "gate": domain.TaskStateNone,
			"a": domain.TaskStateNone, "b": domain.TaskStateNone, "c": domain.TaskStateNone,
		},
	}
}

func TestIsLatestRunFollowsLatestOnlyOperator(t *testing.T) {
	slot := "2026-12-01T10:00:00Z"
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	cases := []struct {
		name     string
		trigger  string
		logical  string
		schedule string
		tz       string
		now      time.Time
		want     bool
	}{
		{"scheduled run in its own slot", "scheduled", slot, "0 * * * *", "", at("2026-12-01T10:00:05Z"), true},
		{"scheduled run up to the next slot", "scheduled", slot, "0 * * * *", "", at("2026-12-01T11:00:00Z"), true},
		{"catch-up run past the next slot", "scheduled", slot, "0 * * * *", "", at("2026-12-01T11:00:01Z"), false},
		// Airflow's window is open on the left; here the decision follows the
		// run's creation by milliseconds, so a replica clock a little behind
		// must not skip the newest run's work.
		{"run at its own logical date exactly", "scheduled", slot, "0 * * * *", "", at(slot), true},
		{"replica clock behind the slot", "scheduled", slot, "0 * * * *", "", at("2026-12-01T09:59:59.990Z"), true},
		{"backfill of an old slot", "backfill", "2026-11-01T10:00:00Z", "0 * * * *", "", at("2026-12-01T10:30:00Z"), false},
		{"manual run of an old date", "manual", "2026-11-01T10:00:00Z", "0 * * * *", "", at("2026-12-01T10:30:00Z"), true},
		{"no schedule", "scheduled", slot, "", "", at("2027-01-01T00:00:00Z"), true},
		{"@once", "scheduled", slot, "@once", "", at("2027-01-01T00:00:00Z"), true},
		{"@every, past the next step", "scheduled", slot, "@every 30m", "", at("2026-12-01T10:40:00Z"), false},
		{"@every, before the next step", "scheduled", slot, "@every 30m", "", at("2026-12-01T10:20:00Z"), true},
		// The daily slot after the fall-back (2026-11-01) is 25 hours later.
		{"daily across fall-back", "scheduled", "2026-11-01T04:00:00Z", "0 0 * * *", "America/New_York", at("2026-11-02T04:30:00Z"), true},
		// The daily slot after spring-forward (2026-03-08) is 23 hours later.
		{"daily across spring-forward", "scheduled", "2026-03-08T05:00:00Z", "0 0 * * *", "America/New_York", at("2026-03-09T04:30:00Z"), false},
		{"daily in the DAG's zone", "scheduled", "2026-12-01T03:00:00Z", "0 0 * * *", "America/Sao_Paulo", at("2026-12-02T02:59:00Z"), true},
		{"daily in the DAG's zone, a day late", "scheduled", "2026-12-01T03:00:00Z", "0 0 * * *", "America/Sao_Paulo", at("2026-12-02T03:00:01Z"), false},
		{"no clock", "scheduled", slot, "0 * * * *", "", time.Time{}, true},
		{"no logical date", "scheduled", "", "0 * * * *", "", at("2026-12-01T10:30:00Z"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := RunState{Trigger: tc.trigger, LogicalDate: tc.logical, Schedule: tc.schedule, ScheduleTimezone: tc.tz, Now: tc.now}
			if got := isLatestRun(run); got != tc.want {
				t.Errorf("isLatestRun = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLatestOnlySucceedsWithoutDispatch(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		now    time.Time
		follow []string
	}{
		{"latest", now, []string{"a", "b"}},
		{"not latest", now.Add(2 * time.Hour), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := PlanRun(latestOnlyRun("scheduled", "2026-12-01T10:00:00Z", tc.now))
			want := []PlannedTransition{{TaskID: "gate", To: domain.TaskStateSuccess, Decision: &domain.BranchDecision{FollowTaskIDs: tc.follow}}}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("plan = %+v, want %+v", got, want)
			}
		})
	}
}

func TestLatestOnlyWaitsForItsUpstream(t *testing.T) {
	run := latestOnlyRun("scheduled", "2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC))
	run.States["up"] = domain.TaskStateRunning
	if got := PlanRun(run); len(got) != 0 {
		t.Fatalf("plan = %+v, want nothing while the upstream runs", got)
	}
	run.States["up"] = domain.TaskStateFailed
	got := PlanRun(run)
	if len(got) != 1 || got[0].To != domain.TaskStateUpstreamFailed || got[0].Decision != nil {
		t.Fatalf("plan = %+v, want gate upstream_failed as any task", got)
	}
}

// The decision skips the direct children of a gate that is not latest, and
// the skip cascades below them by trigger rule (ADR 0064 D2).
func TestLatestOnlyDecisionSkipsItsDownstream(t *testing.T) {
	run := latestOnlyRun("scheduled", "2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	run.States["gate"] = domain.TaskStateSuccess
	run.BranchDecision = map[string]*domain.BranchDecision{"gate": {}}
	got := map[string]domain.TaskState{}
	for _, p := range PlanRun(run) {
		got[p.TaskID] = p.To
	}
	want := map[string]domain.TaskState{"a": domain.TaskStateSkipped, "b": domain.TaskStateSkipped}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plan = %v, want %v", got, want)
	}
	run.BranchDecision = map[string]*domain.BranchDecision{"gate": {FollowTaskIDs: []string{"a", "b"}}}
	got = map[string]domain.TaskState{}
	for _, p := range PlanRun(run) {
		got[p.TaskID] = p.To
	}
	want = map[string]domain.TaskState{"a": domain.TaskStateScheduled, "b": domain.TaskStateScheduled}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("latest plan = %v, want %v", got, want)
	}
}

func TestStepSettlesLatestOnlyWithItsDecision(t *testing.T) {
	store := newFakeStore(latestOnlyRun("backfill", "2026-11-01T10:00:00Z", time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC)))
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !hasTransition(store.transitions, "gate", domain.TaskStateSuccess) {
		t.Fatalf("gate should settle success, got %v", store.transitions)
	}
	if d, ok := store.latestOnly["gate"]; !ok || len(d.FollowTaskIDs) != 0 {
		t.Errorf("a backfill of an old slot follows nothing, got %+v (written %v)", d, ok)
	}
	if len(disp.dispatched) != 0 {
		t.Errorf("a latest_only task is never dispatched, got %v", disp.dispatched)
	}
}

func TestStepLeavesALatestOnlyThatMovedOn(t *testing.T) {
	store := newFakeStore(latestOnlyRun("scheduled", "2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC)))
	store.batchSuperseded = map[string]bool{"gate": true}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, written := store.latestOnly["gate"]; written {
		t.Error("a gate a concurrent writer moved must not be settled")
	}
}

// A latest_only an older replica already scheduled during a rolling upgrade is
// settled, never dispatched.
func TestScheduledLatestOnlyIsSettledNotDispatched(t *testing.T) {
	run := latestOnlyRun("scheduled", "2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC))
	run.States["gate"] = domain.TaskStateScheduled
	got := PlanRun(run)
	want := []PlannedTransition{{TaskID: "gate", To: domain.TaskStateSuccess, Decision: &domain.BranchDecision{FollowTaskIDs: []string{"a", "b"}}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plan = %+v, want %+v", got, want)
	}
}

type recordedBranchXCom struct {
	tenantID, dagID, runID, taskID, key string
	value                               string
}

type fakeBranchXComWriter struct {
	pushed []recordedBranchXCom
}

func (f *fakeBranchXComWriter) PushBranchXCom(_ context.Context, tenantID, dagID, runID, taskID, key string, value []byte) error {
	f.pushed = append(f.pushed, recordedBranchXCom{
		tenantID: tenantID, dagID: dagID, runID: runID, taskID: taskID, key: key, value: string(value),
	})
	return nil
}

func TestStepSettlesLatestOnlyAndPushesXCom(t *testing.T) {
	t.Run("latest run skips nothing and pushes skipmixin_key and return_value", func(t *testing.T) {
		store := newFakeStore(latestOnlyRun("scheduled", "2026-12-01T10:00:00Z", time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC)))
		xcomWriter := &fakeBranchXComWriter{}
		s := newScheduler(store)
		s.SetBranchXComWriter(xcomWriter)
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		got := map[string]string{}
		for _, p := range xcomWriter.pushed {
			got[p.key] = p.value
		}
		if got["skipmixin_key"] != `{"followed":["a","b"]}` {
			t.Errorf("skipmixin_key = %q, want %q", got["skipmixin_key"], `{"followed":["a","b"]}`)
		}
		if got["return_value"] != `["a","b"]` {
			t.Errorf("return_value = %q, want %q", got["return_value"], `["a","b"]`)
		}
	})

	t.Run("backfill skips children and pushes skipmixin_key without return_value", func(t *testing.T) {
		store := newFakeStore(latestOnlyRun("backfill", "2026-11-01T10:00:00Z", time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC)))
		xcomWriter := &fakeBranchXComWriter{}
		s := newScheduler(store)
		s.SetBranchXComWriter(xcomWriter)
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		got := map[string]string{}
		for _, p := range xcomWriter.pushed {
			got[p.key] = p.value
		}
		if got["skipmixin_key"] != `{"followed":[]}` {
			t.Errorf("skipmixin_key = %q, want %q", got["skipmixin_key"], `{"followed":[]}`)
		}
		if _, hasRV := got["return_value"]; hasRV {
			t.Errorf("backfill latest_only should not push return_value, got %q", got["return_value"])
		}
	})
}
