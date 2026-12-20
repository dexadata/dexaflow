package scheduler

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

func triggerRun(id, tenant string, spec *domain.TriggerDagRunSpec, st domain.TaskState, at *time.Time) RunState {
	return RunState{
		RunID: id, DisplayRunID: "manual__" + id, DagID: "up", TenantID: tenant, State: domain.DagRunStateRunning,
		LogicalDate:  "2026-12-01T06:00:00Z",
		Tasks:        []domain.TaskSpec{{TaskID: "kick", Type: domain.TaskTypeTriggerDagRun, TriggerDagRun: spec}},
		States:       map[string]domain.TaskState{"kick": st},
		RescheduleAt: map[string]*time.Time{"kick": at},
	}
}

// fakeTriggerer answers TriggerRunFromTask from a table by source run id.
type fakeTriggerer struct {
	outcomes map[string]TriggerOutcome
	asked    []TriggerRequest
}

func (f *fakeTriggerer) TriggerRunFromTask(_ context.Context, req TriggerRequest) (TriggerOutcome, error) {
	f.asked = append(f.asked, req)
	return f.outcomes[req.SourceRunID], nil
}

func TestTriggeredRunIDIsStableAndBounded(t *testing.T) {
	a := TriggeredRunID("0193a3c0-0000-7000-8000-000000000001", "kick")
	if a != TriggeredRunID("0193a3c0-0000-7000-8000-000000000001", "kick") {
		t.Fatal("the derived run id changed between calls")
	}
	if a == TriggeredRunID("0193a3c0-0000-7000-8000-000000000001", "kick2") || a == TriggeredRunID("0193a3c0-0000-7000-8000-000000000002", "kick") {
		t.Fatal("two source tasks share a derived run id")
	}
	if !strings.HasPrefix(a, "triggered__") || len(a) != len("triggered__")+24 || domain.ValidateRunID(a) != nil {
		t.Fatalf("derived run id %q", a)
	}
}

func TestDecideTrigger(t *testing.T) {
	now := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	nowait := &domain.TriggerDagRunSpec{TriggerDagID: "down"}
	wait := &domain.TriggerDagRunSpec{TriggerDagID: "down", WaitForCompletion: true, PokeIntervalSeconds: 120}
	custom := &domain.TriggerDagRunSpec{TriggerDagID: "down", WaitForCompletion: true,
		AllowedStates: []string{"success", "failed"}, FailedStates: []string{"queued"}}
	for _, c := range []struct {
		name string
		spec *domain.TriggerDagRunSpec
		out  TriggerOutcome
		to   domain.TaskState
		poll bool
		why  string
	}{
		{"created, no wait", nowait, TriggerOutcome{Result: TriggerCreated, RunState: domain.DagRunStateQueued}, domain.TaskStateSuccess, false, ""},
		{"existing, no wait", nowait, TriggerOutcome{Result: TriggerExisting, RunState: domain.DagRunStateFailed}, domain.TaskStateSuccess, false, ""},
		{"missing", nowait, TriggerOutcome{Result: TriggerMissing}, domain.TaskStateFailed, false, "does not exist"},
		{"paused", nowait, TriggerOutcome{Result: TriggerPaused}, domain.TaskStateFailed, false, "paused"},
		{"conflict", nowait, TriggerOutcome{Result: TriggerConflict}, domain.TaskStateFailed, false, "reset_dag_run"},
		{"skip", nowait, TriggerOutcome{Result: TriggerSkip}, domain.TaskStateSkipped, false, ""},
		{"refused", nowait, TriggerOutcome{Result: TriggerRefused, Reason: "max_runs_per_day"}, domain.TaskStateFailed, false, "refused: max_runs_per_day"},
		{"wait, running", wait, TriggerOutcome{Result: TriggerExisting, RunState: domain.DagRunStateRunning}, "", true, ""},
		{"wait, reset", wait, TriggerOutcome{Result: TriggerReset, RunState: domain.DagRunStateQueued}, "", true, ""},
		{"wait, success", wait, TriggerOutcome{Result: TriggerExisting, RunState: domain.DagRunStateSuccess}, domain.TaskStateSuccess, false, ""},
		{"wait, failed", wait, TriggerOutcome{Result: TriggerExisting, RunState: domain.DagRunStateFailed}, domain.TaskStateFailed, false, "ended failed"},
		{"custom allowed", custom, TriggerOutcome{Result: TriggerExisting, RunState: domain.DagRunStateFailed}, domain.TaskStateSuccess, false, ""},
		{"custom failed", custom, TriggerOutcome{Result: TriggerCreated, RunState: domain.DagRunStateQueued}, domain.TaskStateFailed, false, "ended queued"},
	} {
		v := decideTrigger(c.spec, "r1", c.out, now)
		if v.To != c.to || (v.To == "") != c.poll || !strings.Contains(v.Reason, c.why) {
			t.Errorf("%s: %+v, want to %q poll %v reason with %q", c.name, v, c.to, c.poll, c.why)
		}
		if c.poll && !v.Next.Equal(now.Add(2*time.Minute)) {
			t.Errorf("%s: next look at %v, want poke_interval later", c.name, v.Next)
		}
	}
}

func TestTriggerLogicalDate(t *testing.T) {
	now := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	run := &RunState{LogicalDate: "2026-12-01T06:00:00Z"}
	if got := triggerLogicalDate(&domain.TriggerDagRunSpec{}, run, now); !got.Equal(now) {
		t.Errorf("absent: %v, want now", got)
	}
	if got := triggerLogicalDate(&domain.TriggerDagRunSpec{LogicalDateFromRun: true}, run, now); !got.Equal(time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)) {
		t.Errorf("from run: %v", got)
	}
	if got := triggerLogicalDate(&domain.TriggerDagRunSpec{LogicalDateFromRun: true}, &RunState{}, now); !got.Equal(now) {
		t.Errorf("from a run without a logical date: %v, want now", got)
	}
	if got := triggerLogicalDate(&domain.TriggerDagRunSpec{LogicalDate: "2026-11-01T00:00:00-03:00"}, run, now); !got.Equal(time.Date(2026, 11, 1, 3, 0, 0, 0, time.UTC)) {
		t.Errorf("literal: %v", got)
	}
}

// TestDueTriggersOnTimeOrOnTheirRunsEnd: a trigger is looked at when its
// next look comes, or as soon as the run it created ends in the snapshot.
func TestDueTriggersOnTimeOrOnTheirRunsEnd(t *testing.T) {
	now := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	later := ptime(now.Add(time.Minute))
	wait := &domain.TriggerDagRunSpec{TriggerDagID: "down", WaitForCompletion: true, TriggerRunID: "child"}
	sleeping := triggerRun("sleeping", "t", wait, domain.TaskStateDeferred, later)
	woken := triggerRun("woken", "t2", wait, domain.TaskStateDeferred, later)
	child := RunState{RunID: "c", DisplayRunID: "child", DagID: "down", TenantID: "t2", State: domain.DagRunStateFailed}
	otherTenant := RunState{RunID: "c2", DisplayRunID: "child", DagID: "down", TenantID: "x", State: domain.DagRunStateFailed}
	due := triggerRun("due", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateDeferred, ptime(now))
	fresh := triggerRun("fresh", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateDeferred, nil)
	notDeferred := triggerRun("none", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateNone, nil)
	got := map[string]string{}
	for _, d := range dueTriggers([]RunState{sleeping, woken, child, otherTenant, due, fresh, notDeferred}, now) {
		got[d.run.RunID] = d.runID
	}
	if len(got) != 3 || got["woken"] != "child" || got["due"] != TriggeredRunID("due", "kick") || got["fresh"] == "" {
		t.Errorf("due = %v, want woken (its run ended), due and fresh", got)
	}
}

func TestDueTriggersAreCapped(t *testing.T) {
	now := time.Now()
	runs := make([]RunState, 0, maxTriggersPerTenant+6)
	for i := range maxTriggersPerTenant + 5 {
		runs = append(runs, triggerRun(string(rune('a'+i)), "busy", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateDeferred, nil))
	}
	runs = append(runs, triggerRun("quiet", "other", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateDeferred, nil))
	due := dueTriggers(runs, now)
	if len(due) != maxTriggersPerTenant+1 {
		t.Fatalf("%d due, want the busy tenant's cap plus the other tenant's one", len(due))
	}
}

// TestStepTriggersAndSettles: a ready trigger task is deferred, never
// dispatched; on its look the run is triggered with the request the spec
// describes, then the task settles or re-polls.
func TestStepTriggersAndSettles(t *testing.T) {
	store := newWaitStore(
		triggerRun("fire", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down", Conf: []byte(`{"a":1}`), LogicalDateFromRun: true, ResetDagRun: true}, domain.TaskStateDeferred, nil),
		triggerRun("waits", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down", WaitForCompletion: true}, domain.TaskStateDeferred, nil),
		triggerRun("ready", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateNone, nil),
		triggerRun("stale", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateDeferred, nil),
	)
	trig := &fakeTriggerer{outcomes: map[string]TriggerOutcome{
		"fire":  {Result: TriggerCreated, Epoch: 3, RunState: domain.DagRunStateQueued},
		"waits": {Result: TriggerExisting, Epoch: 1, RunState: domain.DagRunStateRunning},
		"stale": {Result: TriggerStale},
	}}
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	s.SetRunTriggerer(trig)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.deferred) != 1 || store.deferred[0] != "ready/kick" || len(disp.dispatched) != 0 {
		t.Fatalf("deferred %v dispatched %v, want ready/kick deferred and nothing dispatched", store.deferred, disp.dispatched)
	}
	if len(trig.asked) != 3 {
		t.Fatalf("asked %d triggers, want the three deferred ones", len(trig.asked))
	}
	var fire TriggerRequest
	for _, r := range trig.asked {
		if r.SourceRunID == "fire" {
			fire = r
		}
	}
	if fire.DagID != "down" || fire.RunID != TriggeredRunID("fire", "kick") || string(fire.Conf) != `{"a":1}` || !fire.Reset ||
		!fire.LogicalDate.Equal(time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)) || fire.TenantID != "t" || fire.SourceDagID != "up" {
		t.Errorf("request = %+v", fire)
	}
	if store.settled["fire"] != domain.TaskStateSuccess {
		t.Errorf("fire settled %q, want success (no wait)", store.settled["fire"])
	}
	if _, ok := store.settled["waits"]; ok || store.polled["waits"].IsZero() {
		t.Errorf("waits: settled %v polled %v, want a re-poll", store.settled, store.polled)
	}
	if _, ok := store.settled["stale"]; ok {
		t.Error("a stale trigger task was settled")
	}
}

// TestStepWithoutATriggererLeavesTriggersDeferred: no triggerer, nothing is
// created and nothing settles.
func TestStepWithoutATriggererLeavesTriggersDeferred(t *testing.T) {
	store := newWaitStore(triggerRun("fire", "t", &domain.TriggerDagRunSpec{TriggerDagID: "down"}, domain.TaskStateDeferred, nil))
	s := newScheduler(store)
	s.SetDispatcher(&fakeDispatcher{})
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.settled) != 0 {
		t.Errorf("settled %v without a triggerer", store.settled)
	}
}
