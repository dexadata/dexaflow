package scheduler

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

var waitNow = time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)

func ptime(t time.Time) *time.Time { return &t }

// TestDecideExternalWait holds the rule of ADR 0103 item 2, the same counts
// the provider's ExternalTaskSensor makes.
func TestDecideExternalWait(t *testing.T) {
	tasks := &domain.ExternalWaitSpec{ExternalDagID: "up", ExternalTaskIDs: []string{"a", "b"},
		FailedStates: []string{"failed"}, SkippedStates: []string{"upstream_failed"}}
	whole := &domain.ExternalWaitSpec{ExternalDagID: "up", FailedStates: []string{"failed"}}
	since := ptime(waitNow.Add(-time.Hour))
	run := func(states map[string]domain.TaskState) ExternalTarget {
		return ExternalTarget{WaitingSince: since, DagExists: true, RunFound: true,
			RunState: domain.DagRunStateRunning, TaskStates: states}
	}
	cases := []struct {
		name   string
		spec   *domain.ExternalWaitSpec
		target ExternalTarget
		want   domain.TaskState // "" means look again
		reason string
	}{
		{"every task allowed", tasks, run(map[string]domain.TaskState{"a": "success", "b": "success"}), domain.TaskStateSuccess, ""},
		{"one task not yet", tasks, run(map[string]domain.TaskState{"a": "success", "b": "running"}), "", ""},
		{"a task with no instance is not met", tasks, run(map[string]domain.TaskState{"a": "success"}), "", ""},
		{"any task failed", tasks, run(map[string]domain.TaskState{"a": "failed", "b": "running"}), domain.TaskStateFailed, "a, b in up reached a failed state"},
		{"any task in skipped_states", tasks, run(map[string]domain.TaskState{"a": "upstream_failed", "b": "success"}), domain.TaskStateSkipped, "reached a skipped state"},
		{"no target run yet", tasks, ExternalTarget{WaitingSince: since, DagExists: true}, "", ""},
		{"whole run succeeded", whole, ExternalTarget{WaitingSince: since, DagExists: true, RunFound: true, RunState: "success"}, domain.TaskStateSuccess, ""},
		{"whole run running", whole, ExternalTarget{WaitingSince: since, DagExists: true, RunFound: true, RunState: "running"}, "", ""},
		{"whole run failed", whole, ExternalTarget{WaitingSince: since, DagExists: true, RunFound: true, RunState: "failed"}, domain.TaskStateFailed, "the run of up reached a failed state"},
		{"timeout", whole, ExternalTarget{WaitingSince: ptime(waitNow.Add(-8 * 24 * time.Hour)), DagExists: true}, domain.TaskStateFailed, "timed out after 168h0m0s waiting for the run of up"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := decideExternalWait(tc.spec, tc.target, waitNow)
			if v.To != tc.want || !strings.Contains(v.Reason, tc.reason) {
				t.Fatalf("decide = %+v, want %q with reason containing %q", v, tc.want, tc.reason)
			}
			if v.To == "" && !v.Next.Equal(waitNow.Add(time.Minute)) {
				t.Errorf("next look at %v, want poke_interval (60s) from now", v.Next)
			}
			if v.Final != (tc.name == "timeout") {
				t.Errorf("final = %v: only a timeout spends the retry budget", v.Final)
			}
		})
	}
}

func TestDecideExternalWaitCheckExistence(t *testing.T) {
	w := &domain.ExternalWaitSpec{ExternalDagID: "up", ExternalTaskIDs: []string{"load"}, CheckExistence: true}
	if v := decideExternalWait(w, ExternalTarget{}, waitNow); v.To != domain.TaskStateFailed || v.Reason != "the DAG up does not exist" {
		t.Errorf("missing DAG: %+v", v)
	}
	v := decideExternalWait(w, ExternalTarget{DagExists: true, CurrentTaskIDs: []string{"other"}}, waitNow)
	if v.To != domain.TaskStateFailed || v.Reason != "the task load does not exist in the DAG up" {
		t.Errorf("missing task: %+v", v)
	}
	if v := decideExternalWait(w, ExternalTarget{DagExists: true, CurrentTaskIDs: []string{"load"}}, waitNow); v.To != "" {
		t.Errorf("existing task, no run yet: %+v, want a re-poll", v)
	}
	// Without check_existence a missing DAG is waited for, as in Airflow.
	w.CheckExistence = false
	if v := decideExternalWait(w, ExternalTarget{}, waitNow); v.To != "" {
		t.Errorf("no check_existence: %+v, want a re-poll", v)
	}
}

func waitTask(spec *domain.ExternalWaitSpec) domain.TaskSpec {
	return domain.TaskSpec{TaskID: "wait", Type: domain.TaskTypeExternalWait, ExternalWait: spec}
}

func waitingRun(id, tenant string, st domain.TaskState, at *time.Time) RunState {
	return RunState{
		RunID: id, DagID: "down", TenantID: tenant, State: domain.DagRunStateRunning,
		LogicalDate:  "2026-12-01T06:00:00Z",
		Tasks:        []domain.TaskSpec{waitTask(&domain.ExternalWaitSpec{ExternalDagID: "up", ExecutionDeltaSeconds: 3600})},
		States:       map[string]domain.TaskState{"wait": st},
		RescheduleAt: map[string]*time.Time{"wait": at},
	}
}

func TestExternalWaitersAreDueOnTimeOrOnAnActiveTarget(t *testing.T) {
	later := ptime(waitNow.Add(time.Minute))
	runs := []RunState{
		waitingRun("due", "t", domain.TaskStateDeferred, ptime(waitNow)),
		waitingRun("sleeping", "t", domain.TaskStateDeferred, later),
		waitingRun("not-deferred", "t", domain.TaskStateNone, nil),
	}
	got := externalWaiters(runs, waitNow)
	if len(got) != 1 || got[0].RunID != "due" || got[0].DagID != "up" ||
		!got[0].LogicalDate.Equal(waitNow.Add(-time.Hour)) {
		t.Fatalf("waiters = %+v, want only the due one, targeting up an hour earlier", got)
	}
	// The target run is active in the snapshot: the sleeping wait is looked at now.
	target := RunState{RunID: "u1", DagID: "up", TenantID: "t", State: domain.DagRunStateRunning, LogicalDate: "2026-12-01T05:00:00+00:00"}
	if got := externalWaiters(append(runs, target), waitNow); len(got) != 2 {
		t.Errorf("waiters = %+v, want the sleeping wait too, its target run being active", got)
	}
	// Another tenant's run of the same DAG and date wakes nothing.
	target.TenantID = "other"
	if got := externalWaiters(append(runs, target), waitNow); len(got) != 1 {
		t.Errorf("waiters = %+v, another tenant's run must not wake the wait", got)
	}
}

// waitStore is a fakeStore with the external wait methods.
type waitStore struct {
	*fakeStore
	deferred []string
	targets  map[string]ExternalTarget // by waiter run id
	asked    []ExternalWaiter
	polled   map[string]time.Time
	settled  map[string]domain.TaskState
	final    map[string]bool
}

func newWaitStore(runs ...RunState) *waitStore {
	return &waitStore{fakeStore: newFakeStore(runs...), targets: map[string]ExternalTarget{},
		polled: map[string]time.Time{}, settled: map[string]domain.TaskState{}, final: map[string]bool{}}
}

func (w *waitStore) DeferExternalWaits(_ context.Context, runID string, ids []string) ([]string, error) {
	for _, id := range ids {
		w.deferred = append(w.deferred, runID+"/"+id)
	}
	return ids, nil
}

func (w *waitStore) ExternalWaitTargets(_ context.Context, ws []ExternalWaiter) ([]ExternalTarget, error) {
	w.asked = append(w.asked, ws...)
	out := make([]ExternalTarget, len(ws))
	for i, x := range ws {
		out[i] = w.targets[x.RunID]
	}
	return out, nil
}

func (w *waitStore) PollExternalWait(_ context.Context, runID, _ string, next time.Time) error {
	w.polled[runID] = next
	return nil
}

func (w *waitStore) SettleExternalWait(_ context.Context, runID, _ string, to domain.TaskState, _ string, final bool) (bool, error) {
	w.settled[runID] = to
	w.final[runID] = final
	return true, nil
}

// TestStepDefersAnExternalWaitAndNeverDispatchesIt: ready, the task goes to
// deferred, not to scheduled, and nothing reaches the dispatcher (ADR 0103).
func TestStepDefersAnExternalWaitAndNeverDispatchesIt(t *testing.T) {
	store := newWaitStore(waitingRun("r1", "t", domain.TaskStateNone, nil))
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.deferred) != 1 || store.deferred[0] != "r1/wait" {
		t.Fatalf("deferred = %v, want r1/wait", store.deferred)
	}
	for _, tr := range store.transitions {
		if tr.taskID == "wait" {
			t.Errorf("transition %+v: an external wait is never scheduled", tr)
		}
	}
	if len(disp.dispatched) != 0 {
		t.Errorf("dispatched %v, want nothing", disp.dispatched)
	}
}

// TestStepSettlesAndPollsExternalWaits: one read for every due wait, then a
// settle for the met one and a re-poll for the other.
func TestStepSettlesAndPollsExternalWaits(t *testing.T) {
	now := time.Now()
	store := newWaitStore(
		waitingRun("met", "t", domain.TaskStateDeferred, nil),
		waitingRun("waiting", "t", domain.TaskStateDeferred, nil),
		waitingRun("expired", "t", domain.TaskStateDeferred, nil),
	)
	store.targets["met"] = ExternalTarget{DagExists: true, RunFound: true, RunState: domain.DagRunStateSuccess}
	store.targets["waiting"] = ExternalTarget{WaitingSince: ptime(now), DagExists: true, RunFound: true, RunState: domain.DagRunStateRunning}
	store.targets["expired"] = ExternalTarget{WaitingSince: ptime(now.Add(-8 * 24 * time.Hour)), DagExists: true}
	s := newScheduler(store)
	s.SetDispatcher(&fakeDispatcher{})
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.asked) != 3 {
		t.Fatalf("asked for %d targets, want the three waits in one read", len(store.asked))
	}
	if store.settled["met"] != domain.TaskStateSuccess {
		t.Errorf("met settled %q, want success", store.settled["met"])
	}
	if _, ok := store.settled["waiting"]; ok || store.polled["waiting"].Before(now.Add(59*time.Second)) {
		t.Errorf("waiting: settled %v, polled at %v; want a re-poll a minute out", store.settled, store.polled["waiting"])
	}
	if store.settled["expired"] != domain.TaskStateFailed || !store.final["expired"] {
		t.Errorf("expired settled %q final %v, want a failure that spends the retries", store.settled["expired"], store.final["expired"])
	}
}

// TestExternalWaitHoldsItsDownstream: a deferred wait is not terminal, so its
// downstream waits and the run stays open.
func TestExternalWaitHoldsItsDownstream(t *testing.T) {
	run := waitingRun("r1", "t", domain.TaskStateDeferred, nil)
	run.Tasks = append(run.Tasks, domain.TaskSpec{TaskID: "after", Type: domain.TaskTypeBash, DependsOn: []string{"wait"}})
	run.States["after"] = domain.TaskStateNone
	if got := PlanRun(run); len(got) != 0 {
		t.Errorf("planned %v, want nothing while the wait is deferred", got)
	}
	if _, done := FinalizeRun(run); done {
		t.Error("run finalized while its wait is deferred")
	}
}
