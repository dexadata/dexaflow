package scheduler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

var timeWaitNow = time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)

// timeStore is a fakeStore with the time wait methods.
type timeStore struct {
	*fakeStore
	deferredAt map[string]time.Time
	settled    map[string]domain.TaskState
	reasons    map[string]string
	succeeded  []string
	// refuse makes the writes report that a clear or a mark came first;
	// failWrite makes FailTimeWait return an error.
	refuse    bool
	failWrite bool
}

func newTimeStore(runs ...RunState) *timeStore {
	return &timeStore{fakeStore: newFakeStore(runs...), deferredAt: map[string]time.Time{},
		settled: map[string]domain.TaskState{}, reasons: map[string]string{}}
}

func (s *timeStore) DeferTimeWait(_ context.Context, runID, taskID string, at time.Time) (bool, error) {
	if s.refuse {
		return false, nil
	}
	s.deferredAt[runID+"/"+taskID] = at
	return true, nil
}

func (s *timeStore) FailTimeWait(_ context.Context, runID, taskID string, to domain.TaskState, reason string) (bool, error) {
	if s.failWrite {
		return false, errors.New("database down")
	}
	if s.refuse {
		return false, nil
	}
	s.settled[runID+"/"+taskID] = to
	s.reasons[runID+"/"+taskID] = reason
	return true, nil
}

func (s *timeStore) SucceedTimeWaits(_ context.Context, runID string, taskIDs []string) ([]string, error) {
	for _, id := range taskIDs {
		s.succeeded = append(s.succeeded, runID+"/"+id)
	}
	return taskIDs, nil
}

func timeWaitRun(id string, w *domain.TimeWaitSpec, st domain.TaskState, at *time.Time) RunState {
	return RunState{
		RunID: id, DagID: "d", TenantID: "t", State: domain.DagRunStateRunning,
		LogicalDate:      "2026-11-30T06:00:00Z",
		DataIntervalEnd:  "2026-12-01T06:00:00Z",
		ScheduleTimezone: "America/Sao_Paulo",
		Tasks:            []domain.TaskSpec{{TaskID: "wait", Type: domain.TaskTypeTimeWait, TimeWait: w}},
		States:           map[string]domain.TaskState{"wait": st},
		RescheduleAt:     map[string]*time.Time{"wait": at},
	}
}

func timeScheduler(store Store) *Scheduler {
	s := newScheduler(store)
	s.clock = func() time.Time { return timeWaitNow }
	s.SetDispatcher(&fakeDispatcher{})
	return s
}

// A ready time wait is deferred until its target, computed once, and never
// dispatched (ADR 0103 item 8, #2345).
func TestStepDefersATimeWaitUntilItsTarget(t *testing.T) {
	cases := map[string]struct {
		spec *domain.TimeWaitSpec
		want time.Time
	}{
		"delta from the data interval end": {&domain.TimeWaitSpec{Kind: domain.TimeWaitDelta, Seconds: 1800}, timeWaitNow.Add(30 * time.Minute)},
		"wait from now":                    {&domain.TimeWaitSpec{Kind: domain.TimeWaitFromStart, Seconds: 60}, timeWaitNow.Add(time.Minute)},
		"time of day in the DAG's zone":    {&domain.TimeWaitSpec{Kind: domain.TimeWaitTimeOfDay, TimeOfDay: "09:00:00", Timezone: "America/Sao_Paulo"}, time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)},
		"datetime":                         {&domain.TimeWaitSpec{Kind: domain.TimeWaitDateTime, At: "2026-12-02T00:00:00Z"}, time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			store := newTimeStore(timeWaitRun("r", c.spec, domain.TaskStateNone, nil))
			disp := &fakeDispatcher{}
			s := timeScheduler(store)
			s.SetDispatcher(disp)
			if err := s.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got, ok := store.deferredAt["r/wait"]; !ok || !got.Equal(c.want) {
				t.Fatalf("deferred until %v (%v), want %v", got, ok, c.want)
			}
			if len(store.settled) != 0 || len(disp.dispatched) != 0 {
				t.Errorf("settled %v, dispatched %v; want a plain deferral", store.settled, disp.dispatched)
			}
			for _, tr := range store.transitions {
				if tr.taskID == "wait" {
					t.Errorf("transition %+v: a time wait is never scheduled", tr)
				}
			}
		})
	}
}

// A run with no data interval counts a delta from its logical date, as
// Airflow counts it from run_after.
func TestTimeWaitDeltaWithoutADataInterval(t *testing.T) {
	run := timeWaitRun("r", &domain.TimeWaitSpec{Kind: domain.TimeWaitDelta, Seconds: 60}, domain.TaskStateNone, nil)
	run.DataIntervalEnd = ""
	store := newTimeStore(run)
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 11, 30, 6, 1, 0, 0, time.UTC); !store.deferredAt["r/wait"].Equal(want) {
		t.Errorf("deferred until %v, want %v", store.deferredAt["r/wait"], want)
	}
}

// A target further than the timeout fails the task at once, naming both
// times; soft_fail skips it instead.
func TestTimeWaitBeyondItsTimeout(t *testing.T) {
	hour := int64(3600)
	far := &domain.TimeWaitSpec{Kind: domain.TimeWaitDateTime, At: "2026-12-20T00:00:00Z", TimeoutSeconds: &hour}
	store := newTimeStore(timeWaitRun("r", far, domain.TaskStateNone, nil))
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.settled["r/wait"] != domain.TaskStateFailed {
		t.Fatalf("settled %q, want failed at once", store.settled["r/wait"])
	}
	if _, deferred := store.deferredAt["r/wait"]; deferred {
		t.Error("a wait beyond its timeout must end without being deferred")
	}
	for _, part := range []string{"2026-12-20T00:00:00Z", "1h0m0s"} {
		if !strings.Contains(store.reasons["r/wait"], part) {
			t.Errorf("reason %q does not name %s", store.reasons["r/wait"], part)
		}
	}
	soft := *far
	soft.SoftFail = true
	store = newTimeStore(timeWaitRun("r", &soft, domain.TaskStateNone, nil))
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.settled["r/wait"] != domain.TaskStateSkipped {
		t.Errorf("soft_fail settled %q, want skipped", store.settled["r/wait"])
	}
	// WaitSensor has no timeout: a long wait is just deferred.
	minute := int64(60)
	long := &domain.TimeWaitSpec{Kind: domain.TimeWaitFromStart, Seconds: 30 * 24 * 3600, TimeoutSeconds: &minute}
	store = newTimeStore(timeWaitRun("r", long, domain.TaskStateNone, nil))
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.settled) != 0 {
		t.Errorf("WaitSensor settled %v, want only a deferral", store.settled)
	}
	// A deferrable DateTimeSensor has no timeout in Airflow either.
	async := *far
	async.NoTimeout = true
	store = newTimeStore(timeWaitRun("r", &async, domain.TaskStateNone, nil))
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.settled) != 0 || store.deferredAt["r/wait"].IsZero() {
		t.Errorf("deferrable DateTimeSensor settled %v, want a deferral", store.settled)
	}
}

// A wait beyond its timeout whose write fails is not deferred: it stays in
// none and the next tick decides again, so it can never succeed at a target
// past its timeout.
func TestTimeWaitTimeoutWriteErrorDefersNothing(t *testing.T) {
	zero := int64(0)
	spec := &domain.TimeWaitSpec{Kind: domain.TimeWaitDelta, Seconds: 3600, TimeoutSeconds: &zero}
	store := newTimeStore(timeWaitRun("r", spec, domain.TaskStateNone, nil))
	store.failWrite = true
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.deferredAt) != 0 || len(store.settled) != 0 {
		t.Errorf("deferred %v settled %v after a failed write, want nothing", store.deferredAt, store.settled)
	}
}

// A time_wait a replica of an older release scheduled during a rolling
// upgrade waits too; it is never dispatched.
func TestScheduledTimeWaitIsDeferredNotDispatched(t *testing.T) {
	spec := &domain.TimeWaitSpec{Kind: domain.TimeWaitFromStart, Seconds: 60}
	store := newTimeStore(timeWaitRun("r", spec, domain.TaskStateScheduled, nil))
	disp := &fakeDispatcher{}
	s := timeScheduler(store)
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !store.deferredAt["r/wait"].Equal(timeWaitNow.Add(time.Minute)) {
		t.Errorf("deferred until %v, want a minute out", store.deferredAt["r/wait"])
	}
	if len(disp.dispatched) != 0 {
		t.Errorf("dispatched %v, want nothing", disp.dispatched)
	}
}

// A deferral refused by the guard (a clear or a mark came first) settles
// nothing.
func TestTimeWaitRefusedDeferralSettlesNothing(t *testing.T) {
	minute := int64(60)
	far := &domain.TimeWaitSpec{Kind: domain.TimeWaitDateTime, At: "2026-12-20T00:00:00Z", TimeoutSeconds: &minute}
	store := newTimeStore(timeWaitRun("r", far, domain.TaskStateNone, nil))
	store.refuse = true
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.settled) != 0 {
		t.Errorf("settled %v after a refused deferral", store.settled)
	}
}

// Deferred waits whose target has come succeed in one write per run; waits
// still ahead, waits of a suspended tenant and other task types are left.
func TestStepSucceedsDueTimeWaits(t *testing.T) {
	spec := &domain.TimeWaitSpec{Kind: domain.TimeWaitDelta}
	due := timeWaitRun("due", spec, domain.TaskStateDeferred, ptime(timeWaitNow))
	past := timeWaitRun("past", spec, domain.TaskStateDeferred, ptime(timeWaitNow.Add(-time.Hour)))
	ahead := timeWaitRun("ahead", spec, domain.TaskStateDeferred, ptime(timeWaitNow.Add(time.Second)))
	suspended := timeWaitRun("suspended", spec, domain.TaskStateDeferred, ptime(timeWaitNow))
	suspended.Suspension = domain.SuspensionMode("stop")
	external := waitingRun("external", "t", domain.TaskStateDeferred, ptime(timeWaitNow.Add(time.Hour)))
	store := newTimeStore(due, past, ahead, suspended, external)
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(store.succeeded, ",")
	if !strings.Contains(got, "due/wait") || !strings.Contains(got, "past/wait") || len(store.succeeded) != 2 {
		t.Errorf("succeeded %v, want due and past only", store.succeeded)
	}
}

// A time wait holds its downstream like any task until it succeeds.
func TestTimeWaitIsWaitedByItsDownstream(t *testing.T) {
	run := timeWaitRun("r", &domain.TimeWaitSpec{Kind: domain.TimeWaitDelta}, domain.TaskStateDeferred, ptime(timeWaitNow.Add(time.Hour)))
	run.Tasks = append(run.Tasks, domain.TaskSpec{TaskID: "next", Type: domain.TaskTypeBash, DependsOn: []string{"wait"}})
	run.States["next"] = domain.TaskStateNone
	store := newTimeStore(run)
	if err := timeScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, tr := range store.transitions {
		if tr.taskID == "next" {
			t.Errorf("transition %+v while its upstream waits", tr)
		}
	}
}
