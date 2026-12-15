package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
)

// fakeCallbacks is the DagCallbackStore and CallbackGate of these tests.
type fakeCallbacks struct {
	open      bool
	gateErr   error
	gateCalls int
	waiting   []DagCallbackAttempt
	failed    []string
	reasons   []string
}

func (f *fakeCallbacks) CallbacksEnabled(context.Context) (bool, error) {
	f.gateCalls++
	return f.open, f.gateErr
}

func (f *fakeCallbacks) WaitingDagCallbacks(context.Context, int) ([]DagCallbackAttempt, error) {
	return f.waiting, nil
}

func (f *fakeCallbacks) FailDagCallbackNotStarted(_ context.Context, cb DagCallbackAttempt, reason string) (bool, error) {
	f.failed = append(f.failed, cb.RunID)
	f.reasons = append(f.reasons, reason)
	return true, nil
}

// settlingRun is a running run whose only task failed, so this tick settles
// it as failed.
func settlingRun(id string, callbacks []string, taskState domain.TaskState) RunState {
	return RunState{
		RunID: id, TenantID: "t1", DagID: "etl", State: domain.DagRunStateRunning,
		DagCallbacks: callbacks,
		Tasks:        []domain.TaskSpec{{TaskID: "a", Type: domain.TaskTypePython}},
		States:       map[string]domain.TaskState{"a": taskState},
		Tries:        map[string]int{"a": 1},
		MaxTries:     map[string]int{"a": 1},
	}
}

func TestSettleClaimsTheDeclaredCallbackWhenTheGateIsOpen(t *testing.T) {
	for _, tc := range []struct {
		name      string
		callbacks []string
		task      domain.TaskState
		open      bool
		wired     bool
		claim     bool
	}{
		{"failed run, on_failure declared", []string{domain.DagCallbackOnFailure}, domain.TaskStateFailed, true, true, true},
		{"successful run, on_success declared", []string{domain.DagCallbackOnSuccess}, domain.TaskStateSuccess, true, true, true},
		{"successful run, only on_failure declared", []string{domain.DagCallbackOnFailure}, domain.TaskStateSuccess, true, true, false},
		{"failed run, only on_success declared", []string{domain.DagCallbackOnSuccess}, domain.TaskStateFailed, true, true, false},
		{"gate closed", []string{domain.DagCallbackOnFailure}, domain.TaskStateFailed, false, true, false},
		{"callbacks not wired", []string{domain.DagCallbackOnFailure}, domain.TaskStateFailed, true, false, false},
		{"no callback declared", nil, domain.TaskStateFailed, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore(settlingRun("r1", tc.callbacks, tc.task))
			s := newScheduler(store)
			cb := &fakeCallbacks{open: tc.open}
			if tc.wired {
				s.SetDagCallbacks(cb, cb)
			}
			if err := s.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			settle, ok := store.settles["r1"]
			if !ok {
				t.Fatal("the run was not settled")
			}
			if settle.ClaimCallback != tc.claim {
				t.Errorf("ClaimCallback = %v, want %v", settle.ClaimCallback, tc.claim)
			}
			if settle.TenantID != "t1" {
				t.Errorf("settle tenant = %q, want t1", settle.TenantID)
			}
		})
	}
}

// The gate is read at most once a tick, however many runs settle, and not at
// all when no settling run declares a callback.
func TestCallbackGateIsReadOnceATick(t *testing.T) {
	store := newFakeStore(
		settlingRun("r1", []string{domain.DagCallbackOnFailure}, domain.TaskStateFailed),
		settlingRun("r2", []string{domain.DagCallbackOnFailure}, domain.TaskStateFailed),
		settlingRun("r3", nil, domain.TaskStateFailed),
	)
	s := newScheduler(store)
	cb := &fakeCallbacks{open: true}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cb.gateCalls != 1 {
		t.Errorf("gate read %d times, want 1", cb.gateCalls)
	}
	quiet := newFakeStore(settlingRun("r4", nil, domain.TaskStateFailed))
	s2 := newScheduler(quiet)
	cb2 := &fakeCallbacks{open: true}
	s2.SetDagCallbacks(cb2, cb2)
	if err := s2.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cb2.gateCalls != 0 {
		t.Errorf("gate read %d times with no callback to claim, want 0", cb2.gateCalls)
	}
}

// A gate that cannot be read is closed: the run settles with no callback.
func TestCallbackGateErrorClaimsNothing(t *testing.T) {
	store := newFakeStore(settlingRun("r1", []string{domain.DagCallbackOnFailure}, domain.TaskStateFailed))
	s := newScheduler(store)
	cb := &fakeCallbacks{open: true, gateErr: errors.New("db down")}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.settles["r1"].ClaimCallback {
		t.Error("claimed a callback although the gate could not be read")
	}
}

func waitingCallback(runID string, state domain.TaskState, claimedAgo time.Duration) DagCallbackAttempt {
	timeout := 600
	return DagCallbackAttempt{
		RunID: runID, TenantID: "t1", DagID: "etl", DagVersionID: "v1",
		State: state, TryNumber: 1,
		ClaimedAt:   time.Now().Add(-claimedAgo),
		StartWithin: 30 * time.Minute,
		Task:        domain.TaskSpec{TaskID: domain.DagCallbackTaskID, Type: domain.TaskTypeDagCallback, ExecutionTimeoutSeconds: &timeout},
	}
}

func TestDispatchStepLaunchesAWaitingCallback(t *testing.T) {
	store := newFakeStore()
	s := newScheduler(store)
	d := &fakeDispatcher{}
	s.SetDispatcher(d)
	cb := &fakeCallbacks{waiting: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(d.dispatched) != 1 || d.dispatched[0] != domain.DagCallbackTaskID || d.dagVersions[0] != "v1" {
		t.Fatalf("dispatched %v on %v, want the callback on v1", d.dispatched, d.dagVersions)
	}
	if !hasTransition(store.transitions, domain.DagCallbackTaskID, domain.TaskStateQueued) {
		t.Error("the dispatched callback was not recorded queued")
	}
}

func TestDispatchStepFailsACallbackPastItsStartDeadline(t *testing.T) {
	for _, state := range []domain.TaskState{domain.TaskStateScheduled, domain.TaskStateQueued} {
		store := newFakeStore()
		s := newScheduler(store)
		d := &fakeDispatcher{}
		s.SetDispatcher(d)
		cb := &fakeCallbacks{waiting: []DagCallbackAttempt{waitingCallback("r9", state, 31*time.Minute)}}
		s.SetDagCallbacks(cb, cb)
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(cb.failed) != 1 || cb.reasons[0] != "the callback did not start within 30m" {
			t.Errorf("%s: failed %v with %v, want the start deadline", state, cb.failed, cb.reasons)
		}
		if len(d.dispatched) != 0 {
			t.Errorf("%s: dispatched %v past the deadline", state, d.dispatched)
		}
	}
}

func TestDispatchStepHoldsWhatMayNotStartYet(t *testing.T) {
	later := time.Now().Add(time.Hour)
	queued := waitingCallback("r1", domain.TaskStateQueued, time.Minute)
	suspended := waitingCallback("r2", domain.TaskStateScheduled, time.Minute)
	suspended.Suspension = domain.SuspensionDrain
	backedOff := waitingCallback("r3", domain.TaskStateScheduled, time.Minute)
	backedOff.NextDispatchAt = &later
	store := newFakeStore()
	s := newScheduler(store)
	d := &fakeDispatcher{}
	s.SetDispatcher(d)
	cb := &fakeCallbacks{waiting: []DagCallbackAttempt{queued, suspended, backedOff}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(d.dispatched) != 0 || len(cb.failed) != 0 {
		t.Errorf("dispatched %v, failed %v; want nothing", d.dispatched, cb.failed)
	}
}

// A refused dispatch fails the callback for good, as for a task: a callback
// attempt is never retried.
func TestDispatchStepFailsARefusedCallback(t *testing.T) {
	store := newFakeStore()
	s := newScheduler(store)
	s.SetDispatcher(&fakeDispatcher{disp: executor.Refused, err: errors.New("image gone")})
	cb := &fakeCallbacks{waiting: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.dispatchRefused) != 1 || store.dispatchRefused[0] != domain.DagCallbackTaskID {
		t.Errorf("refused %v, want the callback", store.dispatchRefused)
	}
}

// Without a dispatcher no callback can run: it fails at once with the reason.
func TestDispatchStepWithoutADispatcherFailsTheCallback(t *testing.T) {
	store := newFakeStore()
	s := newScheduler(store)
	cb := &fakeCallbacks{waiting: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.dispatchRefused) != 1 {
		t.Errorf("refused %v, want the callback failed", store.dispatchRefused)
	}
}

// A follower never reads or dispatches callbacks.
func TestFollowerDispatchesNoCallback(t *testing.T) {
	s := newScheduler(newFakeStore())
	s.SetLeading(false)
	d := &fakeDispatcher{}
	s.SetDispatcher(d)
	cb := &fakeCallbacks{waiting: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(d.dispatched) != 0 {
		t.Errorf("a follower dispatched %v", d.dispatched)
	}
}
