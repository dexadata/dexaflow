package scheduler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
)

// fakeCallbacks is the DagCallbackStore and CallbackGate of these tests.
type fakeCallbacks struct {
	open         bool
	gateErr      error
	gateCalls    int
	dispatchable []DagCallbackAttempt
	pastDeadline []DagCallbackAttempt
	orphans      []ClaimedRun
	orphanCalls  int
	limits       []int
	failed       []string
	reasons      []string
}

func (f *fakeCallbacks) CallbacksEnabled(context.Context) (bool, error) {
	f.gateCalls++
	return f.open, f.gateErr
}

func (f *fakeCallbacks) DispatchableDagCallbacks(_ context.Context, limit int) ([]DagCallbackAttempt, error) {
	f.limits = append(f.limits, limit)
	return f.dispatchable, nil
}

func (f *fakeCallbacks) DagCallbacksPastStartDeadline(_ context.Context, limit int) ([]DagCallbackAttempt, error) {
	f.limits = append(f.limits, limit)
	return f.pastDeadline, nil
}

func (f *fakeCallbacks) ClaimedRunsWithoutCallback(context.Context, int) ([]ClaimedRun, error) {
	f.orphanCalls++
	return f.orphans, nil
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
	cb := &fakeCallbacks{dispatchable: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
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
		cb := &fakeCallbacks{pastDeadline: []DagCallbackAttempt{waitingCallback("r9", state, 31*time.Minute)}}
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

// The dispatch page holds only scheduled callbacks of tenants that are not
// suspended; the step still refuses anything else it is handed.
func TestDispatchStepHoldsWhatMayNotStartYet(t *testing.T) {
	queued := waitingCallback("r1", domain.TaskStateQueued, time.Minute)
	suspended := waitingCallback("r2", domain.TaskStateScheduled, time.Minute)
	suspended.Suspension = domain.SuspensionDrain
	store := newFakeStore()
	s := newScheduler(store)
	d := &fakeDispatcher{}
	s.SetDispatcher(d)
	cb := &fakeCallbacks{dispatchable: []DagCallbackAttempt{queued, suspended}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(d.dispatched) != 0 || len(cb.failed) != 0 {
		t.Errorf("dispatched %v, failed %v; want nothing", d.dispatched, cb.failed)
	}
}

// A callback attempt whose run has no claim time (a row the deadline cannot
// be measured from) is never failed for its start deadline: the step only
// fails what the deadline sweep returns, and dispatches the rest.
func TestDispatchStepDispatchesACallbackWithNoClaimTime(t *testing.T) {
	unclaimed := waitingCallback("r9", domain.TaskStateScheduled, 0)
	unclaimed.ClaimedAt = time.Time{}
	store := newFakeStore()
	s := newScheduler(store)
	d := &fakeDispatcher{}
	s.SetDispatcher(d)
	cb := &fakeCallbacks{dispatchable: []DagCallbackAttempt{unclaimed}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(cb.failed) != 0 {
		t.Errorf("failed %v with %v; a callback with no claim time is not past its deadline", cb.failed, cb.reasons)
	}
	if len(d.dispatched) != 1 {
		t.Errorf("dispatched %v, want the callback", d.dispatched)
	}
}

// The deadline sweep and the dispatch page are separate reads, each bounded:
// a page full of callbacks that cannot start (a suspended tenant's, one held
// by its backoff) never keeps another from starting, and a callback past its
// deadline is failed whatever the dispatch page holds.
func TestDeadlineSweepAndDispatchPageAreSeparate(t *testing.T) {
	store := newFakeStore()
	s := newScheduler(store)
	d := &fakeDispatcher{}
	s.SetDispatcher(d)
	cb := &fakeCallbacks{
		pastDeadline: []DagCallbackAttempt{waitingCallback("late", domain.TaskStateQueued, time.Hour)},
		dispatchable: []DagCallbackAttempt{waitingCallback("due", domain.TaskStateScheduled, time.Minute)},
	}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(cb.failed) != 1 || cb.failed[0] != "late" {
		t.Errorf("failed %v, want the late callback", cb.failed)
	}
	queuedDue := false
	for _, tr := range store.transitions {
		queuedDue = queuedDue || (tr.runID == "due" && tr.to == domain.TaskStateQueued)
	}
	if len(d.dispatched) != 1 || !queuedDue {
		t.Errorf("dispatched %v, want the due callback", d.dispatched)
	}
	if len(cb.limits) != 2 || cb.limits[0] != maxDagCallbacksPerTick || cb.limits[1] != maxDagCallbacksPerTick {
		t.Errorf("read limits %v, want two reads of %d", cb.limits, maxDagCallbacksPerTick)
	}
}

// A claimed run with no callback attempt cannot be produced by the settle
// (ADR 0113, section 2); the dispatch step checks it on an interval and logs
// each one it finds, so a broken invariant is seen.
func TestDispatchStepLogsAClaimedRunWithoutACallback(t *testing.T) {
	var logs bytes.Buffer
	s := NewScheduler(newFakeStore(), slog.New(slog.NewTextHandler(&logs, nil)), time.Millisecond)
	s.SetLeading(true)
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	s.clock = func() time.Time { return now }
	cb := &fakeCallbacks{orphans: []ClaimedRun{{RunID: "r7", TenantID: "t1"}}}
	s.SetDagCallbacks(cb, cb)
	for range 2 {
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if cb.orphanCalls != 1 {
		t.Errorf("checked the invariant %d times in one interval, want 1", cb.orphanCalls)
	}
	if !strings.Contains(logs.String(), "claimed run has no callback attempt") || !strings.Contains(logs.String(), "run=r7") {
		t.Errorf("log = %q; want the claimed run named", logs.String())
	}
	now = now.Add(callbackInvariantEvery)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cb.orphanCalls != 2 {
		t.Errorf("checked the invariant %d times after the interval, want 2", cb.orphanCalls)
	}
}

// A refused dispatch fails the callback for good, as for a task: a callback
// attempt is never retried.
func TestDispatchStepFailsARefusedCallback(t *testing.T) {
	store := newFakeStore()
	s := newScheduler(store)
	s.SetDispatcher(&fakeDispatcher{disp: executor.Refused, err: errors.New("image gone")})
	cb := &fakeCallbacks{dispatchable: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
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
	cb := &fakeCallbacks{dispatchable: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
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
	cb := &fakeCallbacks{dispatchable: []DagCallbackAttempt{waitingCallback("r9", domain.TaskStateScheduled, time.Minute)}}
	s.SetDagCallbacks(cb, cb)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(d.dispatched) != 0 {
		t.Errorf("a follower dispatched %v", d.dispatched)
	}
}
