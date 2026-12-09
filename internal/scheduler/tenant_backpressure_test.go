package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
)

// withActive marks the first n tasks of run as running pods.
func withActive(run RunState, n int) RunState {
	for i := 0; i < n && i < len(run.Tasks); i++ {
		run.States[run.Tasks[i].TaskID] = domain.TaskStateRunning
	}
	return run
}

// After the cluster refused pods, a tenant at its share of the task pods
// dispatches nothing more, and the tenant under it takes the dispatches
// (#2646): the noisy tenant holds 9 of the 10 active pods, so with two tenants
// the share is 5 and only the quiet tenant dispatches, up to its share.
func TestStepHoldsATenantAtItsShareAfterBackpressure(t *testing.T) {
	store := newFakeStore(withActive(readyRun("noisy", "t1", 30), 9), withActive(readyRun("quiet", "t2", 10), 1))
	clock := &fakeClock{now: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
	disp := &slowDispatcher{clock: clock, cost: time.Millisecond}
	s := newScheduler(store)
	s.clock = clock.Now
	s.SetDispatcher(disp)
	s.Backpressure().Mark(clock.now.Add(-5 * time.Second))

	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := countRun(disp.runs, "noisy"); got != 0 {
		t.Errorf("the tenant over its share dispatched %d tasks, want 0", got)
	}
	if got := countRun(disp.runs, "quiet"); got != 4 {
		t.Errorf("the tenant under its share dispatched %d tasks, want 4 (up to its share of 5)", got)
	}
	if len(store.dispatchFailures)+len(store.dispatchBackpressure)+len(store.dispatchExhausted) != 0 {
		t.Errorf("a task held by its tenant's share must be left untouched")
	}
}

// Without recent backpressure, or once it is older than the window, dispatch
// is not shared.
func TestStepDoesNotShareWithoutRecentBackpressure(t *testing.T) {
	for name, mark := range map[string]time.Duration{"never": 0, "stale": backpressureShareWindow + time.Second} {
		store := newFakeStore(withActive(readyRun("noisy", "t1", 30), 9), withActive(readyRun("quiet", "t2", 10), 1))
		clock := &fakeClock{now: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
		disp := &slowDispatcher{clock: clock, cost: time.Millisecond}
		s := newScheduler(store)
		s.clock = clock.Now
		s.SetDispatcher(disp)
		if mark > 0 {
			s.Backpressure().Mark(clock.now.Add(-mark))
		}
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := countRun(disp.runs, "noisy"); got != 21 {
			t.Errorf("%s: the noisy tenant dispatched %d tasks, want all 21 ready ones", name, got)
		}
	}
}

// A single tenant has nobody to share with.
func TestStepDoesNotShareWithASingleTenant(t *testing.T) {
	store := newFakeStore(withActive(readyRun("a", "t1", 10), 8))
	clock := &fakeClock{now: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
	disp := &slowDispatcher{clock: clock, cost: time.Millisecond}
	s := newScheduler(store)
	s.clock = clock.Now
	s.SetDispatcher(disp)
	s.Backpressure().Mark(clock.now)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := countRun(disp.runs, "a"); got != 2 {
		t.Errorf("a single tenant dispatched %d tasks, want its 2 ready ones", got)
	}
}

func TestBackpressureSignalIsNilSafe(t *testing.T) {
	var b *BackpressureSignal
	b.Mark(time.Now())
	if b.recent(time.Now(), time.Minute) {
		t.Error("a nil signal must never report backpressure")
	}
}

// TestAsyncBackpressureMarksSignal: a buffered worker's Backpressure failure
// opens the share window like the synchronous path, but a request that only
// waited too long in the server's own buffer does not: that is the server's
// queue, not the cluster refusing pods.
func TestAsyncBackpressureMarksSignal(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		cause error
		want  bool
	}{
		{"cluster_quota", errors.New("exceeded quota: pods"), true},
		{"buffer_wait", dispatch.ErrBufferWaitExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sig := &BackpressureSignal{}
			h := NewAsyncDispatchFailures(&fakeAsyncStore{active: true}, nil)
			h.now = func() time.Time { return now }
			h.SetBackpressureSignal(sig)
			if err := h.HandleDispatchFailure(context.Background(), "r1", "a", executor.Backpressure, tc.cause); err != nil {
				t.Fatal(err)
			}
			if got := sig.recent(now, backpressureShareWindow); got != tc.want {
				t.Errorf("signal marked = %v, want %v", got, tc.want)
			}
		})
	}
}
