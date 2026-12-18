package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// fakeSource is a ViewSource that answers from its fields and records what
// the tick asked.
type fakeSource struct {
	loaded     []RunState
	loads      int
	loadErr    error
	sets       []ChangeSet
	changesErr error
	requests   []ChangeRequest
	prunes     int
	pruneErr   error
	forgets    int
}

func (f *fakeSource) Forget() { f.forgets++ }

func (f *fakeSource) Load(context.Context) ([]RunState, error) {
	f.loads++
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	return f.loaded, nil
}

func (f *fakeSource) Changes(_ context.Context, req ChangeRequest) (ChangeSet, error) {
	f.requests = append(f.requests, req)
	if f.changesErr != nil {
		return ChangeSet{}, f.changesErr
	}
	if len(f.sets) == 0 {
		return ChangeSet{}, nil
	}
	set := f.sets[0]
	f.sets = f.sets[1:]
	return set, nil
}

func (f *fakeSource) Prune(context.Context) error {
	f.prunes++
	return f.pruneErr
}

// oneReadyRun is a running run whose only task is ready to be scheduled.
func oneReadyRun(id string) RunState {
	return RunState{RunID: id, DagID: "etl", State: domain.DagRunStateRunning,
		Tasks:  []domain.TaskSpec{{TaskID: "a", Type: "python"}},
		States: map[string]domain.TaskState{"a": domain.TaskStateNone}}
}

func scheduledTo(store *fakeStore, runID string) bool {
	for _, tr := range store.transitions {
		if tr.runID == runID && tr.to == domain.TaskStateScheduled {
			return true
		}
	}
	return false
}

// With incremental_tick off the source is never read, whatever is wired:
// the tick is today's.
func TestIncrementalOffNeverReadsTheSource(t *testing.T) {
	store := newFakeStore(oneReadyRun("r1"))
	src := &fakeSource{}
	s := newScheduler(store)
	s.SetIncrementalTick(IncrementalOff, src)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if src.loads+len(src.requests)+src.prunes != 0 {
		t.Errorf("off read the source: %d loads, %d reads, %d prunes", src.loads, len(src.requests), src.prunes)
	}
	if store.activeRunsCalls != 1 || !scheduledTo(store, "r1") {
		t.Error("off did not run the full tick")
	}
}

// The first tick of a leadership loads the view through the feed (the
// switch, the horizon, one snapshot), later ticks read the feed, and every
// tick prunes it after planning (ADR 0115 section 2).
func TestIncrementalTickLoadsOnceThenReadsTheFeedAndPrunes(t *testing.T) {
	for _, mode := range []IncrementalMode{IncrementalShadow, IncrementalOn} {
		t.Run(string(mode), func(t *testing.T) {
			store := newFakeStore()
			src := &fakeSource{loaded: []RunState{oneReadyRun("r1")}, sets: []ChangeSet{{Full: []RunState{oneReadyRun("r2")}, Runs: []RunState{oneReadyRun("r2")}}}}
			s := newScheduler(store)
			s.SetIncrementalTick(mode, src)
			for range 2 {
				if err := s.Step(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			if src.loads != 1 || len(src.requests) != 1 || src.prunes != 2 {
				t.Errorf("loads %d, reads %d, prunes %d; want 1, 1, 2", src.loads, len(src.requests), src.prunes)
			}
			if store.activeRunsCalls != 0 {
				t.Errorf("the tick read ActiveRuns %d times beside the feed", store.activeRunsCalls)
			}
			if !scheduledTo(store, "r1") || !scheduledTo(store, "r2") {
				t.Errorf("transitions = %+v, want r1 planned from the load and r2 from the read", store.transitions)
			}
		})
	}
}

// A gap in the feed, a source error or a tick error makes the next tick load
// the view in full; so does a new leadership.
func TestIncrementalTickLoadsAgainAfterAGap(t *testing.T) {
	cases := map[string]func(*Scheduler, *fakeSource, *fakeStore){
		"reload": func(_ *Scheduler, src *fakeSource, _ *fakeStore) { src.sets = []ChangeSet{{Reload: true}} },
		"read error": func(_ *Scheduler, src *fakeSource, _ *fakeStore) {
			src.changesErr = errors.New("connection reset")
		},
		"tick error": func(_ *Scheduler, _ *fakeSource, store *fakeStore) {
			store.scheduledErr = errors.New("scheduled DAGs unreadable")
		},
		"leadership": func(s *Scheduler, _ *fakeSource, _ *fakeStore) {
			s.SetLeading(false)
			_ = s.Step(context.Background())
			s.SetLeading(true)
		},
	}
	for name, gap := range cases {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			src := &fakeSource{loaded: []RunState{oneReadyRun("r1")}}
			s := newScheduler(store)
			s.SetIncrementalTick(IncrementalOn, src)
			if err := s.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			gap(s, src, store)
			_ = s.Step(context.Background())
			src.changesErr, store.scheduledErr = nil, nil
			_ = s.Step(context.Background())
			if src.loads != 2 {
				t.Errorf("loads = %d, want the view loaded once more after the gap", src.loads)
			}
		})
	}
}

// While the feed's horizon has not passed, the tick reads every active run
// as the full tick does, so scheduling never waits on a long transaction,
// and the next tick tries the load again.
func TestIncrementalTickRunsTheFullTickWhileTheFeedIsNotReady(t *testing.T) {
	store := newFakeStore(oneReadyRun("r1"))
	src := &fakeSource{loadErr: ErrViewNotReady}
	s := newScheduler(store)
	s.SetIncrementalTick(IncrementalOn, src)
	if err := s.Step(context.Background()); err != nil {
		t.Fatalf("Step: %v", err)
	}
	if store.activeRunsCalls != 1 || !scheduledTo(store, "r1") {
		t.Error("a tick that could not load the view did not run the full tick")
	}
	if src.prunes != 0 {
		t.Error("the tick pruned a feed it has not read")
	}
	src.loadErr = nil
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if src.loads != 2 {
		t.Errorf("loads = %d, want the load tried again", src.loads)
	}
}

// A database failover runs every registered hook, the pod sweep's clear of
// its settled memory among them.
func TestDatabaseFailoverRunsTheHooks(t *testing.T) {
	s := newScheduler(newFakeStore())
	ran := 0
	s.OnDatabaseFailover(func() { ran++ })
	s.OnDatabaseFailover(func() { ran++ })
	s.DatabaseFailover()
	if ran != 2 {
		t.Errorf("hooks ran %d times, want 2", ran)
	}
}

// The resync interval falls back to its default when unset or not positive.
func TestResyncIntervalDefaults(t *testing.T) {
	s := NewScheduler(nil, discardLogger(), time.Second)
	if got := s.ResyncInterval(); got != DefaultResyncInterval {
		t.Errorf("unset: %s, want %s", got, DefaultResyncInterval)
	}
	s.SetResyncInterval(5 * time.Second)
	if got := s.ResyncInterval(); got != 5*time.Second {
		t.Errorf("set: %s, want 5s", got)
	}
}

// A follower's tick drops what the source holds of a leadership (the feed's
// switch horizon, its watermark, its gauges), and so does a leadership
// regained between two ticks, which no follower tick saw.
func TestIncrementalTickForgetsTheSourceBetweenLeaderships(t *testing.T) {
	store := newFakeStore()
	src := &fakeSource{loaded: []RunState{oneReadyRun("r1")}}
	s := newScheduler(store)
	s.SetIncrementalTick(IncrementalOn, src)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.SetLeading(false)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if src.forgets == 0 {
		t.Fatal("a follower tick kept the source's leadership state")
	}
	s.SetLeading(true)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	before, loads := src.forgets, src.loads
	// Lost and regained with no tick in between: a new leadership all the
	// same.
	s.SetLeading(false)
	time.Sleep(time.Millisecond)
	s.SetLeading(true)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if src.forgets != before+1 || src.loads != loads+1 {
		t.Errorf("forgets %d (was %d), loads %d (was %d); want the source forgotten and the view loaded again", src.forgets, before, src.loads, loads)
	}
}
