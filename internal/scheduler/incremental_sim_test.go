package scheduler

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/execution"
)

// simWorld is an in-memory database for the incremental tick's equivalence
// tests: a Store whose writes change the runs it returns, and a ViewSource
// whose feed names every run a write touched since the previous read, as
// the plan_changes triggers do.
type simWorld struct {
	now     time.Time
	runs    map[string]*RunState
	active  []string
	changed map[string]bool
	budgets map[string]int
	poolsCh bool
	writes  []string
	// allWrites keeps every write of the world, for the profiles' checks.
	allWrites []string
	created   int
	// failDispatch makes the dispatch of a task id fail, an attempt each.
	failDispatch map[string]int
	// deferDispatch defers every dispatch of the next tick.
	deferDispatch bool
	rng           *rand.Rand
	// dropFeed, when set, loses the feed rows of the next read: the resync
	// must repair what they named.
	dropFeed bool
	// profile widens the world (simProfile); the zero value is the base
	// world. waitingSince is when each external wait deferred.
	profile      simProfile
	waitingSince map[string]time.Time
}

func newSimWorld(seed uint64) *simWorld {
	return newProfiledWorld(seed, simProfile{})
}

func newProfiledWorld(seed uint64, p simProfile) *simWorld {
	w := &simWorld{
		now:          time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		runs:         map[string]*RunState{},
		changed:      map[string]bool{},
		budgets:      map[string]int{},
		failDispatch: map[string]int{},
		rng:          rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		profile:      p,
		waitingSince: map[string]time.Time{},
	}
	for _, tenant := range p.tenantIDs() {
		w.budgets[PoolKey(tenant, "p")] = 2
		w.budgets[PoolKey(tenant, defaultPoolName)] = 0
	}
	return w
}

func simTasks() []domain.TaskSpec {
	one, two := 1, 2
	return []domain.TaskSpec{
		{TaskID: "a", Type: "python", Retries: &one},
		{TaskID: "b", Type: "python", DependsOn: []string{"a"}, Retries: &one, RetryDelaySeconds: &two, MaxActiveTisPerDag: 2},
		{TaskID: "c", Type: "python", DependsOn: []string{"a"}, Pool: "p", PoolSlots: 1},
		{TaskID: "c2", Type: "python", DependsOn: []string{"a"}, Pool: "p", PoolSlots: 2},
		{TaskID: "d", Type: "python", DependsOn: []string{"b", "c", "c2"}, TriggerRule: domain.TriggerRuleAllDone},
	}
}

// create adds a queued run with no task instances yet.
func (w *simWorld) create(dag string) {
	w.created++
	id := fmt.Sprintf("run%03d", w.created)
	tasks := simTasks()
	if w.profile.extWaits && dag == "dag1" {
		tasks = append(tasks, simExternalWait())
	}
	delay := map[string]int{}
	for _, t := range tasks {
		if t.RetryDelaySeconds != nil {
			delay[t.TaskID] = *t.RetryDelaySeconds
		}
	}
	w.runs[id] = &RunState{
		RunID: id, DisplayRunID: id, DagID: dag, DagVersionID: "v1", TenantID: w.profile.tenantOf(w.created),
		LogicalDate: w.logicalDate(),
		QueuedAt:    w.now.Add(time.Duration(w.created) * time.Microsecond),
		State:       domain.DagRunStateQueued, MaxActiveRuns: 3, Tasks: tasks,
		States: map[string]domain.TaskState{}, Tries: map[string]int{}, MaxTries: map[string]int{},
		EndedAt: map[string]*time.Time{}, RetryDelaySeconds: delay, RescheduleAt: map[string]*time.Time{},
		NextDispatchAt: map[string]*time.Time{}, DispatchAttempts: map[string]int{},
		InfraFailed: map[string]bool{}, InfraProvisional: map[string]bool{}, InfraAttempts: map[string]int{},
	}
	w.active = append(w.active, id)
	w.changed[id] = true
}

func copyTimes(m map[string]*time.Time) map[string]*time.Time {
	out := make(map[string]*time.Time, len(m))
	for k, v := range m {
		if v != nil {
			t := *v
			out[k] = &t
		}
	}
	return out
}

// snapshot is what the store projects of a run: a deep copy.
func (w *simWorld) snapshot(id string) RunState {
	r := *w.runs[id]
	r.States, r.Tries, r.MaxTries = maps.Clone(r.States), maps.Clone(r.Tries), maps.Clone(r.MaxTries)
	r.EndedAt, r.RescheduleAt, r.NextDispatchAt = copyTimes(r.EndedAt), copyTimes(r.RescheduleAt), copyTimes(r.NextDispatchAt)
	r.DispatchAttempts, r.InfraAttempts = maps.Clone(r.DispatchAttempts), maps.Clone(r.InfraAttempts)
	r.InfraFailed, r.InfraProvisional = maps.Clone(r.InfraFailed), maps.Clone(r.InfraProvisional)
	r.Now = w.now
	return r
}

func (w *simWorld) activeRuns() []RunState {
	out := make([]RunState, 0, len(w.active))
	for _, id := range w.active {
		out = append(out, w.snapshot(id))
	}
	return out
}

func (w *simWorld) touch(runID, what string) {
	w.changed[runID] = true
	w.writes = append(w.writes, runID+" "+what)
	w.allWrites = append(w.allWrites, runID+" "+what)
}

func (w *simWorld) setTask(runID, taskID string, to domain.TaskState) {
	r := w.runs[runID]
	r.States[taskID] = to
	if to.IsTerminal() || to == domain.TaskStateUpForRetry {
		t := w.now
		r.EndedAt[taskID] = &t
	}
	w.touch(runID, taskID+">"+string(to))
}

// Store.

func (w *simWorld) ActiveRuns(context.Context) ([]RunState, error) { return w.activeRuns(), nil }
func (w *simWorld) PoolBudgets(context.Context) (map[string]int, error) {
	return maps.Clone(w.budgets), nil
}

func (w *simWorld) MaterializeTasks(_ context.Context, runID string, tasks []domain.TaskSpec) error {
	r := w.runs[runID]
	for _, t := range tasks {
		r.States[t.TaskID] = domain.TaskStateNone
		r.Tries[t.TaskID] = 1
		r.MaxTries[t.TaskID] = 1
		if t.Retries != nil {
			r.MaxTries[t.TaskID] = 1 + *t.Retries
		}
	}
	w.touch(runID, "materialize")
	return nil
}

func (w *simWorld) ApplyTransition(_ context.Context, runID, taskID string, to domain.TaskState) error {
	w.setTask(runID, taskID, to)
	return nil
}

func (w *simWorld) MarkQueued(_ context.Context, runID, taskID string, _ *time.Time) (bool, error) {
	if w.runs[runID].States[taskID] != domain.TaskStateScheduled {
		return false, nil
	}
	w.setTask(runID, taskID, domain.TaskStateQueued)
	return true, nil
}

func (w *simWorld) ApplyTransitions(_ context.Context, runID string, taskIDs []string, from, to domain.TaskState) ([]string, error) {
	var moved []string
	for _, id := range taskIDs {
		if w.runs[runID].States[id] == from {
			w.setTask(runID, id, to)
			moved = append(moved, id)
		}
	}
	return moved, nil
}

func (w *simWorld) SettleLatestOnly(_ context.Context, runID, taskID string, _ domain.BranchDecision) (bool, error) {
	w.setTask(runID, taskID, domain.TaskStateSuccess)
	return true, nil
}

func (w *simWorld) ResetForRetry(_ context.Context, runID, taskID string) (bool, error) {
	r := w.runs[runID]
	if r.States[taskID] != domain.TaskStateUpForRetry {
		return false, nil
	}
	r.Tries[taskID]++
	delete(r.EndedAt, taskID)
	w.setTask(runID, taskID, domain.TaskStateNone)
	return true, nil
}

func (w *simWorld) ResetForInfraReplace(_ context.Context, runID, taskID string) (bool, error) {
	r := w.runs[runID]
	if r.States[taskID] != domain.TaskStateFailed || !r.InfraFailed[taskID] {
		return false, nil
	}
	r.InfraAttempts[taskID]++
	delete(r.InfraFailed, taskID)
	delete(r.InfraProvisional, taskID)
	delete(r.EndedAt, taskID)
	w.setTask(runID, taskID, domain.TaskStateNone)
	return true, nil
}

func (w *simWorld) RedispatchReschedule(_ context.Context, runID, taskID string) error {
	delete(w.runs[runID].RescheduleAt, taskID)
	w.setTask(runID, taskID, domain.TaskStateNone)
	return nil
}

func (w *simWorld) RecordDispatchFailure(_ context.Context, runID, taskID string, nextAt time.Time) error {
	r := w.runs[runID]
	r.DispatchAttempts[taskID]++
	r.NextDispatchAt[taskID] = &nextAt
	w.touch(runID, taskID+" dispatch failure")
	return nil
}

func (w *simWorld) RecordDispatchBackpressure(_ context.Context, runID, taskID string, nextAt time.Time) error {
	w.runs[runID].NextDispatchAt[taskID] = &nextAt
	w.touch(runID, taskID+" backpressure")
	return nil
}

func (w *simWorld) RecordDispatchUnavailable(_ context.Context, runID, taskID string, now time.Time, minDelay, _ time.Duration) (since, nextAt time.Time, applied bool, err error) {
	next := now.Add(minDelay)
	w.runs[runID].NextDispatchAt[taskID] = &next
	w.touch(runID, taskID+" unavailable")
	return now, next, true, nil
}

func (w *simWorld) FailDispatchExhausted(_ context.Context, runID, taskID, _ string) error {
	w.runs[runID].MaxTries[taskID] = w.runs[runID].Tries[taskID]
	w.setTask(runID, taskID, domain.TaskStateFailed)
	return nil
}

func (w *simWorld) FailDispatchRefused(ctx context.Context, runID, taskID, reason string) error {
	return w.FailDispatchExhausted(ctx, runID, taskID, reason)
}

func (w *simWorld) SettleRun(_ context.Context, settle RunSettle) (bool, error) {
	runID, from, to := settle.RunID, settle.From, settle.To
	r := w.runs[runID]
	if r.State != from {
		return false, nil
	}
	r.State = to
	if to == domain.DagRunStateSuccess || to == domain.DagRunStateFailed {
		w.active = slices.DeleteFunc(w.active, func(id string) bool { return id == runID })
	}
	w.touch(runID, "run>"+string(to))
	return true, nil
}

func (w *simWorld) StartQueuedRun(_ context.Context, runID, _ string) (bool, error) {
	r := w.runs[runID]
	if r.State != domain.DagRunStateQueued {
		return false, nil
	}
	r.State = domain.DagRunStateRunning
	w.touch(runID, "start")
	return true, nil
}

func (w *simWorld) ClaimAlertAttempt(context.Context, string, int, time.Duration) (int, error) {
	return 0, nil
}
func (w *simWorld) MarkRunAlertDelivered(context.Context, string, int) error { return nil }
func (w *simWorld) ScheduledDAGs(context.Context, time.Time) ([]ScheduledDAG, error) {
	return nil, nil
}
func (w *simWorld) SetNextRunAt(context.Context, string, string, int64, time.Time) error {
	return nil
}
func (w *simWorld) CreateScheduledRun(context.Context, string, string, time.Time) error { return nil }
func (w *simWorld) CreateMissedRuns(context.Context, string, string, []time.Time, string) ([]RunState, error) {
	return nil, nil
}
func (w *simWorld) SetTaskNote(context.Context, string, string, string) error { return nil }

// Dispatcher.

func (w *simWorld) Dispatch(_ context.Context, runID, _, _ string, task domain.TaskSpec) (execution.Disposition, error) {
	if w.deferDispatch {
		return execution.Deferred, errors.New("buffer full")
	}
	if w.failDispatch[task.TaskID] > 0 {
		w.failDispatch[task.TaskID]--
		return execution.Dispatched, errors.New("create pod: boom")
	}
	w.writes = append(w.writes, runID+" "+task.TaskID+" dispatched")
	w.now = w.now.Add(w.profile.dispatchCost)
	return execution.Dispatched, nil
}

// simSource is the world's ViewSource.
type simSource struct{ w *simWorld }

func (s simSource) Load(context.Context) ([]RunState, error) {
	clear(s.w.changed)
	s.w.poolsCh = false
	return s.w.activeRuns(), nil
}

func (s simSource) Changes(_ context.Context, req ChangeRequest) (ChangeSet, error) {
	w := s.w
	named := maps.Clone(w.changed)
	if w.dropFeed {
		named = map[string]bool{}
		w.dropFeed = false
	}
	clear(w.changed)
	for _, id := range req.Reload {
		named[id] = true
	}
	set := ChangeSet{PoolsChanged: w.poolsCh}
	w.poolsCh = false
	for _, id := range w.active {
		if named[id] {
			set.Runs = append(set.Runs, w.snapshot(id))
			delete(named, id)
		}
	}
	set.Gone = slices.Sorted(maps.Keys(named))
	if req.Full {
		set.Full = w.activeRuns()
	}
	if req.Resync != nil {
		all := w.activeRuns()
		for len(all) > 0 {
			n := min(2, len(all))
			if err := req.Resync(all[:n]); err != nil {
				return ChangeSet{}, err
			}
			all = all[n:]
		}
	}
	return set, nil
}

func (s simSource) Prune(context.Context) error { return nil }

// advance moves the world on between ticks: workers pick up queued tasks and
// finish running ones, the reconciler confirms infra marks, runs arrive, the
// pools change. Every draw depends only on the world's state and its seed,
// so two worlds with the same seed and the same writes move alike.
func (w *simWorld) advance(tick int) {
	// Mostly one second, the loop interval, and now and then a long pause,
	// so the retry, reschedule, re-place and confirmation clocks all run out.
	step := time.Second
	if tick%9 == 8 {
		step = 37 * time.Second
	}
	w.now = w.now.Add(step)
	w.deferDispatch = tick%7 == 3
	if tick%3 == 0 && tick < 60 {
		w.create(fmt.Sprintf("dag%d", tick%2))
	}
	if tick%11 == 5 {
		for _, tenant := range w.profile.tenantIDs() {
			w.budgets[PoolKey(tenant, "p")] = 1 + w.rng.IntN(3)
		}
		w.poolsCh = true
	}
	if tick%5 == 1 {
		w.failDispatch["c"] = 1
	}
	for _, id := range slices.Clone(w.active) {
		w.advanceRun(id)
	}
}

func (w *simWorld) advanceRun(id string) {
	r := w.runs[id]
	for _, t := range r.Tasks {
		p := w.rng.Float64()
		switch r.States[t.TaskID] { //nolint:exhaustive // only these states move outside the scheduler
		case domain.TaskStateQueued:
			if p < 0.6 {
				w.setTask(id, t.TaskID, domain.TaskStateRunning)
			}
		case domain.TaskStateRunning:
			w.finish(id, t.TaskID, p)
		case domain.TaskStateFailed:
			if r.InfraProvisional[t.TaskID] && p < 0.1 {
				delete(r.InfraProvisional, t.TaskID)
				w.touch(id, t.TaskID+" infra confirmed")
			}
		}
	}
}

func (w *simWorld) finish(id, taskID string, p float64) {
	r := w.runs[id]
	switch {
	case p < 0.4:
		w.setTask(id, taskID, domain.TaskStateSuccess)
	case p < 0.55:
		w.setTask(id, taskID, domain.TaskStateFailed)
	case p < 0.6:
		at := w.now.Add(2 * time.Second)
		r.RescheduleAt[taskID] = &at
		w.setTask(id, taskID, domain.TaskStateUpForReschedule)
	case p < 0.63:
		r.InfraFailed[taskID] = true
		r.InfraProvisional[taskID] = true
		w.setTask(id, taskID, domain.TaskStateFailed)
	}
}

// driftCounter counts drift by label.
type driftCounter struct {
	noopRecorder
	resync map[string]int
	shadow map[string]int
}

func (d *driftCounter) RecordSchedulerResyncDrift(field string) { d.resync[field]++ }
func (d *driftCounter) RecordSchedulerShadowDrift(kind string)  { d.shadow[kind]++ }

func newDriftCounter() *driftCounter {
	return &driftCounter{resync: map[string]int{}, shadow: map[string]int{}}
}

func simScheduler(w *simWorld, mode IncrementalMode, rec Recorder) *Scheduler {
	s := newScheduler(w)
	s.SetDispatcher(w)
	s.EnablePools()
	s.SetStepTimeout(time.Minute)
	s.clock = func() time.Time { return w.now }
	if rec != nil {
		s.SetRecorder(rec)
	}
	w.profile.apply(s)
	if mode != IncrementalOff {
		s.SetIncrementalTick(mode, simSource{w})
		s.SetResyncInterval(5 * time.Second)
	}
	return s
}

// The incremental tick writes what the full tick writes, tick after tick,
// over a world with fan-outs, retries with delays, reschedules, infra
// re-places, dispatch failures and deferrals, pools whose budget changes,
// max_active_tis_per_dag and max_active_runs; and shadow mode sees no drift
// over it (ADR 0115 section 4: on is used only once shadow shows none).
// The profiles add what the base world leaves out: two tenants under a
// per-tenant plan cap (the tenant turns) and dispatch cap, pool
// reservations, eager promotion's same-tick passes, a dispatch tick budget
// that runs out, and external waits on another DAG's runs.
func TestIncrementalTickWritesWhatTheFullTickWrites(t *testing.T) {
	for _, p := range simProfiles() {
		for seed := uint64(1); seed <= p.seeds(); seed++ {
			t.Run(fmt.Sprintf("%s/seed=%d", p.name, seed), func(t *testing.T) {
				equivalentTicks(t, p, seed)
			})
		}
	}
}

func equivalentTicks(t *testing.T, p simProfile, seed uint64) {
	t.Helper()
	modes := []IncrementalMode{IncrementalOff, IncrementalShadow, IncrementalOn}
	worlds := map[IncrementalMode]*simWorld{}
	scheds := map[IncrementalMode]*Scheduler{}
	drift := newDriftCounter()
	seen := decisionCounter{n: map[string]int{}}
	for _, mode := range modes {
		worlds[mode] = newProfiledWorld(seed, p)
		var rec Recorder = seen
		if mode != IncrementalOff {
			rec = drift
		}
		scheds[mode] = simScheduler(worlds[mode], mode, rec)
	}
	for tick := range 120 {
		for _, mode := range modes {
			w := worlds[mode]
			w.writes = nil
			if err := scheds[mode].Step(context.Background()); err != nil {
				t.Fatalf("tick %d, %s: %v", tick, mode, err)
			}
		}
		want := worlds[IncrementalOff].writes
		for _, mode := range []IncrementalMode{IncrementalShadow, IncrementalOn} {
			if got := worlds[mode].writes; !slices.Equal(got, want) {
				t.Fatalf("tick %d: %s wrote\n%s\nthe full tick wrote\n%s", tick, mode, strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		}
		if len(scheds[IncrementalOff].poolReservations) > 0 {
			seen.n["pool_reservation"]++
		}
		for _, mode := range modes {
			worlds[mode].advance(tick)
		}
	}
	if len(drift.resync)+len(drift.shadow) > 0 {
		t.Errorf("drift: resync %v, shadow %v; want none", drift.resync, drift.shadow)
	}
	if len(worlds[IncrementalOff].active) == len(worlds[IncrementalOff].runs) {
		t.Error("no run finished: the world did not exercise the tick")
	}
	p.check(t, worlds[IncrementalOff], seen)
}

// A feed row lost before the leader read it leaves the view stale; the
// resync finds the drift, counts it, and repairs the run (ADR 0115 section 4,
// the acceptance test's in-memory half).
func TestResyncRepairsARunWhoseFeedRowWasLost(t *testing.T) {
	w := newSimWorld(7)
	drift := newDriftCounter()
	s := simScheduler(w, IncrementalOn, drift)
	s.SetResyncInterval(time.Hour)
	w.create("dag0")
	step := func() {
		t.Helper()
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		w.now = w.now.Add(time.Second)
	}
	step() // load, start
	step() // materialize, schedule a
	step()
	id := w.active[0]
	// A worker finishes a and its feed row is lost.
	w.setTask(id, "a", domain.TaskStateSuccess)
	w.dropFeed = true
	step()
	if w.runs[id].States["b"] != domain.TaskStateNone {
		t.Fatalf("b = %s; the tick planned a change it never read", w.runs[id].States["b"])
	}
	step()
	if w.runs[id].States["b"] != domain.TaskStateNone {
		t.Fatal("the stale run moved without a resync")
	}
	s.SetResyncInterval(time.Second)
	step()
	if drift.resync["states"] == 0 {
		t.Errorf("resync drift = %v, want the run's states counted", drift.resync)
	}
	step()
	if st := w.runs[id].States["b"]; st == domain.TaskStateNone {
		t.Errorf("b = %s after the resync, want it planned", st)
	}
}

// noopRecorder implements Recorder and records nothing.
type noopRecorder struct{}

func (noopRecorder) RecordSchedulerDecision(string)              {}
func (noopRecorder) RecordTaskTransition(string, string, string) {}
func (noopRecorder) RecordUndispatchable(string)                 {}
func (noopRecorder) RecordSchedulerStepDown(string)              {}
func (noopRecorder) ObserveSchedulerReacquire(time.Duration)     {}
func (noopRecorder) RecordAlert(string, string, string)          {}
func (noopRecorder) ObserveSchedulerLoop(time.Duration)          {}
func (noopRecorder) RecordTaskRetry(string, string)              {}
func (noopRecorder) RecordSchedulerWokenTick()                   {}
func (noopRecorder) ObserveScheduleDelay(time.Duration)          {}
