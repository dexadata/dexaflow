package scheduler

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

type transition struct {
	runID, taskID string
	to            domain.TaskState
}

type fakeStore struct {
	runs         []RunState
	materialize  []string
	transitions  []transition
	retried      []transition
	resetInfra   []transition
	redispatched []transition
	runStates    map[string]domain.DagRunState
	scheduled    []ScheduledDAG
	createdRuns  []string
	// createdTenants records the tenant of each created scheduled run, in the
	// same order as createdRuns.
	createdTenants []string
	// createdLogical records the logical date of each created scheduled run,
	// in the same order as createdRuns.
	createdLogical []time.Time
	notes          map[string]string
	// latestOnly holds the decision each SettleLatestOnly wrote, by task.
	latestOnly map[string]domain.BranchDecision
	createErr  bool
	// missed records each CreateMissedRuns call; missedErr makes it fail.
	missed    []missedCall
	missedErr error
	// missedAlerts are the alert rules the runs CreateMissedRuns returns carry.
	missedAlerts *domain.AlertsConfig
	// scheduledErr makes ScheduledDAGs fail, as a broken run-creation query.
	scheduledErr error
	// limitedTenants answers CreateScheduledRun with a tenant-limit refusal for
	// these tenants, as the store does once a tenant's daily run cap is reached.
	limitedTenants map[string]bool
	limitedCalls   int
	// suspendedTenants answers CreateScheduledRun with a suspension refusal
	// for these tenant UUIDs, as a suspension that lands mid tick does.
	suspendedTenants map[string]bool
	suspendedCalls   int
	// nextRuns records each SetNextRunAt write, keyed by DAG; listedAt is the
	// now each ScheduledDAGs call was given.
	nextRuns             map[dagRef]nextRunWrite
	nextRunErr           error
	listedAt             []time.Time
	dispatchFailures     []transition
	dispatchBackpressure []transition
	backpressureNextAt   []time.Time
	dispatchExhausted    []string
	// dispatchUnavailable records each unavailable-API re-offer, and
	// unavailableSince is the outage window the store keeps per task: stamped
	// on the first one, kept after (the COALESCE of the SQL).
	dispatchUnavailable []transition
	unavailableSince    map[string]time.Time
	dispatchRefused     []string
	// alertAttempts mirrors the real per-episode attempt claim: each call
	// consumes one, and the claim is refused once the budget is spent or the
	// episode is already delivered. Backoff is not simulated — the fake is for
	// the state machine; the timing predicate is proven in integration.
	alertAttempts  map[string]int
	deliveredRuns  map[string]bool
	markAlertedErr bool
	// alertMu guards the two maps above: the tick claims while the detached send
	// goroutine stamps. Real Postgres serializes this; the fake must too.
	alertMu sync.Mutex
	// activeRunsCalls counts ActiveRuns invocations so the follower-side gate
	// can be asserted: a follower must NOT read run state (single-writer
	// invariant, ADR 0031 / issue #208).
	activeRunsCalls int
	// poolBudgets is the per-pool slot cap the pool gate reads (keyed by PoolKey);
	// poolBudgetsCalls counts PoolBudgets invocations so a Lite/pools-disabled tick
	// can be asserted to never query pool budgets (ADR 0053 Stage 3).
	poolBudgets      map[string]int
	poolBudgetsErr   error
	poolBudgetsCalls int
	// queuedExpect records the next_dispatch_at each guarded queued write was
	// conditioned on; queuedSuperseded makes that write find the row already
	// moved on (a buffered worker failed or re-offered it, or the agent reported).
	queuedExpect     map[string]*time.Time
	queuedSuperseded map[string]bool
	// activeRunsErr makes ActiveRuns fail; retryNoop makes ResetForRetry find
	// the task no longer up_for_retry (a lost race).
	activeRunsErr error
	retryNoop     bool
	// batchFrom records the source state each batched transition was guarded
	// on; batchSuperseded makes that guard find the row already moved on (a
	// user's mark or clear, an agent's report) so the write skips it.
	batchFrom       map[string]domain.TaskState
	batchSuperseded map[string]bool
	// startSuperseded makes StartQueuedRun find the run no longer queued (a
	// user marked it, or deleted it, after the tick read it), so nothing starts.
	startSuperseded map[string]bool
	// finalizeFrom records the run state each finalize write was guarded on;
	// finalizeSuperseded makes that guard find the run already moved on (a
	// clear re-opened it, a user marked it) so the write changes nothing.
	finalizeFrom map[string]domain.DagRunState
	// settles records the last settle written for each run, with its claim.
	settles            map[string]RunSettle
	finalizeSuperseded map[string]bool
}

func newFakeStore(runs ...RunState) *fakeStore {
	return &fakeStore{runs: runs, runStates: map[string]domain.DagRunState{}}
}

func (f *fakeStore) ActiveRuns(context.Context) ([]RunState, error) {
	f.activeRunsCalls++
	if f.activeRunsErr != nil {
		return nil, f.activeRunsErr
	}
	return f.runs, nil
}

// nextRunWrite is one SetNextRunAt call the fake recorded.
type nextRunWrite struct {
	epoch int64
	at    time.Time
}

func (f *fakeStore) SetNextRunAt(_ context.Context, tenantID, dagID string, epoch int64, at time.Time) error {
	if f.nextRuns == nil {
		f.nextRuns = map[dagRef]nextRunWrite{}
	}
	f.nextRuns[dagRef{tenantID, dagID}] = nextRunWrite{epoch: epoch, at: at}
	return f.nextRunErr
}

func (f *fakeStore) ScheduledDAGs(_ context.Context, now time.Time) ([]ScheduledDAG, error) {
	f.listedAt = append(f.listedAt, now)
	if f.scheduledErr != nil {
		return nil, f.scheduledErr
	}
	return f.scheduled, nil
}
func (f *fakeStore) PoolBudgets(context.Context) (map[string]int, error) {
	f.poolBudgetsCalls++
	return f.poolBudgets, f.poolBudgetsErr
}
func (f *fakeStore) CreateScheduledRun(_ context.Context, tenantID, dagID string, logical time.Time) error {
	if f.createErr {
		return errors.New("create scheduled run failed")
	}
	if f.suspendedTenants[tenantID] {
		f.suspendedCalls++
		return domain.Safef(domain.ErrTenantSuspended, "the tenant is suspended: contract ended")
	}
	if f.limitedTenants[tenantID] {
		f.limitedCalls++
		return domain.Safef(domain.ErrLimitExceeded, "tenant limit max_runs_per_day of 1 reached")
	}
	f.createdRuns = append(f.createdRuns, dagID)
	f.createdTenants = append(f.createdTenants, tenantID)
	f.createdLogical = append(f.createdLogical, logical)
	return nil
}

type missedCall struct {
	tenantID, dagID string
	slots           []time.Time
	note            string
}

func (f *fakeStore) CreateMissedRuns(_ context.Context, tenantID, dagID string, slots []time.Time, note string) ([]RunState, error) {
	if f.missedErr != nil {
		return nil, f.missedErr
	}
	f.missed = append(f.missed, missedCall{tenantID, dagID, slots, note})
	out := make([]RunState, 0, len(slots))
	for _, slot := range slots {
		id := "scheduled__" + slot.UTC().Format(time.RFC3339)
		out = append(out, RunState{RunID: "uuid-" + id, DisplayRunID: id, DagID: dagID, TenantID: tenantID,
			LogicalDate: slot.UTC().Format(time.RFC3339), State: domain.DagRunStateFailed, Alerts: f.missedAlerts})
	}
	return out, nil
}

func (f *fakeStore) MaterializeTasks(_ context.Context, runID string, _ []domain.TaskSpec) error {
	f.materialize = append(f.materialize, runID)
	return nil
}
func (f *fakeStore) ApplyTransition(_ context.Context, runID, taskID string, to domain.TaskState) error {
	f.transitions = append(f.transitions, transition{runID, taskID, to})
	return nil
}

// MarkQueued mirrors the guarded queued write: it records the transition unless
// the test marked the row as already moved on.
func (f *fakeStore) MarkQueued(_ context.Context, runID, taskID string, expectNextDispatchAt *time.Time) (bool, error) {
	if f.queuedExpect == nil {
		f.queuedExpect = map[string]*time.Time{}
	}
	f.queuedExpect[taskID] = expectNextDispatchAt
	if f.queuedSuperseded[taskID] {
		return false, nil
	}
	f.transitions = append(f.transitions, transition{runID, taskID, domain.TaskStateQueued})
	return true, nil
}

// ApplyTransitions mirrors the batched store: it records one transition per task,
// exactly as the equivalent per-task ApplyTransition calls would, so assertions
// on f.transitions are unchanged by the scheduler's batching. A task the test
// marked superseded is skipped, as the store's source-state guard skips a row
// that moved on, and is not reported as applied.
func (f *fakeStore) ApplyTransitions(_ context.Context, runID string, taskIDs []string, from, to domain.TaskState) ([]string, error) {
	if f.batchFrom == nil {
		f.batchFrom = map[string]domain.TaskState{}
	}
	var applied []string
	for _, taskID := range taskIDs {
		f.batchFrom[taskID] = from
		if f.batchSuperseded[taskID] {
			continue
		}
		f.transitions = append(f.transitions, transition{runID, taskID, to})
		applied = append(applied, taskID)
	}
	return applied, nil
}

// SettleLatestOnly records the success as a transition and keeps the
// decision, so a test reads both (#2348).
func (f *fakeStore) SettleLatestOnly(_ context.Context, runID, taskID string, decision domain.BranchDecision) (bool, error) {
	if f.batchSuperseded[taskID] {
		return false, nil
	}
	f.transitions = append(f.transitions, transition{runID, taskID, domain.TaskStateSuccess})
	if f.latestOnly == nil {
		f.latestOnly = map[string]domain.BranchDecision{}
	}
	f.latestOnly[taskID] = decision
	return true, nil
}

func (f *fakeStore) ResetForRetry(_ context.Context, runID, taskID string) (bool, error) {
	if f.retryNoop {
		return false, nil
	}
	f.retried = append(f.retried, transition{runID, taskID, domain.TaskStateNone})
	return true, nil
}
func (f *fakeStore) ResetForInfraReplace(_ context.Context, runID, taskID string) (bool, error) {
	f.resetInfra = append(f.resetInfra, transition{runID, taskID, domain.TaskStateNone})
	return true, nil
}
func (f *fakeStore) RecordDispatchFailure(_ context.Context, runID, taskID string, _ time.Time) error {
	f.dispatchFailures = append(f.dispatchFailures, transition{runID, taskID, ""})
	return nil
}

func (f *fakeStore) RecordDispatchBackpressure(_ context.Context, runID, taskID string, nextAt time.Time) error {
	f.dispatchBackpressure = append(f.dispatchBackpressure, transition{runID, taskID, ""})
	f.backpressureNextAt = append(f.backpressureNextAt, nextAt)
	return nil
}

// RecordDispatchUnavailable mirrors the SQL: the window starts on the first
// unavailable failure, and the hold is the time already spent in it, clamped.
func (f *fakeStore) RecordDispatchUnavailable(_ context.Context, runID, taskID string, now time.Time, minDelay, maxDelay time.Duration) (since, nextAt time.Time, applied bool, err error) {
	f.dispatchUnavailable = append(f.dispatchUnavailable, transition{runID, taskID, ""})
	if f.unavailableSince == nil {
		f.unavailableSince = map[string]time.Time{}
	}
	since, ok := f.unavailableSince[taskID]
	if !ok {
		since = now
		f.unavailableSince[taskID] = since
	}
	hold := min(max(now.Sub(since), minDelay), maxDelay)
	return since, now.Add(hold), true, nil
}

func (f *fakeStore) FailDispatchExhausted(_ context.Context, runID, taskID, _ string) error {
	f.dispatchExhausted = append(f.dispatchExhausted, taskID)
	return nil
}

// FailDispatchRefused mirrors the SQL: the task fails and its retry budget is
// spent (max_tries drops to the current try), so the planner never retries it.
func (f *fakeStore) FailDispatchRefused(_ context.Context, runID, taskID, _ string) error {
	f.dispatchRefused = append(f.dispatchRefused, taskID)
	for i := range f.runs {
		r := &f.runs[i]
		if r.RunID != runID {
			continue
		}
		if r.States != nil {
			r.States[taskID] = domain.TaskStateFailed
		}
		if r.MaxTries != nil && r.Tries != nil && r.MaxTries[taskID] > r.Tries[taskID] {
			r.MaxTries[taskID] = r.Tries[taskID]
		}
	}
	return nil
}

func (f *fakeStore) RedispatchReschedule(_ context.Context, runID, taskID string) error {
	f.redispatched = append(f.redispatched, transition{runID, taskID, domain.TaskStateNone})
	return nil
}
func (f *fakeStore) SettleRun(_ context.Context, settle RunSettle) (bool, error) {
	runID, from, to := settle.RunID, settle.From, settle.To
	if f.settles == nil {
		f.settles = map[string]RunSettle{}
	}
	f.settles[runID] = settle
	if f.finalizeFrom == nil {
		f.finalizeFrom = map[string]domain.DagRunState{}
	}
	f.finalizeFrom[runID] = from
	if f.finalizeSuperseded[runID] {
		return false, nil
	}
	f.runStates[runID] = to
	return true, nil
}

// StartQueuedRun mirrors the guarded queued -> running write: it reports false,
// writing nothing, for a run the test marked as moved on.
func (f *fakeStore) StartQueuedRun(_ context.Context, runID, _ string) (bool, error) {
	if f.startSuperseded[runID] {
		return false, nil
	}
	f.runStates[runID] = domain.DagRunStateRunning
	return true, nil
}

// The alert bookkeeping is the one part of this fake touched from two
// goroutines: the tick claims an attempt, while the detached send goroutine
// stamps delivery. Postgres serializes that in production; here a mutex stands
// in for it, so `-race` reports real defects rather than the fake's own.
func (f *fakeStore) ClaimAlertAttempt(_ context.Context, runID string, maxAttempts int, _ time.Duration) (int, error) {
	f.alertMu.Lock()
	defer f.alertMu.Unlock()
	if f.markAlertedErr {
		return 0, errors.New("mark alerted failed")
	}
	if f.alertAttempts == nil {
		f.alertAttempts = map[string]int{}
	}
	if f.deliveredRuns[runID] {
		return 0, nil // already paged for this failure episode
	}
	if f.alertAttempts[runID] >= maxAttempts {
		return 0, nil // attempt budget spent; stop hammering the endpoint
	}
	// Backoff is deliberately not simulated: this fake exercises the state
	// machine, and the timing predicate is proven against real Postgres in
	// internal/storage's integration suite.
	f.alertAttempts[runID]++
	return f.alertAttempts[runID], nil
}

func (f *fakeStore) MarkRunAlertDelivered(_ context.Context, runID string, attempt int) error {
	f.alertMu.Lock()
	defer f.alertMu.Unlock()
	if f.alertAttempts[runID] != attempt {
		// Mirrors the SQL guard: a stamp from a superseded episode matches no row.
		return nil
	}
	if f.deliveredRuns == nil {
		f.deliveredRuns = map[string]bool{}
	}
	f.deliveredRuns[runID] = true
	return nil
}

// attemptsFor reports how many attempts a run has consumed, under the same lock
// the scheduler's two goroutines contend on.
func (f *fakeStore) attemptsFor(runID string) int {
	f.alertMu.Lock()
	defer f.alertMu.Unlock()
	return f.alertAttempts[runID]
}

// wasDelivered reports whether the episode was stamped as paged.
func (f *fakeStore) wasDelivered(runID string) bool {
	f.alertMu.Lock()
	defer f.alertMu.Unlock()
	return f.deliveredRuns[runID]
}
func (f *fakeStore) SetTaskNote(_ context.Context, _, taskID, note string) error {
	if f.notes == nil {
		f.notes = map[string]string{}
	}
	f.notes[taskID] = note
	return nil
}
func newScheduler(store Store) *Scheduler {
	s := NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	// Default tests to leader so the writer-path assertions (which is most of
	// them) execute. Follower-mode tests opt out with `s.SetLeading(false)`.
	// Without this default every Step() returns early at the leadership gate
	// (#208) and the test asserts on a no-op tick.
	s.SetLeading(true)
	return s
}

func retriableRun(aState domain.TaskState, aTry int) *fakeStore {
	return newFakeStore(RunState{
		RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States:   map[string]domain.TaskState{"a": aState, "b": domain.TaskStateNone},
		Tries:    map[string]int{"a": aTry, "b": 1},
		MaxTries: map[string]int{"a": 3, "b": 3},
	})
}

func TestStepMovesRetriableFailureToUpForRetry(t *testing.T) {
	store := retriableRun(domain.TaskStateFailed, 1)
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !hasTransition(store.transitions, "a", domain.TaskStateUpForRetry) {
		t.Errorf("retriable failed a should move to up_for_retry, got %v", store.transitions)
	}
	if _, finalized := store.runStates["r1"]; finalized {
		t.Error("run must not finalize while a can still retry")
	}
}

func TestStepResetsUpForRetryTask(t *testing.T) {
	store := retriableRun(domain.TaskStateUpForRetry, 1)
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.retried) != 1 || store.retried[0].taskID != "a" {
		t.Errorf("up_for_retry a should be reset for retry, got %v", store.retried)
	}
}

func TestStepRedispatchesRescheduledTask(t *testing.T) {
	at := time.Date(2026, 5, 31, 12, 0, 0, 0, time.UTC)
	store := newFakeStore(RunState{
		RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States:       map[string]domain.TaskState{"a": domain.TaskStateUpForReschedule, "b": domain.TaskStateNone},
		Tries:        map[string]int{"a": 1, "b": 1},
		MaxTries:     map[string]int{"a": 3, "b": 3},
		RescheduleAt: map[string]*time.Time{"a": &at},
		Now:          at.Add(time.Second), // reschedule_at has passed
	})
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.redispatched) != 1 || store.redispatched[0].taskID != "a" {
		t.Errorf("up_for_reschedule a should be re-dispatched, got %v", store.redispatched)
	}
	// Reschedule must NOT take the retry path (ResetForRetry bumps try_number) —
	// it consumes no attempt (#380).
	if len(store.retried) != 0 {
		t.Errorf("reschedule must not consume retry budget; retried=%v", store.retried)
	}
}

// TestStepReplacesInfraFailedTaskOffRetryBudget: a task a reaper failed as infra
// (state=failed, InfraFailed) is re-placed via ResetForInfraReplace (preserves
// try_number, bumps infra_attempts) — NOT via the retry rail (ADR 0051 Phase 1).
func TestStepReplacesInfraFailedTaskOffRetryBudget(t *testing.T) {
	store := newFakeStore(RunState{
		RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States:        map[string]domain.TaskState{"a": domain.TaskStateFailed, "b": domain.TaskStateNone},
		Tries:         map[string]int{"a": 1, "b": 1},
		MaxTries:      map[string]int{"a": 3, "b": 3},
		InfraFailed:   map[string]bool{"a": true},
		InfraAttempts: map[string]int{"a": 0},
	})
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.resetInfra) != 1 || store.resetInfra[0].taskID != "a" {
		t.Errorf("infra-failed a should be re-placed off-budget, got resetInfra=%v", store.resetInfra)
	}
	// The infra rail must NOT touch the retry budget (ResetForRetry bumps try_number).
	if len(store.retried) != 0 {
		t.Errorf("infra fault must not consume retry budget; retried=%v", store.retried)
	}
}

// TestStepInfraBudgetExhaustedIsTerminal: once infra_attempts hits the bound the
// task stays failed — no further off-budget re-placement, and the run finalizes.
func TestStepInfraBudgetExhaustedIsTerminal(t *testing.T) {
	store := newFakeStore(RunState{
		RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States:        map[string]domain.TaskState{"a": domain.TaskStateFailed, "b": domain.TaskStateNone},
		Tries:         map[string]int{"a": 1, "b": 1},
		MaxTries:      map[string]int{"a": 3, "b": 3},
		InfraFailed:   map[string]bool{"a": true},
		InfraAttempts: map[string]int{"a": infraMaxAttempts},
	})
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.resetInfra) != 0 {
		t.Errorf("exhausted infra budget must not re-place; resetInfra=%v", store.resetInfra)
	}
	// Crucially, an exhausted infra budget must NOT fall back to the app-retry
	// rail — the task stays terminally failed, it does not silently gain retries.
	if len(store.retried) != 0 {
		t.Errorf("exhausted infra budget must not fall back to retry; retried=%v", store.retried)
	}
	// a stays failed (no transition emitted for it this tick).
	if hasTransition(store.transitions, "a", domain.TaskStateNone) {
		t.Errorf("exhausted infra task must not be moved to none; transitions=%v", store.transitions)
	}
}

func TestStepFinalizesFailedWhenRetriesExhausted(t *testing.T) {
	store := newFakeStore(RunState{
		RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States:   map[string]domain.TaskState{"a": domain.TaskStateFailed, "b": domain.TaskStateUpstreamFailed},
		Tries:    map[string]int{"a": 3, "b": 1},
		MaxTries: map[string]int{"a": 3, "b": 3},
	})
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.runStates["r1"] != domain.DagRunStateFailed {
		t.Errorf("exhausted failure should finalize the run failed, got %q", store.runStates["r1"])
	}
}

func linearTasks() []domain.TaskSpec {
	return []domain.TaskSpec{
		{TaskID: "a", Type: domain.TaskTypePython},
		{TaskID: "b", Type: domain.TaskTypePython, DependsOn: []string{"a"}},
	}
}

func TestStepMaterializesQueuedRun(t *testing.T) {
	store := newFakeStore(RunState{RunID: "r1", State: domain.DagRunStateQueued, Tasks: linearTasks(), States: map[string]domain.TaskState{}})
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.materialize) != 1 || store.materialize[0] != "r1" {
		t.Errorf("expected materialize r1, got %v", store.materialize)
	}
	if store.runStates["r1"] != domain.DagRunStateRunning {
		t.Errorf("queued run should start running, got %q", store.runStates["r1"])
	}
}

func TestStepSchedulesRootTask(t *testing.T) {
	store := newFakeStore(RunState{
		RunID: "r1", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States: map[string]domain.TaskState{"a": domain.TaskStateNone, "b": domain.TaskStateNone},
	})
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.transitions) != 1 || store.transitions[0] != (transition{"r1", "a", domain.TaskStateScheduled}) {
		t.Errorf("expected a->scheduled, got %v", store.transitions)
	}
}

// TestStepMaxActiveTasksCapsEachRun: two runs of the SAME DAG, each with three
// ready tasks under max_active_tasks=2, each admit two in one tick, four in all.
// The cap is per DAG run, as in Airflow 3 (apache/airflow#42953, #2427), so one
// run's admissions never take another run's headroom.
func TestStepMaxActiveTasksCapsEachRun(t *testing.T) {
	mk := func(runID string) RunState {
		tasks := independent(3)
		return RunState{
			RunID: runID, DagID: "etl", State: domain.DagRunStateRunning,
			Tasks: tasks, States: scheduledStates(tasks), MaxActiveTasks: 2,
		}
	}
	store := newFakeStore(mk("r1"), mk("r2"))
	d := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(d)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	perRun := map[string]int{}
	for _, tr := range store.transitions {
		if tr.to == domain.TaskStateQueued {
			perRun[tr.runID]++
		}
	}
	if perRun["r1"] != 2 || perRun["r2"] != 2 || len(d.dispatched) != 4 {
		t.Errorf("admitted per run %v, dispatched %d; want 2 in each run and 4 in all (max_active_tasks per run)", perRun, len(d.dispatched))
	}
}

// TestStepActiveTasksOfOneRunDoNotReduceAnother: run r1 already has two
// running tasks at max_active_tasks=2 and admits none of its ready one; run r2
// of the same DAG still admits two of its three. Active task instances count
// against their own run only (#2427).
func TestStepActiveTasksOfOneRunDoNotReduceAnother(t *testing.T) {
	tasks := independent(3)
	full := scheduledStates(tasks)
	full[tasks[0].TaskID] = domain.TaskStateRunning
	full[tasks[1].TaskID] = domain.TaskStateRunning
	store := newFakeStore(
		RunState{RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: tasks, States: full, MaxActiveTasks: 2},
		RunState{RunID: "r2", DagID: "etl", State: domain.DagRunStateRunning, Tasks: tasks, States: scheduledStates(tasks), MaxActiveTasks: 2},
	)
	d := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(d)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	perRun := map[string]int{}
	for _, tr := range store.transitions {
		if tr.to == domain.TaskStateQueued {
			perRun[tr.runID]++
		}
	}
	if perRun["r1"] != 0 || perRun["r2"] != 2 {
		t.Errorf("admitted per run %v, want none in the full r1 and 2 in r2", perRun)
	}
}

// TestStepPoolCapsAcrossDAGs: two DIFFERENT DAGs whose tasks all draw on one
// shared 2-slot pool. A single Pro tick must dispatch at most 2 across both DAGs
// — the cross-DAG semantics of named pools (ADR 0053 Stage 3). The per-DAG
// max_active_tasks gate cannot express this; the pool gate does.
func TestStepPoolCapsAcrossDAGs(t *testing.T) {
	mk := func(runID, dagID string) RunState {
		tasks := pooledTasks(3, "shared")
		return RunState{
			RunID: runID, DagID: dagID, TenantID: testTenant, State: domain.DagRunStateRunning,
			Tasks: tasks, States: scheduledStates(tasks),
		}
	}
	store := newFakeStore(mk("r1", "alpha"), mk("r2", "beta"))
	store.poolBudgets = map[string]int{PoolKey(testTenant, "shared"): 2}
	d := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(d)
	s.EnablePools() // Pro path
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(d.dispatched) != 2 {
		t.Errorf("dispatched %d across DAGs, want 2 (cross-DAG pool cap)", len(d.dispatched))
	}
}

// TestStepPoolsDisabledDispatchesAllAndSkipsQuery is the Lite-safety lock at the
// tick level: with pools disabled (Lite / non-Pro), the tick must NOT query pool
// budgets and must dispatch every ready task — byte-identical to the pre-pool
// behavior even if pool budgets exist in the store.
func TestStepPoolsDisabledDispatchesAllAndSkipsQuery(t *testing.T) {
	tasks := pooledTasks(3, "shared")
	store := newFakeStore(RunState{
		RunID: "r1", DagID: "alpha", TenantID: testTenant, State: domain.DagRunStateRunning,
		Tasks: tasks, States: scheduledStates(tasks),
	})
	store.poolBudgets = map[string]int{PoolKey(testTenant, "shared"): 2}
	d := &fakeDispatcher{}
	s := newScheduler(store) // EnablePools NOT called → Lite
	s.SetDispatcher(d)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(d.dispatched) != 3 {
		t.Errorf("dispatched %d, want all 3 (pools disabled is a no-op)", len(d.dispatched))
	}
	if store.poolBudgetsCalls != 0 {
		t.Errorf("PoolBudgets called %d times, want 0 (Lite must not query pool budgets)", store.poolBudgetsCalls)
	}
}

func TestStepFinalizesCompletedRun(t *testing.T) {
	store := newFakeStore(RunState{
		RunID: "r1", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States: map[string]domain.TaskState{"a": domain.TaskStateSuccess, "b": domain.TaskStateSuccess},
	})
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.runStates["r1"] != domain.DagRunStateSuccess {
		t.Errorf("completed run should be success, got %q", store.runStates["r1"])
	}
}

// TestStepFollowerSkipsAllWrites: a follower (no leadership lock) MUST NOT read
// or write scheduler state. Today only the reaper is gated; ActiveRuns and
// createDueRuns also run on every follower, violating the single-writer
// invariant of ADR 0031. The fix lifts the leader gate to the top of Step()
// after the heartbeat store (issue #208).
func TestStepFollowerSkipsAllWrites(t *testing.T) {
	store := newFakeStore(RunState{
		RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States: map[string]domain.TaskState{"a": domain.TaskStateNone, "b": domain.TaskStateNone},
		Tries:  map[string]int{"a": 1, "b": 1}, MaxTries: map[string]int{"a": 3, "b": 3},
	})
	store.scheduled = []ScheduledDAG{{DagID: "etl", Schedule: "@hourly"}}
	s := newScheduler(store)
	s.SetLeading(false) // newScheduler defaults to leader; opt out for this follower-mode test.

	if err := s.Step(context.Background()); err != nil {
		t.Fatalf("Step on follower must not return infra-level error: %v", err)
	}
	if store.activeRunsCalls != 0 {
		t.Errorf("follower must not read ActiveRuns; got %d calls", store.activeRunsCalls)
	}
	if len(store.transitions) != 0 {
		t.Errorf("follower must not write transitions; got %d", len(store.transitions))
	}
	if len(store.createdRuns) != 0 {
		t.Errorf("follower must not create scheduled runs; got %v", store.createdRuns)
	}
	// Heartbeat MUST still fire — the leadership check sits AFTER lastTick.Store
	// so the orchestrator can prove the instance is alive without granting it
	// the writer role.
	if s.lastTick.Load() == 0 {
		t.Errorf("follower must still update lastTick (heartbeat); got 0")
	}
}

// TestStepCatchupBackfillsMissedSlots: a DAG with catchup=true whose leader
// was down for 6 hours produces 6 hourly runs on the next tick (#129).
// Without catchup wiring, the legacy single-run path silently dropped the 5
// intermediate slots.
func TestStepCatchupBackfillsMissedSlots(t *testing.T) {
	last := time.Now().UTC().Add(-6 * time.Hour).Truncate(time.Hour)
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{
		DagID: "etl", Schedule: "@hourly", LastLogical: &last, Catchup: true,
	}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The exact count varies by the wall clock fraction within the current
	// hour; assert "more than 1" to pin the catchup behavior without
	// flakiness — 1 means catchup did not trigger.
	if len(store.createdRuns) < 2 {
		t.Errorf("catchup=true with 6h gap should create multiple runs, got %d (%v)",
			len(store.createdRuns), store.createdRuns)
	}
}

// TestStepCatchupFalseCreatesOnlyLatest: same gap, catchup=false → exactly
// one run is created (the most recent slot). This is the operator-opt-out
// for "I don't want SLA misses backfilled."
func TestStepCatchupFalseCreatesOnlyLatest(t *testing.T) {
	last := time.Now().UTC().Add(-6 * time.Hour).Truncate(time.Hour)
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{
		DagID: "etl", Schedule: "@hourly", LastLogical: &last, Catchup: false,
	}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 1 || store.createdRuns[0] != "etl" {
		t.Errorf("catchup=false should create exactly one run, got %v", store.createdRuns)
	}
}

func TestStepCreatesDueScheduledRun(t *testing.T) {
	last := time.Now().UTC().Add(-2 * time.Hour)
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{DagID: "etl", Schedule: "@hourly", LastLogical: &last}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 1 || store.createdRuns[0] != "etl" {
		t.Errorf("expected one scheduled run for etl, got %v", store.createdRuns)
	}
}

func TestStepNoScheduledRunWhenNotDue(t *testing.T) {
	// last == now, so the next @hourly slot is strictly after now and the DAG is
	// not due. Using now-1min was clock-dependent: when the test ran within a
	// minute after the top of the hour, the just-passed hour boundary fell inside
	// [last, now] and the DAG became "due", flaking CI (it ran at 02:01).
	recent := time.Now().UTC()
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{DagID: "etl", Schedule: "@hourly", LastLogical: &recent}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 0 {
		t.Errorf("no run should be created when not due, got %v", store.createdRuns)
	}
}

func TestStepOnceScheduleFiresExactlyOnce(t *testing.T) {
	// @once with no prior run -> create exactly one run.
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{DagID: "once_dag", Schedule: "@once"}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 1 || store.createdRuns[0] != "once_dag" {
		t.Errorf("@once with no prior run should create exactly one run, got %v", store.createdRuns)
	}

	// @once that has ALREADY run (LastLogical set) -> create nothing more.
	ran := time.Now().UTC().Add(-time.Hour)
	store2 := newFakeStore()
	store2.scheduled = []ScheduledDAG{{DagID: "once_dag", Schedule: "@once", LastLogical: &ran}}
	if err := newScheduler(store2).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store2.createdRuns) != 0 {
		t.Errorf("@once that already ran must not run again, got %v", store2.createdRuns)
	}
}

// TestStepRespectsMaxActiveRunsWhenAtCap: with max_active_runs=1 and one
// already-active run for that DAG, even a backfill that would otherwise
// produce many catchup slots must produce zero new runs — the cap is a
// hard ceiling on concurrent active runs per DAG (Airflow #200).
//
// The fake run carries Tasks so PlanRun/FinalizeRun see a non-terminal
// topology and do not auto-finalize it during this tick (which would change
// the snapshot the cap is checked against).
func TestStepRespectsMaxActiveRunsWhenAtCap(t *testing.T) {
	last := time.Now().UTC().Add(-6 * time.Hour).Truncate(time.Hour)
	store := newFakeStore(RunState{
		RunID: "r-existing", DagID: "etl", State: domain.DagRunStateRunning,
		Tasks:  linearTasks(),
		States: map[string]domain.TaskState{"a": domain.TaskStateRunning, "b": domain.TaskStateNone},
	})
	store.scheduled = []ScheduledDAG{{
		DagID: "etl", Schedule: "@hourly", LastLogical: &last,
		Catchup: true, MaxActiveRuns: 1,
	}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 0 {
		t.Errorf("DAG already at max_active_runs cap must create no new run, got %v", store.createdRuns)
	}
}

// TestStepOnceScheduleIgnoresMaxActiveRuns covers the documented
// invariant after dropping the dead headroom check on the @once branch:
// @once is single-shot regardless of cap. LastLogical=nil means "never
// fired"; the cap is irrelevant because @once will never compete with
// itself.
func TestStepOnceScheduleIgnoresMaxActiveRuns(t *testing.T) {
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{
		DagID: "once_dag", Schedule: "@once", MaxActiveRuns: 1,
	}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 1 || store.createdRuns[0] != "once_dag" {
		t.Errorf("@once must fire its single run regardless of cap, got %v", store.createdRuns)
	}
}

// TestStepRespectsMaxActiveRunsCapsBackfill: same backfill window but no
// existing active runs and max_active_runs=1 — at most ONE new run should be
// created this tick (the remaining slots are skipped, not queued).
func TestStepRespectsMaxActiveRunsCapsBackfill(t *testing.T) {
	last := time.Now().UTC().Add(-6 * time.Hour).Truncate(time.Hour)
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{
		DagID: "etl", Schedule: "@hourly", LastLogical: &last,
		Catchup: true, MaxActiveRuns: 1,
	}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 1 {
		t.Errorf("max_active_runs=1 should cap backfill at one new run, got %d (%v)",
			len(store.createdRuns), store.createdRuns)
	}
}

// TestStepMaxActiveRunsZeroMeansUnlimited: cap=0 preserves the legacy
// behavior (Airflow-faithful: a missing limit is unlimited). Backfill
// proceeds as if there were no cap.
func TestStepMaxActiveRunsZeroMeansUnlimited(t *testing.T) {
	last := time.Now().UTC().Add(-6 * time.Hour).Truncate(time.Hour)
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{{
		DagID: "etl", Schedule: "@hourly", LastLogical: &last,
		Catchup: true, MaxActiveRuns: 0,
	}}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) < 2 {
		t.Errorf("max_active_runs=0 (unlimited) should backfill the whole gap, got %d (%v)",
			len(store.createdRuns), store.createdRuns)
	}
}

func TestStepWarnsOnUnparseableScheduleAndCreatesNoRun(t *testing.T) {
	store := newFakeStore()
	// A 4-field cron (the real bug): the scheduler must not silently ignore it.
	store.scheduled = []ScheduledDAG{{DagID: "etl", Schedule: "*/3 * * *"}}
	var buf bytes.Buffer
	s := NewScheduler(store, slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})), time.Millisecond)
	s.SetLeading(true) // direct NewScheduler call — needs explicit leader so createDueRuns runs (#208 gate).

	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdRuns) != 0 {
		t.Errorf("a bad schedule must create no run, got %v", store.createdRuns)
	}
	if !strings.Contains(buf.String(), "unparseable") || !strings.Contains(buf.String(), "*/3 * * *") {
		t.Errorf("expected a WARN naming the bad schedule, got: %q", buf.String())
	}
	// A second tick with the same bad schedule must not re-warn (deduped).
	buf.Reset()
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "unparseable") {
		t.Errorf("the warning should be deduped per expression, but it logged again: %q", buf.String())
	}
}

func TestRunStopsOnContextCancel(t *testing.T) {
	store := newFakeStore()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := newScheduler(store).Run(ctx); err == nil {
		t.Error("Run should return ctx error after cancel")
	}
}

func TestHeartbeatTracksTicks(t *testing.T) {
	s := NewScheduler(&fakeStore{}, slog.New(slog.NewTextHandler(io.Discard, nil)), 10*time.Millisecond)

	// Before any tick: healthy by startup grace.
	if ok, _ := s.Heartbeat(); !ok {
		t.Error("fresh scheduler should be healthy (startup grace)")
	}
	// After a Step: healthy with a recent heartbeat.
	if err := s.Step(context.Background()); err != nil {
		t.Fatalf("Step: %v", err)
	}
	ok, last := s.Heartbeat()
	if !ok {
		t.Error("scheduler should be healthy right after a tick")
	}
	if time.Since(last) > time.Second {
		t.Errorf("heartbeat %v is not recent", last)
	}
}

func TestHeartbeatIsLeadershipAware(t *testing.T) {
	s := NewScheduler(&fakeStore{}, slog.New(slog.NewTextHandler(io.Discard, nil)), 10*time.Millisecond)

	// Not leading: healthy regardless of ticks — a follower (or an instance that
	// stepped down) is correctly idle, not stalled. Even a very old lastTick is OK.
	s.lastTick.Store(time.Now().Add(-time.Hour).UnixNano())
	if ok, _ := s.Heartbeat(); !ok {
		t.Error("a non-leader must report healthy (idle), not stalled")
	}

	// Becoming leader resets the clock (startup grace), then a tick is fresh+healthy.
	s.SetLeading(true)
	if ok, _ := s.Heartbeat(); !ok {
		t.Error("a fresh leader should be healthy (startup grace)")
	}
	if err := s.Step(context.Background()); err != nil {
		t.Fatalf("Step: %v", err)
	}
	if ok, _ := s.Heartbeat(); !ok {
		t.Error("a leader that just ticked should be healthy")
	}

	// A leader whose ticks went stale is unhealthy, so the UI/monitor surfaces it.
	s.lastTick.Store(time.Now().Add(-time.Hour).UnixNano())
	if ok, _ := s.Heartbeat(); ok {
		t.Error("a leader with a stale heartbeat must be unhealthy")
	}

	// After stepping down it is idle again — healthy, not falsely stalled.
	s.SetLeading(false)
	if ok, _ := s.Heartbeat(); !ok {
		t.Error("after stepping down, an idle instance should be healthy")
	}
}

type fakeRecorder struct {
	decisions        []string
	undispatchable   []string
	stepDowns        map[string]int
	reacquireSamples []time.Duration
	scheduleDelays   []time.Duration
}

func (r *fakeRecorder) RecordSchedulerDecision(d string) {
	r.decisions = append(r.decisions, d)
}
func (r *fakeRecorder) RecordTaskTransition(_, _, _ string) {}
func (r *fakeRecorder) ObserveSchedulerLoop(time.Duration)  {}
func (r *fakeRecorder) RecordTaskRetry(_, _ string)         {}
func (r *fakeRecorder) RecordUndispatchable(reason string) {
	r.undispatchable = append(r.undispatchable, reason)
}
func (r *fakeRecorder) RecordSchedulerStepDown(reason string) {
	if r.stepDowns == nil {
		r.stepDowns = map[string]int{}
	}
	r.stepDowns[reason]++
}
func (r *fakeRecorder) ObserveSchedulerReacquire(d time.Duration) {
	r.reacquireSamples = append(r.reacquireSamples, d)
}
func (r *fakeRecorder) RecordAlert(_, _, _ string) {}
func (r *fakeRecorder) RecordSchedulerWokenTick()  {}
func (r *fakeRecorder) ObserveScheduleDelay(d time.Duration) {
	r.scheduleDelays = append(r.scheduleDelays, d)
}

func freshRun() *fakeStore {
	// 'a' starts scheduled so a single Step plans it none->queued via launchQueued
	// (the planner moves none->scheduled->queued across ticks).
	return newFakeStore(RunState{
		RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States:   map[string]domain.TaskState{"a": domain.TaskStateScheduled, "b": domain.TaskStateNone},
		Tries:    map[string]int{"a": 0, "b": 0},
		MaxTries: map[string]int{"a": 1, "b": 1},
	})
}

func TestStepRecordsUndispatchableWhenNoExecutor(t *testing.T) {
	store := freshRun()
	rec := &fakeRecorder{}
	s := newScheduler(store)
	s.SetRecorder(rec)
	// No dispatcher and no inline runner: task 'a' becomes queued with nothing
	// to launch it -> the undispatchable signal must fire (#46).
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(rec.undispatchable) != 1 || rec.undispatchable[0] != "no_executor" {
		t.Errorf("expected one no_executor record, got %v", rec.undispatchable)
	}
	// 'a' is FAILED fast (it can never run) rather than left queued forever (#50).
	if !hasTransition(store.transitions, "a", domain.TaskStateFailed) {
		t.Errorf("task a should be failed (no executor), got %v", store.transitions)
	}
	if hasTransition(store.transitions, "a", domain.TaskStateQueued) {
		t.Errorf("task a must NOT be left queued; it can never run, got %v", store.transitions)
	}
	// The reason is surfaced as a task note for the UI.
	if note := store.notes["a"]; !strings.Contains(note, "no executor available") {
		t.Errorf("task a should get an explanatory note, got %q", note)
	}
}

func TestStepDoesNotRecordUndispatchableWithDispatcher(t *testing.T) {
	store := freshRun()
	rec := &fakeRecorder{}
	disp := &fakeDispatcher{}
	s := newScheduler(store)
	s.SetRecorder(rec)
	s.SetDispatcher(disp)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(rec.undispatchable) != 0 {
		t.Errorf("with a dispatcher there should be no undispatchable records, got %v", rec.undispatchable)
	}
	if len(disp.dispatched) != 1 || disp.dispatched[0] != "a" {
		t.Errorf("task a should be dispatched, got %v", disp.dispatched)
	}
}
