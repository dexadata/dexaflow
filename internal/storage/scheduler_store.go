package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/execution"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// SchedulerStore is the sqlc-backed implementation of scheduler.Store.
type SchedulerStore struct {
	q    *queries.Queries
	pool poolBeginner
	// txb opens the incremental tick's snapshot transactions (LoadView,
	// ReadViewChanges, ADR 0115).
	txb   viewTxBeginner
	specs *specCache
	// warmExec is the operator's warm-pool config, consulted by ActiveWarmTargets
	// to resolve each active dag_version's effective warm target (ADR 0058 N1b2b).
	// Zero value = warm pools off, so ActiveWarmTargets reports every target as 0.
	warmExec WarmExecution
	// warmPolicy is the operator's execution allowlist (issue #537 C2).
	// ActiveWarmTargets drops a version whose image it refuses, so no warm pod
	// ever starts on an image dispatch would refuse. Nil allows every image.
	warmPolicy *domain.ExecutionPolicy
	// warmPlacement is the warm placement decision dispatch applies (ADR
	// 0058, ADR 0066 §3). ActiveWarmTargets drops a version none of whose
	// tasks it would place on a warm worker (#2065).
	warmPlacement domain.WarmPolicy
	// provisionalInfraMarks makes the reapers' infra marks provisional
	// (infra_confirmed_at NULL) for the reconciler to confirm (ADR 0052
	// amendment, part 2). Set only where a reconciler runs (Kubernetes); false
	// (Lite) confirms each mark at mark time, which behaves exactly as before.
	provisionalInfraMarks bool
	// lastTickRows is how many task instance rows the previous ActiveRuns
	// read, the size hint of the next one (#2325).
	lastTickRows atomic.Int64
}

// poolBeginner is the slice of pgxpool.Pool the store uses to start the orphan
// reap transaction. Kept as a tiny interface so tests can fake the pool without
// pulling pgxpool into scheduler_store_test.go.
type poolBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// NewSchedulerStore builds a SchedulerStore over the given Postgres connection.
func NewSchedulerStore(pg *Postgres) *SchedulerStore {
	return &SchedulerStore{q: pg.Queries, pool: pg.Pool, txb: pg.Pool, specs: sharedSpecCache(pg)}
}

// ActiveRuns returns every queued/running run with its topology and task states.
// taskMaps holds the per-task state a run's task-instance rows contribute to a
// scheduler.RunState. Extracted from ActiveRuns to keep it under the complexity
// bound; the planner reads these maps.
type taskMaps struct {
	states           map[string]domain.TaskState
	tries            map[string]int
	maxTries         map[string]int
	endedAt          map[string]*time.Time
	rescheduleAt     map[string]*time.Time
	dispatchAttempts map[string]int
	nextDispatchAt   map[string]*time.Time
	infraFailed      map[string]bool
	infraProvisional map[string]bool
	infraAttempts    map[string]int
	branchDecision   map[string]*domain.BranchDecision
}

// planTaskInstance is the part of a task instance row the scheduler tick reads
// (#2325): the columns taskInstanceMaps projects, and the run it belongs to.
type planTaskInstance = queries.ListTaskInstancePlanStateByRunsRow

// taskInstanceMaps projects a run's task-instance rows into the per-task maps the
// planner consumes.
func taskInstanceMaps(tis []planTaskInstance) taskMaps {
	n := len(tis)
	// Every row sets states, tries and maxTries, so those are sized for the
	// run. The others hold only the few tasks that carry the value (an end
	// time, a reschedule, a dispatch backoff, an infra mark), and sizing them
	// for every task as well was most of the projection's allocation (#2325).
	m := taskMaps{
		states:           make(map[string]domain.TaskState, n),
		tries:            make(map[string]int, n),
		maxTries:         make(map[string]int, n),
		endedAt:          map[string]*time.Time{},
		rescheduleAt:     map[string]*time.Time{},
		dispatchAttempts: map[string]int{},
		nextDispatchAt:   map[string]*time.Time{},
		infraFailed:      map[string]bool{},
		infraProvisional: map[string]bool{},
		infraAttempts:    map[string]int{},
	}
	for _, ti := range tis {
		m.states[ti.TaskID] = domain.TaskState(ti.State)
		m.tries[ti.TaskID] = int(ti.TryNumber)
		m.maxTries[ti.TaskID] = plannedMaxTries(ti)
		if ti.EndedAt.Valid {
			t := ti.EndedAt.Time
			m.endedAt[ti.TaskID] = &t
		}
		// reschedule_at gates the up_for_reschedule → none re-dispatch (#380).
		if ti.RescheduleAt.Valid {
			t := ti.RescheduleAt.Time
			m.rescheduleAt[ti.TaskID] = &t
		}
		// dispatch_attempts / next_dispatch_at gate scheduled → queued re-dispatch
		// after a synchronous dispatch failure (ADR 0031 Amendment A).
		if ti.DispatchAttempts > 0 {
			m.dispatchAttempts[ti.TaskID] = int(ti.DispatchAttempts)
		}
		if ti.NextDispatchAt.Valid {
			t := ti.NextDispatchAt.Time
			m.nextDispatchAt[ti.TaskID] = &t
		}
		// An infra-caused terminal failure (agent/pod/dispatch lost) re-places off
		// the retry budget (ADR 0051 Phase 1). Guard on state=failed so a stale kind
		// on any other state is inert: the load-time half of the invariant the
		// reset queries enforce by clearing last_failure_kind.
		if ti.LastFailureKind != nil && *ti.LastFailureKind == "infra" &&
			domain.TaskState(ti.State) == domain.TaskStateFailed {
			m.infraFailed[ti.TaskID] = true
			// Not yet confirmed by the reconciler (ADR 0052 amendment, part 2):
			// the planner holds it as active until confirmation or the valve.
			if !ti.InfraConfirmedAt.Valid {
				m.infraProvisional[ti.TaskID] = true
			}
		}
		if ti.InfraAttempts > 0 {
			m.infraAttempts[ti.TaskID] = int(ti.InfraAttempts)
		}
		// Only a branch task's success carries a decision (ADR 0064), so the
		// map stays nil for nearly every run.
		if len(ti.BranchDecision) > 0 {
			if d, ok := decodeBranchDecision(ti.BranchDecision); ok {
				if m.branchDecision == nil {
					m.branchDecision = map[string]*domain.BranchDecision{}
				}
				m.branchDecision[ti.TaskID] = d
			}
		}
	}
	return m
}

// decodeBranchDecision reads a stored branch decision. A value that does not
// decode is logged and read as no decision, which filters nothing: the same
// reading as a branch task marked success by hand.
func decodeBranchDecision(raw []byte) (*domain.BranchDecision, bool) {
	var d domain.BranchDecision
	if err := json.Unmarshal(raw, &d); err != nil {
		slog.Error("ignoring a branch decision that does not decode", "error", err)
		return nil, false
	}
	return &d, true
}

// ActiveRuns loads every active dag run and projects it into the scheduler's
// RunState (topology + per-task state), the read side of a scheduler tick. A
// run of a paused DAG is included and marked Held (#1705).
func (s *SchedulerStore) ActiveRuns(ctx context.Context) ([]scheduler.RunState, error) {
	rows, err := s.q.ListActiveDagRuns(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing active runs: %w", err)
	}
	return s.projectRuns(ctx, s.q, rows, true)
}

// projectRuns reads the task instances of rows and projects each run, then
// reads the previous run of those that depend on their past, all through q
// (the pool, or one transaction). full marks a read of every active run, whose
// row count sizes the next one.
func (s *SchedulerStore) projectRuns(ctx context.Context, q *queries.Queries, rows []queries.ListActiveDagRunsRow, full bool) ([]scheduler.RunState, error) {
	// The previous tick's row count plus a sixteenth sizes this tick's read
	// (#2325): the set of active task instances changes little tick to tick.
	hint := 0
	if full {
		last := int(s.lastTickRows.Load())
		hint = last + last/16
	}
	tisByRun, err := s.taskInstancesByRun(ctx, q, rows, hint)
	if err != nil {
		return nil, err
	}
	if full {
		total := 0
		for _, tis := range tisByRun {
			total += len(tis)
		}
		s.lastTickRows.Store(int64(total))
	}
	out := make([]scheduler.RunState, 0, len(rows))
	// Runs with a task that depends on its past (#2350) read their previous
	// run after the loop, in a few batched reads.
	var past []pastCandidate
	s.specs.beginTick()
	for _, row := range rows {
		run := row.DagRun
		// The spec is immutable per dag_version_id (see specCache), so N active
		// runs sharing a version decode it once, not N times. The cached spec is
		// shared read-only: copy Tasks before applyDefaultRetries so filling a
		// run's retry defaults never writes through the shared backing array.
		// getWithGraph, like getForTick, keeps every version this tick reads
		// cached through the next tick, so more active versions than the cache
		// bound never thrash.
		cached, graph, err := s.specs.getWithGraph(ctx, q, run.DagVersionID)
		if err != nil {
			return nil, err
		}
		state := projectRunState(row, cached, graph, tisByRun[run.ID], time.Now())
		if waitsOnPastNow(state) {
			past = append(past, pastCandidate{
				index: len(out), runID: run.ID, tenantID: run.TenantID,
				catchup: cached.Catchup, startDate: parseTimestamptz(cached.StartDate),
			})
		}
		out = append(out, state)
	}
	if err := s.loadPastRuns(ctx, q, out, past); err != nil {
		return nil, err
	}
	return out, nil
}

// projectRunState builds the scheduler's view of one active run from its row,
// its version's cached spec and graph, and its task instances: the per-run
// work ActiveRuns repeats on every tick once the rows are loaded. The cached
// spec is shared read-only, so its Tasks are copied before applyDefaultRetries
// fills a run's retry defaults.
func projectRunState(row queries.ListActiveDagRunsRow, cached domain.DAGSpec, graph *scheduler.TaskGraph, tis []planTaskInstance, now time.Time) scheduler.RunState {
	run := row.DagRun
	spec := cached
	spec.Tasks = make([]domain.TaskSpec, len(cached.Tasks))
	copy(spec.Tasks, cached.Tasks)
	applyDefaultRetries(&spec)
	ts := taskInstanceMaps(tis)
	// Build per-task retry_delay_seconds from the DAG spec so the planner
	// can gate `up_for_retry → none` on the user-declared cooldown (#201).
	// TaskSpec.RetryDelaySeconds is *int (omitempty); nil = no cooldown.
	retryDelay := make(map[string]int, len(spec.Tasks))
	// retry_exponential_backoff and max_retry_delay (#2454): most DAGs set
	// neither, so the maps stay nil until one task does.
	var backoff map[string]float64
	var maxDelay map[string]int
	for _, t := range spec.Tasks {
		if t.RetryDelaySeconds != nil {
			retryDelay[t.TaskID] = *t.RetryDelaySeconds
		}
		if t.RetryExponentialBackoff != 0 {
			if backoff == nil {
				backoff = map[string]float64{}
			}
			backoff[t.TaskID] = t.RetryExponentialBackoff
		}
		if t.MaxRetryDelaySeconds != nil {
			if maxDelay == nil {
				maxDelay = map[string]int{}
			}
			maxDelay[t.TaskID] = *t.MaxRetryDelaySeconds
		}
	}
	return scheduler.RunState{
		RunID:                uuidToString(run.ID),
		DisplayRunID:         run.RunID,
		LogicalDate:          rfc3339OrEmpty(run.LogicalDate),
		DataIntervalEnd:      rfc3339OrEmpty(run.DataIntervalEnd),
		Trigger:              string(run.Trigger),
		Schedule:             strOrEmpty(spec.Schedule),
		ScheduleTimezone:     spec.ScheduleTZ,
		DagID:                spec.DagID,
		DagVersionID:         uuidToString(run.DagVersionID),
		QueuedAt:             run.QueuedAt.Time,
		TenantID:             uuidToString(run.TenantID),
		State:                domain.DagRunState(run.State),
		Held:                 row.DagPaused,
		Suspension:           domain.SuspensionMode(row.TenantSuspensionMode),
		MaxActiveRuns:        int(row.DagMaxActiveRuns),
		Tasks:                spec.Tasks,
		Graph:                graph,
		States:               ts.states,
		Tries:                ts.tries,
		MaxTries:             ts.maxTries,
		EndedAt:              ts.endedAt,
		RetryDelaySeconds:    retryDelay,
		RetryBackoff:         backoff,
		MaxRetryDelaySeconds: maxDelay,
		RescheduleAt:         ts.rescheduleAt,
		NextDispatchAt:       ts.nextDispatchAt,
		DispatchAttempts:     ts.dispatchAttempts,
		InfraFailed:          ts.infraFailed,
		InfraProvisional:     ts.infraProvisional,
		InfraAttempts:        ts.infraAttempts,
		BranchDecision:       ts.branchDecision,
		Now:                  now,
		Alerts:               spec.Alerts,
		MaxActiveTasks:       spec.MaxActiveTasks,
		DagCallbacks:         spec.DagCallbacks,
	}
}

// taskInstancesByRun loads the planning columns of the task instances of every
// given run in one query and groups them by run. One round trip per tick
// replaces the one-per-run reads that made the tick's database cost grow with
// the number of active runs, and reading only the columns the projection uses
// keeps the bytes moved per row small (#2325). The rows come in no particular
// order (the projection builds maps, so none is needed), and grouping here
// keeps each run's rows contiguous in one backing array. A run with no rows
// (not yet materialized) is simply absent, which taskInstanceMaps reads as an
// empty run, as before.
//
// sizeHint is how many rows the caller expects; the tick passes the previous
// tick's count so the result is allocated once instead of grown.
func (s *SchedulerStore) taskInstancesByRun(ctx context.Context, q *queries.Queries, runs []queries.ListActiveDagRunsRow, sizeHint int) (map[pgtype.UUID][]planTaskInstance, error) {
	if len(runs) == 0 {
		return map[pgtype.UUID][]planTaskInstance{}, nil
	}
	ids := make([]pgtype.UUID, len(runs))
	for i, run := range runs {
		ids[i] = run.DagRun.ID
	}
	tis, err := q.ListTaskInstancePlanStateByRunsSized(ctx, ids, sizeHint)
	if err != nil {
		return nil, fmt.Errorf("listing task instances: %w", err)
	}
	return groupByRun(tis, len(runs)), nil
}

// groupByRun splits rows by dag_run_id, whatever order they came in. It sorts
// them by run in place (no copy of the rows), which costs the tick a few
// milliseconds at 100k rows where the server-side sort spilled to disk, and
// slices each run's contiguous rows out of the one backing array, capped so an
// append on one run's slice never writes into the next run's rows.
func groupByRun(tis []planTaskInstance, runs int) map[pgtype.UUID][]planTaskInstance {
	slices.SortFunc(tis, func(a, b planTaskInstance) int {
		return bytes.Compare(a.DagRunID.Bytes[:], b.DagRunID.Bytes[:])
	})
	byRun := make(map[pgtype.UUID][]planTaskInstance, runs)
	for start := 0; start < len(tis); {
		end := start + 1
		for end < len(tis) && tis[end].DagRunID == tis[start].DagRunID {
			end++
		}
		byRun[tis[start].DagRunID] = tis[start:end:end]
		start = end
	}
	return byRun
}

// SetWarmExecution records the operator's warm-pool config so ActiveWarmTargets
// can resolve each active dag_version's effective warm target, the execution
// allowlist so it skips a version whose image the allowlist refuses (nil
// allows every image), and the warm placement decision dispatch applies so it
// skips a version none of whose tasks dispatch would place on a warm worker
// (#2065). main.go calls it only when warm pools are enabled; left unset, warm
// pools read as off (every target 0).
func (s *SchedulerStore) SetWarmExecution(exec WarmExecution, policy *domain.ExecutionPolicy, placement domain.WarmPolicy) {
	s.warmExec = exec
	s.warmPolicy = policy
	s.warmPlacement = placement
}

// SetProvisionalInfraMarks makes every reaper infra mark provisional until the
// pod reconciler confirms it (ADR 0052 amendment, part 2). main.go calls it
// only when the Kubernetes reconciler is wired with this store as its
// confirmer; without a confirmer a provisional mark would wait for the
// liveness valve on every reap.
func (s *SchedulerStore) SetProvisionalInfraMarks(on bool) { s.provisionalInfraMarks = on }

// ListProvisionalInfraFailures returns the provisional infra marks (failed,
// infra, not yet confirmed) of queued or running runs, oldest first and
// bounded, for the reconciler's confirmation pass.
func (s *SchedulerStore) ListProvisionalInfraFailures(ctx context.Context) ([]execution.ProvisionalInfraFailure, error) {
	rows, err := s.q.ListProvisionalInfraFailures(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing provisional infra failures: %w", err)
	}
	out := make([]execution.ProvisionalInfraFailure, 0, len(rows))
	for _, r := range rows {
		out = append(out, execution.ProvisionalInfraFailure{
			TaskInstanceID: uuidToString(r.TaskInstanceID),
			DagRunID:       uuidToString(r.DagRunID),
			TaskID:         r.TaskID,
			TryNumber:      int(r.TryNumber),
			AttemptEpoch:   int(r.AttemptEpoch),
			WarmWorkerID:   r.WarmWorkerID,
			// The identity the attempt was bound under (ADR 0116).
			WarmWorkerIdentity: r.WarmWorkerIdentity,
		})
	}
	return out, nil
}

// TaskAttempts returns the attempt each listed task instance is on, keyed by
// id, for the reconciler's abandoned pod teardown (#2430). An id with no row
// is left out.
func (s *SchedulerStore) TaskAttempts(ctx context.Context, taskInstanceIDs []string) (map[string]execution.AttemptState, error) {
	ids := make([]pgtype.UUID, 0, len(taskInstanceIDs))
	for _, id := range taskInstanceIDs {
		u, err := parseUUID(id)
		if err != nil {
			return nil, fmt.Errorf("task instance id %q: %w", id, err)
		}
		ids = append(ids, u)
	}
	rows, err := s.q.TaskAttempts(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("reading task attempts: %w", err)
	}
	out := make(map[string]execution.AttemptState, len(rows))
	for _, r := range rows {
		out[uuidToString(r.ID)] = execution.AttemptState{
			TryNumber: int(r.TryNumber), AttemptEpoch: int(r.AttemptEpoch), Live: r.Live,
		}
	}
	return out, nil
}

// ConfirmInfraFailure stamps a provisional infra mark confirmed, guarded on
// the exact attempt and on the mark still being provisional. It reports
// whether a row was confirmed.
func (s *SchedulerStore) ConfirmInfraFailure(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.ConfirmInfraFailure(ctx, queries.ConfirmInfraFailureParams{
		ID: tid, TryNumber: toInt32(tryNumber), AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, fmt.Errorf("confirming infra failure: %w", err)
	}
	return n == 1, nil
}

// waitsForUnpause reports whether the row is a queued run of a paused DAG, the
// run the scheduler leaves untouched until the unpause.
func waitsForUnpause(row queries.ListActiveDagRunsRow) bool {
	return row.DagPaused && row.DagRun.State == queries.DagRunStateQueued
}

// hasLiveTask reports whether any of the task instances is queued or running.
func hasLiveTask(tis []planTaskInstance) bool {
	for _, ti := range tis {
		if ti.State == queries.TaskStateQueued || ti.State == queries.TaskStateRunning {
			return true
		}
	}
	return false
}

// MaterializeTasks creates a none-state task instance for each task in the run,
// in one batched INSERT rather than T round-trips: try_number 1, state none,
// and max_tries derived from the task's retries (default 1). An empty task set is a
// no-op (a DAG with no tasks materializes nothing).
func (s *SchedulerStore) MaterializeTasks(ctx context.Context, runID string, tasks []domain.TaskSpec) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	if len(tasks) == 0 {
		return nil
	}
	run, err := s.q.GetDagRunByID(ctx, rid)
	if err != nil {
		return fmt.Errorf("loading run: %w", err)
	}
	if _, err := s.q.CreateTaskInstances(ctx, taskInstanceRows(run.TenantID, rid, tasks)); err != nil {
		return fmt.Errorf("creating task instances for run %q: %w", runID, err)
	}
	return nil
}

// taskInstanceRows builds the arguments of the insert MaterializeTasks and the
// rebind of a clear make, one array element per task.
func taskInstanceRows(tenantID, runID pgtype.UUID, tasks []domain.TaskSpec) queries.CreateTaskInstancesParams {
	rows := queries.CreateTaskInstancesParams{
		TenantID:  tenantID,
		DagRunID:  runID,
		TaskIds:   make([]string, len(tasks)),
		Operators: make([]string, len(tasks)),
		MaxTries:  make([]int32, len(tasks)),
		Pools:     make([]string, len(tasks)),
		PoolSlots: make([]int32, len(tasks)),
	}
	for i, t := range tasks {
		rows.TaskIds[i] = t.TaskID
		// The operator class the UI shows for the instance (#2847). Nothing
		// decides on this column for a task's instance; only the run's
		// callback row stores its kind there, and it does not come through here.
		rows.Operators[i] = t.OperatorName()
		rows.MaxTries[i] = 1
		if t.Retries != nil {
			rows.MaxTries[i] = toInt32(*t.Retries + 1)
		}
		// An unset pool is the implicit default_pool: the query stores it as NULL,
		// and the pool-usage query and the admission gate both resolve it the same
		// way, so it needs no sentinel value here.
		rows.Pools[i] = t.Pool
		// The size the admission gate charges the task (ADR 0066), so
		// PoolSlotUsage sums slots rather than counting instances (#1499).
		rows.PoolSlots[i] = toInt32(t.EffectivePoolSlots())
	}
	return rows
}

// PoolBudgets returns every named pool's slot cap keyed by
// scheduler.PoolKey(tenantID, name): the cross-DAG admission budget the pool
// gate enforces (ADR 0053 Stage 3). The scheduler calls it once per tick, and
// only on the Pro path; Lite never loads pool budgets.
func (s *SchedulerStore) PoolBudgets(ctx context.Context) (map[string]int, error) {
	rows, err := s.q.PoolBudgets(ctx)
	if err != nil {
		return nil, fmt.Errorf("loading pool budgets: %w", err)
	}
	out := make(map[string]int, len(rows))
	for _, row := range rows {
		out[scheduler.PoolKey(uuidToString(row.TenantID), row.Name)] = int(row.Slots)
	}
	return out, nil
}

// ApplyTransition moves a task instance to a new state.
func (s *SchedulerStore) ApplyTransition(ctx context.Context, runID, taskID string, to domain.TaskState) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.UpdateTaskInstanceStateByRunTask(ctx, queries.UpdateTaskInstanceStateByRunTaskParams{
		DagRunID: rid,
		TaskID:   taskID,
		State:    queries.TaskState(to),
	})
}

// ApplyTransitions moves every listed task of a run that is still in the from
// state to the SAME target state in one UPDATE, the batched form of the plain
// per-task transition. The scheduler groups a tick's plain state-set
// transitions by source and target state and flushes each group here,
// collapsing R updates into one per group. The from guard is the state the
// tick's snapshot read: a row a concurrent writer moved since then is left
// alone (#1605). It returns the task ids that actually moved. An empty list is
// a no-op.
func (s *SchedulerStore) ApplyTransitions(ctx context.Context, runID string, taskIDs []string, from, to domain.TaskState) ([]string, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}
	rid, err := parseUUID(runID)
	if err != nil {
		return nil, err
	}
	return s.q.UpdateTaskInstanceStatesByRunTasks(ctx, queries.UpdateTaskInstanceStatesByRunTasksParams{
		DagRunID:  rid,
		TaskIds:   taskIDs,
		State:     queries.TaskState(to),
		FromState: queries.TaskState(from),
	})
}

// SettleLatestOnly moves a latest_only task from none or scheduled to success
// with its branch decision in one guarded write (#2348). It reports false when
// the row moved on or its run is no longer running. It implements part of scheduler.Store.
func (s *SchedulerStore) SettleLatestOnly(ctx context.Context, runID, taskID string, decision domain.BranchDecision) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	raw, err := json.Marshal(decision)
	if err != nil {
		return false, fmt.Errorf("encoding branch decision: %w", err)
	}
	n, err := s.q.SettleLatestOnlyTaskInstance(ctx, queries.SettleLatestOnlyTaskInstanceParams{
		DagRunID:       rid,
		TaskID:         taskID,
		BranchDecision: raw,
	})
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// SetTaskNote attaches operational context to a task instance, shown in the UI.
func (s *SchedulerStore) SetTaskNote(ctx context.Context, runID, taskID, note string) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.SetTaskInstanceNote(ctx, queries.SetTaskInstanceNoteParams{
		DagRunID: rid,
		TaskID:   taskID,
		Note:     strPtr(note),
	})
}

// ResetForRetry returns a task instance to 'none', clears its timestamps, and
// increments its try number so the scheduler re-evaluates and re-runs it. It
// uses the up_for_retry-guarded query so a stale retry decision cannot reset a
// TI that has since been re-dispatched (audit follow-up; see the query doc). The
// bool reports whether the guarded update actually fired (exactly one row): a
// false means the TI was no longer up_for_retry and nothing was reset, so the
// caller must not record a retry it did not perform.
func (s *SchedulerStore) ResetForRetry(ctx context.Context, runID, taskID string) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	n, err := s.q.ResetTaskInstanceForRetry(ctx, queries.ResetTaskInstanceForRetryParams{
		DagRunID: rid,
		TaskID:   taskID,
	})
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// ResetForInfraReplace returns a task instance failed by a reaper as infra
// (last_failure_kind='infra') to 'none' so the scheduler re-runs it, bumping
// infra_attempts instead of try_number: an infrastructure fault must not
// consume the user's retry budget (ADR 0051 Phase 1). It uses the
// failed+infra-guarded query so a late terminal report or a non-infra failure at
// state='failed' cannot be re-placed off-budget. The bool reports whether the
// guarded update fired (exactly one row): a false means the TI was no longer a
// failed-infra candidate, so the caller must not record a re-placement it did
// not perform.
func (s *SchedulerStore) ResetForInfraReplace(ctx context.Context, runID, taskID string) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	n, err := s.q.ResetTaskInstanceInfraReplace(ctx, queries.ResetTaskInstanceInfraReplaceParams{
		DagRunID:              rid,
		TaskID:                taskID,
		ConfirmMaxWaitSeconds: scheduler.InfraConfirmMaxWait.Seconds(),
	})
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// RecordDispatchFailure increments a scheduled task's dispatch-failure counter
// and backs off its next attempt to nextAt (ADR 0031 Amendment A).
func (s *SchedulerStore) RecordDispatchFailure(ctx context.Context, runID, taskID string, nextAt time.Time) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.RecordDispatchFailure(ctx, queries.RecordDispatchFailureParams{
		DagRunID:       rid,
		TaskID:         taskID,
		NextDispatchAt: pgtype.Timestamptz{Time: nextAt, Valid: true},
	})
}

// RecordDispatchBackpressure backs off a scheduled task after a retriable-forever
// cluster-backpressure dispatch failure (quota 403 / APF 429), setting nextAt
// WITHOUT incrementing dispatch_attempts so it never accumulates toward the
// dispatch_failed cap (ADR 0053).
func (s *SchedulerStore) RecordDispatchBackpressure(ctx context.Context, runID, taskID string, nextAt time.Time) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.RecordDispatchBackpressure(ctx, queries.RecordDispatchBackpressureParams{
		DagRunID:       rid,
		TaskID:         taskID,
		NextDispatchAt: pgtype.Timestamptz{Time: nextAt, Valid: true},
	})
}

// RecordDispatchUnavailable re-offers a task whose pod create failed because
// the Kubernetes API was unavailable (#1606): back to scheduled, WITHOUT
// incrementing dispatch_attempts, held for as long as the task has already
// been riding the outage out, clamped to [minDelay, maxDelay]. It returns the
// start of the task's outage window, stamped with now on the first such
// failure of the episode, so the caller can fail the task once the window
// passes its bound (ADR 0093), and the next_dispatch_at it wrote. applied is
// false when the task is no longer scheduled or queued.
func (s *SchedulerStore) RecordDispatchUnavailable(ctx context.Context, runID, taskID string, now time.Time, minDelay, maxDelay time.Duration) (since, nextAt time.Time, applied bool, err error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return time.Time{}, time.Time{}, false, err
	}
	row, err := s.q.RecordDispatchUnavailable(ctx, queries.RecordDispatchUnavailableParams{
		DagRunID: rid,
		TaskID:   taskID,
		Now:      pgtype.Timestamptz{Time: now, Valid: true},
		MinDelay: pgtype.Interval{Microseconds: minDelay.Microseconds(), Valid: true},
		MaxDelay: pgtype.Interval{Microseconds: maxDelay.Microseconds(), Valid: true},
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, time.Time{}, false, fmt.Errorf("recording unavailable dispatch: %w", err)
	}
	return row.UnavailableSince.Time, row.NextDispatchAt.Time, true, nil
}

// MarkQueued moves a task from the scheduled slot this tick planned to queued
// after its dispatch was accepted. expectNextDispatchAt is the next_dispatch_at
// the tick read (nil when unset). It reports false, with no error, when the row
// has moved on: a buffered worker already failed or re-offered the task, or the
// agent already reported (see MarkTaskInstanceQueued).
func (s *SchedulerStore) MarkQueued(ctx context.Context, runID, taskID string, expectNextDispatchAt *time.Time) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	expect := pgtype.Timestamptz{}
	if expectNextDispatchAt != nil {
		expect = pgtype.Timestamptz{Time: *expectNextDispatchAt, Valid: true}
	}
	n, err := s.q.MarkTaskInstanceQueued(ctx, queries.MarkTaskInstanceQueuedParams{
		DagRunID:             rid,
		TaskID:               taskID,
		ExpectNextDispatchAt: expect,
	})
	return n > 0, err
}

// RequeueDispatch re-offers a task whose buffered dispatch failed in the worker:
// back to scheduled, held until nextAt, with one more dispatch attempt when
// countAttempt. clearUnavailable closes the outage window of ADR 0093 (the
// apiserver answered the create). It reports false when the task is no longer
// scheduled or queued.
func (s *SchedulerStore) RequeueDispatch(ctx context.Context, runID, taskID string, countAttempt, clearUnavailable bool, nextAt time.Time) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	inc := int32(0)
	if countAttempt {
		inc = 1
	}
	n, err := s.q.RequeueDispatch(ctx, queries.RequeueDispatchParams{
		DagRunID:         rid,
		TaskID:           taskID,
		NextDispatchAt:   pgtype.Timestamptz{Time: nextAt, Valid: true},
		AttemptIncrement: inc,
		ClearUnavailable: clearUnavailable,
	})
	return n > 0, err
}

// DispatchAttempts returns the consecutive dispatch-failure count of a task
// still scheduled or queued; active is false when it has moved on.
func (s *SchedulerStore) DispatchAttempts(ctx context.Context, runID, taskID string) (attempts int, active bool, err error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return 0, false, err
	}
	n, err := s.q.DispatchAttemptsForActive(ctx, queries.DispatchAttemptsForActiveParams{
		DagRunID: rid, TaskID: taskID, AttemptEpoch: claimedEpochArg(ctx),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return int(n), true, nil
}

// FailDispatchExhausted fails a scheduled task as dispatch_failed once its
// dispatch-attempt budget is spent (ADR 0031 Amendment A).
func (s *SchedulerStore) FailDispatchExhausted(ctx context.Context, runID, taskID, reason string) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.FailDispatchExhausted(ctx, queries.FailDispatchExhaustedParams{
		DagRunID:     rid,
		TaskID:       taskID,
		ErrorMessage: &reason,
	})
}

// FailDispatchRefused fails a task whose dispatch the executor refused (ADR
// 0066 section 3) and spends its retry budget, so a permanent refusal is not
// dispatched and refused again once per retry. It serves both the sync path
// (a scheduled task) and the buffered path (a scheduled or queued one).
func (s *SchedulerStore) FailDispatchRefused(ctx context.Context, runID, taskID, reason string) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.FailDispatchRefused(ctx, queries.FailDispatchRefusedParams{
		DagRunID:     rid,
		TaskID:       taskID,
		ErrorMessage: &reason,
		AttemptEpoch: claimedEpochArg(ctx),
	})
}

// RedispatchReschedule returns a task parked in up_for_reschedule to 'none' for
// re-dispatch, preserving try_number (reschedule is not a retry; #380).
func (s *SchedulerStore) RedispatchReschedule(ctx context.Context, runID, taskID string) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.RedispatchRescheduledTaskInstance(ctx, queries.RedispatchRescheduledTaskInstanceParams{
		DagRunID: rid,
		TaskID:   taskID,
	})
}

// SettleRun moves a run of the tenant from the state the caller read to
// another one. It reports false when no row moved: the run is no longer in
// from (a clear re-opened it, a user marked it), so it is left as it is
// (#2047). With ClaimCallback the same statement claims the run's DAG-level
// callback and writes its callback attempt (ADR 0113).
func (s *SchedulerStore) SettleRun(ctx context.Context, settle scheduler.RunSettle) (bool, error) {
	rid, err := parseUUID(settle.RunID)
	if err != nil {
		return false, err
	}
	tid, err := parseUUID(settle.TenantID)
	if err != nil {
		return false, err
	}
	n, err := s.q.StampDagRunState(ctx, queries.StampDagRunStateParams{
		RunID:         rid,
		TenantID:      tid,
		State:         queries.DagRunState(settle.To),
		FromState:     queries.DagRunState(settle.From),
		ClaimCallback: settle.ClaimCallback,
	})
	return n > 0, err
}

// StartQueuedRun moves a queued run of the tenant to running, guarded on the
// run still being queued (#1766). It reports false when no row moved: a user
// marked or deleted the run after the tick read it, so it must not start.
func (s *SchedulerStore) StartQueuedRun(ctx context.Context, runID, tenantID string) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	tid, err := parseUUID(tenantID)
	if err != nil {
		return false, err
	}
	if _, err := s.q.StartQueuedRun(ctx, queries.StartQueuedRunParams{ID: rid, TenantID: tid}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("starting queued run: %w", err)
	}
	return true, nil
}

// ClaimAlertAttempt atomically claims one on-failure send attempt for a run
// (#431). The UPDATE consumes an attempt and sets the next-attempt time, but only
// while the episode is undelivered, within budget, and past its backoff: see the
// query for why each predicate exists. pgx.ErrNoRows means the claim was refused
// on one of those grounds: not an error, just a lost claim, so report won=false.
//
// Claiming an attempt is NOT the same as recording delivery; that is
// MarkRunAlertDelivered. Conflating the two is what made a failed send a
// permanently lost page.
// Returns the attempt number won (0 when the claim was refused), which the caller
// passes back to MarkRunAlertDelivered so a superseded send cannot stamp.
func (s *SchedulerStore) ClaimAlertAttempt(ctx context.Context, runID string, maxAttempts int, backoff time.Duration) (int, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return 0, err
	}
	iv := pgtype.Interval{Microseconds: backoff.Microseconds(), Valid: true}
	row, err := s.q.ClaimAlertAttempt(ctx, queries.ClaimAlertAttemptParams{
		ID:          rid,
		Backoff:     iv,
		MaxAttempts: int32(maxAttempts), //nolint:gosec // a small configured constant, never attacker-controlled
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	return int(row.AlertAttempts), nil
}

// MarkRunAlertDelivered stamps a run's on-failure alert as delivered, for the
// attempt the caller won. The attempt is part of the predicate so a stamp from a
// send that an operator clear has since superseded matches no row: see the query.
func (s *SchedulerStore) MarkRunAlertDelivered(ctx context.Context, runID string, attempt int) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.MarkRunAlertDelivered(ctx, queries.MarkRunAlertDeliveredParams{
		ID:      rid,
		Attempt: int32(attempt), //nolint:gosec // a small bounded counter, never attacker-controlled
	})
}

// ScheduledDAGs lists the scheduled DAGs that may be due at now: those with no
// stored next due time and those whose time is at or before now (#2175).
func (s *SchedulerStore) ScheduledDAGs(ctx context.Context, now time.Time) ([]scheduler.ScheduledDAG, error) {
	rows, err := s.q.ListScheduledDags(ctx, pgtype.Timestamptz{Time: now, Valid: true})
	if err != nil {
		return nil, fmt.Errorf("listing scheduled dags: %w", err)
	}
	out := make([]scheduler.ScheduledDAG, 0, len(rows))
	for _, r := range rows {
		out = append(out, scheduler.ScheduledDAG{
			TenantID:      uuidToString(r.TenantID),
			DagID:         r.DagID,
			Schedule:      strOrEmpty(r.Schedule),
			Timezone:      strOrEmpty(r.ScheduleTimezone),
			LastLogical:   timeFromAny(r.LastLogical),
			StartDate:     timePtr(r.StartDate),
			Catchup:       r.Catchup,
			MaxActiveRuns: int(r.MaxActiveRuns),
			NextRunAt:     timePtr(r.NextRunAt),
			ScheduleEpoch: r.ScheduleEpoch,
			TrackedSince:  timePtr(r.ScheduleTrackedSince),
		})
	}
	return out, nil
}

// SetNextRunAt stores when the DAG is next due, unless its schedule epoch
// moved past epoch since it was listed: a new version or a deleted run cleared
// the time, and the next tick computes it again from the DAG as it is now.
func (s *SchedulerStore) SetNextRunAt(ctx context.Context, tenantID, dagID string, epoch int64, at time.Time) error {
	tid, err := parseUUID(tenantID)
	if err != nil {
		return fmt.Errorf("next run tenant id %q: %w", tenantID, err)
	}
	if err := s.q.SetDagNextRunAt(ctx, queries.SetDagNextRunAtParams{
		NextRunAt: pgtype.Timestamptz{Time: at, Valid: true}, TenantID: tid, DagID: dagID, ScheduleEpoch: epoch,
	}); err != nil {
		return fmt.Errorf("storing next run: %w", err)
	}
	return nil
}

// CreateScheduledRun inserts a scheduled run for the DAG dagID owned by the
// tenant tenantID (a tenant UUID), idempotent on run_id. The tenant is explicit
// because a dag_id is unique only within its tenant (#209). A tenant at its
// max_runs_per_day gets domain.ErrLimitExceeded and no run.
func (s *SchedulerStore) CreateScheduledRun(ctx context.Context, tenantID, dagID string, logical time.Time) error {
	tid, err := parseUUID(tenantID)
	if err != nil {
		return fmt.Errorf("scheduled run tenant id %q: %w", tenantID, err)
	}
	runID := "scheduled__" + logical.UTC().Format(time.RFC3339)
	return createRunWithinDailyLimit(ctx, s.q, s.pool, tid, runCreation{
		insert: func(q *queries.Queries) (bool, error) {
			n, err := q.CreateScheduledRunByDagID(ctx, queries.CreateScheduledRunByDagIDParams{
				RunID:       runID,
				LogicalDate: pgtype.Timestamptz{Time: logical, Valid: true},
				TenantID:    tid,
				DagID:       dagID,
			})
			return n > 0, err
		},
		// A slot that already exists is a no-op (ON CONFLICT DO NOTHING), at
		// the cap too.
		exists: func(q *queries.Queries) (bool, error) {
			return q.DagRunExistsByDagID(ctx, queries.DagRunExistsByDagIDParams{TenantID: tid, DagID: dagID, RunID: runID})
		},
	})
}

// applyDefaultRetries fills each task's retries from the DAG default_args when
// the task has no explicit value, so materialization can derive max_tries.
func applyDefaultRetries(spec *domain.DAGSpec) {
	if spec.DefaultArgs == nil {
		return
	}
	for i := range spec.Tasks {
		if spec.Tasks[i].Retries == nil {
			r := spec.DefaultArgs.Retries
			spec.Tasks[i].Retries = &r
		}
	}
}

var _ scheduler.Store = (*SchedulerStore)(nil)
var _ execution.WarmTargetSource = (*SchedulerStore)(nil)
var _ execution.BusyWarmWorkerSource = (*SchedulerStore)(nil)

// The pod reconciler fails a bounded Pending attempt only before it started
// (#1609).
var _ execution.PendingOutcomeReporter = (*ExecutionStore)(nil)

// RecordStagingVolume records a per-run staging volume as active, keyed by PVC
// name (idempotent: called per task as the PVC is ensured). ADR 0022.
func (s *SchedulerStore) RecordStagingVolume(ctx context.Context, tenantID, dagID, runID, pvcName, size string) error {
	tid, err := parseUUID(tenantID)
	if err != nil {
		return fmt.Errorf("staging volume tenant id %q: %w", tenantID, err)
	}
	if err := s.q.RecordStagingVolume(ctx, queries.RecordStagingVolumeParams{
		TenantID: tid, DagID: dagID, RunID: runID, PvcName: pvcName, Size: size,
	}); err != nil {
		return fmt.Errorf("recording staging volume: %w", err)
	}
	return nil
}

// MarkStagingDeleted records that a staging volume's PVC was deleted and why
// (run_succeeded | ttl_expired | orphaned).
func (s *SchedulerStore) MarkStagingDeleted(ctx context.Context, pvcName, reason string) error {
	var rp *string
	if reason != "" {
		rp = &reason
	}
	if err := s.q.MarkStagingDeleted(ctx, queries.MarkStagingDeletedParams{PvcName: pvcName, Reason: rp}); err != nil {
		return fmt.Errorf("marking staging volume deleted: %w", err)
	}
	return nil
}

// ListReapCandidates returns every dag_run currently in 'running' state with
// the timestamp of its most recent activity, for the scheduler's orphan reaper.
// The query (sqlc.runs.ListOrphanCandidates) is the authority on how to compute
// the timestamp; the reaper only decides whether each one is past its threshold.
func (s *SchedulerStore) ListReapCandidates(ctx context.Context) ([]execution.ReapCandidate, error) {
	rows, err := s.q.ListOrphanCandidates(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing orphan candidates: %w", err)
	}
	out := make([]execution.ReapCandidate, 0, len(rows))
	for _, r := range rows {
		var last time.Time
		if r.LastActivity.Valid {
			last = r.LastActivity.Time.UTC()
		}
		out = append(out, execution.ReapCandidate{
			RunID:        uuidToString(r.ID),
			DagID:        r.DagIDText,
			LastActivity: last,
		})
	}
	return out, nil
}

// pgLockNotAvailable is the SQLSTATE a NOWAIT row lock raises when another
// transaction holds a conflicting lock.
// plannedMaxTries is the retry budget the planner reads for ti. A final
// failure (AirflowFailException, a sensor timeout) keeps the task's retries in
// max_tries, as Airflow reports them (#3109), so its budget is spent here
// instead: the planner never moves it to up_for_retry. A clear resets the mark
// with the rest of the attempt.
func plannedMaxTries(ti planTaskInstance) int {
	if ti.LastFailureKind != nil && *ti.LastFailureKind == failureKindFinal &&
		domain.TaskState(ti.State) == domain.TaskStateFailed {
		return min(int(ti.MaxTries), int(ti.TryNumber))
	}
	return int(ti.MaxTries)
}

// failureKindFinal is the last_failure_kind of a failure that must not be
// retried: the task raised AirflowFailException, or a sensor timed out. The
// retry budget stays as the task declared it (#3109); the planner reads the
// mark instead.
const failureKindFinal = "final"

const pgLockNotAvailable = "55P03"

// ReapRun fails an orphaned dag run, then any of its still-active task
// instances, inside a single transaction, and reports whether it did. The list
// the reaper decided from is only a snapshot, so the orphan predicate is
// re-checked atomically here: the run's task instances are share-locked first,
// without waiting (a task instance being written counts as activity and makes
// the reap a no-op), then the run UPDATE applies the same predicate
// ListReapCandidates does (still running, no live task instance, last activity
// at or before quietBefore). If
// zero rows are touched the run is no longer an orphan (a task instance moved,
// fresh activity landed, or a competing finalizer settled it), the transaction
// rolls back without touching any task instance, and ReapRun returns false so
// the caller leaves the run's pods alone. This guarantees we cannot leave a run
// as `success`/`failed` while flipping its TIs to `failed (orphaned)`, nor fail
// a run that resumed between the list and the reap. Idempotent: a second call
// on an already-failed run returns false.
func (s *SchedulerStore) ReapRun(ctx context.Context, runID string, quietBefore time.Time) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("beginning reap tx: %w", err)
	}
	defer func() {
		// Rollback after a successful commit is a no-op (tx is closed) and after
		// a returned error there is no recovery to do; pgx logs it via the pool
		// already. Silencing it keeps the lint happy without hiding a real bug.
		_ = tx.Rollback(ctx) //nolint:errcheck // best-effort cleanup; commit path returns the meaningful error
	}()
	q := s.q.WithTx(tx)
	if lerr := q.LockRunTaskInstancesForReap(ctx, rid); lerr != nil {
		var pgErr *pgconn.PgError
		if errors.As(lerr, &pgErr) && pgErr.Code == pgLockNotAvailable {
			// A task instance of the run is being written right now: that is
			// activity, so the run is not an orphan this cycle.
			return false, nil
		}
		return false, fmt.Errorf("locking orphan candidate task instances: %w", lerr)
	}
	rows, err := q.MarkRunOrphanedRun(ctx, queries.MarkRunOrphanedRunParams{
		ID:          rid,
		QuietBefore: pgtype.Timestamptz{Time: quietBefore, Valid: true},
	})
	if err != nil {
		return false, fmt.Errorf("failing orphaned run: %w", err)
	}
	if rows == 0 {
		// No longer an orphan: abort without touching task instances.
		return false, nil
	}
	if err := q.MarkRunOrphanedTaskInstances(ctx, rid); err != nil {
		return false, fmt.Errorf("failing orphaned task instances: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("committing reap tx: %w", err)
	}
	return true, nil
}

// DatabaseNow reads the database's clock, which writes last_heartbeat_at, so
// the agent-lost reaper measures heartbeat ages on the same clock
// (executor.DatabaseClock).
func (s *SchedulerStore) DatabaseNow(ctx context.Context) (time.Time, error) {
	now, err := s.q.DatabaseNow(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("reading the database clock: %w", err)
	}
	if !now.Valid {
		return time.Time{}, errors.New("reading the database clock: null")
	}
	return now.Time.UTC(), nil
}

// ListAgentLostCandidates returns every `running` TI with a non-null
// last_heartbeat_at, for the scheduler's TI heartbeat reaper (#128). The
// reaper applies the threshold per row so the SQL stays simple.
func (s *SchedulerStore) ListAgentLostCandidates(ctx context.Context) ([]execution.AgentLostCandidate, error) {
	rows, err := s.q.ListAgentLostCandidates(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing agent-lost candidates: %w", err)
	}
	out := make([]execution.AgentLostCandidate, 0, len(rows))
	for _, r := range rows {
		var last time.Time
		if r.LastHeartbeatAt.Valid {
			last = r.LastHeartbeatAt.Time.UTC()
		}
		var started time.Time
		if r.StartedAt.Valid {
			started = r.StartedAt.Time.UTC()
		}
		out = append(out, execution.AgentLostCandidate{
			TaskInstanceID: uuidToString(r.TaskInstanceID),
			TenantID:       uuidToString(r.TenantID),
			DagRunID:       uuidToString(r.DagRunID),
			DagID:          r.DagIDText,
			TaskID:         r.TaskID,
			TryNumber:      int(r.TryNumber),
			AttemptEpoch:   int(r.AttemptEpoch),
			StartedAt:      started,
			LastHeartbeat:  last,
		})
	}
	return out, nil
}

// The reapers type-assert the optional fleet counter, so a missing method
// would silently turn the mass-silence guard off; this keeps it compiled in.
var _ execution.HeartbeatFleetCounter = (*SchedulerStore)(nil)

// CountHeartbeatFleet counts the running TIs with a heartbeat and those whose
// last heartbeat is before staleBefore, for the agent-lost reaper's
// mass-silence guard (#1624). It implements execution.HeartbeatFleetCounter.
func (s *SchedulerStore) CountHeartbeatFleet(ctx context.Context, staleBefore time.Time) (execution.HeartbeatFleet, error) {
	row, err := s.q.CountHeartbeatFleet(ctx, pgtype.Timestamptz{Time: staleBefore, Valid: true})
	if err != nil {
		return execution.HeartbeatFleet{}, fmt.Errorf("counting the heartbeat fleet: %w", err)
	}
	return execution.HeartbeatFleet{Total: int(row.Total), Stale: int(row.Stale)}, nil
}

// MarkTaskDispatchFailed transitions a TI to `failed` after its asynchronous
// dispatch failed inside the BufferedDispatcher worker (#127). The SQL guard
// only targets scheduled/queued rows, so a TI that already moved to running
// or terminal between the worker accepting the request and the dispatch
// failing is left alone (defense in depth: the agent's late progress report
// wins over the dispatcher's "I failed" claim).
func (s *SchedulerStore) MarkTaskDispatchFailed(ctx context.Context, runID, taskID, reason string) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	return s.q.MarkTaskDispatchFailed(ctx, queries.MarkTaskDispatchFailedParams{
		DagRunID:     rid,
		TaskID:       taskID,
		ErrorMessage: &reason,
		AttemptEpoch: claimedEpochArg(ctx),
	})
}

// claimedEpochArg is the attempt epoch the failed dispatch running in ctx
// claimed (dispatch.WithAttemptClaim), or nil when none did. The buffered
// worker reports after its dispatch returned, and an operator's clear may have
// started a new attempt by then: DispatchAttempts, MarkTaskDispatchFailed and
// FailDispatchRefused match the claimed epoch, so the late report leaves the
// new attempt alone. Nil keeps the state guard alone, as for the sync path.
func claimedEpochArg(ctx context.Context) *int32 {
	n, ok := dispatch.ClaimedAttemptEpoch(ctx)
	if !ok {
		return nil
	}
	e := int32(n) //nolint:gosec // attempt epochs are small counters stored as int4
	return &e
}

// MarkTaskAgentLost transitions one TI to `failed` with the agent_lost
// reason. The WHERE state='running' guard makes this idempotent and prevents
// a late terminal report being overwritten: if the row already moved, we
// touch zero rows and return nil. It is pinned to the listed attempt,
// (tryNumber, attemptEpoch) (ADR 0051 amendment): a mark computed for a
// superseded execution is a no-op on its replacement.
func (s *SchedulerStore) MarkTaskAgentLost(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.MarkTaskAgentLost(ctx, queries.MarkTaskAgentLostParams{
		Provisional: s.provisionalInfraMarks,
		ID:          tid, TryNumber: toInt32(tryNumber), AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, fmt.Errorf("marking task agent-lost: %w", err)
	}
	return n == 1, nil
}

// MarkTaskCredentialCeiling fails one running TI whose attempt outlived
// auth.max_attempt_credential_lifetime (#1461) as a task failure with the
// credential_ceiling reason: no infra kind, so the planner applies the task's
// retry policy instead of re-placing it, and no provisional mark, since there is
// no infra guess for the reconciler to confirm. Guarded and pinned to the listed
// attempt exactly like MarkTaskAgentLost.
func (s *SchedulerStore) MarkTaskCredentialCeiling(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.MarkTaskCredentialCeiling(ctx, queries.MarkTaskCredentialCeilingParams{
		ID: tid, TryNumber: toInt32(tryNumber), AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, fmt.Errorf("marking task credential-ceiling: %w", err)
	}
	return n == 1, nil
}

// ListStaleQueuedCandidates returns one page of the TIs `queued` for at least
// threshold, with their queued_at, after the cursor, for the dispatch-lost
// reaper (#202, R-07). The reaper re-checks the threshold per row.
func (s *SchedulerStore) ListStaleQueuedCandidates(ctx context.Context, threshold time.Duration, after execution.ReapCursor) ([]execution.StaleQueuedCandidate, error) {
	at, id, err := reapCursorArgs(after)
	if err != nil {
		return nil, err
	}
	rows, err := s.q.ListStaleQueuedTaskInstances(ctx, queries.ListStaleQueuedTaskInstancesParams{
		ThresholdSeconds: threshold.Seconds(), AfterAt: at, AfterID: id, PageSize: execution.ReapPageSize,
	})
	if err != nil {
		return nil, fmt.Errorf("listing stale-queued candidates: %w", err)
	}
	out := make([]execution.StaleQueuedCandidate, 0, len(rows))
	for _, r := range rows {
		var qed time.Time
		if r.QueuedAt.Valid {
			qed = r.QueuedAt.Time.UTC()
		}
		out = append(out, execution.StaleQueuedCandidate{
			TaskInstanceID: uuidToString(r.TaskInstanceID),
			DagRunID:       uuidToString(r.DagRunID),
			TenantID:       uuidToString(r.TenantID),
			DagID:          r.DagIDText,
			TaskID:         r.TaskID,
			TryNumber:      int(r.TryNumber),
			AttemptEpoch:   int(r.AttemptEpoch),
			QueuedAt:       qed,
			WarmWorkerID:   strOrEmpty(r.WarmWorkerID),
		})
	}
	return out, nil
}

// ListWarmBoundRunningTIs returns every `running` TI durably bound to a warm
// worker (warm_worker_id IS NOT NULL), for the warm-worker-lost reaper (ADR 0058
// N1d-a2). With warm pools off no TI is ever bound, so this is always empty and
// the reaper is inert.
func (s *SchedulerStore) ListWarmBoundRunningTIs(ctx context.Context) ([]execution.WarmBoundTI, error) {
	rows, err := s.q.ListWarmBoundRunningTIs(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing warm-bound running TIs: %w", err)
	}
	out := make([]execution.WarmBoundTI, 0, len(rows))
	for _, r := range rows {
		out = append(out, execution.WarmBoundTI{
			TaskInstanceID: uuidToString(r.TaskInstanceID),
			TenantID:       uuidToString(r.TenantID),
			DagID:          r.DagIDText,
			DagRunID:       uuidToString(r.DagRunID),
			TaskID:         r.TaskID,
			TryNumber:      int(r.TryNumber),
			AttemptEpoch:   int(r.AttemptEpoch),
			WarmWorkerID:   strOrEmpty(r.WarmWorkerID),
		})
	}
	return out, nil
}

// ListBusyWarmWorkerPods returns the set of warm-worker pod names currently
// serving a `running` attempt (ADR 0058 N1d-b): a warm worker is BUSY iff some
// `running` task_instance is durably bound to it (warm_worker_id = the pod's own
// name). The busy-aware warm-pool reconciler reads this once per tick to classify
// each live warm pod as busy or idle, so scale-down/drain deletes only IDLE
// workers and never kills an in-flight attempt (review findings M1/M2). With warm
// pools off no TI is ever bound, so the set is always empty and every worker
// classifies as idle, byte-for-byte today. Implements
// execution.BusyWarmWorkerSource without the executor importing storage.
func (s *SchedulerStore) ListBusyWarmWorkerPods(ctx context.Context) (map[string]bool, error) {
	rows, err := s.q.ListBusyWarmWorkerPods(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing busy warm-worker pods: %w", err)
	}
	busy := make(map[string]bool, len(rows))
	for _, name := range rows {
		if name != nil {
			busy[*name] = true
		}
	}
	return busy, nil
}

// MarkTaskDispatchLost transitions one TI to `failed` with the dispatch_lost
// reason. The WHERE state='queued' guard makes this idempotent: a TI that
// has since been dispatched (real progress landed) is left alone, and so is a
// row on a different (tryNumber, attemptEpoch) than the one listed (ADR 0051
// amendment). It returns whether a row was actually updated.
func (s *SchedulerStore) MarkTaskDispatchLost(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.MarkTaskDispatchLost(ctx, queries.MarkTaskDispatchLostParams{
		Provisional: s.provisionalInfraMarks,
		ID:          tid, TryNumber: toInt32(tryNumber), AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, fmt.Errorf("marking task dispatch-lost: %w", err)
	}
	return n == 1, nil
}

// MarkTaskStartExpired fails one queued TI whose task pod never started before
// its attempt credential ran out, as an infra failure the planner re-places
// off the retry budget with a fresh credential (#1126). Same guards as
// MarkTaskDispatchLost: state='queued' and the listed (tryNumber,
// attemptEpoch). It returns whether a row was actually updated.
func (s *SchedulerStore) MarkTaskStartExpired(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.MarkTaskStartExpired(ctx, queries.MarkTaskStartExpiredParams{
		Provisional: s.provisionalInfraMarks,
		ID:          tid, TryNumber: toInt32(tryNumber), AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, fmt.Errorf("marking task start-expired: %w", err)
	}
	return n == 1, nil
}

// ListRunningTasks returns the `running`, non-warm TIs that have been running
// for at least grace, with the timestamp each entered running, for the pod-lost
// reaper (#527), one page after the cursor (R-07). The reaper still applies
// the pod-liveness check per row.
func (s *SchedulerStore) ListRunningTasks(ctx context.Context, grace time.Duration, after execution.ReapCursor) ([]execution.PodLostCandidate, error) {
	at, id, err := reapCursorArgs(after)
	if err != nil {
		return nil, err
	}
	rows, err := s.q.ListRunningTasks(ctx, queries.ListRunningTasksParams{
		GraceSeconds: grace.Seconds(), AfterAt: at, AfterID: id, PageSize: execution.ReapPageSize,
	})
	if err != nil {
		return nil, fmt.Errorf("listing running tasks: %w", err)
	}
	out := make([]execution.PodLostCandidate, 0, len(rows))
	for _, r := range rows {
		var since time.Time
		if r.StartedAt.Valid {
			since = r.StartedAt.Time.UTC()
		}
		out = append(out, execution.PodLostCandidate{
			TaskInstanceID: uuidToString(r.TaskInstanceID),
			DagRunID:       uuidToString(r.DagRunID),
			DagID:          r.DagIDText,
			TaskID:         r.TaskID,
			TryNumber:      int(r.TryNumber),
			AttemptEpoch:   int(r.AttemptEpoch),
			RunningSince:   since,
			Heartbeated:    r.Heartbeated,
			TenantID:       uuidToString(r.TenantID),
		})
	}
	return out, nil
}

// MarkTaskPodLost transitions one TI to `failed` with the pod_lost reason. The
// WHERE state='running' guard makes it idempotent: a TI that has since moved on
// (a late terminal report landed) is left alone, and so is a row on a different
// (tryNumber, attemptEpoch) than the one listed (ADR 0051 amendment).
func (s *SchedulerStore) MarkTaskPodLost(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	return s.markTaskPodLost(ctx, taskInstanceID, tryNumber, attemptEpoch, nil)
}

// warmOOMKilledReason is the failure message of an attempt whose warm worker's
// container was OOMKilled (#1218). It keeps the pod_lost: prefix, because the
// mark is the same infra mark.
const warmOOMKilledReason = "pod_lost: the warm worker serving this attempt was OOMKilled; raise the task's memory limit."

// MarkTaskPodLostOOMKilled is MarkTaskPodLost for an attempt whose warm
// worker's container the kubelet reported OOMKilled: the same infra mark and
// guards, with a failure message that names the OOM kill (#1218).
func (s *SchedulerStore) MarkTaskPodLostOOMKilled(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	reason := warmOOMKilledReason
	return s.markTaskPodLost(ctx, taskInstanceID, tryNumber, attemptEpoch, &reason)
}

// markTaskPodLost applies the pod_lost mark; a nil reason keeps the default.
func (s *SchedulerStore) markTaskPodLost(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason *string) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.MarkTaskPodLost(ctx, queries.MarkTaskPodLostParams{
		Provisional:  s.provisionalInfraMarks,
		ErrorMessage: reason,
		ID:           tid, TryNumber: toInt32(tryNumber), AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, fmt.Errorf("marking task pod-lost: %w", err)
	}
	return n == 1, nil
}

// ListActiveStagingVolumes returns active staging volumes joined with their DAG
// run's state (empty when the run row is gone), for the GC (ADR 0022).
func (s *SchedulerStore) ListActiveStagingVolumes(ctx context.Context) ([]domain.StagingVolumeState, error) {
	rows, err := s.q.ListActiveStagingVolumes(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing staging volumes: %w", err)
	}
	out := make([]domain.StagingVolumeState, 0, len(rows))
	for _, row := range rows {
		st := ""
		if row.RunState != nil {
			st = string(*row.RunState)
		}
		out = append(out, domain.StagingVolumeState{
			PVCName: row.PvcName, RunState: st, RunEndedAt: timePtr(row.RunEndedAt), CreatedAt: timeVal(row.CreatedAt),
		})
	}
	return out, nil
}

// rfc3339OrEmpty renders a nullable timestamp for display, empty when absent.
// Alerts show this value, so the format is the one the API already emits rather
// than Go's default.
func rfc3339OrEmpty(ts pgtype.Timestamptz) string {
	if !ts.Valid {
		return ""
	}
	return ts.Time.UTC().Format(time.RFC3339)
}

// reapCursorArgs renders a reaper's keyset cursor as query arguments. The zero
// cursor is the start of the list: '-infinity' and the nil uuid, which every
// row compares after.
func reapCursorArgs(c execution.ReapCursor) (pgtype.Timestamptz, pgtype.UUID, error) {
	if c.IsZero() {
		return pgtype.Timestamptz{InfinityModifier: pgtype.NegativeInfinity, Valid: true}, pgtype.UUID{Valid: true}, nil
	}
	id, err := parseUUID(c.ID)
	if err != nil {
		return pgtype.Timestamptz{}, pgtype.UUID{}, fmt.Errorf("reap cursor: %w", err)
	}
	return pgtype.Timestamptz{Time: c.At, Valid: true}, id, nil
}
