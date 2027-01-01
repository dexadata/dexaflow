package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/execution"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// ExecutionStore resolves task execution context from Postgres. It implements
// both agentrpc.Store (serving the in-pod agent) and dispatch.Resolver (feeding
// the pod-path dispatcher) over the same dag_version spec.
type ExecutionStore struct {
	q     *queries.Queries
	specs *specCache
	// queueWait receives the wait from queued to running of each attempt,
	// once, on its first running report (#2300). Nil records nothing.
	queueWait func(tenant string, seconds float64)
}

// SetQueueWaitObserver installs fn to receive, once per attempt, the seconds
// from queued_at to the agent's first running report, with the tenant name.
// Call it before the store serves reports.
func (s *ExecutionStore) SetQueueWaitObserver(fn func(tenant string, seconds float64)) {
	s.queueWait = fn
}

// NewExecutionStore builds an ExecutionStore over the given Postgres connection.
func NewExecutionStore(pg *Postgres) *ExecutionStore {
	return &ExecutionStore{q: pg.Queries, specs: sharedSpecCache(pg)}
}

// OnPool returns a copy of s that runs its queries on pg's pool and keeps
// everything else, the spec cache and the observers included, so moving the agent handlers to
// their own pool (database.agent_max_conns, #1624) loses no metric.
func (s *ExecutionStore) OnPool(pg *Postgres) *ExecutionStore {
	c := *s
	c.q = pg.Queries
	return &c
}

// TaskSpec returns the agent-facing execution spec for a task instance.
func (s *ExecutionStore) TaskSpec(ctx context.Context, id auth.AgentIdentity) (agentrpc.TaskSpec, error) {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return agentrpc.TaskSpec{}, err
	}
	// The run is read inside the token's tenant (#508): a token whose run id
	// belongs to another tenant finds no run.
	run, err := s.q.GetDagRunInTenant(ctx, queries.GetDagRunInTenantParams{TenantID: tid, ID: rid})
	if err != nil {
		return agentrpc.TaskSpec{}, fmt.Errorf("loading run: %w", err)
	}
	task, spec, _, err := s.taskOfRun(ctx, run, id.RunID, id.TaskID)
	if err != nil {
		return agentrpc.TaskSpec{}, err
	}
	if task.Type == domain.TaskTypeDagCallback {
		return s.dagCallbackSpec(ctx, run, task, spec)
	}
	logicalDate, dataIntervalStart, dataIntervalEnd := runDates(run)
	// The task's params for the runtime's context['params'] (#148): the DAG's param
	// defaults, then the task's own params, then the run conf (#1841). Layered here,
	// not at trigger time, so a run created without conf (a scheduled run) still
	// gets the DAG defaults (#1844). Empty when nothing applies, so the agent leaves
	// LEOFLOW_PARAMS unset (params={}).
	params, err := spec.RunParams(task, json.RawMessage(run.Conf))
	if err != nil {
		return agentrpc.TaskSpec{}, fmt.Errorf("resolving task params: %w", err)
	}
	var paramsJSON string
	if len(params) > 0 {
		paramsJSON = string(params)
	}
	// When a reschedule-mode sensor is re-dispatched, deliver the time it first
	// entered reschedule so its get_first_reschedule_date returns the real value and
	// cumulative timeout works (#380). Best-effort: empty falls back to per-poke
	// timing, never blocks the spec. Empty on the first attempt (column is NULL).
	//
	// The attempt budget comes from the same row: a clear restores it to the new
	// try number + retries (#1131), past the spec's retries + 1, and the runtime
	// fires on_failure_callback only when try_number >= max_tries (#424). Reading
	// the spec value there would fire the callback on every retry of a cleared
	// task. The spec value is the fallback when the row cannot be read.
	firstRescheduleAt, attemptBudget := s.attemptFields(ctx, tid, rid, id.TaskID, maxTries(task))
	var timeout int
	if task.ExecutionTimeoutSeconds != nil {
		timeout = *task.ExecutionTimeoutSeconds
	}
	// Marshal TaskFlow literals (#115) into a single string field on the gRPC
	// TaskSpec; the agent forwards it as LEOFLOW_CALL_ARGS_JSON. Marshaling
	// failures are surfaced: a non-serialisable map in dag.json is a
	// compile-time bug we want to see, not paper over.
	var callArgsJSON string
	if len(task.CallArgs) > 0 {
		b, mErr := json.Marshal(task.CallArgs)
		if mErr != nil {
			return agentrpc.TaskSpec{}, fmt.Errorf("marshaling task call_args: %w", mErr)
		}
		callArgsJSON = string(b)
	}
	// Marshal the captured operator constructor kwargs (ADR 0040) the same way;
	// the agent forwards it as LEOFLOW_OPERATOR_ARGS. A non-serialisable arg in
	// dag.json is a compile-time bug we surface rather than paper over.
	var operatorArgsJSON string
	if len(task.OperatorArgs) > 0 {
		b, mErr := json.Marshal(task.OperatorArgs)
		if mErr != nil {
			return agentrpc.TaskSpec{}, fmt.Errorf("marshaling operator args: %w", mErr)
		}
		operatorArgsJSON = string(b)
	}
	return agentrpc.TaskSpec{
		Operator:          string(task.Type),
		Entrypoint:        task.Entrypoint,
		DagVersion:        spec.DagVersion,
		Environment:       task.Env,
		XComInputMapping:  task.XComInput,
		XComSchema:        task.XComSchema,
		TimeoutSeconds:    timeout,
		CallArgsJSON:      callArgsJSON,
		OperatorClass:     task.OperatorClass,
		OperatorArgsJSON:  operatorArgsJSON,
		LogicalDate:       logicalDate,
		DependsOn:         task.DependsOn,
		XComAncestors:     xcomAncestors(task, spec),
		DataIntervalStart: dataIntervalStart,
		DataIntervalEnd:   dataIntervalEnd,
		ParamsJSON:        paramsJSON,
		RunConfJSON:       runConfJSON(run.Conf),
		RunType:           taskSDKRunType(run.Trigger),
		RunStartDate:      rfc3339OrEmpty(run.StartedAt),
		// Airflow 3's run_after for a run whose data interval is its logical
		// date at both ends (#2446) is that date: the data interval end, which
		// already falls back to the logical date for an older run.
		RunAfter:          dataIntervalEnd,
		RunState:          string(run.State),
		AirflowRunID:      run.RunID,
		Owner:             spec.Owner,
		FirstRescheduleAt: firstRescheduleAt,
		MaxTries:          attemptBudget,
		OnFailureCallback: task.OnFailureCallback,
		// Carry the declared secret set (ADR 0045, ADR 0055) so a later increment
		// can scope delivery. Data only here: no secret is filtered by it yet.
		DeclaredVariables:   declaredVariables(task, spec),
		DeclaredConnections: declaredConnections(task, spec),
		// Set by the register for a version a principal without the use
		// permission pushed (domain.SecretUseGate).
		VariablesDeclaredOnly:   spec.VariablesDeclaredOnly,
		ConnectionsDeclaredOnly: spec.ConnectionsDeclaredOnly,
		Branch:                  task.Branch,
		DagTaskIDs:              branchTaskIDs(task, spec),
		DownstreamTaskIDs:       branchChildren(task, spec),
		BranchGroups:            branchGroups(task, spec),
		NoXComPush:              !task.PushesReturnValue(),
		Bash:                    task.Bash,
	}, nil
}

// runDates is the DagRun's logical date and data interval, RFC3339, for the
// runtime's ds/ts and data_interval_start/end (ADR 0040). The logical date is
// empty when unset so the agent leaves LEOFLOW_TS/DS unset rather than stamping
// a zero. A run created before #2446 has no stored interval: it falls back to
// the logical date at both ends, which is what such a run now stores.
func runDates(run queries.DagRun) (logicalDate, dataIntervalStart, dataIntervalEnd string) {
	if run.LogicalDate.Valid {
		logicalDate = run.LogicalDate.Time.UTC().Format(time.RFC3339)
	}
	dataIntervalStart, dataIntervalEnd = logicalDate, logicalDate
	if run.DataIntervalStart.Valid {
		dataIntervalStart = run.DataIntervalStart.Time.UTC().Format(time.RFC3339)
	}
	if run.DataIntervalEnd.Valid {
		dataIntervalEnd = run.DataIntervalEnd.Time.UTC().Format(time.RFC3339)
	}
	return logicalDate, dataIntervalStart, dataIntervalEnd
}

// branchTaskIDs is every task id of the DAG, for a branch task only (ADR 0064
// D1): the runtime refuses a decision naming any other id, and so does the
// server. Every other task gets none, so its spec stays as small as before.
func branchTaskIDs(task domain.TaskSpec, spec domain.DAGSpec) []string {
	if task.Branch == nil {
		return nil
	}
	ids := make([]string, 0, len(spec.Tasks))
	for _, t := range spec.Tasks {
		ids = append(ids, t.TaskID)
	}
	return ids
}

// xcomAncestors lists the tasks task depends on through another task, in the
// DAG's task order, leaving out its direct dependencies (#2566): with them, the
// set of tasks whose return value ti.xcom_pull may read, as in Airflow. A task
// with no upstream, or whose upstreams have none, gets nil.
func xcomAncestors(task domain.TaskSpec, spec domain.DAGSpec) []string {
	if len(task.DependsOn) == 0 {
		return nil
	}
	deps := make(map[string][]string, len(spec.Tasks))
	for _, t := range spec.Tasks {
		deps[t.TaskID] = t.DependsOn
	}
	seen := map[string]bool{task.TaskID: true}
	for _, d := range task.DependsOn {
		seen[d] = true
	}
	found := map[string]bool{}
	stack := slices.Clone(task.DependsOn)
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, up := range deps[id] {
			if !seen[up] {
				seen[up] = true
				found[up] = true
				stack = append(stack, up)
			}
		}
	}
	if len(found) == 0 {
		return nil
	}
	out := make([]string, 0, len(found))
	for _, t := range spec.Tasks {
		if found[t.TaskID] {
			out = append(out, t.TaskID)
		}
	}
	return out
}

// branchGroups is every task group of the DAG with its roots, for a branch
// task only (#2349): a branch callable may name a group, and the runtime
// follows its roots, as Airflow does.
func branchGroups(task domain.TaskSpec, spec domain.DAGSpec) map[string][]string {
	if task.Branch == nil {
		return nil
	}
	return spec.TaskGroupRoots()
}

// branchChildren is a branch task's direct children, in the DAG's task order.
func branchChildren(task domain.TaskSpec, spec domain.DAGSpec) []string {
	if task.Branch == nil {
		return nil
	}
	if task.Branch.Kind == domain.BranchKindShortCircuit && task.Branch.IgnoresDownstreamTriggerRules() {
		return transitiveDescendants(task.TaskID, spec.Tasks)
	}
	var out []string
	for _, t := range spec.Tasks {
		if slices.Contains(t.DependsOn, task.TaskID) {
			out = append(out, t.TaskID)
		}
	}
	return out
}

// transitiveDescendants returns every task reachable downstream from rootID,
// in DAG task order, matching Airflow's ShortCircuitOperator skip list when
// ignore_downstream_trigger_rules is true (#3098).
func transitiveDescendants(rootID string, tasks []domain.TaskSpec) []string {
	children := make(map[string][]string, len(tasks))
	for _, t := range tasks {
		for _, dep := range t.DependsOn {
			children[dep] = append(children[dep], t.TaskID)
		}
	}
	seen := map[string]bool{rootID: true}
	stack := append([]string(nil), children[rootID]...)
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		stack = append(stack, children[id]...)
	}
	var out []string
	for _, t := range tasks {
		if t.TaskID != rootID && seen[t.TaskID] {
			out = append(out, t.TaskID)
		}
	}
	return out
}

// declaredVariables and declaredConnections resolve the effective declared
// secret names for a task: the task's own declaration when it narrows the
// DAG-level set, otherwise the DAG-level declaration it inherits (ADR 0045
// §Settled #1). These carry the declared set onto the agent-facing spec; they
// do not filter what secrets are delivered: enforcement lands separately.
func declaredVariables(task domain.TaskSpec, spec domain.DAGSpec) []string {
	if len(task.Variables) > 0 {
		return task.Variables
	}
	return spec.Variables
}

func declaredConnections(task domain.TaskSpec, spec domain.DAGSpec) []string {
	if len(task.Connections) > 0 {
		return task.Connections
	}
	return spec.Connections
}

// maxTries is a task's total attempt budget: retries + 1 (a task with no retries
// runs once). It gates on_failure_callback to the terminal attempt (#424).
func maxTries(task domain.TaskSpec) int {
	if task.Retries != nil {
		return *task.Retries + 1
	}
	return 1
}

// ReportState records a state transition reported by the agent, persisting the
// exit code and error message and stamping started/ended/duration timestamps.
func (s *ExecutionStore) ReportState(ctx context.Context, id auth.AgentIdentity, state domain.TaskState, exitCode int, errMsg string) error {
	return s.reportState(ctx, id, state, exitCode, errMsg, nil, reportFlags{})
}

// ReportFinalFailure records a FAILED report whose task asked to fail without
// a retry (AirflowFailException, or a sensor's AirflowSensorTimeout): the
// attempt-guarded write of ReportState that also spends the retry budget, so
// the planner does not move the task to up_for_retry, as on Airflow. A clear
// restores the budget. It implements agentrpc.FinalFailureReporter.
func (s *ExecutionStore) ReportFinalFailure(ctx context.Context, id auth.AgentIdentity, exitCode int, errMsg string) error {
	return s.reportState(ctx, id, domain.TaskStateFailed, exitCode, errMsg, nil, reportFlags{final: true})
}

// reportFlags qualify a report. held is set for a warm worker's held outcome
// (ADR 0116), the one origin whose FAILED may land over its attempt's infra
// mark: the worker keeps a FAILED only when the attempt's code exited on its
// own, while the report path also carries failures for code that never
// started, a watchdog kill or a teardown, which the re-place must decide.
// final is set for a FAILED that spends the retry budget (ReportFinalFailure).
type reportFlags struct {
	held, final bool
}

// reportState is ReportState carrying a success's branch decision, nil for
// every other report, and the report's flags (reportFlags).
func (s *ExecutionStore) reportState(ctx context.Context, id auth.AgentIdentity, state domain.TaskState, exitCode int, errMsg string, branch []byte, flags reportFlags) error {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return err
	}
	code := toInt32(exitCode)
	params := queries.ReportTaskResultParams{
		TenantID:       tid,
		DagRunID:       rid,
		TaskID:         id.TaskID,
		Column3:        queries.TaskState(state), // sqlc names the $3::task_state cast param Column3.
		ExitCode:       &code,
		TryNumber:      toInt32(id.TryNumber),
		AttemptEpoch:   attemptEpochArg(id),
		BranchDecision: branch,
		Final:          flags.final && state == domain.TaskStateFailed,
	}
	if errMsg != "" {
		params.ErrorMessage = &errMsg
	}
	rows, err := s.q.ReportTaskResult(ctx, params)
	if err != nil {
		return err
	}
	// The UPDATE is guarded on the source state and the attempt, so zero rows
	// means the report arrived after the row moved on: not that anything
	// failed. A reaper's provisional infra mark of exactly this attempt is the
	// one moved-on row the report still settles (ADR 0116, section 1). Any
	// other is surfaced as a distinct condition so the caller can acknowledge
	// the agent without pretending the write happened.
	if len(rows) == 0 {
		if state == domain.TaskStateFailed && !flags.held {
			return agentrpc.ErrStaleReport
		}
		return s.reportOverInfraMark(ctx, id, tid, state, exitCode, errMsg, branch, flags.final)
	}
	if row := rows[0]; row.FirstStart && s.queueWait != nil {
		s.queueWait(row.TenantName, row.QueueWaitSeconds)
	}
	return nil
}

// reportOverInfraMark applies a late terminal report over an unconfirmed
// provisional infra mark of exactly the reporting attempt (ADR 0116, section
// 1), so a report that outlived the agent-lost reaper still settles its own
// attempt instead of letting the planner run the task's code again. It
// returns agentrpc.ErrStaleReport when there is no such mark, as before.
func (s *ExecutionStore) reportOverInfraMark(ctx context.Context, id auth.AgentIdentity, tenant pgtype.UUID, state domain.TaskState, exitCode int, errMsg string, branch []byte, final bool) error {
	t, ok := overMarkTargetOf(id, tenant)
	if !ok {
		return agentrpc.ErrStaleReport
	}
	mark, applied, err := s.applyOverInfraMark(ctx, t, state, exitCode, errMsg, branch, final)
	if err != nil {
		return err
	}
	if !applied {
		return agentrpc.ErrStaleReport
	}
	slog.InfoContext(ctx, "a late report settled its own attempt over a provisional infra mark",
		"ti", id.TaskInstanceID, "try", id.TryNumber, "attempt_epoch", id.AttemptEpoch, "state", state, "mark", mark)
	return nil
}

// ReportBranchSuccess records a branch task's success with its decision (ADR
// 0064 D1), in the same attempt-guarded write as ReportState, so the decision
// lands exactly when the success does. The caller has checked the decision
// against the task's spec. It implements agentrpc.BranchReporter.
func (s *ExecutionStore) ReportBranchSuccess(ctx context.Context, id auth.AgentIdentity, decision domain.BranchDecision) error {
	raw, err := json.Marshal(decision)
	if err != nil {
		return fmt.Errorf("encoding branch decision: %w", err)
	}
	return s.reportState(ctx, id, domain.TaskStateSuccess, 0, "", raw, reportFlags{})
}

// Reschedule parks an active task instance in up_for_reschedule with its next-poke
// time, so the scheduler re-dispatches it once reschedule_at passes (#380). Used by
// the agent's reschedule path. It is guarded on the attempt (try_number and attempt
// epoch, ADR 0051 amendment) and the active states, so a poke from a superseded
// attempt or onto a settled row does not apply and returns agentrpc.ErrStaleReport.
func (s *ExecutionStore) Reschedule(ctx context.Context, id auth.AgentIdentity, at time.Time) error {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return err
	}
	rows, err := s.q.RescheduleTaskInstance(ctx, queries.RescheduleTaskInstanceParams{
		TenantID:     tid,
		DagRunID:     rid,
		TaskID:       id.TaskID,
		RescheduleAt: pgtype.Timestamptz{Time: at, Valid: true},
		TryNumber:    toInt32(id.TryNumber),
		AttemptEpoch: attemptEpochArg(id),
	})
	if err != nil {
		return err
	}
	if rows == 0 {
		return agentrpc.ErrStaleReport
	}
	return nil
}

// RecordHeartbeat stamps last_heartbeat_at on the agent's TI so the
// scheduler's heartbeat reaper (#128) can tell a live task from one whose
// agent has gone silent. The SQL guard skips terminal rows: a late
// heartbeat after a terminal report is a no-op, not a regression.
func (s *ExecutionStore) RecordHeartbeat(ctx context.Context, id auth.AgentIdentity) error {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return err
	}
	rows, err := s.q.RecordTaskHeartbeat(ctx, queries.RecordTaskHeartbeatParams{
		TenantID:     tid,
		DagRunID:     rid,
		TaskID:       id.TaskID,
		TryNumber:    toInt32(id.TryNumber),
		AttemptEpoch: attemptEpochArg(id),
	})
	if err != nil {
		return err
	}
	// Zero rows means the heartbeat did not apply: the row moved on, a reaper
	// settled it terminal, or a later attempt bumped try_number past this one.
	// Same "moved on" predicate ReportState uses; surfaced as ErrStaleReport so
	// the agent RPC turns it into a should_terminate signal (#474). Nothing
	// failed, so this is not a DB error.
	if rows == 0 {
		return agentrpc.ErrStaleReport
	}
	return nil
}

// BindWarmAttempt records the durable warm-attempt binding (ADR 0058 N1d-a1): the
// warm worker pod (workerPod, its own downward-API pod name) that acked this
// attempt as started, stamped onto warm_worker_id so a later failover reaper can
// tell which running attempts a dead warm pod held. The UPDATE is guarded on
// state IN ('scheduled', 'queued', 'running'), so a settled attempt is never
// bound (an ack that races a reaper settling the row is a benign no-op, zero
// rows, not an error), while an ack that lands before the tick records queued
// still binds (#1600). It is written ONLY on a warm ack; a dedicated-pod attempt (and every
// attempt while warm pools are off) leaves warm_worker_id NULL.
//
// workerIdentity is the binding stream's authenticated identity (the worker
// token's WorkerID), written in the same statement as warm_worker_id (ADR
// 0116); empty leaves it NULL, and no outcome the worker re-sends on its
// stream is then applied for the attempt.
//
// N1d-a2 deferral: warm_worker_id is intentionally NOT cleared when the attempt
// settles. The consuming reaper filters on state, so a lingering value on a
// terminal TI is harmless; a settle-time clear is left to that increment.
func (s *ExecutionStore) BindWarmAttempt(ctx context.Context, runID, taskID string, tryNumber, attemptEpoch int, workerPod, workerIdentity string) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	pod := workerPod
	epoch := toInt32(attemptEpoch)
	var identity *string
	if workerIdentity != "" {
		identity = &workerIdentity
	}
	_, err = s.q.BindWarmAttempt(ctx, queries.BindWarmAttemptParams{
		DagRunID:           rid,
		TaskID:             taskID,
		TryNumber:          toInt32(tryNumber),
		AttemptEpoch:       &epoch,
		WarmWorkerID:       &pod,
		WarmWorkerIdentity: identity,
	})
	// Zero rows is the guard working, not a failure: the attempt already moved on
	// (terminal or superseded), so there is nothing to bind. Only a real DB error
	// propagates; the caller (best-effort) logs it and keeps the worker serving.
	return err
}

// IsTaskInstanceLive reports whether the attempt id names (run, task, try and
// attempt epoch; a token without an epoch is matched on its try alone) is still
// live (present and in an active, non-terminal state), derived from the same
// predicate RecordHeartbeat writes on, but as a pure read with no
// side-effect (ADR 0055). A scheduled attempt also counts when the token
// carries the epoch the dispatch claimed: ClaimAttemptEpoch bumps the epoch
// before the instance turns queued, so a task that starts fast can ask for a
// secret in that gap (#2201). A token without an epoch never matches that
// state. It is the read-only revocation signal the secret path
// consults: a terminal, superseded (try_number moved on), or reaped attempt is
// not live, so its token stops resolving secrets even while the signature holds.
//
// It derives ONLY from (run, task, try, epoch) + active state, exactly as the
// heartbeat predicate does. It must never gain a run-recency / logical_date clause: a
// recency term would deny a legitimate clear-and-rerun of an old run, binding
// credential lifetime to the run's age rather than to the attempt.
func (s *ExecutionStore) IsTaskInstanceLive(ctx context.Context, id auth.AgentIdentity) (bool, error) {
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return false, err
	}
	return s.q.IsTaskInstanceLive(ctx, queries.IsTaskInstanceLiveParams{
		TenantID:     tid,
		DagRunID:     rid,
		TaskID:       id.TaskID,
		TryNumber:    toInt32(id.TryNumber),
		AttemptEpoch: attemptEpochArg(id),
	})
}

// FailTask marks a task instance failed by its ID, guarded by the attempt
// (try_number and attempt_epoch, from the pod's labels) and the active states so it never clobbers a different attempt or a
// terminal row. It implements part of execution.OutcomeReporter for the pod
// reconciler (ADR 0052).
func (s *ExecutionStore) FailTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return err
	}
	msg := reason
	return s.q.FailTaskInstanceIfActive(ctx, queries.FailTaskInstanceIfActiveParams{
		ID:           tid,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: toInt32(attemptEpoch),
		ErrorMessage: &msg,
	})
}

// FailTaskFinal is FailTask for a recovered final failure (the record's
// Final, AirflowFailException or a sensor's AirflowSensorTimeout): the same
// guarded write, which also spends the retry budget, as on Airflow. It
// implements execution.FinalFailureReporter.
func (s *ExecutionStore) FailTaskFinal(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return err
	}
	msg := reason
	return s.q.FailTaskInstanceFinalIfActive(ctx, queries.FailTaskInstanceFinalIfActiveParams{
		ID:           tid,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: toInt32(attemptEpoch),
		ErrorMessage: &msg,
	})
}

// FailPendingTask fails an attempt that has not started yet, from a bound on
// its Pending pod (#1609), guarded like FailTask but on the states before
// running, and as infra when infra is set. It reports whether it settled the
// attempt, found it started (running since the reconciler's snapshot), or
// found it gone (superseded or settled already). It implements
// execution.PendingOutcomeReporter.
func (s *ExecutionStore) FailPendingTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string, infra bool) (execution.PendingSettle, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return execution.PendingGone, err
	}
	msg := reason
	row, err := s.q.FailTaskInstanceIfNotStarted(ctx, queries.FailTaskInstanceIfNotStartedParams{
		Infra:        infra,
		ErrorMessage: &msg,
		ID:           tid,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: toInt32(attemptEpoch),
	})
	switch {
	case err != nil:
		return execution.PendingGone, err
	case row.Applied > 0:
		return execution.PendingSettled, nil
	case row.AttemptState == "" || terminalTaskState(row.AttemptState):
		return execution.PendingGone, nil
	default:
		// running, or a state the guard would have failed (none, scheduled,
		// queued) although the update matched nothing: the statement read the
		// row before a concurrent start committed, and the update re-checked
		// it after (READ COMMITTED). Either way the attempt may be live, so
		// its pod is left for the next sweep to judge afresh.
		return execution.PendingStarted, nil
	}
}

// FailTaskInfra marks a task instance failed for an infrastructure reason by
// its ID (last_failure_kind 'infra', confirmed), guarded like FailTask, so the
// planner re-places it on the infra budget instead of spending a task retry.
// It implements part of execution.OutcomeReporter for a pod the cluster stopped
// (ADR 0051, #1595).
func (s *ExecutionStore) FailTaskInfra(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return err
	}
	msg := reason
	return s.q.FailTaskInstanceInfraIfActive(ctx, queries.FailTaskInstanceInfraIfActiveParams{
		ID:           tid,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: toInt32(attemptEpoch),
		ErrorMessage: &msg,
	})
}

// SucceedTask marks a task instance succeeded by its ID: recovering a success
// whose report was lost (ADR 0052): guarded by the attempt and the active states.
// A settle on an already-terminal or superseded row is a no-op.
func (s *ExecutionStore) SucceedTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) error {
	_, err := s.SucceedTaskIfActive(ctx, taskInstanceID, tryNumber, attemptEpoch)
	return err
}

// SucceedTaskIfActive is SucceedTask reporting whether it changed the row. A
// false with no error means the attempt was not active: already terminal,
// superseded, or marked by a reaper meanwhile. It implements part of
// execution.InfraOverrideReporter.
func (s *ExecutionStore) SucceedTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.SucceedTaskInstanceIfActive(ctx, queries.SucceedTaskInstanceIfActiveParams{
		ID:           tid,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// SkipTaskIfActive settles a task skipped from its durable outcome record
// (#2347), guarded like SucceedTaskIfActive. It implements
// execution.SkipOutcomeReporter.
func (s *ExecutionStore) SkipTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	n, err := s.q.SkipTaskInstanceIfActive(ctx, queries.SkipTaskInstanceIfActiveParams{
		ID:           tid,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: toInt32(attemptEpoch),
	})
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// SucceedBranchTaskIfActive settles a branch task succeeded from its durable
// outcome record together with the decision the record carries (ADR 0064 D6),
// guarded like SucceedTaskIfActive. It implements
// execution.BranchOutcomeReporter.
func (s *ExecutionStore) SucceedBranchTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, decision domain.BranchDecision) (bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return false, err
	}
	raw, err := json.Marshal(decision)
	if err != nil {
		return false, fmt.Errorf("encoding branch decision: %w", err)
	}
	n, err := s.q.SucceedBranchTaskInstanceIfActive(ctx, queries.SucceedBranchTaskInstanceIfActiveParams{
		ID:             tid,
		TryNumber:      toInt32(tryNumber),
		AttemptEpoch:   toInt32(attemptEpoch),
		BranchDecision: raw,
	})
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// SucceedTaskOverInfraMark settles a durable SUCCESS record over a reaper's
// provisional infra mark of the same attempt (ADR 0052 amendment, part 1).
// It applies only while the mark is unconfirmed and inside
// scheduler.InfraConfirmMaxWait, on a running run; otherwise it changes
// nothing and reports false. On success it returns the mark it overrode and
// the attempt's log location. It implements part of
// execution.InfraOverrideReporter.
func (s *ExecutionStore) SucceedTaskOverInfraMark(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (execution.InfraOverride, bool, error) {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return execution.InfraOverride{}, false, err
	}
	row, err := s.q.SucceedTaskInstanceOverInfraMark(ctx, queries.SucceedTaskInstanceOverInfraMarkParams{
		ID:                    tid,
		TryNumber:             toInt32(tryNumber),
		AttemptEpoch:          toInt32(attemptEpoch),
		ConfirmMaxWaitSeconds: scheduler.InfraConfirmMaxWait.Seconds(),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return execution.InfraOverride{}, false, nil
	}
	if err != nil {
		return execution.InfraOverride{}, false, fmt.Errorf("settling a success over an infra mark: %w", err)
	}
	return execution.InfraOverride{
		Mark:     row.Mark,
		TenantID: uuidToString(row.TenantID),
		DagID:    row.DagIDText,
		DagRunID: uuidToString(row.DagRunID),
		TaskID:   row.TaskID,
	}, true, nil
}

// RescheduleTask parks a task instance in up_for_reschedule with the recovered
// next-poke time, guarded by the attempt and the active states, consuming no retry
// budget (ADR 0052). Used by the reconciler when a reschedule report was lost.
func (s *ExecutionStore) RescheduleTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, at time.Time) error {
	tid, err := parseUUID(taskInstanceID)
	if err != nil {
		return err
	}
	return s.q.RescheduleTaskInstanceByIDIfActive(ctx, queries.RescheduleTaskInstanceByIDIfActiveParams{
		ID:           tid,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: toInt32(attemptEpoch),
		RescheduleAt: pgtype.Timestamptz{Time: at, Valid: true},
	})
}

// RequeueForRedispatch re-places a reclaimed warm assignment (ADR 0058 N1d-c,
// H2): an attempt that a warm worker was handed but demonstrably will not run
// (its stream ended holding an unacked lease, or it acked started=false) sits
// `queued` having never run. This moves it back to `scheduled` so the planner
// re-admits and re-dispatches it, rather than leaving it stuck until the
// 3-minute dispatch-lost reaper. Guarded to state='queued' and bounded to the
// exact attempt (runID, taskID, tryNumber): zero rows is the guard working (the
// TI is running or settled, or the attempt moved on), a benign no-op, not an
// error. It bumps neither try_number nor infra_attempts: the attempt never ran,
// this is a re-offer of the same attempt.
func (s *ExecutionStore) RequeueForRedispatch(ctx context.Context, runID, taskID string, tryNumber, attemptEpoch int) error {
	rid, err := parseUUID(runID)
	if err != nil {
		return err
	}
	epoch := toInt32(attemptEpoch)
	_, err = s.q.RequeueForRedispatch(ctx, queries.RequeueForRedispatchParams{
		DagRunID:     rid,
		TaskID:       taskID,
		TryNumber:    toInt32(tryNumber),
		AttemptEpoch: &epoch,
	})
	return err
}

// attemptEpochArg is the attempt-epoch argument of the agent-path fence
// (ADR 0051 amendment): the token's epoch, or nil for a token without the claim
// (minted before the upgrade, or stripped by an old replica during a rolling
// upgrade). The report and reschedule queries read nil as epoch 0 (COALESCE):
// every row that predates the upgrade is at epoch 0 and every attempt
// dispatched after it claims at least 1, so such a token reports only for its
// own pre-upgrade attempt. The heartbeat and liveness queries read nil as "any
// epoch of this try", so a live attempt is not killed for a missing claim.
func attemptEpochArg(id auth.AgentIdentity) *int32 {
	if !id.HasAttemptEpoch {
		return nil
	}
	n := toInt32(id.AttemptEpoch)
	return &n
}

// attemptFields reads the task instance's first reschedule time (RFC3339,
// empty when unset) and attempt budget, inside the token's tenant. The budget
// falls back to specBudget when the row cannot be read or carries none.
func (s *ExecutionStore) attemptFields(ctx context.Context, tid, rid pgtype.UUID, taskID string, specBudget int) (firstRescheduleAt string, budget int) {
	budget = specBudget
	row, err := s.q.TaskInstanceAttemptFields(ctx,
		queries.TaskInstanceAttemptFieldsParams{TenantID: tid, DagRunID: rid, TaskID: taskID})
	if err != nil {
		return "", budget
	}
	if row.FirstRescheduleAt.Valid {
		firstRescheduleAt = row.FirstRescheduleAt.Time.UTC().Format(time.RFC3339)
	}
	if row.MaxTries > 0 {
		budget = int(row.MaxTries)
	}
	return firstRescheduleAt, budget
}

// agentAttemptRef parses the tenant and run ids an agent token carries. The
// queries keyed by the token's run id also filter on its tenant (#508), so a
// token that names a run of another tenant matches no row.
func agentAttemptRef(id auth.AgentIdentity) (tenantID, runID pgtype.UUID, err error) {
	if tenantID, err = parseUUID(id.TenantID); err != nil {
		return pgtype.UUID{}, pgtype.UUID{}, fmt.Errorf("parsing the token's tenant id: %w", err)
	}
	if runID, err = parseUUID(id.RunID); err != nil {
		return pgtype.UUID{}, pgtype.UUID{}, err
	}
	return tenantID, runID, nil
}

// ErrNotDispatchable is returned by ResolveTask when the task's row is no
// longer in a pre-dispatch state (none, scheduled or queued): it is running or
// settled, so dispatching it again would start a second execution.
var ErrNotDispatchable = errors.New("task instance is not in a dispatchable state")

// ResolveTask returns the dispatcher's execution context for a run's task and
// claims a fresh attempt epoch for the execution it is about to start (ADR 0051
// amendment). Every call that succeeds moves the row's attempt_epoch forward,
// so two dispatches of one try never share it. The agent's identity (A2) and
// the pod's attempt-epoch label (A4) are minted from the returned value. A row past
// dispatch is refused with ErrNotDispatchable and keeps its epoch.
func (s *ExecutionStore) ResolveTask(ctx context.Context, runID, taskID string) (dispatch.Resolved, error) {
	task, spec, ver, _, err := s.resolve(ctx, runID, taskID)
	if err != nil {
		return dispatch.Resolved{}, err
	}
	rid, err := parseUUID(runID)
	if err != nil {
		return dispatch.Resolved{}, err
	}
	ti, err := s.q.ClaimAttemptEpoch(ctx, queries.ClaimAttemptEpochParams{DagRunID: rid, TaskID: taskID})
	if errors.Is(err, pgx.ErrNoRows) {
		return dispatch.Resolved{}, fmt.Errorf("task %q in run %q: %w", taskID, runID, ErrNotDispatchable)
	}
	if err != nil {
		return dispatch.Resolved{}, fmt.Errorf("claiming attempt epoch: %w", err)
	}
	image := ver.ImageReference
	if image == "" {
		image = spec.Image
	}
	pullPolicy := "IfNotPresent"
	if task.Execution != nil && task.Execution.ImagePullPolicy != "" {
		pullPolicy = task.Execution.ImagePullPolicy
	}
	return dispatch.Resolved{
		TaskInstanceID:  uuidToString(ti.ID),
		TenantID:        uuidToString(ti.TenantID),
		TenantName:      ti.TenantName,
		Image:           image,
		ImagePullPolicy: pullPolicy,
		TryNumber:       int(ti.TryNumber),
		AttemptEpoch:    int(ti.AttemptEpoch),
		Staging:         spec.Staging,
		// Lite materializes the source as dag.py; Pro ships it to the pod only in
		// source mode (ADR 0067 §3) and otherwise ignores it.
		Source:        spec.Source,
		SourcePackage: spec.SourcePackage,
	}, nil
}

// resolve loads the dag version and run for a run id and returns the named task's
// spec. The run is returned too so callers can read run-scoped fields (e.g. its
// logical date) without a second query.
func (s *ExecutionStore) resolve(ctx context.Context, runID, taskID string) (domain.TaskSpec, domain.DAGSpec, queries.DagVersion, queries.DagRun, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return domain.TaskSpec{}, domain.DAGSpec{}, queries.DagVersion{}, queries.DagRun{}, err
	}
	run, err := s.q.GetDagRunByID(ctx, rid)
	if err != nil {
		return domain.TaskSpec{}, domain.DAGSpec{}, queries.DagVersion{}, queries.DagRun{}, fmt.Errorf("loading run: %w", err)
	}
	task, spec, ver, err := s.taskOfRun(ctx, run, runID, taskID)
	return task, spec, ver, run, err
}

// taskOfRun loads the dag version a run is pinned to and returns the named
// task's spec. runID is the id the caller named the run by, for the error.
func (s *ExecutionStore) taskOfRun(ctx context.Context, run queries.DagRun, runID, taskID string) (domain.TaskSpec, domain.DAGSpec, queries.DagVersion, error) {
	// The version row + decoded spec are memoized per (immutable) dag_version_id,
	// so re-resolving the same run's tasks on the dispatch path reuses the parse
	// the scheduler tick already did instead of a fresh fetch + unmarshal. The
	// spec is shared read-only; this path only reads it (task lookup + Image/
	// Staging/Source), never mutates it.
	ver, spec, err := s.specs.get(ctx, s.q, run.DagVersionID)
	if err != nil {
		return domain.TaskSpec{}, domain.DAGSpec{}, queries.DagVersion{}, err
	}
	for _, t := range spec.Tasks {
		if t.TaskID == taskID {
			return t, spec, ver, nil
		}
	}
	// The run's callback attempt (ADR 0113) has no task in the spec: it runs
	// the synthetic one, when the version declares a DAG-level callback.
	if taskID == domain.DagCallbackTaskID && len(spec.DagCallbacks) > 0 {
		task := spec.CallbackTask()
		return task, spec, ver, nil
	}
	// The one failure on this path an agent can act on, so it is composed as a
	// SafeError and reaches the task pod verbatim while every driver error behind
	// the same call is redacted. It says the pod is running a task its
	// dag_version does not declare (a stale image, a mismatched version) rather
	// than that the control plane is broken, and it names only values the caller
	// already holds in its own token.
	return domain.TaskSpec{}, domain.DAGSpec{}, queries.DagVersion{},
		domain.Safef(domain.ErrNotFound, "task %q not found in run %q", taskID, runID)
}

// SettledRuns reports which of the given (tenant, run) pairs are settled: run
// in success or failed and no task instance outside success, failed, skipped
// and upstream_failed. It serves the reconciler's settled-run pod collection.
// A pair that is not two UUIDs, names no such run, or names a run of another
// tenant is left out, so its pods are never collected early.
func (s *ExecutionStore) SettledRuns(ctx context.Context, refs []execution.RunRef) (map[execution.RunRef]bool, error) {
	tenants := make([]pgtype.UUID, 0, len(refs))
	runs := make([]pgtype.UUID, 0, len(refs))
	for _, ref := range refs {
		tid, terr := parseUUID(ref.Tenant)
		rid, rerr := parseUUID(ref.Run)
		if terr == nil && rerr == nil {
			tenants = append(tenants, tid)
			runs = append(runs, rid)
		}
	}
	out := make(map[execution.RunRef]bool, len(runs))
	if len(runs) == 0 {
		return out, nil
	}
	rows, err := s.q.ListSettledRunIDs(ctx, queries.ListSettledRunIDsParams{TenantIds: tenants, RunIds: runs})
	if err != nil {
		return nil, fmt.Errorf("listing settled runs: %w", err)
	}
	for _, row := range rows {
		out[execution.RunRef{Tenant: uuidToString(row.TenantID), Run: uuidToString(row.ID)}] = true
	}
	return out, nil
}

// runConfJSON returns the run's conf for the runtime's dag_run.conf (#1843): the
// conf alone, as stored, or "{}" for a run without one, as Airflow gives an empty
// dict. Never empty, so the runtime can tell it from a server that sends none.
func runConfJSON(conf []byte) string {
	if len(conf) == 0 || string(conf) == "null" {
		return "{}"
	}
	return string(conf)
}

// taskSDKRunType names the run's trigger in the Task SDK's DagRunType
// vocabulary, which dag_run.run_type compares against (#1843). The dataset
// trigger is the SDK's asset_triggered; the other triggers share their names.
func taskSDKRunType(trigger queries.DagRunTrigger) string {
	if trigger == queries.DagRunTriggerDataset {
		return "asset_triggered"
	}
	return string(trigger)
}

// terminalTaskState reports whether a task instance state is final for its
// attempt.
func terminalTaskState(state string) bool {
	switch state {
	case "success", "failed", "skipped", "upstream_failed", "removed":
		return true
	}
	return false
}

// The agent RPC records a branch task's success through ReportBranchSuccess
// and refuses it when the store cannot (ADR 0064 D1), so the production store
// must implement it.
var _ agentrpc.BranchReporter = (*ExecutionStore)(nil)

// The reconciler settles a branch task's recovered success only through a
// BranchOutcomeReporter (ADR 0064 D6).
var _ execution.BranchOutcomeReporter = (*ExecutionStore)(nil)
