package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/agentrpc"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// DispatchableDagCallbacks lists up to limit callback attempts that can start
// now (ADR 0113): scheduled, of a tenant that is not suspended, past their
// dispatch backoff, oldest claim first, each with the synthetic spec the
// dispatcher launches. A version whose spec cannot be read leaves an empty
// spec, which the dispatcher refuses, so the attempt fails instead of
// waiting forever.
func (s *SchedulerStore) DispatchableDagCallbacks(ctx context.Context, limit int) ([]scheduler.DagCallbackAttempt, error) {
	rows, err := s.q.ListDispatchableDagCallbacks(ctx, toInt32(limit))
	if err != nil {
		return nil, fmt.Errorf("listing dispatchable callbacks: %w", err)
	}
	out := make([]scheduler.DagCallbackAttempt, 0, len(rows))
	for _, row := range rows {
		cb := scheduler.DagCallbackAttempt{
			RunID:            uuidToString(row.DagRunID),
			TenantID:         uuidToString(row.TenantID),
			DagID:            row.DagID,
			DagVersionID:     uuidToString(row.DagVersionID),
			State:            domain.TaskState(row.State),
			TryNumber:        int(row.TryNumber),
			DispatchAttempts: int(row.DispatchAttempts),
			NextDispatchAt:   timePtr(row.NextDispatchAt),
			ClaimedAt:        row.CallbackClaimedAt.Time,
			StartWithin:      domain.DefaultCallbackStartWithin,
			Task:             domain.TaskSpec{TaskID: domain.DagCallbackTaskID, Type: domain.TaskTypeDagCallback},
		}
		if _, spec, serr := s.specs.get(ctx, s.q, row.DagVersionID); serr == nil {
			cb.StartWithin = spec.CallbackStartWithin()
			cb.Task = spec.CallbackTask()
		}
		out = append(out, cb)
	}
	return out, nil
}

// DagCallbacksPastStartDeadline lists up to limit callback attempts still
// waiting to start past their DAG's callbacks.start_within since their claim,
// by the database's clock (ADR 0113), oldest claim first.
func (s *SchedulerStore) DagCallbacksPastStartDeadline(ctx context.Context, limit int) ([]scheduler.DagCallbackAttempt, error) {
	rows, err := s.q.ListDagCallbacksPastStartDeadline(ctx, queries.ListDagCallbacksPastStartDeadlineParams{
		DefaultStartWithinSeconds: int32(domain.DefaultCallbackStartWithin / time.Second),
		RowLimit:                  toInt32(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("listing callbacks past their start deadline: %w", err)
	}
	out := make([]scheduler.DagCallbackAttempt, 0, len(rows))
	for _, row := range rows {
		out = append(out, scheduler.DagCallbackAttempt{
			RunID:        uuidToString(row.DagRunID),
			TenantID:     uuidToString(row.TenantID),
			DagID:        row.DagID,
			DagVersionID: uuidToString(row.DagVersionID),
			State:        domain.TaskState(row.State),
			TryNumber:    int(row.TryNumber),
			ClaimedAt:    row.CallbackClaimedAt.Time,
			StartWithin:  time.Duration(row.StartWithinSeconds) * time.Second,
		})
	}
	return out, nil
}

// claimedRunWindow is how far back the invariant check looks for settled
// runs: a few of its intervals, so a run is checked more than once.
const claimedRunWindow = 3 * scheduler.CallbackInvariantEvery

// ClaimedRunsWithoutCallback lists up to limit runs settled recently whose
// callback is claimed and that have no live callback attempt (ADR 0113,
// section 2). The settle writes the two together, so the list is empty
// unless something broke the pair.
func (s *SchedulerStore) ClaimedRunsWithoutCallback(ctx context.Context, limit int) ([]scheduler.ClaimedRun, error) {
	rows, err := s.q.ListClaimedRunsWithoutCallback(ctx, queries.ListClaimedRunsWithoutCallbackParams{
		WindowSeconds: claimedRunWindow.Seconds(), RowLimit: toInt32(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("listing claimed runs without a callback attempt: %w", err)
	}
	out := make([]scheduler.ClaimedRun, 0, len(rows))
	for _, row := range rows {
		out = append(out, scheduler.ClaimedRun{RunID: uuidToString(row.ID), TenantID: uuidToString(row.TenantID)})
	}
	return out, nil
}

// FailDagCallbackNotStarted fails a callback attempt past its start deadline
// with reason, guarded to the try the caller read and to the states before a
// start, inside the attempt's tenant (ADR 0113). It reports whether it failed
// the attempt.
func (s *SchedulerStore) FailDagCallbackNotStarted(ctx context.Context, cb scheduler.DagCallbackAttempt, reason string) (bool, error) {
	rid, err := parseUUID(cb.RunID)
	if err != nil {
		return false, err
	}
	tid, err := parseUUID(cb.TenantID)
	if err != nil {
		return false, err
	}
	n, err := s.q.FailDagCallbackNotStarted(ctx, queries.FailDagCallbackNotStartedParams{
		TenantID: tid, DagRunID: rid, TryNumber: toInt32(cb.TryNumber), Reason: reason,
	})
	if err != nil {
		return false, fmt.Errorf("failing a callback past its start deadline: %w", err)
	}
	return n > 0, nil
}

// parkDagCallback parks the run's callback attempt inside a transaction that
// re-opens the run (ADR 0113, section 7).
func parkDagCallback(ctx context.Context, q *queries.Queries, run queries.DagRun) error {
	if _, err := q.ParkDagCallback(ctx, queries.ParkDagCallbackParams{TenantID: run.TenantID, DagRunID: run.ID}); err != nil {
		return fmt.Errorf("parking the run's callback attempt: %w", err)
	}
	return nil
}

// relevantTaskInstance is the task instance a DAG-level callback's context is
// built from (ADR 0113, section 4), as the runtime reads it from
// LEOFLOW_DAG_CALLBACK_TI.
type relevantTaskInstance struct {
	TaskID    string `json:"task_id"`
	MapIndex  int    `json:"map_index"`
	TryNumber int    `json:"try_number"`
	MaxTries  int    `json:"max_tries"`
	State     string `json:"state"`
	StartDate string `json:"start_date,omitempty"`
	EndDate   string `json:"end_date,omitempty"`
}

// dagCallbackSpec is the agent-facing spec of a run's callback attempt (ADR
// 0113, section 2): the callback kind the settle claimed, the relevant task
// instance and its params, every task of the DAG as a readable XCom source,
// the callback's secret scope and timeout, and a single try. The kind is the
// one recorded on the attempt when the settle claimed it, never the run's
// state now: a user's mark after the settle does not change which callable
// runs. A run with no live callback attempt, or whose version does not
// declare the claimed callback, has none: the attempt fails with that reason.
func (s *ExecutionStore) dagCallbackSpec(ctx context.Context, run queries.DagRun, task domain.TaskSpec, spec domain.DAGSpec) (agentrpc.TaskSpec, error) {
	kind, err := s.q.DagCallbackKind(ctx, queries.DagCallbackKindParams{TenantID: run.TenantID, DagRunID: run.ID})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return agentrpc.TaskSpec{}, fmt.Errorf("reading the claimed callback: %w", err)
	}
	tiState := relevantStateOf(kind)
	if tiState == "" || !spec.DeclaresCallback(kind) {
		return agentrpc.TaskSpec{}, domain.Safef(domain.ErrNotFound,
			"run %q has no DAG callback to run", uuidToString(run.ID))
	}
	rel, relTask, found, err := s.relevantTask(ctx, run, tiState, spec)
	if err != nil {
		return agentrpc.TaskSpec{}, err
	}
	var tiJSON, paramsJSON string
	if found {
		b, merr := json.Marshal(rel)
		if merr != nil {
			return agentrpc.TaskSpec{}, fmt.Errorf("encoding the relevant task instance: %w", merr)
		}
		tiJSON = string(b)
		params, perr := spec.RunParams(relTask, json.RawMessage(run.Conf))
		if perr != nil {
			return agentrpc.TaskSpec{}, fmt.Errorf("resolving the relevant task's params: %w", perr)
		}
		if len(params) > 0 {
			paramsJSON = string(params)
		}
	}
	logicalDate, intervalStart, intervalEnd := runDates(run)
	ids := make([]string, 0, len(spec.Tasks))
	for _, t := range spec.Tasks {
		ids = append(ids, t.TaskID)
	}
	return agentrpc.TaskSpec{
		Operator:            string(domain.TaskTypeDagCallback),
		Entrypoint:          task.Entrypoint,
		DagVersion:          spec.DagVersion,
		TimeoutSeconds:      spec.CallbackTimeoutSeconds(),
		LogicalDate:         logicalDate,
		XComAncestors:       ids,
		DataIntervalStart:   intervalStart,
		DataIntervalEnd:     intervalEnd,
		ParamsJSON:          paramsJSON,
		RunConfJSON:         runConfJSON(run.Conf),
		RunType:             taskSDKRunType(run.Trigger),
		RunStartDate:        rfc3339OrEmpty(run.StartedAt),
		RunAfter:            intervalEnd,
		RunState:            string(run.State),
		RunEndDate:          rfc3339OrEmpty(run.EndedAt),
		AirflowRunID:        run.RunID,
		Owner:               spec.Owner,
		MaxTries:            1,
		DeclaredVariables:   declaredVariables(task, spec),
		DeclaredConnections: declaredConnections(task, spec),
		// The version's declared-only gates (domain.SecretUseGate) hold the
		// callback to its declared names, as they hold every task of it.
		VariablesDeclaredOnly:   spec.VariablesDeclaredOnly,
		ConnectionsDeclaredOnly: spec.ConnectionsDeclaredOnly,
		DagCallback:             kind,
		DagCallbackTIJSON:       tiJSON,
	}, nil
}

// relevantStateOf is the state of the task instance the context of a kind
// callback is built from; "" for a kind that is not a DAG callback.
func relevantStateOf(kind string) queries.TaskState {
	switch kind {
	case domain.DagCallbackOnFailure:
		return queries.TaskStateFailed
	case domain.DagCallbackOnSuccess:
		return queries.TaskStateSuccess
	}
	return ""
}

// relevantTask reads the run's relevant task instance in tiState and its task
// spec; found is false when the run has none, or its task left the version.
func (s *ExecutionStore) relevantTask(ctx context.Context, run queries.DagRun, tiState queries.TaskState, spec domain.DAGSpec) (relevantTaskInstance, domain.TaskSpec, bool, error) {
	row, err := s.q.RelevantTaskInstance(ctx, queries.RelevantTaskInstanceParams{
		TenantID: run.TenantID, DagRunID: run.ID, State: tiState,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return relevantTaskInstance{}, domain.TaskSpec{}, false, nil
	}
	if err != nil {
		return relevantTaskInstance{}, domain.TaskSpec{}, false, fmt.Errorf("reading the relevant task instance: %w", err)
	}
	for _, t := range spec.Tasks {
		if t.TaskID == row.TaskID {
			return relevantTaskInstance{
				TaskID: row.TaskID, MapIndex: int(row.MapIndex), TryNumber: int(row.TryNumber),
				MaxTries: int(row.MaxTries), State: string(row.State),
				StartDate: rfc3339OrEmpty(row.StartedAt), EndDate: rfc3339OrEmpty(row.EndedAt),
			}, t, true, nil
		}
	}
	return relevantTaskInstance{}, domain.TaskSpec{}, false, nil
}

// ListDagCallbackTries lists every try of the run's callback attempt, oldest
// first, inside the tenant (ADR 0113, section 3); none when the run has no
// callback attempt, and domain.ErrNotFound when the tenant has no such run.
func (r *Repository) ListDagCallbackTries(ctx context.Context, tenant, dagID, runID string) ([]domain.DagCallbackTry, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, err
	}
	run, err := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: runID})
	if err != nil {
		return nil, mapNotFound(err)
	}
	rows, err := r.q.ListDagCallbackTries(ctx, queries.ListDagCallbackTriesParams{TenantID: run.TenantID, DagRunID: run.ID})
	if err != nil {
		return nil, fmt.Errorf("listing the run's callback tries: %w", err)
	}
	out := make([]domain.DagCallbackTry, 0, len(rows))
	for _, row := range rows {
		try := domain.DagCallbackTry{
			TryNumber: int(row.TryNumber), MaxTries: int(row.MaxTries),
			State: domain.TaskState(row.State), Kind: callbackKindOf(row.Kind),
			ScheduledAt: timePtr(row.ScheduledAt), QueuedAt: timePtr(row.QueuedAt),
			StartedAt: timePtr(row.StartedAt), EndedAt: timePtr(row.EndedAt),
			DurationSeconds: row.DurationSeconds,
		}
		if row.ErrorMessage != nil {
			try.ErrorMessage = *row.ErrorMessage
		}
		out = append(out, try)
	}
	return out, nil
}

// callbackKindOf is the callback kind an attempt's operator records, "" for
// anything else.
func callbackKindOf(operator string) string {
	if relevantStateOf(operator) == "" {
		return ""
	}
	return operator
}
