package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/agentrpc"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// WaitingDagCallbacks lists up to limit callback attempts that wait to start
// (ADR 0113), oldest claim first, each with its version's start deadline and
// the synthetic spec the dispatcher launches. A version whose spec cannot be
// read keeps the default deadline and an empty spec, which the dispatcher
// refuses, so the attempt fails instead of waiting forever.
func (s *SchedulerStore) WaitingDagCallbacks(ctx context.Context, limit int) ([]scheduler.DagCallbackAttempt, error) {
	rows, err := s.q.ListWaitingDagCallbacks(ctx, toInt32(limit))
	if err != nil {
		return nil, fmt.Errorf("listing waiting callbacks: %w", err)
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
			Suspension:       domain.SuspensionMode(row.SuspensionMode),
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
// 0113, section 2): the callback kind the run's state calls for, the relevant
// task instance and its params, every task of the DAG as a readable XCom
// source, the callback's secret scope and timeout, and a single try. A run
// that is not settled, or whose version does not declare the callback its
// state calls for, has none: the attempt fails with that reason.
func (s *ExecutionStore) dagCallbackSpec(ctx context.Context, run queries.DagRun, task domain.TaskSpec, spec domain.DAGSpec) (agentrpc.TaskSpec, error) {
	kind, tiState := dagCallbackOfRun(run.State)
	if kind == "" || !spec.DeclaresCallback(kind) {
		return agentrpc.TaskSpec{}, domain.Safef(domain.ErrNotFound,
			"run %q in state %s has no DAG callback to run", uuidToString(run.ID), run.State)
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
		MaxTries:            1,
		DeclaredVariables:   declaredVariables(task, spec),
		DeclaredConnections: declaredConnections(task, spec),
		DagCallback:         kind,
		DagCallbackTIJSON:   tiJSON,
	}, nil
}

// dagCallbackOfRun is the callback a run settled in state calls for and the
// state of the task instance its context is built from; "" for a run that is
// not settled.
func dagCallbackOfRun(state queries.DagRunState) (kind string, tiState queries.TaskState) {
	switch state {
	case queries.DagRunStateFailed:
		return domain.DagCallbackOnFailure, queries.TaskStateFailed
	case queries.DagRunStateSuccess:
		return domain.DagCallbackOnSuccess, queries.TaskStateSuccess
	case queries.DagRunStateQueued, queries.DagRunStateRunning:
		return "", ""
	}
	return "", ""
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
