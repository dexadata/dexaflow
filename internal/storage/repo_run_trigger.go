package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

var _ scheduler.RunTriggerer = (*Repository)(nil)

// TriggerRunFromTask creates, finds or resets the run a trigger_dag_run task
// asks for (ADR 0103 item 4, #2343). The target DAG is looked up in the
// source task's tenant only, so a DAG of another tenant is a missing one. The
// creation goes through the tenant's daily run limit and suspension like an
// API trigger, and is idempotent on the run id: a retry, or a new leader,
// finds the run it created (TriggerExisting) instead of a second one.
//
// A run with the id that the task did not create is a conflict (or a skip),
// unless reset_dag_run asks to clear it. A run this task created in an
// earlier attempt (a retry or a clear of the task) is cleared with
// reset_dag_run and reused without it. The task's attempt epoch is recorded
// on the run, so a second look within the same attempt never resets it again.
func (r *Repository) TriggerRunFromTask(ctx context.Context, req scheduler.TriggerRequest) (scheduler.TriggerOutcome, error) {
	owner, dag, out, err := r.triggerTarget(ctx, req)
	if err != nil || out.Result != "" {
		return out, err
	}
	// Two passes at most: a run created between the read and the insert (by
	// another caller) is read again and judged like any existing run.
	for range 2 {
		existing, gerr := r.q.GetDagRun(ctx, queries.GetDagRunParams{TenantID: dag.TenantID, DagID: dag.ID, RunID: req.RunID})
		switch {
		case gerr == nil:
			return r.triggerExisting(ctx, dag, existing, owner, req, out)
		case !errors.Is(mapNotFound(gerr), domain.ErrNotFound):
			return out, fmt.Errorf("reading the run to trigger: %w", gerr)
		}
		created, cerr := r.createTriggeredRun(ctx, dag, owner, req)
		if errors.Is(cerr, domain.ErrConflict) {
			continue
		}
		if errors.Is(cerr, domain.ErrLimitExceeded) || errors.Is(cerr, domain.ErrTenantSuspended) {
			// A verdict, not an outage: the task fails with it instead of
			// asking again every tick.
			out.Result, out.Reason = scheduler.TriggerRefused, domain.ClientMessageOr(cerr, "the tenant's limits refused it")
			return out, nil
		}
		if cerr != nil {
			return out, cerr
		}
		r.auditTrigger(ctx, dag, req, "dagrun.operator.trigger")
		out.Result, out.RunState = scheduler.TriggerCreated, domain.DagRunState(created.State)
		return out, nil
	}
	return out, fmt.Errorf("creating run %s of %s: %w", req.RunID, req.DagID, domain.ErrConflict)
}

// triggerTarget reads the source task and the target DAG. A result set in out
// ends the trigger there: the task is no longer deferred (stale), the DAG is
// missing in the tenant, or it is paused and the task fails on that.
func (r *Repository) triggerTarget(ctx context.Context, req scheduler.TriggerRequest) (triggerOwner, queries.Dag, scheduler.TriggerOutcome, error) {
	var out scheduler.TriggerOutcome
	tid, err := parseUUID(req.TenantID)
	if err != nil {
		return triggerOwner{}, queries.Dag{}, out, err
	}
	src, err := parseUUID(req.SourceRunID)
	if err != nil {
		return triggerOwner{}, queries.Dag{}, out, err
	}
	task, err := r.q.TriggerSourceTask(ctx, queries.TriggerSourceTaskParams{DagRunID: src, TaskID: req.SourceTaskID, TenantID: tid})
	if err != nil {
		if errors.Is(mapNotFound(err), domain.ErrNotFound) {
			out.Result = scheduler.TriggerStale
			return triggerOwner{}, queries.Dag{}, out, nil
		}
		return triggerOwner{}, queries.Dag{}, out, fmt.Errorf("reading the trigger task: %w", err)
	}
	out.Epoch = task.AttemptEpoch
	owner := triggerOwner{run: src, task: req.SourceTaskID, epoch: task.AttemptEpoch}
	if task.State != string(domain.TaskStateDeferred) {
		out.Result = scheduler.TriggerStale
		return owner, queries.Dag{}, out, nil
	}
	dag, err := r.q.GetDagByDagID(ctx, queries.GetDagByDagIDParams{TenantID: tid, DagID: req.DagID})
	switch {
	case err != nil && errors.Is(mapNotFound(err), domain.ErrNotFound):
		out.Result = scheduler.TriggerMissing
	case err != nil:
		return owner, dag, out, fmt.Errorf("reading the DAG to trigger: %w", err)
	case !dag.IsActive || !dag.CurrentVersionID.Valid:
		out.Result = scheduler.TriggerMissing
	case dag.IsPaused && req.FailWhenPaused:
		out.Result = scheduler.TriggerPaused
	}
	return owner, dag, out, nil
}

// triggerOwner is the task attempt that creates or resets a run.
type triggerOwner struct {
	run   pgtype.UUID
	task  string
	epoch int32
}

func (o triggerOwner) created(run queries.DagRun) bool {
	return run.TriggeredByRunID == o.run && run.TriggeredByTaskID != nil && *run.TriggeredByTaskID == o.task
}

func (o triggerOwner) claim(run queries.DagRun) queries.ClaimTriggeredDagRunParams {
	return queries.ClaimTriggeredDagRunParams{TriggeredByRunID: o.run, TriggeredByTaskID: &o.task,
		TriggeredByEpoch: &o.epoch, ID: run.ID, TenantID: run.TenantID}
}

// triggerExisting judges a run that already has the id.
func (r *Repository) triggerExisting(ctx context.Context, dag queries.Dag, run queries.DagRun, owner triggerOwner, req scheduler.TriggerRequest, out scheduler.TriggerOutcome) (scheduler.TriggerOutcome, error) {
	ours := owner.created(run)
	sameAttempt := ours && run.TriggeredByEpoch != nil && *run.TriggeredByEpoch == owner.epoch
	switch {
	case sameAttempt:
		out.Result = scheduler.TriggerExisting
	case req.Reset:
		if err := r.resetTriggeredRun(ctx, dag, run, owner); err != nil {
			return out, err
		}
		r.auditTrigger(ctx, dag, req, "dagrun.operator.reset")
		out.Result, out.RunState = scheduler.TriggerReset, domain.DagRunStateQueued
		return out, nil
	case ours:
		// A new attempt of the task that created the run, without
		// reset_dag_run: it waits on that run again.
		if err := r.q.ClaimTriggeredDagRun(ctx, owner.claim(run)); err != nil {
			return out, fmt.Errorf("recording the trigger task's attempt: %w", err)
		}
		out.Result = scheduler.TriggerExisting
	case req.SkipWhenExists:
		out.Result = scheduler.TriggerSkip
		return out, nil
	default:
		out.Result = scheduler.TriggerConflict
		return out, nil
	}
	out.RunState = domain.DagRunState(run.State)
	return out, nil
}

// createTriggeredRun inserts the run at the DAG's current version, queued,
// charged to the tenant's daily limit. domain.ErrConflict means a run with
// the id appeared meanwhile.
func (r *Repository) createTriggeredRun(ctx context.Context, dag queries.Dag, owner triggerOwner, req scheduler.TriggerRequest) (queries.DagRun, error) {
	conf := []byte(req.Conf)
	if len(conf) == 0 || string(conf) == "null" {
		conf = []byte("{}")
	}
	var created queries.DagRun
	err := createRunWithinDailyLimit(ctx, r.q, r.pool, dag.TenantID, runCreation{
		insert: func(q *queries.Queries) (bool, error) {
			var ierr error
			created, ierr = q.CreateTriggeredDagRun(ctx, queries.CreateTriggeredDagRunParams{
				TenantID: dag.TenantID, DagID: dag.ID, DagVersionID: dag.CurrentVersionID, RunID: req.RunID,
				LogicalDate: pgtype.Timestamptz{Time: req.LogicalDate, Valid: true}, Conf: conf,
				TriggeredByRunID: owner.run, TriggeredByTaskID: &owner.task, TriggeredByEpoch: &owner.epoch,
			})
			if ierr != nil {
				return false, fmt.Errorf("creating the triggered run: %w", mapConflict(ierr))
			}
			return true, nil
		},
		exists: func(q *queries.Queries) (bool, error) {
			return q.DagRunExistsByDagID(ctx, queries.DagRunExistsByDagIDParams{TenantID: dag.TenantID, DagID: dag.DagID, RunID: req.RunID})
		},
		existsErr: fmt.Errorf("creating the triggered run: %w", domain.ErrConflict),
	})
	return created, err
}

// resetTriggeredRun clears every task of the run and re-opens it at the
// version it is pinned to, as Airflow's reset_dag_run does, and records the
// attempt that reset it, in one transaction.
func (r *Repository) resetTriggeredRun(ctx context.Context, dag queries.Dag, run queries.DagRun, owner triggerOwner) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning the reset tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	if _, err := r.clearInTx(ctx, qtx, dag, run, nil, false, domain.ClearOptions{ResetDagRun: true}); err != nil {
		return fmt.Errorf("clearing the triggered run: %w", err)
	}
	if err := qtx.ClaimTriggeredDagRun(ctx, owner.claim(run)); err != nil {
		return fmt.Errorf("recording the trigger task's attempt: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing the reset tx: %w", err)
	}
	return nil
}

// auditTrigger writes the audit entry of a run a task created or reset, on
// the target DAG's Audit Log tab, naming the source DAG, run and task. Best
// effort: the run is already written.
func (r *Repository) auditTrigger(ctx context.Context, dag queries.Dag, req scheduler.TriggerRequest, action string) {
	meta, err := json.Marshal(map[string]string{
		"run_id": req.RunID, "source_dag_id": req.SourceDagID, "source_run": req.SourceRunID, "source_task_id": req.SourceTaskID,
	})
	if err != nil {
		return
	}
	if err := r.q.CreateAuditLog(ctx, queries.CreateAuditLogParams{
		TenantID: dag.TenantID, Action: action, ResourceType: strPtr("dag"), ResourceID: strPtr(dag.DagID), Metadata: meta,
	}); err != nil {
		slog.Warn("could not audit a triggered run", "dag", dag.DagID, "run", req.RunID, "error", err)
	}
}
