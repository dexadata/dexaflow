-- name: CreateTriggeredDagRun :one
-- A run created by a trigger_dag_run task (ADR 0103 item 4, #2343): queued and
-- manual like an API trigger, plus the task that created it. The data
-- interval is the logical date at both ends, as in CreateDagRun.
INSERT INTO dag_runs (tenant_id, dag_id, dag_version_id, run_id, logical_date, data_interval_start, data_interval_end,
                      state, trigger, conf, triggered_by_run_id, triggered_by_task_id, triggered_by_epoch)
VALUES (sqlc.arg(tenant_id), sqlc.arg(dag_id), sqlc.arg(dag_version_id), sqlc.arg(run_id),
        sqlc.arg(logical_date), sqlc.arg(logical_date), sqlc.arg(logical_date),
        'queued', 'manual', sqlc.arg(conf), sqlc.arg(triggered_by_run_id), sqlc.arg(triggered_by_task_id),
        sqlc.arg(triggered_by_epoch))
RETURNING *;

-- name: ClaimTriggeredDagRun :exec
-- Records that the task's attempt epoch now owns the run: after a reset, or
-- when a new attempt of the same task reuses the run it created before.
UPDATE dag_runs
SET triggered_by_run_id = sqlc.arg(triggered_by_run_id),
    triggered_by_task_id = sqlc.arg(triggered_by_task_id),
    triggered_by_epoch = sqlc.arg(triggered_by_epoch)
WHERE id = sqlc.arg(id) AND tenant_id = sqlc.arg(tenant_id);

-- name: TriggerSourceTask :one
-- The trigger_dag_run task as it is now: its attempt epoch fences the writes
-- that follow, and only a deferred task triggers anything.
SELECT ti.attempt_epoch, ti.state::text AS state, r.logical_date
FROM task_instances ti
JOIN dag_runs r ON r.id = ti.dag_run_id
WHERE ti.dag_run_id = sqlc.arg(dag_run_id) AND ti.task_id = sqlc.arg(task_id)
  AND r.tenant_id = sqlc.arg(tenant_id);
