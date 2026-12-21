-- name: GetTaskState :one
-- Reads one unexpired key of the task instance (dag_run_id, task_id) in the
-- tenant. Any attempt of the task instance may read.
SELECT s.value, s.updated_at, s.expires_at
FROM task_state_store s
JOIN task_instances ti ON ti.id = s.task_instance_id
WHERE ti.tenant_id = sqlc.arg(tenant_id) AND ti.dag_run_id = sqlc.arg(dag_run_id)
  AND ti.task_id = sqlc.arg(task_id) AND s.key = sqlc.arg(key)
  AND (s.expires_at IS NULL OR s.expires_at > now());

-- name: SetTaskStateIfLive :execrows
-- Writes one key for the attempt the credential names, only while that
-- attempt is live: the predicate of IsTaskInstanceLive, so a reaped or
-- superseded attempt cannot leave state for the next try (ADR 0051). A task
-- instance holds at most max_keys live keys: a new key past it writes
-- nothing. Zero rows means not live or full; the caller tells them apart.
INSERT INTO task_state_store (tenant_id, task_instance_id, key, value, updated_at, expires_at)
SELECT ti.tenant_id, ti.id, sqlc.arg(key), sqlc.arg(value)::jsonb, now(), sqlc.narg(expires_at)::timestamptz
FROM task_instances ti
WHERE ti.tenant_id = sqlc.arg(tenant_id) AND ti.dag_run_id = sqlc.arg(dag_run_id)
  AND ti.task_id = sqlc.arg(task_id) AND ti.try_number = sqlc.arg(try_number)
  AND (sqlc.narg(attempt_epoch)::int IS NULL OR ti.attempt_epoch = sqlc.narg(attempt_epoch)::int)
  AND (ti.state IN ('queued', 'running')
       OR (ti.state = 'scheduled' AND sqlc.narg(attempt_epoch)::int IS NOT NULL))
  AND (EXISTS (SELECT 1 FROM task_state_store o WHERE o.task_instance_id = ti.id AND o.key = sqlc.arg(key))
       OR (SELECT count(*) FROM task_state_store o
           WHERE o.task_instance_id = ti.id AND (o.expires_at IS NULL OR o.expires_at > now()))
          < sqlc.arg(max_keys)::int)
ON CONFLICT (task_instance_id, key)
DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at, expires_at = EXCLUDED.expires_at;

-- name: DeleteTaskStateKeyIfLive :execrows
-- Deletes one key for the live attempt the credential names.
DELETE FROM task_state_store s
USING task_instances ti
WHERE ti.id = s.task_instance_id AND s.key = sqlc.arg(key)
  AND ti.tenant_id = sqlc.arg(tenant_id) AND ti.dag_run_id = sqlc.arg(dag_run_id)
  AND ti.task_id = sqlc.arg(task_id) AND ti.try_number = sqlc.arg(try_number)
  AND (sqlc.narg(attempt_epoch)::int IS NULL OR ti.attempt_epoch = sqlc.narg(attempt_epoch)::int)
  AND (ti.state IN ('queued', 'running')
       OR (ti.state = 'scheduled' AND sqlc.narg(attempt_epoch)::int IS NOT NULL));

-- name: ClearTaskStateIfLive :execrows
-- Deletes every key for the live attempt the credential names.
DELETE FROM task_state_store s
USING task_instances ti
WHERE ti.id = s.task_instance_id
  AND ti.tenant_id = sqlc.arg(tenant_id) AND ti.dag_run_id = sqlc.arg(dag_run_id)
  AND ti.task_id = sqlc.arg(task_id) AND ti.try_number = sqlc.arg(try_number)
  AND (sqlc.narg(attempt_epoch)::int IS NULL OR ti.attempt_epoch = sqlc.narg(attempt_epoch)::int)
  AND (ti.state IN ('queued', 'running')
       OR (ti.state = 'scheduled' AND sqlc.narg(attempt_epoch)::int IS NOT NULL));

-- name: DeleteTaskStateForTasks :exec
-- Wipes the state of the task instances a clear is resetting, in the clear's
-- transaction, as Airflow does (ADR 0123).
DELETE FROM task_state_store s
USING task_instances ti
WHERE ti.id = s.task_instance_id
  AND ti.tenant_id = sqlc.arg(tenant_id) AND ti.dag_run_id = sqlc.arg(dag_run_id)
  AND ti.task_id = ANY(sqlc.arg(task_ids)::text[]);

-- name: ListTaskState :many
-- Every unexpired key of a task instance, for the REST API, by the names the
-- API carries (tenant, DAG, run, task).
SELECT s.key, s.value, s.updated_at, s.expires_at
FROM task_state_store s
JOIN task_instances ti ON ti.id = s.task_instance_id
JOIN dag_runs dr ON dr.id = ti.dag_run_id
JOIN dags d ON d.id = dr.dag_id
JOIN tenants t ON t.id = d.tenant_id
WHERE t.name = sqlc.arg(tenant) AND d.dag_id = sqlc.arg(dag_id) AND dr.run_id = sqlc.arg(run_id)
  AND ti.task_id = sqlc.arg(task_id)
  AND dr.tenant_id = t.id AND ti.tenant_id = t.id AND s.tenant_id = t.id
  AND (s.expires_at IS NULL OR s.expires_at > now())
ORDER BY s.key;

-- name: DeleteTaskStateByName :execrows
-- Deletes one key of a task instance, or every key when key is NULL, for the
-- REST API.
DELETE FROM task_state_store s
USING task_instances ti, dag_runs dr, dags d, tenants t
WHERE ti.id = s.task_instance_id AND dr.id = ti.dag_run_id AND d.id = dr.dag_id AND t.id = d.tenant_id
  AND t.name = sqlc.arg(tenant) AND d.dag_id = sqlc.arg(dag_id) AND dr.run_id = sqlc.arg(run_id)
  AND ti.task_id = sqlc.arg(task_id)
  AND dr.tenant_id = t.id AND ti.tenant_id = t.id AND s.tenant_id = t.id
  AND (sqlc.narg(key)::text IS NULL OR s.key = sqlc.narg(key)::text);

-- name: DeleteExpiredTaskState :execrows
-- The cleanup's sweep of keys past their retention.
DELETE FROM task_state_store WHERE expires_at IS NOT NULL AND expires_at <= now();
