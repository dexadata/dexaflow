-- name: RecordXCom :exec
INSERT INTO xcom_index (tenant_id, dag_run_id, task_id, key, redis_key, size_bytes, content_type, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (dag_run_id, task_id, key) DO UPDATE SET
    redis_key = EXCLUDED.redis_key,
    size_bytes = EXCLUDED.size_bytes,
    content_type = EXCLUDED.content_type,
    created_at = now(),
    expires_at = EXCLUDED.expires_at;

-- name: GetXComEntry :one
SELECT redis_key, content_type, size_bytes, created_at
FROM xcom_index
WHERE tenant_id = $1 AND dag_run_id = $2 AND task_id = $3 AND key = $4 AND expires_at > now();

-- name: DeleteExpiredXComIndex :exec
DELETE FROM xcom_index WHERE expires_at <= now();

-- name: GetXComByNames :one
SELECT x.redis_key, x.content_type, x.size_bytes, x.created_at
FROM xcom_index x
JOIN dag_runs dr ON dr.id = x.dag_run_id
JOIN dags d ON d.id = dr.dag_id
JOIN tenants t ON t.id = d.tenant_id
WHERE t.name = $1 AND d.dag_id = $2 AND dr.run_id = $3 AND x.task_id = $4 AND x.key = $5
  AND dr.tenant_id = t.id AND x.tenant_id = t.id
  AND x.expires_at > now();

-- name: ListXComEntries :many
SELECT x.key AS key, x.created_at AS created_at
FROM xcom_index x
JOIN dag_runs dr ON dr.id = x.dag_run_id
JOIN dags d ON d.id = dr.dag_id
JOIN tenants t ON t.id = d.tenant_id
WHERE t.name = $1 AND d.dag_id = $2 AND dr.run_id = $3 AND x.task_id = $4
  AND dr.tenant_id = t.id AND x.tenant_id = t.id
  AND x.expires_at > now()
ORDER BY x.key;

-- name: DeleteXComIndexForTasks :many
-- Removes the XCom index rows of task instances a clear is resetting (#1131) and
-- returns their backend keys, so the stored values can be deleted too. XCom
-- carries no try number, so rows left behind would serve the cleared attempt's
-- values to the next attempt's downstream.
DELETE FROM xcom_index
WHERE tenant_id = sqlc.arg(tenant_id) AND dag_run_id = sqlc.arg(dag_run_id)
  AND task_id = ANY(sqlc.arg(task_ids)::text[])
RETURNING redis_key;

-- name: LockDagRunForDelete :one
-- Locks the run a delete is removing, before its XCom index rows, in the order
-- retention takes them (run, then children), so the two never deadlock, and an
-- XCom indexed meanwhile waits on the run instead of escaping the key list
-- (#2360).
SELECT id FROM dag_runs
WHERE tenant_id = sqlc.arg(tenant_id) AND dag_id = sqlc.arg(dag_id) AND run_id = sqlc.arg(run_id)
FOR UPDATE;

-- name: DeleteXComIndexOfRun :many
-- Removes the XCom index rows of one run a delete is removing and returns their
-- backend keys, so the stored values go with the run instead of waiting out
-- their TTL (#2360). The run's own delete would cascade the rows but lose the
-- keys.
DELETE FROM xcom_index
WHERE tenant_id = sqlc.arg(tenant_id) AND dag_run_id = sqlc.arg(dag_run_id)
RETURNING redis_key;

-- name: LockDagRunStateForTaskDelete :one
-- Locks the run a task instance delete removes a task instance from, in the
-- order a run delete takes it (run, then children), and reads its state: a
-- task instance is deleted only from a finished run (#2909).
SELECT id, state FROM dag_runs
WHERE tenant_id = sqlc.arg(tenant_id) AND dag_id = sqlc.arg(dag_id) AND run_id = sqlc.arg(run_id)
FOR UPDATE;

-- name: DeleteTaskInstanceOfRun :one
-- Deletes one task instance (one map index) of a run and returns the state it
-- had. Its history, state store and usage rows go with it by cascade. The DAG
-- callback attempt is no task instance of the DAG's and is never deleted here.
DELETE FROM task_instances
WHERE tenant_id = sqlc.arg(tenant_id) AND dag_run_id = sqlc.arg(dag_run_id)
  AND task_id = sqlc.arg(task_id) AND map_index = sqlc.arg(map_index) AND type = 'task'
RETURNING state;

-- name: CountTaskInstancesOfTask :one
-- The map indexes of one task a run still holds, so a delete removes the
-- task's XCom only with its last task instance (the XCom index has no map
-- index).
SELECT count(*) FROM task_instances
WHERE tenant_id = sqlc.arg(tenant_id) AND dag_run_id = sqlc.arg(dag_run_id)
  AND task_id = sqlc.arg(task_id) AND type = 'task';

-- name: ListXComKeysOfTasks :many
-- The state of each named task of one run, whether it started, and the live
-- XCom keys it stored,
-- one row per key (key NULL for a task that stored none), for the agent to
-- deliver an ancestor's keys to ti.xcom_pull (#3110). A mapped task has one
-- row per instance; XCom carries no map index.
SELECT ti.task_id AS task_id, ti.state::text AS state, (ti.started_at IS NOT NULL)::boolean AS started, x.key AS key
FROM task_instances ti
LEFT JOIN xcom_index x
  ON x.dag_run_id = ti.dag_run_id AND x.task_id = ti.task_id
 AND x.tenant_id = ti.tenant_id AND x.expires_at > now()
WHERE ti.tenant_id = $1 AND ti.dag_run_id = $2 AND ti.task_id = ANY(@task_ids::text[])
ORDER BY ti.task_id, x.key;
