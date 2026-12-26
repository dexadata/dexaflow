-- UI panels that read across runs or across DAGs (#1929): the calendar tab,
-- the cross-DAG run list (GET /api/v2/dags/~/dagRuns) and a DAG's task
-- instances across runs (GET /api/v2/dags/{dag_id}/dagRuns/~/taskInstances).

-- name: CalendarDagRuns :many
-- A DAG's runs counted by state and by day or hour of their logical date, in
-- UTC, for the calendar tab, newest first so a cut keeps the recent part.
-- The range bounds are optional; the DAG index on (dag_id, logical_date)
-- serves it.
SELECT date_trunc(sqlc.arg(granularity)::text, r.logical_date, 'UTC')::timestamptz AS bucket,
       r.state::text AS state,
       count(*) AS runs
FROM dag_runs r
WHERE r.tenant_id = sqlc.arg(tenant_id) AND r.dag_id = sqlc.arg(dag_id)
  AND (sqlc.narg('logical_date_gte')::timestamptz IS NULL OR r.logical_date >= sqlc.narg('logical_date_gte'))
  AND (sqlc.narg('logical_date_gt')::timestamptz IS NULL OR r.logical_date > sqlc.narg('logical_date_gt'))
  AND (sqlc.narg('logical_date_lte')::timestamptz IS NULL OR r.logical_date <= sqlc.narg('logical_date_lte'))
  AND (sqlc.narg('logical_date_lt')::timestamptz IS NULL OR r.logical_date < sqlc.narg('logical_date_lt'))
GROUP BY 1, 2
ORDER BY 1 DESC, 2 DESC
LIMIT sqlc.arg(row_limit);

-- name: ListTenantDagRunsFiltered :many
-- The tenant's runs of every active DAG, newest logical date first, with the
-- filters of the per-DAG list plus a DAG id pattern and a logical date range
-- (Dexaflow's run_after is the logical date).
SELECT sqlc.embed(r), v.version AS dag_version_label, d.dag_id AS dag_name
FROM dag_runs r
JOIN dags d ON d.id = r.dag_id
LEFT JOIN dag_versions v ON v.id = r.dag_version_id
WHERE r.tenant_id = sqlc.arg(tenant_id) AND d.is_active
  AND (cardinality(sqlc.arg(states)::text[]) = 0 OR r.state::text = ANY(sqlc.arg(states)::text[]))
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR d.dag_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('run_id_pattern')::text IS NULL OR r.run_id ILIKE '%' || sqlc.narg('run_id_pattern') || '%')
  AND (sqlc.narg('run_id_prefix_pattern')::text IS NULL OR r.run_id ILIKE sqlc.narg('run_id_prefix_pattern') || '%')
  AND (sqlc.narg('run_type')::text IS NULL OR r.trigger::text = sqlc.narg('run_type'))
  AND (sqlc.narg('start_date_gte')::timestamptz IS NULL OR r.started_at >= sqlc.narg('start_date_gte'))
  AND (sqlc.narg('start_date_lte')::timestamptz IS NULL OR r.started_at <= sqlc.narg('start_date_lte'))
  AND (sqlc.narg('end_date_gte')::timestamptz IS NULL OR r.ended_at >= sqlc.narg('end_date_gte'))
  AND (sqlc.narg('end_date_lte')::timestamptz IS NULL OR r.ended_at <= sqlc.narg('end_date_lte'))
  AND (sqlc.narg('logical_date_gte')::timestamptz IS NULL OR r.logical_date >= sqlc.narg('logical_date_gte'))
  AND (sqlc.narg('logical_date_lte')::timestamptz IS NULL OR r.logical_date <= sqlc.narg('logical_date_lte'))
ORDER BY r.logical_date DESC, d.dag_id, r.run_id DESC
LIMIT sqlc.arg(row_limit) OFFSET sqlc.arg(row_offset);

-- name: CountTenantDagRunsFiltered :one
SELECT count(*)
FROM dag_runs r
JOIN dags d ON d.id = r.dag_id
WHERE r.tenant_id = sqlc.arg(tenant_id) AND d.is_active
  AND (cardinality(sqlc.arg(states)::text[]) = 0 OR r.state::text = ANY(sqlc.arg(states)::text[]))
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR d.dag_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('run_id_pattern')::text IS NULL OR r.run_id ILIKE '%' || sqlc.narg('run_id_pattern') || '%')
  AND (sqlc.narg('run_id_prefix_pattern')::text IS NULL OR r.run_id ILIKE sqlc.narg('run_id_prefix_pattern') || '%')
  AND (sqlc.narg('run_type')::text IS NULL OR r.trigger::text = sqlc.narg('run_type'))
  AND (sqlc.narg('start_date_gte')::timestamptz IS NULL OR r.started_at >= sqlc.narg('start_date_gte'))
  AND (sqlc.narg('start_date_lte')::timestamptz IS NULL OR r.started_at <= sqlc.narg('start_date_lte'))
  AND (sqlc.narg('end_date_gte')::timestamptz IS NULL OR r.ended_at >= sqlc.narg('end_date_gte'))
  AND (sqlc.narg('end_date_lte')::timestamptz IS NULL OR r.ended_at <= sqlc.narg('end_date_lte'))
  AND (sqlc.narg('logical_date_gte')::timestamptz IS NULL OR r.logical_date >= sqlc.narg('logical_date_gte'))
  AND (sqlc.narg('logical_date_lte')::timestamptz IS NULL OR r.logical_date <= sqlc.narg('logical_date_lte'));

-- name: ListDagTaskInstancesAcrossRuns :many
-- One DAG's task instances across its runs, newest run first, for the
-- overview's failed tasks: the same state, task id and pool filters as the
-- per-run list, plus the run's logical date range.
SELECT sqlc.embed(ti), r.run_id AS run_name, r.logical_date AS run_logical_date, v.version AS dag_version_label
FROM task_instances ti
JOIN dag_runs r ON r.id = ti.dag_run_id
LEFT JOIN dag_versions v ON v.id = r.dag_version_id
WHERE r.tenant_id = sqlc.arg(tenant_id) AND r.dag_id = sqlc.arg(dag_id) AND ti.type = 'task'
  AND (cardinality(sqlc.arg(states)::text[]) = 0 OR ti.state::text = ANY(sqlc.arg(states)::text[]))
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR ti.task_id ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
  AND (sqlc.narg('task_id_prefix_pattern')::text IS NULL OR ti.task_id ILIKE sqlc.narg('task_id_prefix_pattern') || '%')
  AND (sqlc.narg('pool')::text IS NULL OR ti.pool = sqlc.narg('pool'))
  AND (sqlc.narg('logical_date_gte')::timestamptz IS NULL OR r.logical_date >= sqlc.narg('logical_date_gte'))
  AND (sqlc.narg('logical_date_lte')::timestamptz IS NULL OR r.logical_date <= sqlc.narg('logical_date_lte'))
ORDER BY r.logical_date DESC, r.run_id DESC, ti.task_id, ti.map_index
LIMIT sqlc.arg(row_limit) OFFSET sqlc.arg(row_offset);

-- name: CountDagTaskInstancesAcrossRuns :one
SELECT count(*)
FROM task_instances ti
JOIN dag_runs r ON r.id = ti.dag_run_id
WHERE r.tenant_id = sqlc.arg(tenant_id) AND r.dag_id = sqlc.arg(dag_id) AND ti.type = 'task'
  AND (cardinality(sqlc.arg(states)::text[]) = 0 OR ti.state::text = ANY(sqlc.arg(states)::text[]))
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR ti.task_id ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
  AND (sqlc.narg('task_id_prefix_pattern')::text IS NULL OR ti.task_id ILIKE sqlc.narg('task_id_prefix_pattern') || '%')
  AND (sqlc.narg('pool')::text IS NULL OR ti.pool = sqlc.narg('pool'))
  AND (sqlc.narg('logical_date_gte')::timestamptz IS NULL OR r.logical_date >= sqlc.narg('logical_date_gte'))
  AND (sqlc.narg('logical_date_lte')::timestamptz IS NULL OR r.logical_date <= sqlc.narg('logical_date_lte'));

-- name: ListTenantTaskInstancesAcrossRuns :many
-- The task instances of every active DAG of the tenant across their runs,
-- newest run first, for the cross-DAG Task Instances page and the home
-- dashboard's task counts (GET /api/v2/dags/~/dagRuns/~/taskInstances): the
-- filters of the per-DAG list plus a DAG id pattern.
SELECT sqlc.embed(ti), r.run_id AS run_name, r.logical_date AS run_logical_date,
       v.version AS dag_version_label, d.dag_id AS dag_name
FROM task_instances ti
JOIN dag_runs r ON r.id = ti.dag_run_id
JOIN dags d ON d.id = r.dag_id
LEFT JOIN dag_versions v ON v.id = r.dag_version_id
WHERE r.tenant_id = sqlc.arg(tenant_id) AND ti.tenant_id = sqlc.arg(tenant_id) AND d.is_active AND ti.type = 'task'
  AND (cardinality(sqlc.arg(states)::text[]) = 0 OR ti.state::text = ANY(sqlc.arg(states)::text[]))
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR d.dag_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR ti.task_id ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
  AND (sqlc.narg('task_id_prefix_pattern')::text IS NULL OR ti.task_id ILIKE sqlc.narg('task_id_prefix_pattern') || '%')
  AND (sqlc.narg('pool')::text IS NULL OR ti.pool = sqlc.narg('pool'))
  AND (sqlc.narg('logical_date_gte')::timestamptz IS NULL OR r.logical_date >= sqlc.narg('logical_date_gte'))
  AND (sqlc.narg('logical_date_lte')::timestamptz IS NULL OR r.logical_date <= sqlc.narg('logical_date_lte'))
ORDER BY r.logical_date DESC, d.dag_id, r.run_id DESC, ti.task_id, ti.map_index
LIMIT sqlc.arg(row_limit) OFFSET sqlc.arg(row_offset);

-- name: CountTenantTaskInstancesAcrossRuns :one
SELECT count(*)
FROM task_instances ti
JOIN dag_runs r ON r.id = ti.dag_run_id
JOIN dags d ON d.id = r.dag_id
WHERE r.tenant_id = sqlc.arg(tenant_id) AND ti.tenant_id = sqlc.arg(tenant_id) AND d.is_active AND ti.type = 'task'
  AND (cardinality(sqlc.arg(states)::text[]) = 0 OR ti.state::text = ANY(sqlc.arg(states)::text[]))
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR d.dag_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR ti.task_id ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
  AND (sqlc.narg('task_id_prefix_pattern')::text IS NULL OR ti.task_id ILIKE sqlc.narg('task_id_prefix_pattern') || '%')
  AND (sqlc.narg('pool')::text IS NULL OR ti.pool = sqlc.narg('pool'))
  AND (sqlc.narg('logical_date_gte')::timestamptz IS NULL OR r.logical_date >= sqlc.narg('logical_date_gte'))
  AND (sqlc.narg('logical_date_lte')::timestamptz IS NULL OR r.logical_date <= sqlc.narg('logical_date_lte'));
