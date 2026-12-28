-- name: ListTenantXComEntries :many
-- The live XCom entries of the tenant's active DAGs (keys and metadata, no
-- values) for the XComs page (GET /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries):
-- each of dag, run and task is either a name or NULL for every one, with
-- Airflow's key and pattern filters, in Airflow's default order.
SELECT x.key AS key, x.created_at AS created_at, x.task_id AS task_id,
       dr.run_id AS run_name, dr.logical_date AS run_logical_date,
       d.dag_id AS dag_name
FROM xcom_index x
JOIN dag_runs dr ON dr.id = x.dag_run_id
JOIN dags d ON d.id = dr.dag_id
WHERE x.tenant_id = sqlc.arg(tenant_id) AND dr.tenant_id = sqlc.arg(tenant_id) AND d.is_active
  AND x.expires_at > now()
  AND (sqlc.narg('dag_id')::text IS NULL OR d.dag_id = sqlc.narg('dag_id'))
  AND (sqlc.narg('run_id')::text IS NULL OR dr.run_id = sqlc.narg('run_id'))
  AND (sqlc.narg('task_id')::text IS NULL OR x.task_id = sqlc.narg('task_id'))
  AND (sqlc.narg('xcom_key')::text IS NULL OR x.key = sqlc.narg('xcom_key'))
  AND (sqlc.narg('key_pattern')::text IS NULL OR x.key ILIKE '%' || sqlc.narg('key_pattern') || '%')
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR d.dag_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('run_id_pattern')::text IS NULL OR dr.run_id ILIKE '%' || sqlc.narg('run_id_pattern') || '%')
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR x.task_id ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
ORDER BY d.dag_id, x.task_id, dr.run_id, x.key
LIMIT sqlc.arg(row_limit) OFFSET sqlc.arg(row_offset);

-- name: CountTenantXComEntries :one
SELECT count(*)
FROM xcom_index x
JOIN dag_runs dr ON dr.id = x.dag_run_id
JOIN dags d ON d.id = dr.dag_id
WHERE x.tenant_id = sqlc.arg(tenant_id) AND dr.tenant_id = sqlc.arg(tenant_id) AND d.is_active
  AND x.expires_at > now()
  AND (sqlc.narg('dag_id')::text IS NULL OR d.dag_id = sqlc.narg('dag_id'))
  AND (sqlc.narg('run_id')::text IS NULL OR dr.run_id = sqlc.narg('run_id'))
  AND (sqlc.narg('task_id')::text IS NULL OR x.task_id = sqlc.narg('task_id'))
  AND (sqlc.narg('xcom_key')::text IS NULL OR x.key = sqlc.narg('xcom_key'))
  AND (sqlc.narg('key_pattern')::text IS NULL OR x.key ILIKE '%' || sqlc.narg('key_pattern') || '%')
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR d.dag_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('run_id_pattern')::text IS NULL OR dr.run_id ILIKE '%' || sqlc.narg('run_id_pattern') || '%')
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR x.task_id ILIKE '%' || sqlc.narg('task_id_pattern') || '%');
