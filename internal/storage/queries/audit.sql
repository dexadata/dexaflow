-- name: CreateAuditLog :exec
INSERT INTO audit_log (tenant_id, user_id, action, resource_type, resource_id, metadata)
VALUES ($1, $2, $3, $4, $5, COALESCE(sqlc.narg('metadata')::jsonb, '{}'::jsonb));

-- name: ListAuditLogs :many
-- The tenant's entries newest first, with the filters of Airflow's
-- GET /api/v2/eventLogs: run, task, try and map index come from the entry's
-- metadata; events is the event and its Airflow aliases, already expanded;
-- event_patterns are ILIKE patterns (the event pattern and its aliases).
SELECT a.id, a.action, a.resource_type, a.resource_id, a.metadata, a.occurred_at,
       COALESCE(u.email, '') AS owner
FROM audit_log a
LEFT JOIN users u ON u.id = a.user_id
WHERE a.tenant_id = $1
  AND (sqlc.narg('dag_id')::text IS NULL OR a.resource_id = sqlc.narg('dag_id'))
  AND (sqlc.narg('run_id')::text IS NULL OR a.metadata->>'run_id' = sqlc.narg('run_id'))
  AND (sqlc.narg('task_id')::text IS NULL OR a.metadata->>'task_id' = sqlc.narg('task_id'))
  AND (sqlc.narg('try_number')::text IS NULL OR a.metadata->>'try_number' = sqlc.narg('try_number'))
  AND (sqlc.narg('map_index')::text IS NULL OR COALESCE(a.metadata->>'map_index', '-1') = sqlc.narg('map_index'))
  AND (sqlc.narg('owner')::text IS NULL OR u.email = sqlc.narg('owner'))
  AND (cardinality(sqlc.arg(events)::text[]) = 0 OR a.action = ANY(sqlc.arg(events)::text[]))
  AND (cardinality(sqlc.arg(included_events)::text[]) = 0 OR a.action = ANY(sqlc.arg(included_events)::text[]))
  AND NOT (a.action = ANY(sqlc.arg(excluded_events)::text[]))
  AND (sqlc.narg('before')::timestamptz IS NULL OR a.occurred_at < sqlc.narg('before'))
  AND (sqlc.narg('after')::timestamptz IS NULL OR a.occurred_at > sqlc.narg('after'))
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR a.resource_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('run_id_pattern')::text IS NULL OR a.metadata->>'run_id' ILIKE '%' || sqlc.narg('run_id_pattern') || '%')
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR a.metadata->>'task_id' ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
  AND (sqlc.narg('owner_pattern')::text IS NULL OR u.email ILIKE '%' || sqlc.narg('owner_pattern') || '%')
  AND (cardinality(sqlc.arg(event_patterns)::text[]) = 0 OR a.action ILIKE ANY(sqlc.arg(event_patterns)::text[]))
  AND (sqlc.narg('dag_id_prefix')::text IS NULL OR a.resource_id LIKE sqlc.narg('dag_id_prefix') || '%')
  AND (sqlc.narg('run_id_prefix')::text IS NULL OR a.metadata->>'run_id' LIKE sqlc.narg('run_id_prefix') || '%')
  AND (sqlc.narg('task_id_prefix')::text IS NULL OR a.metadata->>'task_id' LIKE sqlc.narg('task_id_prefix') || '%')
  AND (sqlc.narg('owner_prefix')::text IS NULL OR u.email LIKE sqlc.narg('owner_prefix') || '%')
ORDER BY a.occurred_at DESC, a.id DESC
LIMIT $2 OFFSET $3;

-- name: ListAuditLogsAfter :many
-- Keyset form of ListAuditLogs: the entries strictly before the cursor
-- (occurred_at, id) in the same order, so a deep page costs the same as the
-- first.
SELECT a.id, a.action, a.resource_type, a.resource_id, a.metadata, a.occurred_at,
       COALESCE(u.email, '') AS owner
FROM audit_log a
LEFT JOIN users u ON u.id = a.user_id
WHERE a.tenant_id = sqlc.arg(tenant_id)
  AND (sqlc.narg('dag_id')::text IS NULL OR a.resource_id = sqlc.narg('dag_id'))
  AND (sqlc.narg('run_id')::text IS NULL OR a.metadata->>'run_id' = sqlc.narg('run_id'))
  AND (sqlc.narg('task_id')::text IS NULL OR a.metadata->>'task_id' = sqlc.narg('task_id'))
  AND (sqlc.narg('try_number')::text IS NULL OR a.metadata->>'try_number' = sqlc.narg('try_number'))
  AND (sqlc.narg('map_index')::text IS NULL OR COALESCE(a.metadata->>'map_index', '-1') = sqlc.narg('map_index'))
  AND (sqlc.narg('owner')::text IS NULL OR u.email = sqlc.narg('owner'))
  AND (cardinality(sqlc.arg(events)::text[]) = 0 OR a.action = ANY(sqlc.arg(events)::text[]))
  AND (cardinality(sqlc.arg(included_events)::text[]) = 0 OR a.action = ANY(sqlc.arg(included_events)::text[]))
  AND NOT (a.action = ANY(sqlc.arg(excluded_events)::text[]))
  AND (sqlc.narg('before')::timestamptz IS NULL OR a.occurred_at < sqlc.narg('before'))
  AND (sqlc.narg('after')::timestamptz IS NULL OR a.occurred_at > sqlc.narg('after'))
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR a.resource_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('run_id_pattern')::text IS NULL OR a.metadata->>'run_id' ILIKE '%' || sqlc.narg('run_id_pattern') || '%')
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR a.metadata->>'task_id' ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
  AND (sqlc.narg('owner_pattern')::text IS NULL OR u.email ILIKE '%' || sqlc.narg('owner_pattern') || '%')
  AND (cardinality(sqlc.arg(event_patterns)::text[]) = 0 OR a.action ILIKE ANY(sqlc.arg(event_patterns)::text[]))
  AND (sqlc.narg('dag_id_prefix')::text IS NULL OR a.resource_id LIKE sqlc.narg('dag_id_prefix') || '%')
  AND (sqlc.narg('run_id_prefix')::text IS NULL OR a.metadata->>'run_id' LIKE sqlc.narg('run_id_prefix') || '%')
  AND (sqlc.narg('task_id_prefix')::text IS NULL OR a.metadata->>'task_id' LIKE sqlc.narg('task_id_prefix') || '%')
  AND (sqlc.narg('owner_prefix')::text IS NULL OR u.email LIKE sqlc.narg('owner_prefix') || '%')
  AND (a.occurred_at, a.id) < (sqlc.arg(after_occurred_at)::timestamptz, sqlc.arg(after_id)::bigint)
ORDER BY a.occurred_at DESC, a.id DESC
LIMIT sqlc.arg(row_limit);

-- name: CountAuditLogs :one
SELECT count(*)
FROM audit_log a
LEFT JOIN users u ON u.id = a.user_id
WHERE a.tenant_id = $1
  AND (sqlc.narg('dag_id')::text IS NULL OR a.resource_id = sqlc.narg('dag_id'))
  AND (sqlc.narg('run_id')::text IS NULL OR a.metadata->>'run_id' = sqlc.narg('run_id'))
  AND (sqlc.narg('task_id')::text IS NULL OR a.metadata->>'task_id' = sqlc.narg('task_id'))
  AND (sqlc.narg('try_number')::text IS NULL OR a.metadata->>'try_number' = sqlc.narg('try_number'))
  AND (sqlc.narg('map_index')::text IS NULL OR COALESCE(a.metadata->>'map_index', '-1') = sqlc.narg('map_index'))
  AND (sqlc.narg('owner')::text IS NULL OR u.email = sqlc.narg('owner'))
  AND (cardinality(sqlc.arg(events)::text[]) = 0 OR a.action = ANY(sqlc.arg(events)::text[]))
  AND (cardinality(sqlc.arg(included_events)::text[]) = 0 OR a.action = ANY(sqlc.arg(included_events)::text[]))
  AND NOT (a.action = ANY(sqlc.arg(excluded_events)::text[]))
  AND (sqlc.narg('before')::timestamptz IS NULL OR a.occurred_at < sqlc.narg('before'))
  AND (sqlc.narg('after')::timestamptz IS NULL OR a.occurred_at > sqlc.narg('after'))
  AND (sqlc.narg('dag_id_pattern')::text IS NULL OR a.resource_id ILIKE '%' || sqlc.narg('dag_id_pattern') || '%')
  AND (sqlc.narg('run_id_pattern')::text IS NULL OR a.metadata->>'run_id' ILIKE '%' || sqlc.narg('run_id_pattern') || '%')
  AND (sqlc.narg('task_id_pattern')::text IS NULL OR a.metadata->>'task_id' ILIKE '%' || sqlc.narg('task_id_pattern') || '%')
  AND (sqlc.narg('owner_pattern')::text IS NULL OR u.email ILIKE '%' || sqlc.narg('owner_pattern') || '%')
  AND (cardinality(sqlc.arg(event_patterns)::text[]) = 0 OR a.action ILIKE ANY(sqlc.arg(event_patterns)::text[]))
  AND (sqlc.narg('dag_id_prefix')::text IS NULL OR a.resource_id LIKE sqlc.narg('dag_id_prefix') || '%')
  AND (sqlc.narg('run_id_prefix')::text IS NULL OR a.metadata->>'run_id' LIKE sqlc.narg('run_id_prefix') || '%')
  AND (sqlc.narg('task_id_prefix')::text IS NULL OR a.metadata->>'task_id' LIKE sqlc.narg('task_id_prefix') || '%')
  AND (sqlc.narg('owner_prefix')::text IS NULL OR u.email LIKE sqlc.narg('owner_prefix') || '%');
