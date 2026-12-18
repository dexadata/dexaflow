-- name: DagRunIDsAtLogicalDate :many
-- The runs a clear reaches through an ExternalTaskMarker (ADR 0103 item 6,
-- #2344): every run of the DAG at the logical date, in the tenant only,
-- oldest first, bounded.
SELECT run_id
FROM dag_runs
WHERE tenant_id = sqlc.arg(tenant_id) AND dag_id = sqlc.arg(dag_id) AND logical_date = sqlc.arg(logical_date)
ORDER BY id
LIMIT 100;
