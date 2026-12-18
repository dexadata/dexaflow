-- name: EnablePlanChanges :one
-- Sets the switch the plan_changes triggers read (ADR 0115 section 1) to
-- until, and reports whether recording was on before. The feed is
-- platform-wide, like the usage events switch: it has no tenant.
WITH prev AS (
    SELECT p.enabled_until FROM plan_changes_switch p WHERE p.id FOR UPDATE
)
UPDATE plan_changes_switch s
SET enabled_until = sqlc.arg(until)::timestamptz
FROM prev
WHERE s.id
RETURNING COALESCE(prev.enabled_until > now(), false)::boolean AS was_on;

-- name: PlanFeedHorizonXid :one
-- Assigns this statement's transaction an id and returns it. Run after the
-- switch's transaction committed, in a transaction of its own, it is above
-- the id of every transaction whose trigger read the switch as off: a READ
-- COMMITTED writer's trigger reads the switch with a snapshot taken after
-- the writer's row write, which assigned its id, so a writer that saw the
-- switch off was given its id before the switch committed, and so before
-- this one. A writer with an id above the switch's own can still have read
-- it as off, so the switch's id is not a safe horizon.
SELECT pg_current_xact_id()::text AS xid;

-- name: DisablePlanChanges :execrows
-- Clears the switch, so the triggers record nothing. It reports a row only
-- when recording was set.
UPDATE plan_changes_switch SET enabled_until = NULL
WHERE id AND enabled_until IS NOT NULL;

-- name: PlanFeedHorizonPassed :one
-- Whether every transaction up to xid has ended: the horizon of the current
-- snapshot is past it.
SELECT pg_snapshot_xmin(pg_current_snapshot()) > sqlc.arg(xid)::text::xid8 AS passed;

-- name: ReadPlanChanges :many
-- The feed rows written since the previous read, with this statement's own
-- snapshot (ADR 0115 section 2, step 1): the rows at or above the previous
-- snapshot's xmax, and the rows of the transactions it listed in flight,
-- which are read once they commit. A row can be read twice; a run is then
-- only marked dirty twice. The LEFT JOIN returns the snapshot when no row
-- matches.
WITH s AS (SELECT pg_current_snapshot()::text AS snap)
SELECT s.snap AS snapshot, c.kind, c.key
FROM s
LEFT JOIN plan_changes c
  ON c.xid >= sqlc.arg(after_xmax)::text::xid8
  OR c.xid = ANY(sqlc.arg(in_flight)::text[]::xid8[]);

-- name: PrunePlanChanges :execrows
-- Deletes up to row_limit feed rows below the watermark's xmin, never up to
-- its xmax: a transaction in flight at the watermark can commit between the
-- read and this delete, and its rows, below xmax, have not been read yet.
DELETE FROM plan_changes c
USING (
    SELECT o.xid, o.kind, o.key FROM plan_changes o
    WHERE o.xid < pg_snapshot_xmin(sqlc.arg(watermark)::text::pg_snapshot)
    ORDER BY o.xid
    LIMIT sqlc.arg(row_limit)::int
) old
WHERE c.xid = old.xid AND c.kind = old.kind AND c.key = old.key;

-- name: PruneLapsedPlanChanges :execrows
-- Deletes up to row_limit feed rows below the current horizon, for a leader
-- in incremental_tick off: nobody reads the feed, so a rollback to off
-- leaves an empty table.
DELETE FROM plan_changes c
USING (
    SELECT o.xid, o.kind, o.key FROM plan_changes o
    WHERE o.xid < pg_snapshot_xmin(pg_current_snapshot())
    ORDER BY o.xid
    LIMIT sqlc.arg(row_limit)::int
) old
WHERE c.xid = old.xid AND c.kind = old.kind AND c.key = old.key;

-- name: PlanChangesSize :one
-- The number of feed rows, counted up to row_limit so a feed a stuck
-- transaction let grow costs a bounded read, for the size metric.
SELECT count(*) AS size FROM (SELECT 1 FROM plan_changes LIMIT sqlc.arg(row_limit)::int) c;

-- name: ListActiveDagRunsByKeys :many
-- The incremental tick's reload (ADR 0115 section 2, step 3): the active runs
-- the feed named, by run id, and every active run of the DAGs and tenants it
-- named, with the same columns and probes as ListActiveDagRuns, in its order.
-- Like ListActiveDagRuns it is the scheduler's platform-wide read: the leader
-- plans every tenant's runs, so it has no tenant predicate.
--
-- The two halves never read settled history: the runs by id through the
-- primary key, and the runs of a named DAG or tenant from the active runs
-- (idx_dag_runs_state), behind OFFSET 0 so the DAG or tenant predicate is
-- not pushed down onto dag_runs_unique or idx_dag_runs_tenant, which hold
-- every run the DAG or tenant ever had. That half is skipped when no DAG or
-- tenant is named, the common tick, and leaves out the runs named by id.
SELECT sqlc.embed(dag_runs),
  COALESCE(d.is_paused, false)::boolean AS dag_paused,
  COALESCE(d.max_active_runs, 0)::integer AS dag_max_active_runs,
  COALESCE(tn.suspension_mode, '')::text AS tenant_suspension_mode
FROM (
  SELECT r.* FROM dag_runs r
  WHERE r.id = ANY(sqlc.arg(run_ids)::uuid[]) AND r.state IN ('queued', 'running')
  UNION ALL
  SELECT a.* FROM (
    SELECT r.* FROM dag_runs r
    WHERE r.state IN ('queued', 'running')
      AND (cardinality(sqlc.arg(dag_ids)::uuid[]) > 0 OR cardinality(sqlc.arg(tenant_ids)::uuid[]) > 0)
    OFFSET 0
  ) a
  WHERE (a.dag_id = ANY(sqlc.arg(dag_ids)::uuid[]) OR a.tenant_id = ANY(sqlc.arg(tenant_ids)::uuid[]))
    AND NOT (a.id = ANY(sqlc.arg(run_ids)::uuid[]))
) dag_runs
LEFT JOIN LATERAL (
  SELECT dags.is_paused, dags.max_active_runs FROM dags WHERE dags.id = dag_runs.dag_id LIMIT 1
) d ON true
LEFT JOIN LATERAL (
  SELECT tenants.suspension_mode FROM tenants WHERE tenants.id = dag_runs.tenant_id LIMIT 1
) tn ON true
ORDER BY dag_runs.queued_at;

-- name: ListActiveDagRunsPage :many
-- One page of the resync's read (ADR 0115 section 3): the active runs after
-- (after_queued_at, after_id), with the columns and probes of
-- ListActiveDagRuns, on idx_dag_runs_state. The platform-wide read of the
-- scheduler, without a tenant predicate, as ListActiveDagRuns.
SELECT sqlc.embed(dag_runs),
  COALESCE(d.is_paused, false)::boolean AS dag_paused,
  COALESCE(d.max_active_runs, 0)::integer AS dag_max_active_runs,
  COALESCE(tn.suspension_mode, '')::text AS tenant_suspension_mode
FROM dag_runs
LEFT JOIN LATERAL (
  SELECT dags.is_paused, dags.max_active_runs FROM dags WHERE dags.id = dag_runs.dag_id LIMIT 1
) d ON true
LEFT JOIN LATERAL (
  SELECT tenants.suspension_mode FROM tenants WHERE tenants.id = dag_runs.tenant_id LIMIT 1
) tn ON true
WHERE dag_runs.state IN ('queued', 'running')
  AND (dag_runs.queued_at, dag_runs.id) > (sqlc.arg(after_queued_at)::timestamptz, sqlc.arg(after_id)::uuid)
ORDER BY dag_runs.queued_at, dag_runs.id
LIMIT sqlc.arg(page_size)::int;

-- name: TransactionSnapshot :one
-- The snapshot of the current transaction, the watermark of a load made in
-- one REPEATABLE READ transaction.
SELECT pg_current_snapshot()::text AS snapshot;

-- name: PlanFeedServerIdentity :one
-- What a failover or a restart a connection pool hides changes (ADR 0115
-- section 2): the current timeline, from the WAL file name of the current
-- WAL position (a promotion moves to a new timeline at once, while
-- pg_control_checkpoint reports it only after the next checkpoint), and the
-- server's start time. A server in recovery (a standby) has no current WAL
-- position to read, so its timeline is reported empty. Every function here
-- is granted to PUBLIC by default.
SELECT pg_postmaster_start_time()::timestamptz AS started_at,
       (CASE WHEN pg_is_in_recovery() THEN ''
             ELSE substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) END)::text AS timeline;

-- name: PlanFeedSystemIdentifier :one
-- The cluster's system identifier, which tells another cluster from this
-- one; a promoted replica keeps it. Some managed offerings do not grant
-- pg_control_system to an application role.
SELECT s.system_identifier::text AS system_identifier FROM pg_control_system() s;
