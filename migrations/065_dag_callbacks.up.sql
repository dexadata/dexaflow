-- 064_dag_callbacks.up.sql
-- DAG-level on_failure_callback and on_success_callback (ADR 0113, #2568).
--
-- dag_runs.callback_claimed_at: when the leader's settle of the run claimed
-- its callback attempt, NULL when it claimed none. The settle writes it with
-- the callback attempt's row, in one statement.
--
-- task_instances.type: 'dag_callback' for the run's callback attempt (task id
-- __dag_callback__), 'task' for every other row. The run rollup, planning,
-- the counts, the resets and the /api/v2 lists read only 'task' rows.
--
-- control_plane_replicas: every scheduler and API replica records its release
-- and capabilities here at startup and then on a heartbeat. The leader claims
-- callbacks only while every replica seen within the window reports the
-- dag_callbacks capability, so no replica of the previous release ever meets
-- a callback row during a rolling upgrade.
--
-- Additive (ADR 0090): the previous release reads none of these. type has a
-- constant default, so ADD COLUMN rewrites nothing; lock_timeout bounds the
-- wait for each brief ACCESS EXCLUSIVE lock. The partial index the dispatch
-- step reads is built CONCURRENTLY by 065.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dag_runs ADD COLUMN IF NOT EXISTS callback_claimed_at timestamptz;
ALTER TABLE task_instances ADD COLUMN IF NOT EXISTS type text NOT NULL DEFAULT 'task';
CREATE TABLE IF NOT EXISTS control_plane_replicas (
    replica      text PRIMARY KEY,
    release      text NOT NULL,
    capabilities text[] NOT NULL DEFAULT '{}',
    seen_at      timestamptz NOT NULL DEFAULT now()
);
COMMIT;
