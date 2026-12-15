-- rollback: restore
-- 064_dag_callbacks.down.sql
-- Drops the callback attempts with their columns, so the previous release
-- never reads a row it does not know (ADR 0113, section 6). A callback that
-- was pending or running does not run: its row is gone, so its pod's next
-- heartbeat matches nothing and the agent is told to stop. The rows and their
-- logs' index cannot come back without a restore. 065 down drops the partial
-- index first.
BEGIN;
SET LOCAL lock_timeout = '5s';
DELETE FROM task_instances WHERE type = 'dag_callback';
ALTER TABLE task_instances DROP COLUMN IF EXISTS type;
ALTER TABLE dag_runs DROP COLUMN IF EXISTS callback_claimed_at;
DROP TABLE IF EXISTS control_plane_replicas;
COMMIT;
