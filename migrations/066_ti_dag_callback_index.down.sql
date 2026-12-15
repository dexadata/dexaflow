-- rollback: restore
-- Deletes every callback attempt (ADR 0113, section 6), so the previous
-- release never reads a row it does not know: its clear would reset one like
-- a task and its task lists would show it. A callback that was pending or
-- running does not run: its row is gone, so its pod's next heartbeat matches
-- nothing and the agent is told to stop. The claims are reset with them, so a
-- later upgrade does not read a claimed run without its attempt. The rows and
-- their history cannot come back without a restore.
--
-- One transaction: the deletes and the drop commit together or not at all.
-- The index is dropped in place, not CONCURRENTLY, which cannot run in a
-- transaction; the drop takes a brief ACCESS EXCLUSIVE lock on task_instances
-- that lock_timeout bounds. The delete reads task_instances once: there is no
-- index on type alone. If it fails, nothing changed and version 65 stays
-- applied: retry when the tables are quiet.
BEGIN;
SET LOCAL lock_timeout = '5s';
DELETE FROM task_instances WHERE type = 'dag_callback';
UPDATE dag_runs SET callback_claimed_at = NULL WHERE callback_claimed_at IS NOT NULL;
DROP INDEX IF EXISTS idx_ti_dag_callback_waiting;
COMMIT;
