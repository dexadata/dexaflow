-- 073_dag_runs_triggered_by.up.sql
-- The task that created a run (TriggerDagRunOperator, ADR 0103 item 4,
-- #2343): the source run, its task and the attempt epoch of the task when it
-- created or last reset the run. A run created any other way has none. The
-- scheduler reads them to tell a retry of the same attempt (nothing to do)
-- from a new attempt (reset_dag_run) or from a run someone else created with
-- the same id (a conflict).
--
-- Additive (ADR 0090): nullable columns with no default rewrite nothing, and
-- the previous release neither reads nor writes them. No foreign key on
-- triggered_by_run_id: deleting the source run must not touch the run it
-- created. lock_timeout bounds the wait for the brief ACCESS EXCLUSIVE lock.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dag_runs
  ADD COLUMN IF NOT EXISTS triggered_by_run_id uuid,
  ADD COLUMN IF NOT EXISTS triggered_by_task_id text,
  ADD COLUMN IF NOT EXISTS triggered_by_epoch integer;
COMMIT;
