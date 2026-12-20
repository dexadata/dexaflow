-- 073_dag_runs_triggered_by.down.sql
-- Drops the columns: a binary before 073 never reads them. Runs created by a
-- trigger_dag_run task stay; only the record of which task created them goes.
-- rollback: lossless
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dag_runs
  DROP COLUMN IF EXISTS triggered_by_epoch,
  DROP COLUMN IF EXISTS triggered_by_task_id,
  DROP COLUMN IF EXISTS triggered_by_run_id;
COMMIT;
