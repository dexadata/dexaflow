-- 075_dag_schedule_watermark.up.sql
-- Where a DAG's schedule stood when its history was cleared (#2872). A clear
-- under dag_clear_keeps_schedule sets it to the newest deleted logical date,
-- and the scheduler continues from the later of it and the newest run, so
-- the clear does not start the schedule over. NULL, the default and what
-- every existing DAG gets, changes nothing.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dags ADD COLUMN IF NOT EXISTS last_scheduled_logical timestamptz;
COMMIT;
