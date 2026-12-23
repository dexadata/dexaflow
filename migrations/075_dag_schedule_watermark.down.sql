-- 075_dag_schedule_watermark.down.sql
-- rollback: lossless
-- Drops the schedule watermark. A binary before 075 never reads it: a DAG
-- whose history was cleared starts its schedule over at the next tick, as
-- it always did there.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dags DROP COLUMN IF EXISTS last_scheduled_logical;
COMMIT;
