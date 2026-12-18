-- 063_dags_schedule_tracked_since.down.sql
-- Drops the column: a binary before 063 never reads it.
-- Undoing it drops only what it added, which the previous release never reads.
-- rollback: lossless
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dags DROP COLUMN IF EXISTS schedule_tracked_since;
COMMIT;
