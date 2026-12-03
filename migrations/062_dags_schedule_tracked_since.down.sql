-- 062_dags_schedule_tracked_since.down.sql
-- Drops the column: a binary before 062 never reads it.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dags DROP COLUMN IF EXISTS schedule_tracked_since;
COMMIT;
