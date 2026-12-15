-- rollback: lossless
-- 067_task_instance_warm_worker_identity.down.sql
-- Drops the column: a binary before 067 never reads it, and an attempt left
-- without an identity after a later upgrade only loses the stream path for
-- its outcome, which is the previous release's behavior.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE task_instances DROP COLUMN IF EXISTS warm_worker_identity;
COMMIT;
