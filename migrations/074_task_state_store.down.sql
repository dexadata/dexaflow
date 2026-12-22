-- 074_task_state_store.down.sql
-- Drops the task state store: a binary before 074 never reads it. A rollback
-- loses only what a resumable operator kept for its next retry, which then
-- submits its job again, as before 074.
-- rollback: lossless
BEGIN;
SET LOCAL lock_timeout = '5s';
DROP TABLE IF EXISTS task_state_store;
COMMIT;
