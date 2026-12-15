-- 067_task_instance_warm_worker_identity.up.sql
-- The authenticated identity of the warm worker that bound an attempt (ADR
-- 0116, #1610). warm_worker_id holds the pod name the worker sends in
-- WorkerRegister, a locator and not a credential. A warm worker that keeps an
-- attempt's outcome after its report did not land re-sends it on its control
-- stream, under its per-pod worker token and not the attempt's token, so the
-- control plane applies it only when the token's WorkerID is the one that
-- bound the attempt. BindWarmAttempt writes this column in the same statement
-- as warm_worker_id.
--
-- Additive (ADR 0090): the previous release neither reads nor writes the
-- column. It is nullable with no default, so ADD COLUMN rewrites nothing; an
-- attempt bound before the upgrade has no identity and its outcome is never
-- applied from the stream, which is today's behavior. lock_timeout bounds the
-- wait for the brief ACCESS EXCLUSIVE lock.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE task_instances ADD COLUMN IF NOT EXISTS warm_worker_identity TEXT;
COMMIT;
