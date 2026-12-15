-- 065_ti_dag_callback_index.up.sql
-- Index the callback attempts that wait to start (ADR 0113): the scheduler's
-- settled-run dispatch step reads them on every tick, and the start deadline
-- fails the ones that waited too long, queued included. Partial on type and
-- state, so the tick's cost is the number of callbacks waiting, not the size
-- of task_instances.
--
-- CONCURRENTLY so the build does not block writes to task_instances. It cannot
-- run inside a transaction, so this file holds this one statement and no
-- BEGIN/COMMIT, as 035 does. There is deliberately no IF NOT EXISTS: an
-- interrupted build leaves an INVALID index that a retry must not skip. Drop
-- it before retrying:
--
--   DROP INDEX CONCURRENTLY IF EXISTS idx_ti_dag_callback_waiting;
--   migrate -path migrations -database "$DATABASE_URL" force 64
--   migrate -path migrations -database "$DATABASE_URL" up
CREATE INDEX CONCURRENTLY idx_ti_dag_callback_waiting ON task_instances (tenant_id)
    WHERE type = 'dag_callback' AND state IN ('none', 'scheduled', 'queued');
