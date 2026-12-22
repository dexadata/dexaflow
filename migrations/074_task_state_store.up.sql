-- 074_task_state_store.up.sql
-- The task state store of Airflow 3.3 (ADR 0124, #2854): JSON values a task
-- keeps across its retries, one row per (task instance, key).
--
-- - The task instance row is the scope: its id is stable across retries and
--   its deletion cascades. A clear deletes the rows in its own transaction.
-- - expires_at NULL never expires; the server's cleanup deletes rows past it.
-- - tenant_id and the tenant policy of ADR 0104, as on task_instances; row
--   level security follows task_instances, so a server with
--   database.row_level_security keeps booting after the upgrade.
--
-- Expand only (ADR 0090): a new table the previous release never reads.
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS task_state_store (
    tenant_id        UUID        NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    task_instance_id UUID        NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    key              TEXT        NOT NULL,
    value            JSONB       NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at       TIMESTAMPTZ,
    PRIMARY KEY (task_instance_id, key),
    CONSTRAINT task_state_store_key_length CHECK (char_length(key) BETWEEN 1 AND 512)
);

CREATE INDEX IF NOT EXISTS idx_task_state_store_expires_at
    ON task_state_store (expires_at) WHERE expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_task_state_store_tenant ON task_state_store (tenant_id);

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON task_state_store;
CREATE POLICY dexaflow_tenant_barrier ON task_state_store
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = current_schema() AND c.relname = 'task_instances' AND c.relrowsecurity) THEN
        ALTER TABLE task_state_store ENABLE ROW LEVEL SECURITY;
        ALTER TABLE task_state_store FORCE ROW LEVEL SECURITY;
    END IF;
END $$;

COMMIT;
