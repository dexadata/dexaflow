-- 076_task_outcome_metrics.up.sql
-- What one attempt of a task cost (ADR 0126, #2942): the CPU seconds and peak
-- memory the agent measured for its process, and the rows and bytes read and
-- written that a process such as the engine reports. An attempt with nothing
-- measured (an older agent, a task that never started) writes no row.
--
-- - task_attempt_metrics has one row per attempt, (task_instance_id,
--   try_number, attempt_epoch), the key of ADR 0096. The agent's report
--   writes it just before the state write that ends the attempt, guarded on
--   the same attempt, so a superseded pod never writes for its replacement.
--   Its rows go with their task instance. The primary key serves both the
--   upsert and the trigger's lookup; no other index is needed.
-- - usage_events gains the same six nullable columns, and the usage event
--   trigger of 055 copies them from task_attempt_metrics in the transaction
--   that ends the attempt. NULL means not measured, which is not zero. A
--   later revision of the attempt (a user's mark) carries them again.
-- - tenant_id and the tenant policy of ADR 0104, as on task_instances; row
--   level security follows task_instances, so a server with
--   database.row_level_security keeps booting after the upgrade. No foreign
--   key to tenants: as on usage_events, it would lock the tenant row on
--   every write.
--
-- Expand only (ADR 0090): a new table and nullable columns the previous
-- release never reads. The new trigger function reads only the new table, so
-- the previous release's binary runs on this schema unchanged.
--
-- The foreign key to task_instances takes a SHARE ROW EXCLUSIVE lock on it,
-- and ALTER TABLE usage_events an ACCESS EXCLUSIVE lock on usage_events; both
-- are instant but wait behind open transactions, so lock_timeout bounds them.
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS task_attempt_metrics (
    tenant_id         UUID        NOT NULL,
    task_instance_id  UUID        NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    try_number        INTEGER     NOT NULL,
    attempt_epoch     INTEGER     NOT NULL,
    rows_read         BIGINT,
    rows_written      BIGINT,
    bytes_read        BIGINT,
    bytes_written     BIGINT,
    cpu_seconds       DOUBLE PRECISION,
    peak_memory_bytes BIGINT,
    recorded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_instance_id, try_number, attempt_epoch),
    CONSTRAINT task_attempt_metrics_not_negative CHECK (
        rows_read >= 0 AND rows_written >= 0 AND bytes_read >= 0 AND bytes_written >= 0
        AND peak_memory_bytes >= 0
        AND cpu_seconds >= 0 AND cpu_seconds < 'Infinity'::float8
    )
);

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON task_attempt_metrics;
CREATE POLICY dexaflow_tenant_barrier ON task_attempt_metrics
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = current_schema() AND c.relname = 'task_instances' AND c.relrowsecurity) THEN
        ALTER TABLE task_attempt_metrics ENABLE ROW LEVEL SECURITY;
        ALTER TABLE task_attempt_metrics FORCE ROW LEVEL SECURITY;
    END IF;
END $$;

ALTER TABLE usage_events
    ADD COLUMN IF NOT EXISTS rows_read         BIGINT,
    ADD COLUMN IF NOT EXISTS rows_written      BIGINT,
    ADD COLUMN IF NOT EXISTS bytes_read        BIGINT,
    ADD COLUMN IF NOT EXISTS bytes_written     BIGINT,
    ADD COLUMN IF NOT EXISTS cpu_seconds       DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS peak_memory_bytes BIGINT;

-- The function of 055 with the metrics of the attempt, NULL when its process
-- reported none. The lookup is one primary key read, made only while
-- recording is on.
CREATE OR REPLACE FUNCTION record_usage_event() RETURNS trigger AS $$
DECLARE
    next_revision INTEGER;
    m task_attempt_metrics%ROWTYPE;
BEGIN
    IF NOT COALESCE((SELECT enabled FROM usage_events_switch WHERE id), FALSE) THEN
        RETURN NULL;
    END IF;
    INSERT INTO usage_event_revisions AS r (task_instance_id, try_number, attempt_epoch, revision)
    VALUES (NEW.id, NEW.try_number, NEW.attempt_epoch, 0)
    ON CONFLICT (task_instance_id, try_number, attempt_epoch)
        DO UPDATE SET revision = r.revision + 1
    RETURNING r.revision INTO next_revision;
    SELECT * INTO m FROM task_attempt_metrics am
    WHERE am.task_instance_id = NEW.id AND am.try_number = NEW.try_number
      AND am.attempt_epoch = NEW.attempt_epoch;
    INSERT INTO usage_events (
        xid, tenant_id, dag_run_id, task_instance_id, task_id, map_index,
        try_number, attempt_epoch, revision, state, previous_state, pool_slots,
        started_at, ended_at, last_failure_kind,
        rows_read, rows_written, bytes_read, bytes_written, cpu_seconds, peak_memory_bytes
    ) VALUES (
        pg_current_xact_id(), NEW.tenant_id, NEW.dag_run_id, NEW.id, NEW.task_id, NEW.map_index,
        NEW.try_number, NEW.attempt_epoch, next_revision, NEW.state, OLD.state, NEW.pool_slots,
        NEW.started_at,
        COALESCE(NEW.ended_at, CASE WHEN NEW.started_at IS NOT NULL THEN now() END),
        NEW.last_failure_kind,
        m.rows_read, m.rows_written, m.bytes_read, m.bytes_written, m.cpu_seconds, m.peak_memory_bytes
    );
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

COMMIT;
