-- 076_task_outcome_metrics.down.sql
-- Restores the usage event trigger function of 055, then drops the metrics
-- columns of usage_events and the task_attempt_metrics table. A binary before
-- 076 never reads either. A rollback loses only the measurements the engine
-- reported, which the previous release did not have.
-- rollback: lossless
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE FUNCTION record_usage_event() RETURNS trigger AS $$
DECLARE
    next_revision INTEGER;
BEGIN
    IF NOT COALESCE((SELECT enabled FROM usage_events_switch WHERE id), FALSE) THEN
        RETURN NULL;
    END IF;
    INSERT INTO usage_event_revisions AS r (task_instance_id, try_number, attempt_epoch, revision)
    VALUES (NEW.id, NEW.try_number, NEW.attempt_epoch, 0)
    ON CONFLICT (task_instance_id, try_number, attempt_epoch)
        DO UPDATE SET revision = r.revision + 1
    RETURNING r.revision INTO next_revision;
    INSERT INTO usage_events (
        xid, tenant_id, dag_run_id, task_instance_id, task_id, map_index,
        try_number, attempt_epoch, revision, state, previous_state, pool_slots,
        started_at, ended_at, last_failure_kind
    ) VALUES (
        pg_current_xact_id(), NEW.tenant_id, NEW.dag_run_id, NEW.id, NEW.task_id, NEW.map_index,
        NEW.try_number, NEW.attempt_epoch, next_revision, NEW.state, OLD.state, NEW.pool_slots,
        NEW.started_at,
        COALESCE(NEW.ended_at, CASE WHEN NEW.started_at IS NOT NULL THEN now() END),
        NEW.last_failure_kind
    );
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

ALTER TABLE usage_events
    DROP COLUMN IF EXISTS rows_read,
    DROP COLUMN IF EXISTS rows_written,
    DROP COLUMN IF EXISTS bytes_read,
    DROP COLUMN IF EXISTS bytes_written,
    DROP COLUMN IF EXISTS cpu_seconds,
    DROP COLUMN IF EXISTS peak_memory_bytes;

DROP TABLE IF EXISTS task_attempt_metrics;

COMMIT;
