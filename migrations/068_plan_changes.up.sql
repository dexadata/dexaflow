-- 068_plan_changes.up.sql
-- The scheduler's change feed (ADR 0115 section 1, #2332). For every
-- committed write that can change a planning decision, the database records
-- what it touched, in the writing transaction: a run (kind 1, the run's id,
-- for a write to the run or to one of its task instances), a DAG (kind 2), a
-- pool (kind 3) or a tenant (kind 4). Triggers write it, like the usage
-- events of migration 055, so every Go path is covered without being edited,
-- and ON CONFLICT DO NOTHING keeps one row per key per transaction however
-- many rows a statement touched.
--
-- Numbered 068: 065, 066 and 067 belong to changes in flight at the time of
-- writing, so migrations/sequence_test.go reports a gap until they merge.
--
-- An update trigger names its columns (UPDATE OF) and compares them in a
-- WHEN clause, because UPDATE OF fires for a column that is assigned even
-- when its value does not change: heartbeats, log pointer writes and an
-- idempotent rewrite of the same state add nothing. The lists are the
-- columns the planner's projection reads;
-- internal/storage/plan_feed_columns_integration_test.go builds them from
-- the projection and compares them with these definitions. They are row
-- triggers: UPDATE OF cannot be combined with the transition tables a
-- statement trigger would need.
--
-- Recording is gated by plan_changes_switch, which only a scheduler leader
-- in incremental_tick shadow or on writes: it sets enabled_until five
-- minutes ahead and renews it. A WHEN clause cannot hold a subquery, so the
-- check is each function's first statement, and with the switch null or
-- past the function returns before anything else. With the mode off, after a
-- rollback to off, or under a release that does not know the table, the
-- switch lapses and the feed stops growing.
--
-- xid is the writing transaction's id (xid8, 64 bits, never wraps). A
-- reader reads the rows at or above its previous snapshot's xmax or in its
-- list of transactions in flight, and the leader prunes only below its
-- watermark's xmin. The primary key leads with xid, so inserts land on the
-- rightmost leaf. The table is mostly inserted and deleted, so it is
-- vacuumed on a fixed threshold rather than a proportion of its size.
--
-- The prune and the switch carry the lease fence of migration 060, so a
-- deposed leader can neither delete rows the new leader has not read nor
-- turn recording off under it. Inserts are not fenced: they come from the
-- triggers of writes that are fenced on their own tables.
--
-- CREATE TRIGGER takes a SHARE ROW EXCLUSIVE lock on task_instances,
-- dag_runs, dags, pools and tenants: it waits for the writes in flight and
-- holds new writes (not reads) until the file commits. lock_timeout bounds
-- each wait: past 5 seconds the transaction rolls back, golang-migrate marks
-- version 68 dirty and nothing changed; force 67 and retry when the tables
-- are quiet, with the scheduler scaled down or idle. Every statement can be
-- repeated: the tables and the switch row are created only when missing,
-- and the functions and triggers with CREATE OR REPLACE (PostgreSQL 14 and
-- later; 16 is the oldest supported). The previous release never reads the new tables, and with the
-- switch null the triggers write nothing, so it keeps running on this schema.

BEGIN;

SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS plan_changes_switch (
    id            BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    enabled_until TIMESTAMPTZ
);

INSERT INTO plan_changes_switch (id) VALUES (TRUE) ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS plan_changes (
    xid  XID8 NOT NULL,
    kind SMALLINT NOT NULL CHECK (kind BETWEEN 1 AND 4),
    key  UUID NOT NULL,
    PRIMARY KEY (xid, kind, key)
) WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

CREATE OR REPLACE FUNCTION record_plan_change_task_instance() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
    AS $$
BEGIN
    IF NOT COALESCE((SELECT enabled_until > now() FROM plan_changes_switch WHERE id), FALSE) THEN
        RETURN NULL;
    END IF;
    IF TG_OP <> 'INSERT' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 1, OLD.dag_run_id)
            ON CONFLICT DO NOTHING;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 1, NEW.dag_run_id)
            ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION record_plan_change_dag_run() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
    AS $$
BEGIN
    IF NOT COALESCE((SELECT enabled_until > now() FROM plan_changes_switch WHERE id), FALSE) THEN
        RETURN NULL;
    END IF;
    IF TG_OP <> 'INSERT' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 1, OLD.id)
            ON CONFLICT DO NOTHING;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 1, NEW.id)
            ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION record_plan_change_dag() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
    AS $$
BEGIN
    IF NOT COALESCE((SELECT enabled_until > now() FROM plan_changes_switch WHERE id), FALSE) THEN
        RETURN NULL;
    END IF;
    IF TG_OP <> 'INSERT' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 2, OLD.id)
            ON CONFLICT DO NOTHING;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 2, NEW.id)
            ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION record_plan_change_pool() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
    AS $$
BEGIN
    IF NOT COALESCE((SELECT enabled_until > now() FROM plan_changes_switch WHERE id), FALSE) THEN
        RETURN NULL;
    END IF;
    IF TG_OP <> 'INSERT' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 3, OLD.id)
            ON CONFLICT DO NOTHING;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 3, NEW.id)
            ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION record_plan_change_tenant() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
    AS $$
BEGIN
    IF NOT COALESCE((SELECT enabled_until > now() FROM plan_changes_switch WHERE id), FALSE) THEN
        RETURN NULL;
    END IF;
    IF TG_OP <> 'INSERT' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 4, OLD.id)
            ON CONFLICT DO NOTHING;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        INSERT INTO plan_changes (xid, kind, key) VALUES (pg_current_xact_id(), 4, NEW.id)
            ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE TRIGGER plan_changes_write AFTER INSERT OR DELETE ON task_instances
    FOR EACH ROW EXECUTE FUNCTION record_plan_change_task_instance();
CREATE OR REPLACE TRIGGER plan_changes_update AFTER UPDATE OF branch_decision, dag_run_id, dispatch_attempts, ended_at, infra_attempts, infra_confirmed_at, last_failure_kind, max_tries, next_dispatch_at, reschedule_at, state, task_id, try_number ON task_instances
    FOR EACH ROW
    WHEN (OLD.branch_decision IS DISTINCT FROM NEW.branch_decision
        OR OLD.dag_run_id IS DISTINCT FROM NEW.dag_run_id
        OR OLD.dispatch_attempts IS DISTINCT FROM NEW.dispatch_attempts
        OR OLD.ended_at IS DISTINCT FROM NEW.ended_at
        OR OLD.infra_attempts IS DISTINCT FROM NEW.infra_attempts
        OR OLD.infra_confirmed_at IS DISTINCT FROM NEW.infra_confirmed_at
        OR OLD.last_failure_kind IS DISTINCT FROM NEW.last_failure_kind
        OR OLD.max_tries IS DISTINCT FROM NEW.max_tries
        OR OLD.next_dispatch_at IS DISTINCT FROM NEW.next_dispatch_at
        OR OLD.reschedule_at IS DISTINCT FROM NEW.reschedule_at
        OR OLD.state IS DISTINCT FROM NEW.state
        OR OLD.task_id IS DISTINCT FROM NEW.task_id
        OR OLD.try_number IS DISTINCT FROM NEW.try_number)
    EXECUTE FUNCTION record_plan_change_task_instance();

CREATE OR REPLACE TRIGGER plan_changes_write AFTER INSERT OR DELETE ON dag_runs
    FOR EACH ROW EXECUTE FUNCTION record_plan_change_dag_run();
CREATE OR REPLACE TRIGGER plan_changes_update AFTER UPDATE OF dag_version_id, data_interval_end, logical_date, queued_at, run_id, state, tenant_id, trigger ON dag_runs
    FOR EACH ROW
    WHEN (OLD.dag_version_id IS DISTINCT FROM NEW.dag_version_id
        OR OLD.data_interval_end IS DISTINCT FROM NEW.data_interval_end
        OR OLD.logical_date IS DISTINCT FROM NEW.logical_date
        OR OLD.queued_at IS DISTINCT FROM NEW.queued_at
        OR OLD.run_id IS DISTINCT FROM NEW.run_id
        OR OLD.state IS DISTINCT FROM NEW.state
        OR OLD.tenant_id IS DISTINCT FROM NEW.tenant_id
        OR OLD.trigger IS DISTINCT FROM NEW.trigger)
    EXECUTE FUNCTION record_plan_change_dag_run();

CREATE OR REPLACE TRIGGER plan_changes_write AFTER INSERT OR DELETE ON dags
    FOR EACH ROW EXECUTE FUNCTION record_plan_change_dag();
CREATE OR REPLACE TRIGGER plan_changes_update AFTER UPDATE OF current_version_id, is_paused, max_active_runs ON dags
    FOR EACH ROW
    WHEN (OLD.current_version_id IS DISTINCT FROM NEW.current_version_id
        OR OLD.is_paused IS DISTINCT FROM NEW.is_paused
        OR OLD.max_active_runs IS DISTINCT FROM NEW.max_active_runs)
    EXECUTE FUNCTION record_plan_change_dag();

CREATE OR REPLACE TRIGGER plan_changes_write AFTER INSERT OR DELETE ON pools
    FOR EACH ROW EXECUTE FUNCTION record_plan_change_pool();
CREATE OR REPLACE TRIGGER plan_changes_update AFTER UPDATE OF name, slots, tenant_id ON pools
    FOR EACH ROW
    WHEN (OLD.name IS DISTINCT FROM NEW.name
        OR OLD.slots IS DISTINCT FROM NEW.slots
        OR OLD.tenant_id IS DISTINCT FROM NEW.tenant_id)
    EXECUTE FUNCTION record_plan_change_pool();

CREATE OR REPLACE TRIGGER plan_changes_write AFTER INSERT OR DELETE ON tenants
    FOR EACH ROW EXECUTE FUNCTION record_plan_change_tenant();
CREATE OR REPLACE TRIGGER plan_changes_update AFTER UPDATE OF suspension_mode ON tenants
    FOR EACH ROW
    WHEN (OLD.suspension_mode IS DISTINCT FROM NEW.suspension_mode)
    EXECUTE FUNCTION record_plan_change_tenant();

CREATE OR REPLACE TRIGGER dexaflow_fence_leader_term BEFORE DELETE ON plan_changes
    FOR EACH STATEMENT EXECUTE FUNCTION dexaflow_fence_leader_term();
CREATE OR REPLACE TRIGGER dexaflow_fence_leader_term BEFORE UPDATE ON plan_changes_switch
    FOR EACH STATEMENT EXECUTE FUNCTION dexaflow_fence_leader_term();

COMMIT;
