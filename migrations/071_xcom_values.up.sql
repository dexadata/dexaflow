-- 071_xcom_values.up.sql
-- The XCom value table of the Postgres datastore, fit for the Cluster edition
-- (ADR 0117, #2732):
--
-- - tenant_id and the tenant policy of ADR 0104, as xcom_index has, on the
--   table and on each partition, so a query that names a partition is held
--   to it too;
-- - LIST partitioned on expiry_slot, the day of expires_at modulo 16, so the
--   sweep empties a slot whose rows have all expired with TRUNCATE instead of
--   DELETE plus vacuum. The slots are fixed, so the server never runs DDL;
--   a slot that still holds a live row (a TTL of 15 days or more) is swept
--   with DELETE instead.
--
-- Expand only (ADR 0090): xcom_store stays and the server keeps writing
-- every value there too, so the previous release, which reads xcom_store
-- only, finds every value after a rollback. A later contract step stops that
-- write and drops xcom_store.
--
-- Row level security follows xcom_index: when `dexaflow-migrate rls on` has
-- switched it on there, it is switched on here too, so a server with
-- database.row_level_security keeps booting after the upgrade.
--
-- One transaction with a bounded lock wait; every table is new.
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS xcom_values (
    tenant_id    UUID        NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    xcom_key     TEXT        NOT NULL,
    expiry_slot  SMALLINT    NOT NULL,
    value        BYTEA       NOT NULL,
    content_type TEXT        NOT NULL DEFAULT 'application/json',
    size_bytes   INTEGER     NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (xcom_key, expiry_slot),
    CONSTRAINT xcom_values_expiry_slot_range CHECK (expiry_slot >= 0 AND expiry_slot < 16)
) PARTITION BY LIST (expiry_slot);

CREATE TABLE IF NOT EXISTS xcom_values_s00 PARTITION OF xcom_values FOR VALUES IN (0);
CREATE TABLE IF NOT EXISTS xcom_values_s01 PARTITION OF xcom_values FOR VALUES IN (1);
CREATE TABLE IF NOT EXISTS xcom_values_s02 PARTITION OF xcom_values FOR VALUES IN (2);
CREATE TABLE IF NOT EXISTS xcom_values_s03 PARTITION OF xcom_values FOR VALUES IN (3);
CREATE TABLE IF NOT EXISTS xcom_values_s04 PARTITION OF xcom_values FOR VALUES IN (4);
CREATE TABLE IF NOT EXISTS xcom_values_s05 PARTITION OF xcom_values FOR VALUES IN (5);
CREATE TABLE IF NOT EXISTS xcom_values_s06 PARTITION OF xcom_values FOR VALUES IN (6);
CREATE TABLE IF NOT EXISTS xcom_values_s07 PARTITION OF xcom_values FOR VALUES IN (7);
CREATE TABLE IF NOT EXISTS xcom_values_s08 PARTITION OF xcom_values FOR VALUES IN (8);
CREATE TABLE IF NOT EXISTS xcom_values_s09 PARTITION OF xcom_values FOR VALUES IN (9);
CREATE TABLE IF NOT EXISTS xcom_values_s10 PARTITION OF xcom_values FOR VALUES IN (10);
CREATE TABLE IF NOT EXISTS xcom_values_s11 PARTITION OF xcom_values FOR VALUES IN (11);
CREATE TABLE IF NOT EXISTS xcom_values_s12 PARTITION OF xcom_values FOR VALUES IN (12);
CREATE TABLE IF NOT EXISTS xcom_values_s13 PARTITION OF xcom_values FOR VALUES IN (13);
CREATE TABLE IF NOT EXISTS xcom_values_s14 PARTITION OF xcom_values FOR VALUES IN (14);
CREATE TABLE IF NOT EXISTS xcom_values_s15 PARTITION OF xcom_values FOR VALUES IN (15);

CREATE INDEX IF NOT EXISTS idx_xcom_values_expires_at ON xcom_values (expires_at);
CREATE INDEX IF NOT EXISTS idx_xcom_values_tenant ON xcom_values (tenant_id);

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s00;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s00
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s01;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s01
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s02;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s02
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s03;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s03
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s04;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s04
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s05;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s05
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s06;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s06
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s07;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s07
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s08;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s08
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s09;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s09
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s10;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s10
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s11;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s11
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s12;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s12
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s13;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s13
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s14;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s14
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DROP POLICY IF EXISTS dexaflow_tenant_barrier ON xcom_values_s15;
CREATE POLICY dexaflow_tenant_barrier ON xcom_values_s15
    USING ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()))
    WITH CHECK ((SELECT dexaflow_bound_tenant()) IS NULL OR tenant_id = (SELECT dexaflow_bound_tenant()));

DO $$
DECLARE
    t text;
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = current_schema() AND c.relname = 'xcom_index' AND c.relrowsecurity) THEN
        FOREACH t IN ARRAY ARRAY['xcom_values', 'xcom_values_s00', 'xcom_values_s01', 'xcom_values_s02', 'xcom_values_s03', 'xcom_values_s04', 'xcom_values_s05', 'xcom_values_s06', 'xcom_values_s07', 'xcom_values_s08', 'xcom_values_s09', 'xcom_values_s10', 'xcom_values_s11', 'xcom_values_s12', 'xcom_values_s13', 'xcom_values_s14', 'xcom_values_s15'] LOOP
            EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
            EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', t);
        END LOOP;
    END IF;
END $$;

COMMIT;
