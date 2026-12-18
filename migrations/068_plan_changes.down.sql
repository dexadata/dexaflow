-- rollback: lossless
-- 068_plan_changes.down.sql
-- Drops the change feed, its switch and its triggers. The feed holds no data
-- the previous release reads, and the scheduler rebuilds its view with a full
-- read. DROP TRIGGER takes an ACCESS EXCLUSIVE lock on each of the five
-- tables for an instant; lock_timeout bounds each wait: past 5 seconds the
-- transaction rolls back and nothing changed; force 68 and run the down
-- again when the tables are quiet.
BEGIN;

SET LOCAL lock_timeout = '5s';

DROP TRIGGER IF EXISTS plan_changes_write ON task_instances;
DROP TRIGGER IF EXISTS plan_changes_update ON task_instances;
DROP TRIGGER IF EXISTS plan_changes_write ON dag_runs;
DROP TRIGGER IF EXISTS plan_changes_update ON dag_runs;
DROP TRIGGER IF EXISTS plan_changes_write ON dags;
DROP TRIGGER IF EXISTS plan_changes_update ON dags;
DROP TRIGGER IF EXISTS plan_changes_write ON pools;
DROP TRIGGER IF EXISTS plan_changes_update ON pools;
DROP TRIGGER IF EXISTS plan_changes_write ON tenants;
DROP TRIGGER IF EXISTS plan_changes_update ON tenants;

DROP FUNCTION IF EXISTS record_plan_change_task_instance();
DROP FUNCTION IF EXISTS record_plan_change_dag_run();
DROP FUNCTION IF EXISTS record_plan_change_dag();
DROP FUNCTION IF EXISTS record_plan_change_pool();
DROP FUNCTION IF EXISTS record_plan_change_tenant();

DROP TABLE IF EXISTS plan_changes;
DROP TABLE IF EXISTS plan_changes_switch;

COMMIT;
