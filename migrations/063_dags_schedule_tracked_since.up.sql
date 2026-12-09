-- 063_dags_schedule_tracked_since.up.sql
-- The time since which the scheduler answers for every slot of the DAG's
-- schedule (#2631). A DAG with catchup off runs only its latest due slot; the
-- older slots the scheduler did not create in time are recorded as failed
-- runs, so a skipped slot shows in the UI. A slot before this time is never
-- recorded: the DAG was paused, its schedule changed, or a run was deleted by
-- hand, so nobody expected it to run. The register, the pause toggle and the
-- run deletes move it to now().
--
-- Additive (ADR 0090): the previous release neither reads nor writes the
-- column. now() is not volatile, so ADD COLUMN stores the default once in the
-- catalog and rewrites nothing: every existing DAG answers from the upgrade
-- on, and no slot before it is ever recorded as missed. lock_timeout bounds the
-- wait for the brief ACCESS EXCLUSIVE lock.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dags ADD COLUMN IF NOT EXISTS schedule_tracked_since timestamptz NOT NULL DEFAULT now();
COMMIT;
