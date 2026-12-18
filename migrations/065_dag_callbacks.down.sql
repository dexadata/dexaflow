-- rollback: lossless
-- 065_dag_callbacks.down.sql
-- Drops the replica registry (ADR 0113, section 6). Every replica of this
-- release writes it again within a beat, so nothing is lost that a restore
-- would bring back. The columns 065 added stay (ADR 0090): the previous
-- release never reads callback_claimed_at or type, and every row it inserts
-- gets type 'task' from the default. The callback attempts, the claims and
-- the partial index are taken out by 066's down, which runs first.
BEGIN;
SET LOCAL lock_timeout = '5s';
DROP TABLE IF EXISTS control_plane_replicas;
COMMIT;
