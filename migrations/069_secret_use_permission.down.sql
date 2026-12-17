-- 064_secret_use_permission.down.sql
-- rollback: lossless
-- Drops the install default table, which a binary before 069 never reads.
-- The use grants stay: a binary before 069 ignores them, and dropping them
-- would lose the grants an admin gave custom roles. A later up records the
-- install default afresh, which is permissive once DAG versions exist: pin
-- auth.secret_scoping before going up again if this install ran enforce by
-- default. A binary before 069 also ignores the declared-only mark the
-- register sets on a version: see the 0.6.2 upgrade notes before rolling
-- the control plane back.
BEGIN;
SET LOCAL lock_timeout = '5s';
DROP TABLE IF EXISTS secret_scoping_default;
COMMIT;
