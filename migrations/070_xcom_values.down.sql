-- 070_xcom_values.down.sql
-- rollback: lossless
-- Drops the partitioned XCom value table. Every value it holds was written to
-- xcom_store too, which the previous release reads, so nothing is lost.
-- rollback: lossless
BEGIN;
SET LOCAL lock_timeout = '5s';
DROP TABLE IF EXISTS xcom_values;
COMMIT;
