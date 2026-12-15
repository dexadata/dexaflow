-- rollback: lossless
-- One CONCURRENTLY statement, no transaction: see the up migration. If it is
-- interrupted, re-run the drop by hand, then `migrate force 64`.
DROP INDEX CONCURRENTLY IF EXISTS idx_ti_dag_callback_waiting;
