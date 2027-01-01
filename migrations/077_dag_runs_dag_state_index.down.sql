-- One CONCURRENTLY statement, no transaction: see the up migration. If it is
-- interrupted, re-run the drop by hand, then `migrate force 76`.
-- Undoing it drops only what it added, which the previous release never reads.
-- rollback: lossless
DROP INDEX CONCURRENTLY IF EXISTS idx_dag_runs_dag_state;
