-- name: RecordTaskAttemptMetrics :execrows
-- Keeps what a task's process measured about one attempt (ADR 0126), just
-- before the report that ends it. Guarded like ReportTaskResult: the row must
-- still be on the token's try and attempt epoch and in an active state, so a
-- superseded pod never writes for its replacement and a late report never
-- writes after the attempt settled. A repeated report of the same attempt (a
-- retry after a lost answer) overwrites the row with its own values. Zero rows
-- is a stale report.
INSERT INTO task_attempt_metrics AS m (
    tenant_id, task_instance_id, try_number, attempt_epoch,
    rows_read, rows_written, bytes_read, bytes_written, cpu_seconds, peak_memory_bytes
)
SELECT ti.tenant_id, ti.id, ti.try_number, ti.attempt_epoch,
       sqlc.narg(rows_read)::bigint, sqlc.narg(rows_written)::bigint,
       sqlc.narg(bytes_read)::bigint, sqlc.narg(bytes_written)::bigint,
       sqlc.narg(cpu_seconds)::float8, sqlc.narg(peak_memory_bytes)::bigint
FROM task_instances ti
WHERE ti.dag_run_id = sqlc.arg(dag_run_id) AND ti.task_id = sqlc.arg(task_id)
  AND ti.tenant_id = sqlc.arg(tenant_id)
  AND ti.try_number = sqlc.arg(try_number)
  AND ti.attempt_epoch = COALESCE(sqlc.narg(attempt_epoch)::int, 0)
  AND ti.state IN ('none', 'scheduled', 'queued', 'running')
ON CONFLICT (task_instance_id, try_number, attempt_epoch) DO UPDATE
SET rows_read = EXCLUDED.rows_read, rows_written = EXCLUDED.rows_written,
    bytes_read = EXCLUDED.bytes_read, bytes_written = EXCLUDED.bytes_written,
    cpu_seconds = EXCLUDED.cpu_seconds, peak_memory_bytes = EXCLUDED.peak_memory_bytes,
    recorded_at = now();
