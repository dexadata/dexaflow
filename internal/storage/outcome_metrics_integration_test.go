//go:build integration

package storage_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

func i64p(v int64) *int64     { return &v }
func f64p(v float64) *float64 { return &v }

// metricsOfEvents reads the metrics columns of one run's usage events, in the
// order they were written.
func metricsOfEvents(t *testing.T, pg *storage.Postgres, ctx context.Context, runUUID string) []domain.TaskOutcomeMetrics {
	t.Helper()
	rows, err := pg.Pool.Query(ctx, `
		SELECT rows_read, rows_written, bytes_read, bytes_written, cpu_seconds, peak_memory_bytes
		FROM usage_events WHERE dag_run_id = $1::uuid ORDER BY id`, runUUID)
	if err != nil {
		t.Fatalf("read usage_events: %v", err)
	}
	defer rows.Close()
	var got []domain.TaskOutcomeMetrics
	for rows.Next() {
		var m domain.TaskOutcomeMetrics
		if err := rows.Scan(&m.RowsRead, &m.RowsWritten, &m.BytesRead, &m.BytesWritten, &m.CPUSeconds, &m.PeakMemoryBytes); err != nil {
			t.Fatalf("scan usage_events: %v", err)
		}
		got = append(got, m)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read usage_events: %v", err)
	}
	return got
}

func metricsRowCount(t *testing.T, pg *storage.Postgres, ctx context.Context, runUUID string) int {
	t.Helper()
	var n int
	if err := pg.Pool.QueryRow(ctx, `
		SELECT count(*) FROM task_attempt_metrics m JOIN task_instances ti ON ti.id = m.task_instance_id
		WHERE ti.dag_run_id = $1::uuid`, runUUID).Scan(&n); err != nil {
		t.Fatalf("count task_attempt_metrics: %v", err)
	}
	return n
}

var fullMetrics = domain.TaskOutcomeMetrics{
	RowsRead: i64p(120_000_000), RowsWritten: i64p(0), BytesRead: i64p(19_000_000_000),
	BytesWritten: i64p(2_270_000_000), CPUSeconds: f64p(147.25), PeakMemoryBytes: i64p(249_561_088),
}

// The metrics an agent reports before its terminal state reach the usage
// event of that attempt, in the same transaction that ends it, and the
// service API serves them; a user's later mark of the attempt carries them
// again.
func TestOutcomeMetricsReachTheUsageEventIntegration(t *testing.T) {
	// Arrange
	pg, repo, sched, exec, ctx := openExecPG(t)
	usage := storage.NewUsageStore(pg)
	enableUsageEvents(t, pg, usage, ctx)
	dagID := fmt.Sprintf("metrics_event_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	id := auth.AgentIdentity{TenantID: defaultTenantID(), DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 1}
	horizon, err := usage.Horizon(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Act
	recErr := exec.RecordOutcomeMetrics(ctx, id, fullMetrics)
	reportErr := exec.ReportState(ctx, id, domain.TaskStateSuccess, 0, "")
	markErr := sched.ApplyTransition(ctx, runUUID, "load", domain.TaskStateFailed)

	// Assert
	for name, err := range map[string]error{"record": recErr, "report": reportErr, "mark": markErr} {
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	got := metricsOfEvents(t, pg, ctx, runUUID)
	if len(got) != 2 {
		t.Fatalf("events = %d, want the report and the mark", len(got))
	}
	for i, m := range got {
		if !m.Equal(fullMetrics) {
			t.Errorf("event %d metrics = %s, want %s", i, describe(m), describe(fullMetrics))
		}
	}
	page, err := usage.ReadEvents(ctx, horizon, 100)
	if err != nil {
		t.Fatal(err)
	}
	var served int
	for _, e := range page.Events {
		if e.DagID != dagID {
			continue
		}
		served++
		if e.Metrics == nil || !e.Metrics.Equal(fullMetrics) {
			t.Errorf("served event metrics = %v, want %s", e.Metrics, describe(fullMetrics))
		}
	}
	if served != 2 {
		t.Errorf("served %d events of the run, want 2", served)
	}
}

// An attempt with nothing measured, a task an older agent ran or one that
// never started,
// has NULL metrics and no metrics row, and is served with none.
func TestUsageEventWithoutMetricsIsNullIntegration(t *testing.T) {
	// Arrange
	pg, repo, sched, exec, ctx := openExecPG(t)
	usage := storage.NewUsageStore(pg)
	enableUsageEvents(t, pg, usage, ctx)
	dagID := fmt.Sprintf("metrics_none_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	id := auth.AgentIdentity{TenantID: defaultTenantID(), DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 1}
	horizon, err := usage.Horizon(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Act
	reportErr := exec.ReportState(ctx, id, domain.TaskStateSuccess, 0, "")

	// Assert
	if reportErr != nil {
		t.Fatal(reportErr)
	}
	got := metricsOfEvents(t, pg, ctx, runUUID)
	if len(got) != 1 || !got[0].IsZero() {
		t.Fatalf("events = %v, want one with no metrics", got)
	}
	if n := metricsRowCount(t, pg, ctx, runUUID); n != 0 {
		t.Errorf("task_attempt_metrics rows = %d, want 0", n)
	}
	page, err := usage.ReadEvents(ctx, horizon, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range page.Events {
		if e.DagID == dagID && e.Metrics != nil {
			t.Errorf("served metrics %s for an attempt that reported none", describe(*e.Metrics))
		}
	}
}

// Metrics belong to one attempt: the next try, which reported none, does not
// inherit the previous try's numbers.
func TestOutcomeMetricsDoNotCarryToTheNextTryIntegration(t *testing.T) {
	// Arrange
	pg, repo, sched, exec, ctx := openExecPG(t)
	usage := storage.NewUsageStore(pg)
	enableUsageEvents(t, pg, usage, ctx)
	dagID := fmt.Sprintf("metrics_next_try_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	id := auth.AgentIdentity{TenantID: defaultTenantID(), DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 1}
	if err := exec.RecordOutcomeMetrics(ctx, id, fullMetrics); err != nil {
		t.Fatal(err)
	}
	if err := exec.ReportState(ctx, id, domain.TaskStateFailed, 1, "boom"); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET try_number = 2, state = 'running', ended_at = NULL
		WHERE dag_run_id = $1::uuid AND task_id = 'load'`, runUUID); err != nil {
		t.Fatal(err)
	}
	id.TryNumber = 2

	// Act
	reportErr := exec.ReportState(ctx, id, domain.TaskStateSuccess, 0, "")

	// Assert
	if reportErr != nil {
		t.Fatal(reportErr)
	}
	got := metricsOfEvents(t, pg, ctx, runUUID)
	if len(got) != 2 || !got[0].Equal(fullMetrics) || !got[1].IsZero() {
		t.Fatalf("events = %v, want try 1 with its metrics and try 2 with none", got)
	}
}

// A superseded pod, or a report after the attempt settled, writes nothing:
// the write is guarded on the token's attempt like the state report.
func TestOutcomeMetricsAreGuardedOnTheAttemptIntegration(t *testing.T) {
	pg, repo, sched, exec, ctx := openExecPG(t)
	dagID := fmt.Sprintf("metrics_guard_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	live := auth.AgentIdentity{TenantID: defaultTenantID(), DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 1}

	cases := map[string]auth.AgentIdentity{
		"an earlier try":       {TenantID: live.TenantID, DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 0},
		"a later try":          {TenantID: live.TenantID, DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 2},
		"a superseded epoch":   {TenantID: live.TenantID, DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 1, AttemptEpoch: 7, HasAttemptEpoch: true},
		"another task":         {TenantID: live.TenantID, DagID: dagID, RunID: runUUID, TaskID: "other", TryNumber: 1},
		"another tenant's key": {TenantID: "00000000-0000-0000-0000-000000000001", DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 1},
	}
	for name, id := range cases {
		if err := exec.RecordOutcomeMetrics(ctx, id, fullMetrics); !errors.Is(err, agentrpc.ErrStaleReport) {
			t.Errorf("%s: err = %v, want ErrStaleReport", name, err)
		}
	}
	if n := metricsRowCount(t, pg, ctx, runUUID); n != 0 {
		t.Fatalf("rows after stale writes = %d, want 0", n)
	}

	// A repeated report of the live attempt keeps one row, with its values.
	if err := exec.RecordOutcomeMetrics(ctx, live, domain.TaskOutcomeMetrics{RowsRead: i64p(1)}); err != nil {
		t.Fatal(err)
	}
	if err := exec.RecordOutcomeMetrics(ctx, live, fullMetrics); err != nil {
		t.Fatal(err)
	}
	if n := metricsRowCount(t, pg, ctx, runUUID); n != 1 {
		t.Fatalf("rows after a repeated report = %d, want 1", n)
	}
	var rowsRead int64
	if err := pg.Pool.QueryRow(ctx, `SELECT m.rows_read FROM task_attempt_metrics m JOIN task_instances ti ON ti.id = m.task_instance_id
		WHERE ti.dag_run_id = $1::uuid`, runUUID).Scan(&rowsRead); err != nil || rowsRead != *fullMetrics.RowsRead {
		t.Fatalf("rows_read = %d (%v), want the repeated report's %d", rowsRead, err, *fullMetrics.RowsRead)
	}

	// Once the attempt settled, a late write is stale.
	if err := exec.ReportState(ctx, live, domain.TaskStateSuccess, 0, ""); err != nil {
		t.Fatal(err)
	}
	if err := exec.RecordOutcomeMetrics(ctx, live, fullMetrics); !errors.Is(err, agentrpc.ErrStaleReport) {
		t.Errorf("after settle: err = %v, want ErrStaleReport", err)
	}
}

// The database refuses what Validate refuses, so no write path can store a
// number no process measured.
func TestOutcomeMetricsCheckRefusesNegativesIntegration(t *testing.T) {
	pg, repo, sched, exec, ctx := openExecPG(t)
	dagID := fmt.Sprintf("metrics_check_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	id := auth.AgentIdentity{TenantID: defaultTenantID(), DagID: dagID, RunID: runUUID, TaskID: "load", TryNumber: 1}
	if err := exec.RecordOutcomeMetrics(ctx, id, domain.TaskOutcomeMetrics{RowsRead: i64p(-1)}); err == nil {
		t.Error("a negative count was stored")
	}
	for _, v := range []string{"'NaN'", "'Infinity'", "-1"} {
		_, err := pg.Pool.Exec(ctx, `INSERT INTO task_attempt_metrics (tenant_id, task_instance_id, try_number, attempt_epoch, cpu_seconds)
			SELECT tenant_id, id, try_number, attempt_epoch, `+v+`::float8 FROM task_instances WHERE dag_run_id = $1::uuid`, runUUID)
		if err == nil {
			t.Errorf("cpu_seconds %s was stored", v)
		}
	}
	if n := metricsRowCount(t, pg, ctx, runUUID); n != 0 {
		t.Errorf("rows = %d, want 0", n)
	}
}

func describe(m domain.TaskOutcomeMetrics) string {
	s := func(p *int64) string {
		if p == nil {
			return "nil"
		}
		return fmt.Sprint(*p)
	}
	c := "nil"
	if m.CPUSeconds != nil {
		c = fmt.Sprint(*m.CPUSeconds)
	}
	return fmt.Sprintf("{rows %s/%s bytes %s/%s cpu %s peak %s}", s(m.RowsRead), s(m.RowsWritten), s(m.BytesRead), s(m.BytesWritten), c, s(m.PeakMemoryBytes))
}
