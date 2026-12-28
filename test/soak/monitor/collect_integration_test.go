//go:build integration

package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestDispatchLatencyIsSplitByTaskTypeIntegration: the per-type dispatch split
// names the task's type from its version spec (python, bash,
// airflow_operator), not task_instances.operator, which holds the operator
// class as Airflow does. Reading the display field broke the soak smoke's
// evidence check when #2855 changed it (#2895).
func TestDispatchLatencyIsSplitByTaskTypeIntegration(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: dsn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	repo := storage.NewRepository(pg)

	dagID := fmt.Sprintf("soak_split_%d", time.Now().UnixNano())
	spec := domain.DAGSpec{SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: []domain.TaskSpec{
		{TaskID: "py", Type: domain.TaskTypePython},
		{TaskID: "sh", Type: domain.TaskTypeBash},
		{TaskID: "sql", Type: domain.TaskTypeAirflowOperator, OperatorClass: "SQLExecuteQueryOperator"},
	}}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if _, rerr := repo.RegisterDagVersion(ctx, domain.DefaultTenant, spec, hash); rerr != nil {
		t.Fatalf("register: %v", rerr)
	}
	if _, cerr := repo.CreateDagRun(ctx, domain.DefaultTenant, dagID, domain.DagRun{
		RunID: "manual__split", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); cerr != nil {
		t.Fatalf("create run: %v", cerr)
	}
	for task, class := range map[string]string{"py": "PythonOperator", "sh": "BashOperator", "sql": "SQLExecuteQueryOperator"} {
		if _, xerr := pg.Pool.Exec(ctx, `INSERT INTO task_instances (tenant_id, dag_run_id, task_id, state, operator, queued_at, started_at)
			SELECT r.tenant_id, r.id, $2, 'running', $3, now() - interval '2 seconds', now() - interval '1 second'
			FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1`, dagID, task, class); xerr != nil {
			t.Fatalf("insert %s: %v", task, xerr)
		}
	}

	c, err := newCollector(ctx, options{dbURL: dsn, latencyWindow: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	var s sample
	if derr := c.dispatchLatency(ctx, &s); derr != nil {
		t.Fatal(derr)
	}
	for _, want := range []string{"python", "bash", "airflow_operator"} {
		if s.DispatchByType[want].N == 0 {
			t.Errorf("no %s dispatch in the split %v", want, s.DispatchByType)
		}
	}
	for _, class := range []string{"PythonOperator", "BashOperator", "SQLExecuteQueryOperator"} {
		if _, ok := s.DispatchByType[class]; ok {
			t.Errorf("the split is keyed by the operator class %s: %v", class, s.DispatchByType)
		}
	}
}
