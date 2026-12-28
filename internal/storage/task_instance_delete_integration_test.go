//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestDeleteTaskInstanceThenClearRunsItAgain is the Delete Task Instance
// action (#2909) followed by a clear of the run: the task instance goes,
// with its XCom, and the whole run clear gives the run a fresh one, so the
// re-run executes the deleted task as Airflow's does.
func TestDeleteTaskInstanceThenClearRunsItAgain(t *testing.T) {
	repo, sched, pg, ctx := openInfra(t)
	dagID := fmt.Sprintf("ti_delete_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{
		{TaskID: "a", Type: domain.TaskTypePython},
		{TaskID: "t", Type: domain.TaskTypePython, DependsOn: []string{"a"}},
	}
	runUUID := seedClearRun(t, repo, sched, ctx,
		domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
	if _, err := pg.Pool.Exec(ctx,
		`INSERT INTO xcom_index (tenant_id, dag_run_id, task_id, key, redis_key, size_bytes, expires_at)
		 SELECT tenant_id, id, 't', 'return_value', 'k-'||id::text, 1, now() + interval '1 day' FROM dag_runs WHERE id = $1::uuid`, runUUID); err != nil {
		t.Fatalf("seed xcom: %v", err)
	}

	if err := repo.DeleteTaskInstance(ctx, "default", dagID, "r1", "t", -1); err != nil {
		t.Fatalf("DeleteTaskInstance: %v", err)
	}
	if n := countRows(t, pg, ctx, "SELECT count(*) FROM task_instances WHERE dag_run_id=$1::uuid AND task_id='t'", runUUID); n != 0 {
		t.Fatalf("task instances of t after the delete = %d, want 0", n)
	}
	if n := countRows(t, pg, ctx, "SELECT count(*) FROM xcom_index WHERE dag_run_id=$1::uuid", runUUID); n != 0 {
		t.Fatalf("xcom rows after the delete = %d, want 0", n)
	}
	if err := repo.DeleteTaskInstance(ctx, "default", dagID, "r1", "t", -1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("second delete = %v, want ErrNotFound", err)
	}
	if err := repo.DeleteTaskInstance(ctx, "other-tenant", dagID, "r1", "a", -1); err == nil {
		t.Fatal("another tenant deleted the task instance")
	}

	if _, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1", nil, false, domain.ClearOptions{ResetDagRun: true}); err != nil {
		t.Fatalf("ClearTaskInstances: %v", err)
	}
	var state string
	var try int
	if err := pg.Pool.QueryRow(ctx,
		"SELECT state, try_number FROM task_instances WHERE dag_run_id=$1::uuid AND task_id='t'", runUUID).Scan(&state, &try); err != nil {
		t.Fatalf("the clear did not give t a task instance again: %v", err)
	}
	if state != "none" || try != 1 {
		t.Fatalf("restored t = %s/%d, want none/1", state, try)
	}
}

// TestDeleteTaskInstanceRefusesAnActiveRun pins the difference from Airflow:
// a queued or running run keeps its task instances, since one it lost would
// never be scheduled again, nor its downstream tasks.
func TestDeleteTaskInstanceRefusesAnActiveRun(t *testing.T) {
	repo, sched, pg, ctx := openInfra(t)
	dagID := fmt.Sprintf("ti_delete_active_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
	runUUID := seedClearRun(t, repo, sched, ctx,
		domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
	if _, err := pg.Pool.Exec(ctx, "UPDATE dag_runs SET state='running' WHERE id=$1::uuid", runUUID); err != nil {
		t.Fatalf("reopen run: %v", err)
	}
	if err := repo.DeleteTaskInstance(ctx, "default", dagID, "r1", "t", -1); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("delete in a running run = %v, want ErrConflict", err)
	}
	if n := countRows(t, pg, ctx, "SELECT count(*) FROM task_instances WHERE dag_run_id=$1::uuid", runUUID); n != 1 {
		t.Fatalf("task instances = %d, want the one kept", n)
	}
	// A finished run that still holds a running task instance (marked while
	// it ran) keeps it too.
	if _, err := pg.Pool.Exec(ctx, "UPDATE dag_runs SET state='failed' WHERE id=$1::uuid", runUUID); err != nil {
		t.Fatalf("finish run: %v", err)
	}
	if _, err := pg.Pool.Exec(ctx, "UPDATE task_instances SET state='running' WHERE dag_run_id=$1::uuid", runUUID); err != nil {
		t.Fatalf("run task: %v", err)
	}
	if err := repo.DeleteTaskInstance(ctx, "default", dagID, "r1", "t", -1); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("delete of a running task instance = %v, want ErrConflict", err)
	}
	if n := countRows(t, pg, ctx, "SELECT count(*) FROM task_instances WHERE dag_run_id=$1::uuid", runUUID); n != 1 {
		t.Fatalf("task instances = %d, want the running one kept", n)
	}
}
