//go:build integration

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestClearWholeRunResetsEveryTask is the run page's "Clear Dag Run" with
// "Clear existing tasks": no task named and only_failed false. Airflow resets
// every task instance of the run, successes included, so the whole run
// executes again. The empty task list used to reset nothing: the run was
// re-opened, every task was still terminal, and it settled again in a tick
// without running anything.
func TestClearWholeRunResetsEveryTask(t *testing.T) {
	repo, sched, pg, ctx := openInfra(t)
	dagID := fmt.Sprintf("clear_whole_run_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{
		{TaskID: "a", Type: domain.TaskTypePython},
		{TaskID: "t", Type: domain.TaskTypePython, DependsOn: []string{"a"}},
	}
	runUUID := seedClearRun(t, repo, sched, ctx,
		domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)

	n, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1", nil, false, domain.ClearOptions{ResetDagRun: true})
	if err != nil {
		t.Fatalf("ClearTaskInstances: %v", err)
	}
	if n != 2 {
		t.Fatalf("cleared = %d, want 2 (every task of the run)", n)
	}
	rows, err := pg.Pool.Query(ctx,
		"SELECT task_id, state, try_number FROM task_instances WHERE dag_run_id=$1::uuid ORDER BY task_id", runUUID)
	if err != nil {
		t.Fatalf("select task instances: %v", err)
	}
	defer rows.Close()
	got := map[string]string{}
	for rows.Next() {
		var id, state string
		var try int
		if err := rows.Scan(&id, &state, &try); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[id] = fmt.Sprintf("%s/%d", state, try)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	for _, id := range []string{"a", "t"} {
		if got[id] != "none/2" {
			t.Errorf("task %s after a whole run clear = %s, want none/2", id, got[id])
		}
	}
	run, err := repo.GetDagRun(ctx, "default", dagID, "r1")
	if err != nil {
		t.Fatalf("GetDagRun: %v", err)
	}
	if run.State != domain.DagRunStateQueued {
		t.Fatalf("run state after clear = %s, want queued", run.State)
	}
}

// TestClearNamedUndeclaredTaskResetsNothing keeps the other meaning of an
// empty list apart: a clear that named tasks, all of which the version the
// re-run executes dropped, resets nothing rather than the whole run.
func TestClearNamedUndeclaredTaskResetsNothing(t *testing.T) {
	repo, sched, pg, ctx := openInfra(t)
	dagID := fmt.Sprintf("clear_named_gone_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
	runUUID := seedClearRun(t, repo, sched, ctx,
		domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)

	n, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1", []string{"gone"}, false, domain.ClearOptions{ResetDagRun: true})
	if err != nil {
		t.Fatalf("ClearTaskInstances: %v", err)
	}
	if n != 0 {
		t.Fatalf("cleared = %d, want 0", n)
	}
	try, _ := tryBudget(t, pg, ctx, runUUID)
	if try != 1 {
		t.Fatalf("try_number of t = %d, want 1 (untouched)", try)
	}
}
