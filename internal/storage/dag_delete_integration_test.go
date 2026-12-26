//go:build integration

package storage_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// dagRemovals are the two things DELETE /api/v2/dags/{dag_id} does (ADR
// 0020): clear the run history, or deregister the DAG.
var dagRemovals = []struct {
	name string
	do   func(ctx context.Context, repo *storage.Repository, dagID string) error
}{
	{"clear history", func(ctx context.Context, repo *storage.Repository, dagID string) error {
		_, err := repo.ClearDagHistory(ctx, "default", dagID, nil)
		return err
	}},
	{"deregister", func(ctx context.Context, repo *storage.Repository, dagID string) error {
		return repo.DeleteDag(ctx, "default", dagID)
	}},
}

// markTaskRunning puts task "t" of the run in the running state, as an agent
// executing it would.
func markTaskRunning(t *testing.T, pg *storage.Postgres, ctx context.Context, runUUID string) {
	t.Helper()
	if _, err := pg.Pool.Exec(ctx,
		"UPDATE task_instances SET state = 'running', ended_at = NULL WHERE dag_run_id = $1::uuid AND task_id = 't'", runUUID); err != nil {
		t.Fatalf("marking t running: %v", err)
	}
}

// countRows counts the rows of query, which takes the run id.
func countRows(t *testing.T, pg *storage.Postgres, ctx context.Context, query, runUUID string) int {
	t.Helper()
	var n int
	if err := pg.Pool.QueryRow(ctx, query, runUUID).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// Airflow 3.3 refuses to delete a DAG while one of its task instances is
// running (409). Dexaflow deleted the rows anyway: the agent was told to stop
// on its next heartbeat and the pool slots were freed while the task still
// ran. Both modes now refuse with ErrConflict and leave everything in place.
func TestDagRemovalRefusesWhileATaskRunsIntegration(t *testing.T) {
	for _, removal := range dagRemovals {
		t.Run(removal.name, func(t *testing.T) {
			repo, sched, pg, ctx := openInfra(t)
			dagID := fmt.Sprintf("dag_removal_running_%d", time.Now().UnixNano())
			tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
			runUUID := seedClearRun(t, repo, sched, ctx,
				domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
			markTaskRunning(t, pg, ctx, runUUID)

			err := removal.do(ctx, repo, dagID)
			if !errors.Is(err, domain.ErrConflict) {
				t.Fatalf("%s with a running task = %v, want ErrConflict", removal.name, err)
			}
			if n := countRows(t, pg, ctx, "SELECT count(*) FROM task_instances WHERE dag_run_id = $1::uuid", runUUID); n != 1 {
				t.Errorf("task instances after a refused %s = %d, want 1 (kept)", removal.name, n)
			}
			if _, gerr := repo.GetDag(ctx, "default", dagID); gerr != nil {
				t.Errorf("DAG after a refused %s: %v", removal.name, gerr)
			}

			// Once the task finishes, the same call goes through.
			if _, xerr := pg.Pool.Exec(ctx, "UPDATE task_instances SET state = 'success' WHERE dag_run_id = $1::uuid", runUUID); xerr != nil {
				t.Fatal(xerr)
			}
			if err := removal.do(ctx, repo, dagID); err != nil {
				t.Fatalf("%s after the task finished: %v", removal.name, err)
			}
		})
	}
}

// Clearing the history or deregistering a DAG removed the XCom index rows by
// cascade but left the stored values until their TTL (#2360). Both modes now
// delete the values of every run of the DAG, and only of that DAG.
func TestDagRemovalDeletesTheStoredXComValuesIntegration(t *testing.T) {
	for _, removal := range dagRemovals {
		t.Run(removal.name, func(t *testing.T) {
			repo, sched, pg, ctx := openInfra(t)
			deleter := &recordingXComDeleter{}
			repo.Configure(storage.WithXComBackend(deleter))
			tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
			dagID := fmt.Sprintf("dag_removal_xcom_%d", time.Now().UnixNano())
			runUUID := seedClearRun(t, repo, sched, ctx,
				domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
			k1 := seedXCom(t, pg, ctx, runUUID, "t", "return_value")
			k2 := seedXCom(t, pg, ctx, runUUID, "t", "extra")
			otherID := dagID + "_other"
			otherRun := seedClearRun(t, repo, sched, ctx,
				domain.DAGSpec{DagID: otherID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
			seedXCom(t, pg, ctx, otherRun, "t", "return_value")

			if err := removal.do(ctx, repo, dagID); err != nil {
				t.Fatalf("%s: %v", removal.name, err)
			}
			deleted := map[string]bool{}
			for _, k := range deleter.keys {
				deleted[k] = true
			}
			if len(deleter.keys) != 2 || !deleted[k1] || !deleted[k2] {
				t.Errorf("stored values deleted = %v, want exactly [%s %s]", deleter.keys, k1, k2)
			}
			if got := indexedXComKeys(t, pg, ctx, otherRun, "t"); len(got) != 1 {
				t.Errorf("another DAG's XCom index = %v, want it kept", got)
			}
		})
	}
}

// A store that refuses the delete leaves the DAG and its runs in place, so
// the caller can retry, as the run delete does.
func TestDagRemovalIsAllOrNothingWhenXComCannotBeDeletedIntegration(t *testing.T) {
	for _, removal := range dagRemovals {
		t.Run(removal.name, func(t *testing.T) {
			repo, sched, pg, ctx := openInfra(t)
			repo.Configure(storage.WithXComBackend(&recordingXComDeleter{err: errors.New("redis unavailable")}))
			dagID := fmt.Sprintf("dag_removal_xcom_fail_%d", time.Now().UnixNano())
			tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
			runUUID := seedClearRun(t, repo, sched, ctx,
				domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
			seedXCom(t, pg, ctx, runUUID, "t", "return_value")

			if err := removal.do(ctx, repo, dagID); err == nil {
				t.Fatalf("%s succeeded although the XCom values could not be deleted", removal.name)
			}
			if n := countRows(t, pg, ctx, "SELECT count(*) FROM dag_runs WHERE id = $1::uuid", runUUID); n != 1 {
				t.Errorf("runs after a failed %s = %d, want 1 (rolled back)", removal.name, n)
			}
			if got := indexedXComKeys(t, pg, ctx, runUUID, "t"); len(got) != 1 {
				t.Errorf("xcom index after a failed %s = %v, want the row kept", removal.name, got)
			}
		})
	}
}

// The run delete refuses a run with a running task instance, for the same
// reason as the DAG delete.
func TestDeleteDagRunRefusesWhileATaskRunsIntegration(t *testing.T) {
	repo, sched, pg, ctx := openInfra(t)
	dagID := fmt.Sprintf("delete_run_running_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
	runUUID := seedClearRun(t, repo, sched, ctx,
		domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
	markTaskRunning(t, pg, ctx, runUUID)

	if err := repo.DeleteDagRun(ctx, "default", dagID, "r1"); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("DeleteDagRun with a running task = %v, want ErrConflict", err)
	}
	if n := countRows(t, pg, ctx, "SELECT count(*) FROM dag_runs WHERE id = $1::uuid", runUUID); n != 1 {
		t.Errorf("run after a refused delete: count %d, want it kept", n)
	}
}
