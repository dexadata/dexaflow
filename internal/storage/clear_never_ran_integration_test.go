//go:build integration

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestClearKeepsTheTryOfATaskThatNeverRan is the first half of #3109. A task
// the scheduler settled without running it (upstream_failed here) has spent no
// try, so a clear gives it back the try it never used: on Apache Airflow 3.3,
// the reference, such a child keeps try_number 0 and max_tries 0 across the
// clear and then runs as try 1. Dexaflow used to bump it like a task that ran,
// so the child ran as try 2 with a retry it never had.
//
// The task that did run is still bumped, and the never-ran try stays in the
// history as try 0, the number the API shows for it, so the tries list reads
// as Airflow's does.
func TestClearKeepsTheTryOfATaskThatNeverRan(t *testing.T) {
	for _, mode := range []clearMode{
		{name: "all failed in the run", taskIDs: nil, onlyFailed: true},
		{name: "named tasks, only failed", taskIDs: []string{"gate", "after"}, onlyFailed: true},
		{name: "named tasks, any state", taskIDs: []string{"gate", "after"}, onlyFailed: false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			repo, sched, pg, ctx := openInfra(t)
			dagID := fmt.Sprintf("clear_never_ran_%d", time.Now().UnixNano())
			tasks := []domain.TaskSpec{
				{TaskID: "gate", Type: domain.TaskTypePython, Retries: intPtr(1)},
				{TaskID: "after", Type: domain.TaskTypePython, Retries: intPtr(0)},
			}
			registerClearSpec(t, repo, ctx, domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks})
			if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
				RunID: "r1", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
			}); err != nil {
				t.Fatalf("create run: %v", err)
			}
			runUUID := resolveRunUUID(t, sched, ctx, dagID)
			if err := sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
				t.Fatalf("materialize: %v", err)
			}
			// gate runs and fails; after is settled upstream_failed without running.
			for _, step := range []struct {
				task  string
				state domain.TaskState
			}{
				{"gate", domain.TaskStateRunning},
				{"gate", domain.TaskStateFailed},
				{"after", domain.TaskStateUpstreamFailed},
			} {
				if err := sched.ApplyTransition(ctx, runUUID, step.task, step.state); err != nil {
					t.Fatalf("transition %s to %s: %v", step.task, step.state, err)
				}
			}
			if err := repo.SetDagRunState(ctx, "default", dagID, "r1", string(domain.DagRunStateFailed)); err != nil {
				t.Fatalf("fail run: %v", err)
			}

			if _, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1", mode.taskIDs, mode.onlyFailed, domain.ClearOptions{ResetDagRun: true}); err != nil {
				t.Fatalf("ClearTaskInstances: %v", err)
			}

			budget := func(task string) (try, maxTries int) {
				t.Helper()
				if err := pg.Pool.QueryRow(ctx,
					"SELECT try_number, max_tries FROM task_instances WHERE dag_run_id=$1::uuid AND task_id=$2", runUUID, task).
					Scan(&try, &maxTries); err != nil {
					t.Fatalf("select %s budget: %v", task, err)
				}
				return try, maxTries
			}
			if try, maxTries := budget("after"); try != 1 || maxTries != 1 {
				t.Errorf("after: try_number %d, max_tries %d after the clear, want 1 and 1: a task that never ran keeps its first try and gets no retry it never had", try, maxTries)
			}
			if try, maxTries := budget("gate"); try != 2 || maxTries != 3 {
				t.Errorf("gate: try_number %d, max_tries %d after the clear, want 2 and 3 (the try that ran is counted, retries restored)", try, maxTries)
			}

			attempts, err := repo.ListTaskInstanceAttempts(ctx, "default", dagID, "r1", "after")
			if err != nil {
				t.Fatalf("ListTaskInstanceAttempts: %v", err)
			}
			got := make([]string, 0, len(attempts))
			for _, a := range attempts {
				got = append(got, fmt.Sprintf("%d:%s", a.TryNumber, a.State))
			}
			want := []string{"0:upstream_failed", "1:none"}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("after: attempts %v, want %v: the never-ran try is archived as try 0 and the live row keeps try 1", got, want)
			}
		})
	}
}
