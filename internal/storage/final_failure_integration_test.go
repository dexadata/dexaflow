//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// seedRunningRetriableTask brings a fresh DAG up to one running task "t" with
// eight retries, the shape of a sensor that waits for a file, and returns the
// run UUID.
func seedRunningRetriableTask(t *testing.T, repo *storage.Repository, sched *storage.SchedulerStore, ctx context.Context, dagID string) string {
	t.Helper()
	tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython, Entrypoint: "dag:t", Retries: intPtr(8)}}
	registerSpec(t, repo, ctx, dagID, tasks)
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "r1", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("CreateDagRun: %v", err)
	}
	runUUID := resolveRunUUID(t, sched, ctx, dagID)
	if err := sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("MaterializeTasks: %v", err)
	}
	for _, st := range []domain.TaskState{domain.TaskStateQueued, domain.TaskStateRunning} {
		if err := sched.ApplyTransition(ctx, runUUID, "t", st); err != nil {
			t.Fatalf("ApplyTransition to %s: %v", st, err)
		}
	}
	return runUUID
}

// failureKind reads task "t"'s last_failure_kind, "" when none.
func failureKind(t *testing.T, pg *storage.Postgres, ctx context.Context, runUUID string) string {
	t.Helper()
	var kind string
	if err := pg.Pool.QueryRow(ctx,
		`SELECT COALESCE(last_failure_kind, '') FROM task_instances WHERE dag_run_id = $1::uuid AND task_id = 't'`, runUUID,
	).Scan(&kind); err != nil {
		t.Fatalf("read failure kind: %v", err)
	}
	return kind
}

// taskRow reads task "t"'s state, try_number, max_tries and error message.
func taskRow(t *testing.T, pg *storage.Postgres, ctx context.Context, runUUID string) (state string, try, maxTries int, msg string) {
	t.Helper()
	if err := pg.Pool.QueryRow(ctx,
		`SELECT state::text, try_number, max_tries, COALESCE(error_message, '')
		 FROM task_instances WHERE dag_run_id = $1::uuid AND task_id = 't'`, runUUID,
	).Scan(&state, &try, &maxTries, &msg); err != nil {
		t.Fatalf("read task: %v", err)
	}
	return state, try, maxTries, msg
}

// stepScheduler runs n scheduler ticks, enough for a retriable failure to move
// to up_for_retry and for a settled run to finalize. A dispatch the planner
// attempts is refused, which would show in the task's error message.
func stepScheduler(t *testing.T, store *storage.SchedulerStore, ctx context.Context, n int) {
	t.Helper()
	s := scheduler.NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	s.SetDispatcher(refusingDispatcher{})
	s.SetLeading(true)
	for i := 0; i < n; i++ {
		if err := s.Step(ctx); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
}

// TestReportFinalFailureSpendsTheRetryBudget: a task that raised
// AirflowFailException, or a sensor that raised AirflowSensorTimeout, fails
// without a retry, as on Airflow. The report marks the failure final in its
// own guarded write, so the planner never moves the task to up_for_retry and
// the run fails at once, which is what sends its alert. max_tries keeps the
// task's retries, as Airflow reports them (#3109). An ordinary failure of the
// same task still goes to up_for_retry.
func TestReportFinalFailureSpendsTheRetryBudget(t *testing.T) {
	pg, repo, sched, exec, ctx := openExecPG(t)

	t.Run("final", func(t *testing.T) {
		dagID := fmt.Sprintf("final_failure_%d", time.Now().UnixNano())
		runUUID := seedRunningRetriableTask(t, repo, sched, ctx, dagID)
		id := auth.AgentIdentity{TenantID: defaultTenantID(), DagID: dagID, RunID: runUUID, TaskID: "t", TryNumber: 1}
		const reason = "AirflowSensorTimeout: Sensor has timed out"
		if err := exec.ReportFinalFailure(ctx, id, 1, reason); err != nil {
			t.Fatalf("ReportFinalFailure: %v", err)
		}
		if state, try, maxTries, _ := taskRow(t, pg, ctx, runUUID); state != "failed" || try != 1 || maxTries != 9 {
			t.Fatalf("after the report: state=%s try=%d max_tries=%d, want failed on try 1 with its eight retries kept in max_tries 9", state, try, maxTries)
		}
		if kind := failureKind(t, pg, ctx, runUUID); kind != "final" {
			t.Fatalf("after the report: last_failure_kind=%q, want final", kind)
		}
		stepScheduler(t, sched, ctx, 6)
		state, try, _, msg := taskRow(t, pg, ctx, runUUID)
		if state != "failed" || try != 1 || msg != reason {
			t.Errorf("after the ticks: state=%s try=%d msg=%q, want failed on try 1 with the task's reason", state, try, msg)
		}
		var runState string
		if err := pg.Pool.QueryRow(ctx, `SELECT state::text FROM dag_runs WHERE id = $1::uuid`, runUUID).Scan(&runState); err != nil {
			t.Fatalf("read run: %v", err)
		}
		if runState != string(domain.DagRunStateFailed) {
			t.Errorf("run state = %s, want failed", runState)
		}

		// A clear restores the budget, as after any spent one.
		if _, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1", []string{"t"}, true, domain.ClearOptions{ResetDagRun: true}); err != nil {
			t.Fatalf("ClearTaskInstances: %v", err)
		}
		if _, try, maxTries, _ := taskRow(t, pg, ctx, runUUID); maxTries != try+8 {
			t.Errorf("after a clear: try=%d max_tries=%d, want the eight retries back", try, maxTries)
		}
		if kind := failureKind(t, pg, ctx, runUUID); kind != "" {
			t.Errorf("after a clear: last_failure_kind=%q, want none", kind)
		}
	})

	t.Run("ordinary", func(t *testing.T) {
		dagID := fmt.Sprintf("ordinary_failure_%d", time.Now().UnixNano())
		runUUID := seedRunningRetriableTask(t, repo, sched, ctx, dagID)
		id := auth.AgentIdentity{TenantID: defaultTenantID(), DagID: dagID, RunID: runUUID, TaskID: "t", TryNumber: 1}
		if err := exec.ReportState(ctx, id, domain.TaskStateFailed, 1, "boom"); err != nil {
			t.Fatalf("ReportState: %v", err)
		}
		if _, _, maxTries, _ := taskRow(t, pg, ctx, runUUID); maxTries != 9 {
			t.Fatalf("an ordinary failure must keep its budget, max_tries = %d, want 9", maxTries)
		}
		stepScheduler(t, sched, ctx, 2)
		// The planner moved it on to the next try (up_for_retry, then reset).
		if state, try, _, _ := taskRow(t, pg, ctx, runUUID); state == "failed" || try != 2 {
			t.Errorf("state=%s try=%d, want the task on its second try", state, try)
		}
	})
}

// TestFailTaskFinalSpendsTheRetryBudget: the reconciler's settle of a
// recovered final failure record spends the budget the same way, while
// FailTask keeps it.
func TestFailTaskFinalSpendsTheRetryBudget(t *testing.T) {
	pg, repo, sched, exec, ctx := openExecPG(t)
	for _, final := range []bool{true, false} {
		t.Run(fmt.Sprintf("final=%v", final), func(t *testing.T) {
			dagID := fmt.Sprintf("fail_task_final_%v_%d", final, time.Now().UnixNano())
			runUUID := seedRunningRetriableTask(t, repo, sched, ctx, dagID)
			tiID := finalTaskRowID(t, pg, ctx, runUUID)
			var err error
			if final {
				err = exec.FailTaskFinal(ctx, tiID, 1, 0, "task failed (exit 1)")
			} else {
				err = exec.FailTask(ctx, tiID, 1, 0, "task failed (exit 1)")
			}
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			wantKind := ""
			if final {
				wantKind = "final"
			}
			if state, _, maxTries, _ := taskRow(t, pg, ctx, runUUID); state != "failed" || maxTries != 9 {
				t.Errorf("state=%s max_tries=%d, want failed with max_tries 9, the task's retries kept (#3109)", state, maxTries)
			}
			if kind := failureKind(t, pg, ctx, runUUID); kind != wantKind {
				t.Errorf("last_failure_kind=%q, want %q", kind, wantKind)
			}
		})
	}
}

// finalTaskRowID reads task "t"'s row id.
func finalTaskRowID(t *testing.T, pg *storage.Postgres, ctx context.Context, runUUID string) string {
	t.Helper()
	var id string
	if err := pg.Pool.QueryRow(ctx,
		`SELECT id::text FROM task_instances WHERE dag_run_id = $1::uuid AND task_id = 't'`, runUUID).Scan(&id); err != nil {
		t.Fatalf("read task id: %v", err)
	}
	return id
}
