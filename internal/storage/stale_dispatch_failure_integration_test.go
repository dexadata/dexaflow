//go:build integration

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/domain"
)

// TestStaleDispatchFailureSparesAClearedAttemptIntegration: a buffered worker
// claims an attempt epoch, its dispatch fails, and before the worker reports
// the failure an operator clears the task, which starts a new attempt. The
// late report carries the epoch the worker claimed, so it must leave the new
// attempt alone: no failure, and no dispatch attempt read for it. A report for
// the current epoch, or one from a worker that failed before any claim, still
// fails the task.
func TestStaleDispatchFailureSparesAClearedAttemptIntegration(t *testing.T) {
	_, repo, sched, exec, ctx := openExecPG(t)

	dagID := fmt.Sprintf("stale_dispatch_failure_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{{TaskID: "load", Type: domain.TaskTypePython, Entrypoint: "dag:f"}}
	registerSpec(t, repo, ctx, dagID, tasks)
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "r1", State: domain.DagRunStateRunning, RunType: "manual",
		LogicalDate: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("CreateDagRun: %v", err)
	}
	runID := resolveRunUUID(t, sched, ctx, dagID)
	if err := sched.MaterializeTasks(ctx, runID, tasks); err != nil {
		t.Fatalf("MaterializeTasks: %v", err)
	}
	if err := sched.ApplyTransition(ctx, runID, "load", domain.TaskStateScheduled); err != nil {
		t.Fatalf("to scheduled: %v", err)
	}
	if ok, err := sched.MarkQueued(ctx, runID, "load", nil); err != nil || !ok {
		t.Fatalf("MarkQueued = %v, %v; want true", ok, err)
	}

	// The worker's dispatch claims an epoch, then fails.
	workerCtx := dispatch.WithAttemptClaim(ctx)
	res, err := exec.ResolveTask(workerCtx, runID, "load")
	if err != nil {
		t.Fatalf("ResolveTask: %v", err)
	}
	dispatch.RecordClaimedAttemptEpoch(workerCtx, res.AttemptEpoch)

	// Before its report lands, an operator clears the task and the planner
	// schedules the new attempt.
	if _, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1",
		[]string{"load"}, false /*onlyFailed*/, domain.ClearOptions{}); err != nil {
		t.Fatalf("ClearTaskInstances: %v", err)
	}
	if err := sched.ApplyTransition(ctx, runID, "load", domain.TaskStateScheduled); err != nil {
		t.Fatalf("new attempt to scheduled: %v", err)
	}

	if _, active, err := sched.DispatchAttempts(workerCtx, runID, "load"); err != nil || active {
		t.Fatalf("DispatchAttempts for the superseded epoch: active = %v, %v; want false", active, err)
	}
	if err := sched.MarkTaskDispatchFailed(workerCtx, runID, "load", "dispatch_failed: late"); err != nil {
		t.Fatalf("MarkTaskDispatchFailed (stale): %v", err)
	}
	if err := sched.FailDispatchRefused(workerCtx, runID, "load", "refused: late"); err != nil {
		t.Fatalf("FailDispatchRefused (stale): %v", err)
	}
	if st := taskInstanceState(t, sched, ctx, runID, "load"); st != domain.TaskStateScheduled {
		t.Fatalf("a late report for a superseded attempt moved the new one to %q, want scheduled", st)
	}

	// The new attempt's own dispatch claims the current epoch: its failure lands.
	currentCtx := dispatch.WithAttemptClaim(ctx)
	res, err = exec.ResolveTask(currentCtx, runID, "load")
	if err != nil {
		t.Fatalf("ResolveTask (new attempt): %v", err)
	}
	dispatch.RecordClaimedAttemptEpoch(currentCtx, res.AttemptEpoch)
	if _, active, err := sched.DispatchAttempts(currentCtx, runID, "load"); err != nil || !active {
		t.Fatalf("DispatchAttempts for the current epoch: active = %v, %v; want true", active, err)
	}
	if err := sched.MarkTaskDispatchFailed(currentCtx, runID, "load", "dispatch_failed: current"); err != nil {
		t.Fatalf("MarkTaskDispatchFailed (current): %v", err)
	}
	if st := taskInstanceState(t, sched, ctx, runID, "load"); st != domain.TaskStateFailed {
		t.Fatalf("a report for the current attempt left it %q, want failed", st)
	}
}
