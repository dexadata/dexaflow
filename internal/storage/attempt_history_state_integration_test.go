//go:build integration

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestAttemptsReportRetriedTryAsFailedIntegration pins how an earlier try
// reads once the task retried: a try that ended in up_for_retry is listed as
// failed, as Airflow's TaskInstanceHistory.record_ti archives it. The SPA's
// Gantt treats up_for_retry as a live state and stretches the bar to now, so a
// task that failed once and then succeeded drew a retry bar over its green one.
func TestAttemptsReportRetriedTryAsFailedIntegration(t *testing.T) {
	repo, sched, _, ctx := openExec(t)
	dagID := fmt.Sprintf("retry_history_state_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
	registerSpec(t, repo, ctx, dagID, tasks)
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "r1", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	runUUID := resolveRunUUID(t, sched, ctx, dagID)
	if err := sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("MaterializeTasks: %v", err)
	}

	for _, s := range []domain.TaskState{domain.TaskStateRunning, domain.TaskStateUpForRetry} {
		if err := sched.ApplyTransition(ctx, runUUID, "t", s); err != nil {
			t.Fatalf("ApplyTransition %s: %v", s, err)
		}
	}
	applied, err := sched.ResetForRetry(ctx, runUUID, "t")
	if err != nil || !applied {
		t.Fatalf("ResetForRetry: applied=%v err=%v", applied, err)
	}
	for _, s := range []domain.TaskState{domain.TaskStateRunning, domain.TaskStateSuccess} {
		if err := sched.ApplyTransition(ctx, runUUID, "t", s); err != nil {
			t.Fatalf("ApplyTransition %s: %v", s, err)
		}
	}

	attempts, err := repo.ListTaskInstanceAttempts(ctx, "default", dagID, "r1", "t")
	if err != nil {
		t.Fatalf("ListTaskInstanceAttempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("want 2 attempts, got %d: %+v", len(attempts), attempts)
	}
	if attempts[0].TryNumber != 1 || attempts[0].State != domain.TaskStateFailed {
		t.Errorf("try 1 = (%d, %q), want (1, failed): a retried try is archived as failed",
			attempts[0].TryNumber, attempts[0].State)
	}
	if attempts[1].TryNumber != 2 || attempts[1].State != domain.TaskStateSuccess {
		t.Errorf("try 2 = (%d, %q), want (2, success)", attempts[1].TryNumber, attempts[1].State)
	}
}

// TestAttemptsCloseAClearedRunningTryIntegration pins the end of a try that a
// clear archived while it was still running: it reads as failed and ends when
// it was archived, as record_ti sets end_date, so the Gantt does not draw it
// as an open bar.
func TestAttemptsCloseAClearedRunningTryIntegration(t *testing.T) {
	repo, sched, _, ctx := openExec(t)
	dagID := fmt.Sprintf("clear_running_history_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
	registerSpec(t, repo, ctx, dagID, tasks)
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "r1", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	runUUID := resolveRunUUID(t, sched, ctx, dagID)
	if err := sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("MaterializeTasks: %v", err)
	}
	if err := sched.ApplyTransition(ctx, runUUID, "t", domain.TaskStateRunning); err != nil {
		t.Fatalf("ApplyTransition running: %v", err)
	}
	if _, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1",
		[]string{"t"}, false /*onlyFailed*/, domain.ClearOptions{}); err != nil {
		t.Fatalf("ClearTaskInstances: %v", err)
	}

	attempts, err := repo.ListTaskInstanceAttempts(ctx, "default", dagID, "r1", "t")
	if err != nil {
		t.Fatalf("ListTaskInstanceAttempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("want 2 attempts, got %d: %+v", len(attempts), attempts)
	}
	first := attempts[0]
	if first.State != domain.TaskStateFailed {
		t.Errorf("try 1 state = %q, want failed: a try cleared while running is archived as failed", first.State)
	}
	if first.StartedAt == nil || first.EndedAt == nil || first.EndedAt.Before(*first.StartedAt) {
		t.Errorf("try 1 must end when it was archived, after it started: started %v, ended %v", first.StartedAt, first.EndedAt)
	}
	if first.Duration == nil || *first.Duration < 0 {
		t.Errorf("try 1 duration = %v, want the time from start to archive", first.Duration)
	}
}
