//go:build integration

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestPlannerSettledTasksCarryTheirDecisionTimeIntegration pins #2867: a task
// the planner settles without running it (upstream_failed, skipped) records
// the moment of that decision as its end, which the API shows as its start and
// end, as Airflow stamps them. Without it the grid summaries had no dates for
// the task and the Gantt drew no mark. Its start stays null, which a usage
// event reads as "never ran" (ADR 0096). Both the batched and the single-row
// transition write it; a task the planner only schedules gets no end.
func TestPlannerSettledTasksCarryTheirDecisionTimeIntegration(t *testing.T) {
	repo, sched, ctx := openRepo(t)
	dagID := fmt.Sprintf("never_run_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{
		{TaskID: "batch_failed", Type: domain.TaskTypePython},
		{TaskID: "batch_skipped", Type: domain.TaskTypePython},
		{TaskID: "single_failed", Type: domain.TaskTypePython},
		{TaskID: "scheduled", Type: domain.TaskTypePython},
	}
	registerSpec(t, repo, ctx, dagID, tasks)
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "r1", State: domain.DagRunStateQueued, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	runUUID := resolveRunUUID(t, sched, ctx, dagID)
	if err := sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	before := time.Now().Add(-time.Second)
	if _, err := sched.ApplyTransitions(ctx, runUUID, []string{"batch_failed"}, domain.TaskStateNone, domain.TaskStateUpstreamFailed); err != nil {
		t.Fatalf("ApplyTransitions upstream_failed: %v", err)
	}
	if _, err := sched.ApplyTransitions(ctx, runUUID, []string{"batch_skipped"}, domain.TaskStateNone, domain.TaskStateSkipped); err != nil {
		t.Fatalf("ApplyTransitions skipped: %v", err)
	}
	if err := sched.ApplyTransition(ctx, runUUID, "single_failed", domain.TaskStateUpstreamFailed); err != nil {
		t.Fatalf("ApplyTransition: %v", err)
	}
	if err := sched.ApplyTransition(ctx, runUUID, "scheduled", domain.TaskStateScheduled); err != nil {
		t.Fatalf("ApplyTransition scheduled: %v", err)
	}

	tis, _, err := repo.ListTaskInstances(ctx, "default", dagID, "r1", 0, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	byID := map[string]domain.TaskInstance{}
	for _, ti := range tis {
		byID[ti.TaskID] = ti
	}
	for _, id := range []string{"batch_failed", "batch_skipped", "single_failed"} {
		ti := byID[id]
		if ti.EndedAt == nil || ti.EndedAt.Before(before) {
			t.Errorf("%s (%s): end %v, want the decision time", id, ti.State, ti.EndedAt)
		}
		if ti.StartedAt != nil || ti.Duration != nil {
			t.Errorf("%s: start %v duration %v, want none: the task never ran", id, ti.StartedAt, ti.Duration)
		}
	}
	if s := byID["scheduled"]; s.StartedAt != nil || s.EndedAt != nil {
		t.Errorf("a scheduled task has start %v end %v, want none", s.StartedAt, s.EndedAt)
	}
}
