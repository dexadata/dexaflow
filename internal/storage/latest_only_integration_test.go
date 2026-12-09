//go:build integration

package storage_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A latest_only task (#2348): the tick reads the run's trigger and the DAG's
// schedule for it, and its success lands with its decision in one guarded
// write that the next tick reads back for the branch filter.
func TestSettleLatestOnlyIntegration(t *testing.T) {
	repo, sched, ctx := openRepo(t)
	dagID := fmt.Sprintf("latest_only_%d", time.Now().UnixNano())
	schedule := "0 * * * *"
	tasks := []domain.TaskSpec{
		{TaskID: "gate", Type: domain.TaskTypeLatestOnly},
		{TaskID: "publish", Type: domain.TaskTypePython, DependsOn: []string{"gate"}},
	}
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks,
		Schedule: &schedule, ScheduleTZ: "America/Sao_Paulo",
	}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if created, rerr := repo.RegisterDagVersion(ctx, "default", spec, hash); rerr != nil || !created {
		t.Fatalf("register: created=%v err=%v", created, rerr)
	}
	logical := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err = sched.CreateScheduledRun(ctx, defaultTenantID(), dagID, logical); err != nil {
		t.Fatalf("CreateScheduledRun: %v", err)
	}
	runUUID := resolveRunUUID(t, sched, ctx, dagID)
	if err = sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	if started, serr := sched.StartQueuedRun(ctx, runUUID, defaultTenantID()); serr != nil || !started {
		t.Fatalf("StartQueuedRun = %v, %v", started, serr)
	}

	var run = activeRuns(t, ctx, sched, dagID)
	if len(run) != 1 {
		t.Fatalf("active runs = %d, want 1", len(run))
	}
	for _, r := range run {
		if r.Trigger != "scheduled" || r.Schedule != schedule || r.ScheduleTimezone != "America/Sao_Paulo" {
			t.Fatalf("RunState trigger=%q schedule=%q tz=%q, want scheduled, %q, America/Sao_Paulo",
				r.Trigger, r.Schedule, r.ScheduleTimezone, schedule)
		}
	}

	want := domain.BranchDecision{FollowTaskIDs: []string{"publish"}}
	applied, err := sched.SettleLatestOnly(ctx, runUUID, "gate", want)
	if err != nil || !applied {
		t.Fatalf("SettleLatestOnly = %v, %v; want applied", applied, err)
	}
	if st := taskInstanceState(t, sched, ctx, runUUID, "gate"); st != domain.TaskStateSuccess {
		t.Fatalf("gate = %s, want success", st)
	}
	raw, _ := branchDecisionOf(t, sched, runUUID, "gate")
	var got domain.BranchDecision
	if err = json.Unmarshal(raw, &got); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("branch_decision = %s (%v), want %+v", raw, err, want)
	}
	for _, r := range activeRuns(t, ctx, sched, dagID) {
		if d := r.BranchDecision["gate"]; d == nil || !reflect.DeepEqual(*d, want) {
			t.Fatalf("RunState.BranchDecision = %+v, want %+v", r.BranchDecision, want)
		}
	}

	// Guarded on none: a second write, or one over a row that moved on, is
	// left alone.
	applied, err = sched.SettleLatestOnly(ctx, runUUID, "gate", domain.BranchDecision{})
	if err != nil || applied {
		t.Fatalf("second SettleLatestOnly = %v, %v; want not applied", applied, err)
	}
	if raw2, _ := branchDecisionOf(t, sched, runUUID, "gate"); string(raw2) != string(raw) {
		t.Fatalf("branch_decision changed to %s by a write that did not apply", raw2)
	}

	// A run a user marked finished is left alone.
	pool := testPool(t, ctx)
	if _, err = pool.Exec(ctx, `UPDATE task_instances SET state = 'none', branch_decision = NULL
		WHERE dag_run_id = $1 AND task_id = 'gate'`, runUUID); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `UPDATE dag_runs SET state = 'failed' WHERE id = $1`, runUUID); err != nil {
		t.Fatal(err)
	}
	if applied, err = sched.SettleLatestOnly(ctx, runUUID, "gate", want); err != nil || applied {
		t.Fatalf("SettleLatestOnly on a finished run = %v, %v; want not applied", applied, err)
	}

	// A gate an older replica scheduled during a rolling upgrade is settled.
	if _, err = pool.Exec(ctx, `UPDATE dag_runs SET state = 'running' WHERE id = $1`, runUUID); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `UPDATE task_instances SET state = 'scheduled' WHERE dag_run_id = $1 AND task_id = 'gate'`, runUUID); err != nil {
		t.Fatal(err)
	}
	if applied, err = sched.SettleLatestOnly(ctx, runUUID, "gate", want); err != nil || !applied {
		t.Fatalf("SettleLatestOnly from scheduled = %v, %v; want applied", applied, err)
	}
}
