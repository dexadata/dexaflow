//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// dagRecordingDispatcher records dag/task of every dispatch: the shared test
// database keeps other tests' runs, whose tasks may share a task id.
type dagRecordingDispatcher struct{ dispatched []string }

func (r *dagRecordingDispatcher) Dispatch(_ context.Context, _, dagID, _ string, t domain.TaskSpec) (executor.Disposition, error) {
	r.dispatched = append(r.dispatched, dagID+"/"+t.TaskID)
	return executor.Dispatched, nil
}

func timeWaitScheduler(store *storage.SchedulerStore, disp *dagRecordingDispatcher) *scheduler.Scheduler {
	s := scheduler.NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	s.SetDispatcher(disp)
	s.SetLeading(true)
	return s
}

// TestTimeWaitEndsAtItsTargetIntegration (ADR 0103 item 8, #2345): over the
// real store and tick, a WaitSensor defers with no dispatch, survives a new
// leader while it waits, succeeds once its target passes and releases its
// downstream; a target already past succeeds on the next tick.
func TestTimeWaitEndsAtItsTargetIntegration(t *testing.T) {
	pg, repo, store, _, ctx := openExecPG(t)
	dag := fmt.Sprintf("time_wait_%d", time.Now().UnixNano())
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: dag, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{
			{TaskID: "wait", Type: domain.TaskTypeTimeWait, TimeWait: &domain.TimeWaitSpec{Kind: domain.TimeWaitFromStart, Seconds: 3600}},
			{TaskID: "past", Type: domain.TaskTypeTimeWait, TimeWait: &domain.TimeWaitSpec{Kind: domain.TimeWaitDateTime, At: "2020-01-01T00:00:00Z"}},
			{TaskID: "after", Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: []string{"wait"}},
		}})
	runAt(t, ctx, repo, dag, "r1", time.Now().UTC().Truncate(time.Hour))
	disp := &dagRecordingDispatcher{}
	step := func(s *scheduler.Scheduler, times int) {
		t.Helper()
		for range times {
			if err := s.Step(ctx); err != nil {
				t.Fatalf("step: %v", err)
			}
		}
	}
	step(timeWaitScheduler(store, disp), 4)
	states := taskStates(t, ctx, repo, dag, "r1")
	if states["wait"] != domain.TaskStateDeferred {
		t.Fatalf("wait = %s, want deferred for an hour", states["wait"])
	}
	if states["past"] != domain.TaskStateSuccess {
		t.Errorf("past = %s, want success: its target has passed", states["past"])
	}
	for _, d := range disp.dispatched {
		if d == dag+"/wait" || d == dag+"/past" {
			t.Fatalf("the time wait %s was dispatched", d)
		}
	}
	var tries int
	if err := pg.Pool.QueryRow(ctx, `SELECT ti.try_number FROM task_instances ti JOIN dag_runs r ON r.id = ti.dag_run_id
		JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1 AND ti.task_id = 'wait'`, dag).Scan(&tries); err != nil {
		t.Fatal(err)
	}
	// The target passes (moved back, as the clock would). A new leader with
	// no memory of the wait ends it from the database alone.
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances ti SET reschedule_at = now() - interval '1 second'
		FROM dag_runs r JOIN dags d ON d.id = r.dag_id
		WHERE ti.dag_run_id = r.id AND d.dag_id = $1 AND ti.task_id = 'wait'`, dag); err != nil {
		t.Fatal(err)
	}
	step(timeWaitScheduler(store, disp), 3)
	states = taskStates(t, ctx, repo, dag, "r1")
	if states["wait"] != domain.TaskStateSuccess {
		t.Fatalf("wait = %s, want success once its target passed", states["wait"])
	}
	if states["after"] != domain.TaskStateQueued {
		t.Errorf("after = %s, want queued behind the finished wait", states["after"])
	}
	var after int
	if err := pg.Pool.QueryRow(ctx, `SELECT ti.try_number FROM task_instances ti JOIN dag_runs r ON r.id = ti.dag_run_id
		JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1 AND ti.task_id = 'wait'`, dag).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != tries {
		t.Errorf("try_number went %d -> %d; a time wait consumes no try", tries, after)
	}
}

// TestTimeWaitStoreGuardsIntegration: DeferTimeWait and FailTimeWait move a
// task only from none or scheduled, FailTimeWait spends the retries, and
// SucceedTimeWaits ends only waits whose target passed on the database's
// clock.
func TestTimeWaitStoreGuardsIntegration(t *testing.T) {
	pg, repo, store, _, ctx := openExecPG(t)
	dag := fmt.Sprintf("time_wait_guard_%d", time.Now().UnixNano())
	w := &domain.TimeWaitSpec{Kind: domain.TimeWaitDelta}
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: dag, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{
			{TaskID: "a", Type: domain.TaskTypeTimeWait, TimeWait: w, Retries: intPtr(3)},
			{TaskID: "b", Type: domain.TaskTypeTimeWait, TimeWait: w},
			{TaskID: "c", Type: domain.TaskTypeTimeWait, TimeWait: w},
		}})
	runAt(t, ctx, repo, dag, "r1", time.Now().UTC())
	// One tick materializes the task instances of the run.
	if err := timeWaitScheduler(store, &dagRecordingDispatcher{}).Step(ctx); err != nil {
		t.Fatal(err)
	}
	run := runUUIDOf(t, ctx, store, dag, "r1")
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET state = CASE WHEN task_id = 'c' THEN 'scheduled' ELSE 'none' END::task_state,
		reschedule_at = NULL WHERE dag_run_id = $1::uuid`, run); err != nil {
		t.Fatal(err)
	}
	future := time.Now().UTC().Add(time.Hour)
	for _, id := range []string{"b", "c"} {
		if ok, err := store.DeferTimeWait(ctx, run, id, future); err != nil || !ok {
			t.Fatalf("defer %s: %v %v", id, ok, err)
		}
	}
	if ok, _ := store.DeferTimeWait(ctx, run, "b", future); ok {
		t.Error("a second deferral of a deferred wait must be refused")
	}
	if ok, _ := store.FailTimeWait(ctx, run, "b", domain.TaskStateFailed, "x"); ok {
		t.Error("FailTimeWait ended a deferred wait")
	}
	if ok, err := store.FailTimeWait(ctx, run, "a", domain.TaskStateFailed, "beyond the timeout"); err != nil || !ok {
		t.Fatalf("FailTimeWait: %v %v", ok, err)
	}
	var state, msg string
	var try, maxTries int
	if err := pg.Pool.QueryRow(ctx, `SELECT ti.state::text, COALESCE(ti.error_message, ''), ti.try_number, ti.max_tries
		FROM task_instances ti WHERE ti.dag_run_id = $1::uuid AND ti.task_id = 'a'`, run).Scan(&state, &msg, &try, &maxTries); err != nil {
		t.Fatal(err)
	}
	if state != "failed" || !strings.Contains(msg, "timeout") || maxTries != try {
		t.Errorf("a = %s %q try %d max %d; want failed with the reason and no retry left", state, msg, try, maxTries)
	}
	if moved, err := store.SucceedTimeWaits(ctx, run, []string{"a", "b", "c"}); err != nil || len(moved) != 0 {
		t.Errorf("SucceedTimeWaits before the target: %v %v, want nothing", moved, err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET reschedule_at = now() - interval '1 second'
		WHERE dag_run_id = $1::uuid AND task_id = 'b'`, run); err != nil {
		t.Fatal(err)
	}
	if moved, err := store.SucceedTimeWaits(ctx, run, []string{"a", "b", "c"}); err != nil || len(moved) != 1 || moved[0] != "b" {
		t.Errorf("SucceedTimeWaits after the target: %v %v, want b only", moved, err)
	}
}

// TestTimeDeltaSensorOverTheRealTickIntegration: over the real store, a
// TimeDeltaSensor counts from the run's data interval end as the store
// projects it, and a target beyond the timeout fails the task at once, with
// no retry left and its downstream upstream_failed.
func TestTimeDeltaSensorOverTheRealTickIntegration(t *testing.T) {
	pg, repo, store, _, ctx := openExecPG(t)
	dag := fmt.Sprintf("time_delta_%d", time.Now().UnixNano())
	hour := int64(3600)
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: dag, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{
			{TaskID: "settle", Type: domain.TaskTypeTimeWait, TimeWait: &domain.TimeWaitSpec{Kind: domain.TimeWaitDelta, Seconds: 600}},
			{TaskID: "late", Type: domain.TaskTypeTimeWait, Retries: intPtr(2),
				TimeWait: &domain.TimeWaitSpec{Kind: domain.TimeWaitDelta, Seconds: 3 * 3600, TimeoutSeconds: &hour}},
			{TaskID: "after", Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: []string{"late"}},
		}})
	logical := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	runAt(t, ctx, repo, dag, "r1", logical)
	s := timeWaitScheduler(store, &dagRecordingDispatcher{})
	for range 4 {
		if err := s.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var at time.Time
	if err := pg.Pool.QueryRow(ctx, `SELECT ti.reschedule_at FROM task_instances ti JOIN dag_runs r ON r.id = ti.dag_run_id
		JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1 AND ti.task_id = 'settle'`, dag).Scan(&at); err != nil {
		t.Fatal(err)
	}
	if want := logical.Add(10 * time.Minute); !at.Equal(want) {
		t.Errorf("settle waits until %v, want the data interval end plus 10 minutes (%v)", at.UTC(), want)
	}
	states := taskStates(t, ctx, repo, dag, "r1")
	if states["late"] != domain.TaskStateFailed || states["after"] != domain.TaskStateUpstreamFailed {
		t.Errorf("late = %s, after = %s; want failed at once and upstream_failed", states["late"], states["after"])
	}
}
