//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

func registerValid(t *testing.T, ctx context.Context, repo *storage.Repository, spec domain.DAGSpec) {
	t.Helper()
	if err := spec.Validate(); err != nil {
		t.Fatalf("validate %s: %v", spec.DagID, err)
	}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		t.Fatalf("register %s: %v", spec.DagID, err)
	}
	setPaused(t, ctx, repo, spec.DagID, false)
}

func runAt(t *testing.T, ctx context.Context, repo *storage.Repository, dagID, runID string, logical time.Time) {
	t.Helper()
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: runID, State: domain.DagRunStateQueued, RunType: "manual", LogicalDate: logical,
	}); err != nil {
		t.Fatalf("create run %s: %v", runID, err)
	}
}

// TestExternalWaitEndsWhenItsTargetSucceedsIntegration (ADR 0103, #2342):
// over the real store and tick, a downstream DAG's external_wait defers with
// no dispatch, waits while the target task of the upstream run an hour
// earlier is not done, succeeds on the tick after it is, and releases its
// downstream task.
func TestExternalWaitEndsWhenItsTargetSucceedsIntegration(t *testing.T) {
	pg, repo, store, _, ctx := openExecPG(t)
	n := time.Now().UnixNano()
	up, down := fmt.Sprintf("ext_up_%d", n), fmt.Sprintf("ext_down_%d", n)
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: up, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{{TaskID: "load", Type: domain.TaskTypeBash, Entrypoint: "true"}}})
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: down, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{
			{TaskID: "wait", Type: domain.TaskTypeExternalWait, ExternalWait: &domain.ExternalWaitSpec{
				ExternalDagID: up, ExternalTaskIDs: []string{"load"}, ExecutionDeltaSeconds: 3600, PokeIntervalSeconds: 3600}},
			{TaskID: "after", Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: []string{"wait"}},
		}})
	logical := time.Now().UTC().Truncate(time.Hour)
	runAt(t, ctx, repo, up, "u1", logical.Add(-time.Hour))
	runAt(t, ctx, repo, down, "d1", logical)

	disp := &waitRecordingDispatcher{}
	sched := scheduler.NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	sched.SetDispatcher(disp)
	sched.SetLeading(true)
	step := func(times int) {
		t.Helper()
		for range times {
			if err := sched.Step(ctx); err != nil {
				t.Fatalf("step: %v", err)
			}
		}
	}
	step(4)
	if st := taskStates(t, ctx, repo, down, "d1")["wait"]; st != domain.TaskStateDeferred {
		t.Fatalf("wait = %s, want deferred while load is not done", st)
	}
	for _, d := range disp.tasks {
		if d == "wait" {
			t.Fatal("the external wait was dispatched")
		}
	}

	// The upstream task succeeds (as its agent would report). The poke
	// interval is an hour: only the wake on the active target ends the wait.
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances ti SET state='success', ended_at=now()
		FROM dag_runs r JOIN dags d ON d.id = r.dag_id
		WHERE ti.dag_run_id = r.id AND d.dag_id = $1 AND ti.task_id = 'load'`, up); err != nil {
		t.Fatal(err)
	}
	step(3)
	states := taskStates(t, ctx, repo, down, "d1")
	if states["wait"] != domain.TaskStateSuccess {
		t.Fatalf("wait = %s, want success once load succeeded", states["wait"])
	}
	if st := states["after"]; st != domain.TaskStateQueued {
		t.Errorf("after = %s, want queued behind the finished wait", st)
	}
}

type waitRecordingDispatcher struct{ tasks []string }

func (r *waitRecordingDispatcher) Dispatch(_ context.Context, _, _, _ string, t domain.TaskSpec) (executor.Disposition, error) {
	r.tasks = append(r.tasks, t.TaskID)
	return executor.Dispatched, nil
}

// runUUIDOf resolves a run's primary key among the active runs by its DAG and
// display run id.
func runUUIDOf(t *testing.T, ctx context.Context, store *storage.SchedulerStore, dagID, runID string) string {
	t.Helper()
	runs, err := store.ActiveRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.DagID == dagID && r.DisplayRunID == runID {
			return r.RunID
		}
	}
	t.Fatalf("no active run %s of %s", runID, dagID)
	return ""
}

// TestExternalWaitTargetsIntegration: the store's one read answers each
// waiter in its tenant only, reads the newest run of the logical date, the
// task states, and the current task ids only when asked; a timeout spends
// the retry budget and a second settle finds nothing.
func TestExternalWaitTargetsIntegration(t *testing.T) {
	_, repo, store, _, ctx := openExecPG(t)
	n := time.Now().UnixNano()
	up, down := fmt.Sprintf("ext_tgt_up_%d", n), fmt.Sprintf("ext_tgt_down_%d", n)
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: up, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{{TaskID: "load", Type: domain.TaskTypeBash, Entrypoint: "true"}}})
	waitSpec := []domain.TaskSpec{{TaskID: "wait", Type: domain.TaskTypeExternalWait, ExternalWait: &domain.ExternalWaitSpec{ExternalDagID: up}}}
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: down, DagVersion: "v1", Image: "img:v1", Tasks: waitSpec})
	logical := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	runAt(t, ctx, repo, up, "old", logical)
	runAt(t, ctx, repo, up, "new", logical)
	newUUID := runUUIDOf(t, ctx, store, up, "new")
	if err := store.MaterializeTasks(ctx, newUUID, []domain.TaskSpec{{TaskID: "load", Type: domain.TaskTypeBash}}); err != nil {
		t.Fatal(err)
	}
	runAt(t, ctx, repo, down, "d1", logical)
	downUUID := runUUIDOf(t, ctx, store, down, "d1")
	if err := store.MaterializeTasks(ctx, downUUID, waitSpec); err != nil {
		t.Fatal(err)
	}
	moved, err := store.DeferExternalWaits(ctx, downUUID, []string{"wait"})
	if err != nil || len(moved) != 1 {
		t.Fatalf("defer = %v, %v; want wait", moved, err)
	}

	waiters := []scheduler.ExternalWaiter{
		{RunID: downUUID, TaskID: "wait", TenantID: defaultTenantID(), DagID: up, LogicalDate: logical,
			TaskIDs: []string{"load"}, CheckExistence: true},
		{RunID: downUUID, TaskID: "wait", TenantID: "00000000-0000-0000-0000-0000000000ff", DagID: up, LogicalDate: logical},
		{RunID: downUUID, TaskID: "wait", TenantID: defaultTenantID(), DagID: up, LogicalDate: logical.Add(time.Hour)},
	}
	got, err := store.ExternalWaitTargets(ctx, waiters)
	if err != nil {
		t.Fatal(err)
	}
	mine := got[0]
	if !mine.ExistenceChecked || !mine.DagExists || !mine.RunFound || mine.WaitingSince == nil ||
		mine.TaskStates["load"] != domain.TaskStateNone || len(mine.CurrentTaskIDs) != 1 || mine.CurrentTaskIDs[0] != "load" {
		t.Errorf("own tenant target = %+v, want the newest run with load and the current task ids", mine)
	}
	if got[1].DagExists || got[1].RunFound {
		t.Errorf("another tenant's waiter found %+v; a DAG of another tenant must read as missing", got[1])
	}
	if !got[2].DagExists || got[2].RunFound {
		t.Errorf("no run at that date: %+v, want the DAG and no run", got[2])
	}

	// A re-poll fenced on a stale epoch writes nothing; on the read epoch it
	// moves the next look, and the next read no longer checks existence.
	epoch := mine.AttemptEpoch
	next := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	if err := store.PollExternalWaits(ctx, []scheduler.ExternalWaitPoll{{RunID: downUUID, TaskID: "wait", Epoch: epoch + 1, Next: next}}); err != nil {
		t.Fatal(err)
	}
	if at := rescheduleAtOf(t, ctx, store, downUUID); at != nil && at.Equal(next) {
		t.Error("a re-poll with a stale attempt epoch moved the wait")
	}
	if err := store.PollExternalWaits(ctx, []scheduler.ExternalWaitPoll{{RunID: downUUID, TaskID: "wait", Epoch: epoch, Next: next}}); err != nil {
		t.Fatal(err)
	}
	if at := rescheduleAtOf(t, ctx, store, downUUID); at == nil || !at.Equal(next) {
		t.Errorf("reschedule_at = %v, want %v after the re-poll", at, next)
	}
	if again, err := store.ExternalWaitTargets(ctx, waiters[:1]); err != nil || again[0].ExistenceChecked || len(again[0].CurrentTaskIDs) != 0 {
		t.Errorf("second look = %+v, %v; want no existence check after the first look", again, err)
	}

	if ok, err := store.SettleExternalWait(ctx, downUUID, "wait", epoch+1, domain.TaskStateSuccess, "", false); err != nil || ok {
		t.Fatalf("settle on a stale epoch = %v, %v; want nothing moved", ok, err)
	}
	ok, err := store.SettleExternalWait(ctx, downUUID, "wait", epoch, domain.TaskStateFailed, "timed out", true)
	if err != nil || !ok {
		t.Fatalf("settle = %v, %v", ok, err)
	}
	if ok, _ = store.SettleExternalWait(ctx, downUUID, "wait", epoch, domain.TaskStateSkipped, "", false); ok {
		t.Error("a second settle moved a wait that was no longer deferred")
	}
	runs, err := store.ActiveRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.RunID == downUUID && r.Tries["wait"] < r.MaxTries["wait"] {
			t.Errorf("tries %d of %d: a timeout must spend the retry budget", r.Tries["wait"], r.MaxTries["wait"])
		}
	}
}

// rescheduleAtOf reads the wait task's next look among the active runs.
func rescheduleAtOf(t *testing.T, ctx context.Context, store *storage.SchedulerStore, runUUID string) *time.Time {
	t.Helper()
	runs, err := store.ActiveRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.RunID == runUUID {
			return r.RescheduleAt["wait"]
		}
	}
	t.Fatalf("run %s is not active", runUUID)
	return nil
}

// TestDeferredWaitEndsWithItsRunIntegration: a user's run verdict settles a
// deferred wait like any unfinished task instance (security review of #2342):
// skipped when the run is marked failed, so nothing is left waiting under a
// finished run.
func TestDeferredWaitEndsWithItsRunIntegration(t *testing.T) {
	pg, repo, store, _, ctx := openExecPG(t)
	down := fmt.Sprintf("ext_verdict_%d", time.Now().UnixNano())
	waitSpec := []domain.TaskSpec{{TaskID: "wait", Type: domain.TaskTypeExternalWait, ExternalWait: &domain.ExternalWaitSpec{ExternalDagID: "elsewhere"}}}
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: down, DagVersion: "v1", Image: "img:v1", Tasks: waitSpec})
	runAt(t, ctx, repo, down, "d1", time.Now().UTC())
	downUUID := runUUIDOf(t, ctx, store, down, "d1")
	if err := store.MaterializeTasks(ctx, downUUID, waitSpec); err != nil {
		t.Fatal(err)
	}
	if moved, err := store.DeferExternalWaits(ctx, downUUID, []string{"wait"}); err != nil || len(moved) != 1 {
		t.Fatalf("defer = %v, %v", moved, err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE dag_runs SET state = 'running' WHERE id = $1`, downUUID); err != nil {
		t.Fatal(err)
	}
	if err := repo.SetDagRunState(ctx, "default", down, "d1", "failed"); err != nil {
		t.Fatal(err)
	}
	if st := taskStates(t, ctx, repo, down, "d1")["wait"]; st != domain.TaskStateSkipped {
		t.Errorf("wait = %s after the run was marked failed, want skipped", st)
	}
}
