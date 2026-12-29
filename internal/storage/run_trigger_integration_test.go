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
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

func triggerDags(t *testing.T, ctx context.Context, repo *storage.Repository, prefix string, spec domain.TriggerDagRunSpec) (up, down string) {
	t.Helper()
	n := time.Now().UnixNano()
	up, down = fmt.Sprintf("%s_up_%d", prefix, n), fmt.Sprintf("%s_down_%d", prefix, n)
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: down, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{{TaskID: "work", Type: domain.TaskTypeBash, Entrypoint: "true"}}})
	spec.TriggerDagID = down
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: up, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{
			{TaskID: "kick", Type: domain.TaskTypeTriggerDagRun, TriggerDagRun: &spec},
			{TaskID: "after", Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: []string{"kick"}},
		}})
	return up, down
}

func newTriggerScheduler(store *storage.SchedulerStore, repo *storage.Repository) (*scheduler.Scheduler, *waitRecordingDispatcher) {
	disp := &waitRecordingDispatcher{}
	sched := scheduler.NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	sched.SetDispatcher(disp)
	sched.SetRunTriggerer(repo)
	sched.SetLeading(true)
	return sched, disp
}

func stepN(t *testing.T, ctx context.Context, sched *scheduler.Scheduler, times int) {
	t.Helper()
	for range times {
		if err := sched.Step(ctx); err != nil {
			t.Fatalf("step: %v", err)
		}
	}
}

// TestTriggerDagRunWaitsForTheRunItCreatesIntegration (ADR 0103 item 4,
// #2343): over the real store and tick, the trigger task defers with no
// dispatch, creates one run of the target DAG with the derived id, the conf
// and the source run's logical date, records the source and an audit entry,
// waits while the run is not done, and succeeds on the tick after the run
// succeeds (an hour poke interval: only the wake ends the wait).
func TestTriggerDagRunWaitsForTheRunItCreatesIntegration(t *testing.T) {
	pg, repo, store, _, ctx := openExecPG(t)
	up, down := triggerDags(t, ctx, repo, "trig", domain.TriggerDagRunSpec{
		Conf: []byte(`{"region":"eu"}`), LogicalDateFromRun: true, WaitForCompletion: true, PokeIntervalSeconds: 3600})
	logical := time.Now().UTC().Truncate(time.Hour)
	runAt(t, ctx, repo, up, "u1", logical)
	sched, disp := newTriggerScheduler(store, repo)
	stepN(t, ctx, sched, 4)
	if st := taskStates(t, ctx, repo, up, "u1")["kick"]; st != domain.TaskStateDeferred {
		t.Fatalf("kick = %s, want deferred while the run it created is not done", st)
	}
	for _, d := range disp.tasks {
		if d == "kick" {
			t.Fatal("the trigger task was dispatched")
		}
	}
	src := runUUIDOf(t, ctx, store, up, "u1")
	childID := scheduler.TriggeredRunID(src, "kick")
	var count int
	var conf, by string
	var childLogical time.Time
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) OVER (), r.conf::text, r.logical_date, r.triggered_by_run_id::text || '/' || r.triggered_by_task_id
		FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1`, down).Scan(&count, &conf, &childLogical, &by); err != nil {
		t.Fatalf("reading the created run: %v", err)
	}
	if count != 1 || conf != `{"region": "eu"}` || !childLogical.Equal(logical) || by != src+"/kick" {
		t.Errorf("created run: count %d conf %s logical %v by %s", count, conf, childLogical, by)
	}
	runUUIDOf(t, ctx, store, down, childID) // it is the derived id
	if got, gerr := repo.GetDagRun(ctx, domain.DefaultTenant, down, childID); gerr != nil || got.TriggeredByTaskID != "kick" {
		t.Errorf("GetDagRun of the created run: TriggeredByTaskID %q (%v), want kick", got.TriggeredByTaskID, gerr)
	}
	var audits int
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_log WHERE action = 'dagrun.operator.trigger' AND resource_id = $1
		AND metadata->>'source_dag_id' = $2 AND metadata->>'source_task_id' = 'kick'`, down, up).Scan(&audits); err != nil {
		t.Fatal(err)
	}
	if audits != 1 {
		t.Errorf("audit entries = %d, want one for the created run", audits)
	}

	// The child's task succeeds, as its agent would report.
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances ti SET state='success', ended_at=now()
		FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE ti.dag_run_id = r.id AND d.dag_id = $1`, down); err != nil {
		t.Fatal(err)
	}
	stepN(t, ctx, sched, 3)
	states := taskStates(t, ctx, repo, up, "u1")
	if states["kick"] != domain.TaskStateSuccess {
		t.Fatalf("kick = %s, want success once the run it created succeeded", states["kick"])
	}
	if states["after"] != domain.TaskStateQueued {
		t.Errorf("after = %s, want queued behind the finished trigger", states["after"])
	}
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1`, down).Scan(&count); err != nil || count != 1 {
		t.Errorf("runs of %s = %d (%v), want still one", down, count, err)
	}
}

// TestTriggerRunFromTaskIntegration: the store's answers for each case: a
// create, the same attempt again, a run someone else created (conflict, skip,
// reset), a new attempt of the task, a paused or missing DAG, another tenant
// and a source task that is no longer deferred.
func TestTriggerRunFromTaskIntegration(t *testing.T) {
	pg, repo, store, _, ctx := openExecPG(t)
	up, down := triggerDags(t, ctx, repo, "trigs", domain.TriggerDagRunSpec{PokeIntervalSeconds: 3600})
	runAt(t, ctx, repo, up, "u1", time.Now().UTC())
	// Defer kick with no triggerer, so the test drives every call itself.
	bare := scheduler.NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	bare.SetDispatcher(&waitRecordingDispatcher{})
	bare.SetLeading(true)
	stepN(t, ctx, bare, 3)
	if st := taskStates(t, ctx, repo, up, "u1")["kick"]; st != domain.TaskStateDeferred {
		t.Fatalf("kick = %s, want deferred", st)
	}
	var tenant string
	runs, err := store.ActiveRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	src := runUUIDOf(t, ctx, store, up, "u1")
	for _, r := range runs {
		if r.RunID == src {
			tenant = r.TenantID
		}
	}
	req := scheduler.TriggerRequest{TenantID: tenant, SourceRunID: src, SourceDagID: up, SourceTaskID: "kick",
		DagID: down, RunID: "child", LogicalDate: time.Now().UTC()}
	call := func(r scheduler.TriggerRequest, want scheduler.TriggerResult) scheduler.TriggerOutcome {
		t.Helper()
		out, err := repo.TriggerRunFromTask(ctx, r)
		if err != nil {
			t.Fatalf("TriggerRunFromTask(%+v): %v", r, err)
		}
		if out.Result != want {
			t.Fatalf("result = %s, want %s", out.Result, want)
		}
		return out
	}
	runsOf := func(runID string) int {
		t.Helper()
		var n int
		if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1 AND r.run_id = $2`, down, runID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	created := call(req, scheduler.TriggerCreated)
	if created.RunState != domain.DagRunStateQueued {
		t.Errorf("created run state %s, want queued", created.RunState)
	}
	call(req, scheduler.TriggerExisting)
	if runsOf("child") != 1 {
		t.Fatal("a second call created a second run")
	}

	// A run with the id that the task did not create.
	runAt(t, ctx, repo, down, "taken", time.Now().UTC())
	taken := req
	taken.RunID = "taken"
	call(taken, scheduler.TriggerConflict)
	skip := taken
	skip.SkipWhenExists = true
	call(skip, scheduler.TriggerSkip)
	reset := taken
	reset.Reset = true
	call(reset, scheduler.TriggerReset)
	call(reset, scheduler.TriggerExisting) // the same attempt never resets twice
	var resets int
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_log WHERE action = 'dagrun.operator.reset' AND resource_id = $1`, down).Scan(&resets); err != nil || resets != 1 {
		t.Errorf("reset audit entries = %d (%v), want one", resets, err)
	}

	// A new attempt of the task: without reset it waits on its run again,
	// with reset it clears it.
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET attempt_epoch = attempt_epoch + 1 WHERE dag_run_id = $1 AND task_id = 'kick'`, src); err != nil {
		t.Fatal(err)
	}
	again := call(req, scheduler.TriggerExisting)
	if again.Epoch != created.Epoch+1 {
		t.Errorf("epoch %d, want the new attempt's %d", again.Epoch, created.Epoch+1)
	}
	call(req, scheduler.TriggerExisting)
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET attempt_epoch = attempt_epoch + 1 WHERE dag_run_id = $1 AND task_id = 'kick'`, src); err != nil {
		t.Fatal(err)
	}
	resetOurs := req
	resetOurs.Reset = true
	call(resetOurs, scheduler.TriggerReset)
	if runsOf("child") != 1 {
		t.Error("a reset created a run")
	}

	// Paused, missing, another tenant.
	setPaused(t, ctx, repo, down, true)
	paused := req
	paused.RunID, paused.FailWhenPaused = "p", true
	call(paused, scheduler.TriggerPaused)
	paused.FailWhenPaused = false
	call(paused, scheduler.TriggerCreated)
	missing := req
	missing.DagID = "no_such_dag_" + up
	call(missing, scheduler.TriggerMissing)
	other := req
	other.TenantID = "00000000-0000-0000-0000-00000000beef"
	call(other, scheduler.TriggerStale)

	// The source task is no longer deferred: nothing is written.
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET state = 'none' WHERE dag_run_id = $1 AND task_id = 'kick'`, src); err != nil {
		t.Fatal(err)
	}
	late := req
	late.RunID = "late"
	call(late, scheduler.TriggerStale)
	if runsOf("late") != 0 {
		t.Error("a stale task created a run")
	}
}
