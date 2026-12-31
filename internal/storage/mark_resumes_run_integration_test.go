//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// markFixture is a run of start >> broken >> after, plus a task "alone" with
// no edges, driven to the end the test asks for.
type markFixture struct {
	repo    *storage.Repository
	pg      *storage.Postgres
	ctx     context.Context
	dagID   string
	runUUID string
}

// seedMarkRun registers the DAG, creates run r1 and plays the transitions in
// order, then sets the run's state. Every task that ends goes through running
// first, as a task that ran does.
func seedMarkRun(t *testing.T, steps []markStep, runState domain.DagRunState) markFixture {
	t.Helper()
	repo, sched, pg, ctx := openInfra(t)
	dagID := fmt.Sprintf("mark_resume_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{
		{TaskID: "start", Type: domain.TaskTypePython},
		{TaskID: "broken", Type: domain.TaskTypePython, DependsOn: []string{"start"}},
		{TaskID: "after", Type: domain.TaskTypePython, DependsOn: []string{"broken"}},
		{TaskID: "alone", Type: domain.TaskTypePython},
	}
	registerSpec(t, repo, ctx, dagID, tasks)
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "r1", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	runUUID := resolveRunUUID(t, sched, ctx, dagID)
	if err := sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	for _, s := range steps {
		if err := sched.ApplyTransition(ctx, runUUID, s.task, s.state); err != nil {
			t.Fatalf("transition %s to %s: %v", s.task, s.state, err)
		}
	}
	if runState.IsTerminal() {
		if err := repo.SetDagRunState(ctx, "default", dagID, "r1", string(runState)); err != nil {
			t.Fatalf("set run %s: %v", runState, err)
		}
	}
	return markFixture{repo: repo, pg: pg, ctx: ctx, dagID: dagID, runUUID: runUUID}
}

// markStep is one transition of seedMarkRun.
type markStep struct {
	task  string
	state domain.TaskState
}

// ran is the transitions of a task that ran and ended in state.
func ran(task string, state domain.TaskState) []markStep {
	return []markStep{{task, domain.TaskStateRunning}, {task, state}}
}

// failedRun is start success, broken failed, after upstream_failed, alone
// success, the run failed.
func failedRunSteps() []markStep {
	steps := append(ran("start", domain.TaskStateSuccess), ran("broken", domain.TaskStateFailed)...)
	steps = append(steps, markStep{"after", domain.TaskStateUpstreamFailed})
	return append(steps, ran("alone", domain.TaskStateSuccess)...)
}

// task reads a task instance's state and try_number.
func (f markFixture) task(t *testing.T, taskID string) (state string, try int) {
	t.Helper()
	if err := f.pg.Pool.QueryRow(f.ctx,
		`SELECT state::text, try_number FROM task_instances WHERE dag_run_id = $1::uuid AND task_id = $2`, f.runUUID, taskID,
	).Scan(&state, &try); err != nil {
		t.Fatalf("read %s: %v", taskID, err)
	}
	return state, try
}

// run reads the run's state.
func (f markFixture) run(t *testing.T) string {
	t.Helper()
	var state string
	if err := f.pg.Pool.QueryRow(f.ctx, `SELECT state::text FROM dag_runs WHERE id = $1::uuid`, f.runUUID).Scan(&state); err != nil {
		t.Fatalf("read run: %v", err)
	}
	return state
}

// TestMarkSuccessResumesTheRun is #3108. On Apache Airflow 3.3, the
// reference, marking a task's state also clears its downstream tasks that are
// failed or upstream_failed, and a run they belong to that had finished goes
// back to queued, so the downstream runs once its trigger rule is met. Dexaflow
// used to write the state alone: the run stayed failed and the downstream
// upstream_failed for good.
func TestMarkSuccessResumesTheRun(t *testing.T) {
	t.Run("a failed run is re-opened and its downstream cleared", func(t *testing.T) {
		f := seedMarkRun(t, failedRunSteps(), domain.DagRunStateFailed)
		if err := f.repo.SetTaskInstanceState(f.ctx, "default", f.dagID, "r1", "broken", "success"); err != nil {
			t.Fatalf("mark: %v", err)
		}
		if state, _ := f.task(t, "broken"); state != "success" {
			t.Errorf("broken = %s, want success", state)
		}
		// after never ran, so the clear keeps its try (#3109).
		if state, try := f.task(t, "after"); state != "none" || try != 1 {
			t.Errorf("after = %s on try %d, want none on try 1: the downstream is cleared to run", state, try)
		}
		if state, try := f.task(t, "alone"); state != "success" || try != 1 {
			t.Errorf("alone = %s on try %d, want success kept: only the marked task's downstream is cleared", state, try)
		}
		if state, _ := f.task(t, "start"); state != "success" {
			t.Errorf("start = %s, want success kept: upstream is never cleared", state)
		}
		if got := f.run(t); got != string(domain.DagRunStateQueued) {
			t.Errorf("run = %s, want queued: the run is re-opened so the scheduler plans the downstream", got)
		}
	})

	t.Run("nothing downstream to clear leaves the run as it is", func(t *testing.T) {
		steps := append(ran("start", domain.TaskStateSuccess), ran("broken", domain.TaskStateSuccess)...)
		steps = append(steps, ran("after", domain.TaskStateFailed)...)
		steps = append(steps, ran("alone", domain.TaskStateSuccess)...)
		f := seedMarkRun(t, steps, domain.DagRunStateFailed)
		if err := f.repo.SetTaskInstanceState(f.ctx, "default", f.dagID, "r1", "after", "success"); err != nil {
			t.Fatalf("mark: %v", err)
		}
		if state, try := f.task(t, "after"); state != "success" || try != 1 {
			t.Errorf("after = %s on try %d, want success on try 1: the marked task itself is never cleared", state, try)
		}
		if got := f.run(t); got != string(domain.DagRunStateFailed) {
			t.Errorf("run = %s, want failed: Airflow re-opens a run only when the mark cleared a task", got)
		}
	})

	t.Run("a run still running keeps its state", func(t *testing.T) {
		steps := append(ran("start", domain.TaskStateSuccess), ran("broken", domain.TaskStateFailed)...)
		steps = append(steps, markStep{"after", domain.TaskStateUpstreamFailed}, markStep{"alone", domain.TaskStateRunning})
		f := seedMarkRun(t, steps, domain.DagRunStateRunning)
		if err := f.repo.SetTaskInstanceState(f.ctx, "default", f.dagID, "r1", "broken", "success"); err != nil {
			t.Fatalf("mark: %v", err)
		}
		if state, _ := f.task(t, "after"); state != "none" {
			t.Errorf("after = %s, want none", state)
		}
		if got := f.run(t); got != string(domain.DagRunStateRunning) {
			t.Errorf("run = %s, want running: a run that has not finished is not re-opened", got)
		}
		if state, _ := f.task(t, "alone"); state != "running" {
			t.Errorf("alone = %s, want running untouched", state)
		}
	})

	t.Run("marking failed clears the downstream too", func(t *testing.T) {
		steps := append(ran("start", domain.TaskStateSuccess), ran("broken", domain.TaskStateFailed)...)
		steps = append(steps, markStep{"after", domain.TaskStateUpstreamFailed})
		steps = append(steps, ran("alone", domain.TaskStateSuccess)...)
		f := seedMarkRun(t, steps, domain.DagRunStateFailed)
		if err := f.repo.SetTaskInstanceState(f.ctx, "default", f.dagID, "r1", "start", "failed"); err != nil {
			t.Fatalf("mark: %v", err)
		}
		// broken is failed and downstream of start, so it is cleared with
		// after, as Airflow's set_task_instance_state does for any state.
		for _, id := range []string{"broken", "after"} {
			if state, _ := f.task(t, id); state != "none" {
				t.Errorf("%s = %s, want none", id, state)
			}
		}
		if got := f.run(t); got != string(domain.DagRunStateQueued) {
			t.Errorf("run = %s, want queued", got)
		}
	})
}

// TestMarkReopensARunThatFinishedDuringTheMark is the race of #3108's review:
// the run is read running before the mark's transaction, and the scheduler
// settles it failed before the mark commits. The mark must decide the
// re-open on the run as it is inside its transaction, or the downstream it
// cleared is left in a finished run the scheduler never plans again.
func TestMarkReopensARunThatFinishedDuringTheMark(t *testing.T) {
	steps := append(ran("start", domain.TaskStateSuccess), ran("broken", domain.TaskStateFailed)...)
	steps = append(steps, markStep{"after", domain.TaskStateUpstreamFailed}, markStep{"alone", domain.TaskStateRunning})
	steps = append(steps, markStep{"alone", domain.TaskStateSuccess})
	f := seedMarkRun(t, steps, domain.DagRunStateRunning)

	// The settle holds the run row, uncommitted, while the mark runs: the
	// mark's first read still sees the run running.
	settle, err := f.pg.Pool.Begin(f.ctx)
	if err != nil {
		t.Fatalf("begin settle: %v", err)
	}
	defer func() { _ = settle.Rollback(f.ctx) }()
	if _, err := settle.Exec(f.ctx,
		`UPDATE dag_runs SET state = 'failed', ended_at = now() WHERE id = $1::uuid`, f.runUUID); err != nil {
		t.Fatalf("settle: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- f.repo.SetTaskInstanceState(f.ctx, "default", f.dagID, "r1", "broken", "success") }()
	select {
	case err := <-done:
		// The mark did not wait for the run: it committed first.
		if err != nil {
			t.Fatalf("mark: %v", err)
		}
		if err := settle.Commit(f.ctx); err != nil {
			t.Fatalf("commit settle: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		if err := settle.Commit(f.ctx); err != nil {
			t.Fatalf("commit settle: %v", err)
		}
		if err := <-done; err != nil {
			t.Fatalf("mark: %v", err)
		}
	}

	if state, _ := f.task(t, "after"); state != "none" {
		t.Errorf("after = %s, want none", state)
	}
	if got := f.run(t); got != string(domain.DagRunStateQueued) {
		t.Errorf("run = %s, want queued: the run finished before the mark committed, so the mark re-opens it", got)
	}
}
