//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// pastSpec registers a DAG whose task "load" sets the given past flags
// (#2350), followed by "report".
func pastSpec(t *testing.T, ctx context.Context, repo *storage.Repository, dagID string, catchup bool, load domain.TaskSpec) {
	t.Helper()
	load.TaskID, load.Type, load.Entrypoint = "load", domain.TaskTypePython, "dag:load"
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", Catchup: catchup,
		Tasks: []domain.TaskSpec{
			load,
			{TaskID: "report", Type: domain.TaskTypePython, Entrypoint: "dag:report", DependsOn: []string{"load"}},
		},
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		t.Fatalf("register: %v", err)
	}
	setPaused(t, ctx, repo, dagID, false)
}

func createRunAt(t *testing.T, ctx context.Context, repo *storage.Repository, dagID, runID, runType string, at time.Time) {
	t.Helper()
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: runID, State: domain.DagRunStateQueued, RunType: runType, LogicalDate: at,
	}); err != nil {
		t.Fatalf("create run %s: %v", runID, err)
	}
}

// setTaskState writes a task instance state of a run of dagID by hand, as the
// task's own outcome would.
func setTaskState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, dagID, runID, taskID string, st domain.TaskState) {
	t.Helper()
	tag, err := pool.Exec(ctx, `UPDATE task_instances ti SET state = $4
		FROM dag_runs r JOIN dags d ON d.id = r.dag_id
		WHERE ti.dag_run_id = r.id AND d.dag_id = $1 AND r.run_id = $2 AND ti.task_id = $3`,
		dagID, runID, taskID, string(st))
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("set %s/%s %s: rows=%d err=%v", runID, taskID, st, tag.RowsAffected(), err)
	}
}

func pastScheduler(store *storage.SchedulerStore) *scheduler.Scheduler {
	sched := scheduler.NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	sched.SetDispatcher(noopDispatcher{})
	sched.SetLeading(true)
	return sched
}

func step(t *testing.T, ctx context.Context, sched *scheduler.Scheduler, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := sched.Step(ctx); err != nil {
			t.Fatalf("step: %v", err)
		}
	}
}

// TestDependsOnPastHoldsUntilThePreviousRunSucceedsIntegration (#2350): over
// the real store and tick, load of the second run stays in none while its
// instance in the first run is active or failed, and starts once that one
// succeeds. The first run has no previous run, so its load starts at once.
func TestDependsOnPastHoldsUntilThePreviousRunSucceedsIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_hold_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{DependsOnPast: true})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0)
	createRunAt(t, ctx, repo, dagID, "r2", "scheduled", t0.Add(time.Hour))
	sched := pastScheduler(store)

	step(t, ctx, sched, 3)
	if st := taskStates(t, ctx, repo, dagID, "r1")["load"]; st != domain.TaskStateQueued {
		t.Fatalf("r1 load %s, want queued: the first run has no past", st)
	}
	if st := taskStates(t, ctx, repo, dagID, "r2")["load"]; st != domain.TaskStateNone {
		t.Fatalf("r2 load %s, want none while r1 load is queued", st)
	}

	setTaskState(t, ctx, pool, dagID, "r1", "load", domain.TaskStateFailed)
	step(t, ctx, sched, 2)
	if st := taskStates(t, ctx, repo, dagID, "r2")["load"]; st != domain.TaskStateNone {
		t.Fatalf("r2 load %s, want none while r1 load failed", st)
	}

	setTaskState(t, ctx, pool, dagID, "r1", "load", domain.TaskStateSuccess)
	step(t, ctx, sched, 2)
	if st := taskStates(t, ctx, repo, dagID, "r2")["load"]; st != domain.TaskStateQueued {
		t.Errorf("r2 load %s, want queued once r1 load succeeded", st)
	}
}

// TestDependsOnPastPreviousRunFollowsCatchupIntegration: with catchup on, the
// previous run is the latest earlier run that is not manual; with catchup
// off, any run counts, as Airflow's PrevDagrunDep reads it.
func TestDependsOnPastPreviousRunFollowsCatchupIntegration(t *testing.T) {
	for _, catchup := range []bool{true, false} {
		t.Run(fmt.Sprintf("catchup=%v", catchup), func(t *testing.T) {
			repo, store, ctx := openRepo(t)
			pool := testPool(t, ctx)
			dagID := fmt.Sprintf("past_catchup_%v_%d", catchup, time.Now().UnixNano())
			pastSpec(t, ctx, repo, dagID, catchup, domain.TaskSpec{})
			t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			createRunAt(t, ctx, repo, dagID, "r0", "scheduled", t0)
			createRunAt(t, ctx, repo, dagID, "m1", "manual", t0.Add(30*time.Minute))
			createRunAt(t, ctx, repo, dagID, "r2", "scheduled", t0.Add(time.Hour))
			// Materialize every run with a spec that does not wait, then turn
			// depends_on_past on in a new version r2 is pinned to.
			step(t, ctx, pastScheduler(store), 1)
			setTaskState(t, ctx, pool, dagID, "r0", "load", domain.TaskStateFailed)
			setTaskState(t, ctx, pool, dagID, "m1", "load", domain.TaskStateSuccess)
			setTaskState(t, ctx, pool, dagID, "r2", "load", domain.TaskStateNone)
			pinToPastVersion(t, ctx, repo, pool, dagID, catchup, "r2")

			r2 := activeRuns(t, ctx, store, dagID)["r2"]
			if r2.Past == nil {
				t.Fatal("r2 has no previous run loaded")
			}
			want := domain.TaskStateSuccess
			if catchup {
				want = domain.TaskStateFailed
			}
			if got := r2.Past.States["load"]; got != want {
				t.Errorf("previous load %s, want %s", got, want)
			}
		})
	}
}

// pinToPastVersion registers v2 of the DAG with depends_on_past and
// ignore_first_depends_on_past on load, and pins the run to it.
func pinToPastVersion(t *testing.T, ctx context.Context, repo *storage.Repository, pool *pgxpool.Pool, dagID string, catchup bool, runID string) {
	t.Helper()
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: dagID, DagVersion: "v2", Image: "img:v2", Catchup: catchup,
		Tasks: []domain.TaskSpec{
			{TaskID: "load", Type: domain.TaskTypePython, Entrypoint: "dag:load", DependsOnPast: true, IgnoreFirstDependsOnPast: true},
			{TaskID: "report", Type: domain.TaskTypePython, Entrypoint: "dag:report", DependsOn: []string{"load"}},
		},
	}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		t.Fatalf("register v2: %v", err)
	}
	tag, err := pool.Exec(ctx, `UPDATE dag_runs r SET dag_version_id = v.id
		FROM dags d JOIN dag_versions v ON v.dag_id = d.id AND v.version = 'v2'
		WHERE r.dag_id = d.id AND d.dag_id = $1 AND r.run_id = $2`, dagID, runID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("pin %s to v2: rows=%d err=%v", runID, tag.RowsAffected(), err)
	}
}

// TestDependsOnPastEarlierInstanceIntegration: when the previous run has no
// instance of the task, Earlier says whether any earlier run has one, which
// ignore_first_depends_on_past reads.
func TestDependsOnPastEarlierInstanceIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_first_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r0", "scheduled", t0)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0.Add(time.Hour))
	createRunAt(t, ctx, repo, dagID, "r2", "scheduled", t0.Add(2*time.Hour))
	step(t, ctx, pastScheduler(store), 1)
	setTaskState(t, ctx, pool, dagID, "r2", "load", domain.TaskStateNone)
	pinToPastVersion(t, ctx, repo, pool, dagID, false, "r2")
	deleteTask := func(runID string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `DELETE FROM task_instances ti USING dag_runs r, dags d
			WHERE ti.dag_run_id = r.id AND r.dag_id = d.id AND d.dag_id = $1 AND r.run_id = $2
			AND ti.task_id = 'load'`, dagID, runID); err != nil {
			t.Fatalf("delete load of %s: %v", runID, err)
		}
	}

	deleteTask("r1")
	r2 := activeRuns(t, ctx, store, dagID)["r2"]
	if r2.Past == nil {
		t.Fatal("r2 has no previous run loaded")
	}
	if _, ok := r2.Past.States["load"]; ok {
		t.Fatal("previous load present, want absent")
	}
	if !r2.Past.Earlier["load"] {
		t.Error("Earlier[load] false, want true: r0 has an instance")
	}

	deleteTask("r0")
	if r2 = activeRuns(t, ctx, store, dagID)["r2"]; r2.Past == nil || r2.Past.Earlier["load"] {
		t.Errorf("Earlier[load] true or past missing (%+v), want false: no earlier instance", r2.Past)
	}
	step(t, ctx, pastScheduler(store), 2)
	if st := taskStates(t, ctx, repo, dagID, "r2")["load"]; st != domain.TaskStateQueued {
		t.Errorf("r2 load %s, want queued under ignore_first_depends_on_past", st)
	}
}

// TestNoPastLoadedWithoutADependsOnPastTaskIntegration: a run with no task
// that waits on its past costs no read of its previous run.
func TestNoPastLoadedWithoutADependsOnPastTaskIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	dagID := fmt.Sprintf("past_none_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r0", "scheduled", t0)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0.Add(time.Hour))
	if r1 := activeRuns(t, ctx, store, dagID)["r1"]; r1.Past != nil {
		t.Errorf("Past = %+v, want nil", r1.Past)
	}
}

// TestPastQueriesStayInTheRunsTenantIntegration: the previous-run reads
// (#2350) find nothing when a run is sent with another tenant's id.
func TestPastQueriesStayInTheRunsTenantIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_tenant_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r0", "scheduled", t0)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0.Add(time.Hour))
	var r0, r1, owner pgtype.UUID
	if err := pool.QueryRow(ctx, `SELECT r.tenant_id,
		(SELECT id FROM dag_runs WHERE dag_id = d.id AND run_id = 'r0'),
		(SELECT id FROM dag_runs WHERE dag_id = d.id AND run_id = 'r1')
		FROM dags d JOIN dag_runs r ON r.dag_id = d.id WHERE d.dag_id = $1 LIMIT 1`, dagID).Scan(&owner, &r0, &r1); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO task_instances (tenant_id, dag_run_id, task_id, operator)
		VALUES ($1, $2, 'load', 'python')`, owner, r0); err != nil {
		t.Fatal(err)
	}
	var other pgtype.UUID
	name := uniqueTenant("past-b")
	if err := pool.QueryRow(ctx, `INSERT INTO tenants (name, display_name) VALUES ($1, $1) RETURNING id`, name).Scan(&other); err != nil {
		t.Fatal(err)
	}
	q := queries.New(pool)
	for _, tc := range []struct {
		name string
		as   pgtype.UUID
		want int
	}{{"owner", owner, 1}, {"other tenant", other, 0}} {
		prev, err := q.ListPreviousDagRuns(ctx, queries.ListPreviousDagRunsParams{
			RunIds: []pgtype.UUID{r1}, TenantIds: []pgtype.UUID{tc.as}, Catchup: []bool{false},
		})
		if err != nil || len(prev) != tc.want {
			t.Errorf("%s: ListPreviousDagRuns = %d rows, %v; want %d", tc.name, len(prev), err, tc.want)
		}
		earlier, err := q.ListTasksWithEarlierInstance(ctx, queries.ListTasksWithEarlierInstanceParams{
			RunIds: []pgtype.UUID{r1}, TenantIds: []pgtype.UUID{tc.as}, TaskIds: []string{"load"},
		})
		if err != nil || len(earlier) != tc.want {
			t.Errorf("%s: ListTasksWithEarlierInstance = %d rows, %v; want %d", tc.name, len(earlier), err, tc.want)
		}
	}
}

// TestWaitForDownstreamHoldsOnThePreviousDownstreamIntegration: with
// wait_for_downstream, load of the second run waits for report of the first
// too, so the read carries the downstream task's previous state.
func TestWaitForDownstreamHoldsOnThePreviousDownstreamIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_wfd_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{DependsOnPast: true, WaitForDownstream: true})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0)
	createRunAt(t, ctx, repo, dagID, "r2", "scheduled", t0.Add(time.Hour))
	sched := pastScheduler(store)
	step(t, ctx, sched, 1)
	setTaskState(t, ctx, pool, dagID, "r1", "load", domain.TaskStateSuccess)
	setTaskState(t, ctx, pool, dagID, "r1", "report", domain.TaskStateRunning)
	step(t, ctx, sched, 2)
	if st := taskStates(t, ctx, repo, dagID, "r2")["load"]; st != domain.TaskStateNone {
		t.Fatalf("r2 load %s, want none while r1 report runs", st)
	}
	setTaskState(t, ctx, pool, dagID, "r1", "report", domain.TaskStateSuccess)
	step(t, ctx, sched, 2)
	if st := taskStates(t, ctx, repo, dagID, "r2")["load"]; st != domain.TaskStateQueued {
		t.Errorf("r2 load %s, want queued once r1 report succeeded", st)
	}
}

// TestPastReadOnlyWhileATaskWaitsIntegration: once the waiting task left
// none, its run reads no previous run on later ticks, and Earlier is read
// only for a task the previous run has no instance of.
func TestPastReadOnlyWhileATaskWaitsIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_cost_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{DependsOnPast: true, IgnoreFirstDependsOnPast: true})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r0", "scheduled", t0)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0.Add(time.Hour))
	createRunAt(t, ctx, repo, dagID, "r2", "scheduled", t0.Add(2*time.Hour))
	sched := pastScheduler(store)
	step(t, ctx, sched, 1)
	setTaskState(t, ctx, pool, dagID, "r1", "load", domain.TaskStateRunning)
	r2 := activeRuns(t, ctx, store, dagID)["r2"]
	if r2.Past == nil || r2.Past.Earlier != nil {
		t.Fatalf("Past = %+v, want loaded with no Earlier: r1 has an instance of load", r2.Past)
	}
	setTaskState(t, ctx, pool, dagID, "r2", "load", domain.TaskStateQueued)
	if r2 = activeRuns(t, ctx, store, dagID)["r2"]; r2.Past != nil {
		t.Errorf("Past = %+v, want nil once load left none", r2.Past)
	}
}

// TestDependsOnPastPassesOverAMissedSlotIntegration: a slot a DAG with
// catchup off skipped is recorded as a failed run with no task instances
// (#2631). Airflow has no run there, so it is not the previous run: load
// waits on the last run that ran.
func TestDependsOnPastPassesOverAMissedSlotIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_missed_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{DependsOnPast: true})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0)
	step(t, ctx, pastScheduler(store), 1)
	setTaskState(t, ctx, pool, dagID, "r1", "load", domain.TaskStateSuccess)
	if _, err := pool.Exec(ctx, `INSERT INTO dag_runs (tenant_id, dag_id, dag_version_id, run_id, logical_date, state, trigger, ended_at)
		SELECT d.tenant_id, d.id, d.current_version_id, 'missed', $2, 'failed', 'scheduled', now()
		FROM dags d WHERE d.dag_id = $1`, dagID, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	createRunAt(t, ctx, repo, dagID, "r2", "scheduled", t0.Add(2*time.Hour))
	step(t, ctx, pastScheduler(store), 3)
	if st := taskStates(t, ctx, repo, dagID, "r2")["load"]; st != domain.TaskStateQueued {
		t.Fatalf("r2 load %s, want queued: r1's load succeeded and the missed slot is not a previous run", st)
	}
}

// TestDependsOnPastOrdersRunsOnOneLogicalDateIntegration: two runs on one
// logical date (a manual run next to a scheduled one) are ordered by
// creation, so the later one waits on the earlier instead of both starting.
func TestDependsOnPastOrdersRunsOnOneLogicalDateIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_tie_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{DependsOnPast: true})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "scheduled__a", "scheduled", t0)
	// Run ids are ordered by the millisecond they were made in and not within
	// one, so the second run is made in a later millisecond.
	time.Sleep(2 * time.Millisecond)
	createRunAt(t, ctx, repo, dagID, "manual__a", "manual", t0)
	step(t, ctx, pastScheduler(store), 3)
	first := taskStates(t, ctx, repo, dagID, "scheduled__a")["load"]
	second := taskStates(t, ctx, repo, dagID, "manual__a")["load"]
	if first != domain.TaskStateQueued || second != domain.TaskStateNone {
		t.Fatalf("load: first run %s, second run %s; want queued and none", first, second)
	}
	setTaskState(t, ctx, pool, dagID, "scheduled__a", "load", domain.TaskStateSuccess)
	step(t, ctx, pastScheduler(store), 2)
	if st := taskStates(t, ctx, repo, dagID, "manual__a")["load"]; st != domain.TaskStateQueued {
		t.Errorf("second run load %s, want queued once the first succeeded", st)
	}
}

// TestDependsOnPastBeforeStartDateIntegration: with catchup on, a previous
// run before the DAG's start_date does not hold the task, as Airflow's rule
// for a task that was not active back then.
func TestDependsOnPastBeforeStartDateIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_start_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, true, domain.TaskSpec{})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r0", "scheduled", t0)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0.Add(24*time.Hour))
	step(t, ctx, pastScheduler(store), 1)
	setTaskState(t, ctx, pool, dagID, "r0", "load", domain.TaskStateFailed)
	setTaskState(t, ctx, pool, dagID, "r1", "load", domain.TaskStateNone)
	// With catchup off, Airflow reads any previous run, start_date or not.
	for _, c := range []struct {
		start   string
		catchup bool
		past    bool
	}{{"2026-01-01T12:00:00Z", true, false}, {"2025-12-01T00:00:00Z", true, true}, {"2026-01-01T12:00:00Z", false, true}} {
		pinToVersion(t, ctx, repo, pool, dagID, "r1", domain.DAGSpec{
			SchemaVersion: "1.0", DagID: dagID, DagVersion: fmt.Sprintf("s%s-%v", c.start, c.catchup), Image: "img:v1",
			Catchup: c.catchup, StartDate: c.start,
			Tasks: []domain.TaskSpec{
				{TaskID: "load", Type: domain.TaskTypePython, Entrypoint: "dag:load", DependsOnPast: true},
				{TaskID: "report", Type: domain.TaskTypePython, Entrypoint: "dag:report", DependsOn: []string{"load"}},
			},
		})
		if r1 := activeRuns(t, ctx, store, dagID)["r1"]; (r1.Past != nil) != c.past {
			t.Errorf("start_date %s catchup %v: Past = %+v, want loaded %v", c.start, c.catchup, r1.Past, c.past)
		}
	}
}

// TestDependsOnPastQueuedPreviousRunIntegration: a previous run still
// queued has no task instances yet; the read says so, so the task waits.
func TestDependsOnPastQueuedPreviousRunIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	pool := testPool(t, ctx)
	dagID := fmt.Sprintf("past_queued_%d", time.Now().UnixNano())
	pastSpec(t, ctx, repo, dagID, false, domain.TaskSpec{DependsOnPast: true, IgnoreFirstDependsOnPast: true})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	createRunAt(t, ctx, repo, dagID, "r2", "scheduled", t0.Add(time.Hour))
	step(t, ctx, pastScheduler(store), 1)
	setTaskState(t, ctx, pool, dagID, "r2", "load", domain.TaskStateNone)
	createRunAt(t, ctx, repo, dagID, "r1", "scheduled", t0)
	r2 := activeRuns(t, ctx, store, dagID)["r2"]
	if r2.Past == nil || !r2.Past.Queued {
		t.Errorf("Past = %+v, want Queued: r1 is queued with no task instances", r2.Past)
	}
}

// pinToVersion registers spec as a new version of the DAG and pins the run
// to it.
func pinToVersion(t *testing.T, ctx context.Context, repo *storage.Repository, pool *pgxpool.Pool, dagID, runID string, spec domain.DAGSpec) {
	t.Helper()
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		t.Fatalf("register %s: %v", spec.DagVersion, err)
	}
	tag, err := pool.Exec(ctx, `UPDATE dag_runs r SET dag_version_id = v.id
		FROM dags d JOIN dag_versions v ON v.dag_id = d.id AND v.version = $3
		WHERE r.dag_id = d.id AND d.dag_id = $1 AND r.run_id = $2`, dagID, runID, spec.DagVersion)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("pin %s to %s: rows=%d err=%v", runID, spec.DagVersion, tag.RowsAffected(), err)
	}
}
