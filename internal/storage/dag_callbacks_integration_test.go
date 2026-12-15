//go:build integration

package storage_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// callbackFixture is a running run of a DAG that declares a DAG-level
// on_failure_callback (ADR 0113), with one task instance.
type callbackFixture struct {
	repo   *storage.Repository
	sched  *storage.SchedulerStore
	pg     *storage.Postgres
	dagID  string
	runID  string
	runRow pgtype.UUID
	tenant pgtype.UUID
}

func newCallbackFixture(t *testing.T, callbacks []string) (callbackFixture, context.Context) {
	t.Helper()
	return newCallbackFixtureIn(t, "default", callbacks)
}

// newCallbackFixtureIn is newCallbackFixture in the named tenant.
func newCallbackFixtureIn(t *testing.T, tenant string, callbacks []string) (callbackFixture, context.Context) {
	t.Helper()
	repo, sched, ctx := openRepo(t)
	pg := openPG(t)
	f := callbackFixture{repo: repo, sched: sched, pg: pg, dagID: fmt.Sprintf("cb_%d", time.Now().UnixNano()), runID: "r1"}
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: f.dagID, DagVersion: "v1", Image: "img:v1",
		DagCallbacks: callbacks, DagModule: "dag",
		Callbacks: &domain.DagCallbackScope{StartWithinSeconds: 120, TimeoutSeconds: 30},
		Tasks: []domain.TaskSpec{
			{TaskID: "extract", Type: domain.TaskTypePython, Entrypoint: "dag:extract"},
			{TaskID: "load", Type: domain.TaskTypePython, Entrypoint: "dag:load", DependsOn: []string{"extract"}},
		},
	}
	if len(callbacks) == 0 {
		spec.DagModule, spec.Callbacks = "", nil
	}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.RegisterDagVersion(ctx, tenant, spec, hash); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err = repo.CreateDagRun(ctx, tenant, f.dagID, domain.DagRun{
		RunID: f.runID, LogicalDate: time.Now().UTC(), State: domain.DagRunStateQueued, RunType: "manual",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err = pg.Pool.QueryRow(ctx, `
		SELECT r.id, r.tenant_id FROM dag_runs r JOIN dags d ON d.id = r.dag_id
		WHERE d.dag_id = $1 AND r.run_id = $2`, f.dagID, f.runID).Scan(&f.runRow, &f.tenant); err != nil {
		t.Fatal(err)
	}
	for _, task := range []string{"extract", "load"} {
		if _, err = pg.Queries.CreateTaskInstance(ctx, queries.CreateTaskInstanceParams{
			TenantID: f.tenant, DagRunID: f.runRow, TaskID: task, Operator: "python",
			MaxTries: 1, State: queries.TaskStateFailed, PoolSlots: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	f.exec(t, `UPDATE dag_runs SET state = 'running' WHERE id = $1`, f.runRow)
	return f, ctx
}

func (f callbackFixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := f.pg.Pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func (f callbackFixture) runUUID() string { return uuidText(f.runRow) }

func uuidText(u pgtype.UUID) string {
	b := u.Bytes
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// callbackRow reads the run's callback attempt, ok false when it has none.
func (f callbackFixture) callbackRow(t *testing.T) (state string, try, epoch, maxTries int, ok bool) {
	t.Helper()
	rows, err := f.pg.Pool.Query(context.Background(), `
		SELECT state::text, try_number, attempt_epoch, max_tries FROM task_instances
		WHERE dag_run_id = $1 AND type = 'dag_callback' AND task_id = '__dag_callback__'`, f.runRow)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
		if err := rows.Scan(&state, &try, &epoch, &maxTries); err != nil {
			t.Fatal(err)
		}
	}
	if n > 1 {
		t.Fatalf("run has %d callback rows, want at most one", n)
	}
	return state, try, epoch, maxTries, n == 1
}

func (f callbackFixture) claimedAt(t *testing.T) pgtype.Timestamptz {
	t.Helper()
	var at pgtype.Timestamptz
	if err := f.pg.Pool.QueryRow(context.Background(), `SELECT callback_claimed_at FROM dag_runs WHERE id = $1`, f.runRow).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

func (f callbackFixture) settle(t *testing.T, ctx context.Context, claim bool) bool {
	t.Helper()
	moved, err := f.sched.SettleRun(ctx, scheduler.RunSettle{
		RunID: f.runUUID(), TenantID: uuidText(f.tenant),
		From: domain.DagRunStateRunning, To: domain.DagRunStateFailed, ClaimCallback: claim,
	})
	if err != nil {
		t.Fatalf("SettleRun: %v", err)
	}
	return moved
}

// The settle that claims the callback writes the claim and the callback
// attempt in one statement (ADR 0113, section 2).
func TestSettleClaimsTheCallbackWithItsAttemptIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	if !f.settle(t, ctx, true) {
		t.Fatal("SettleRun did not move the running run")
	}
	state, try, _, maxTries, ok := f.callbackRow(t)
	if !ok || state != "scheduled" || try != 1 || maxTries != 1 {
		t.Fatalf("callback row = %s try %d max %d (present %v); want scheduled, 1, 1", state, try, maxTries, ok)
	}
	if !f.claimedAt(t).Valid {
		t.Error("callback_claimed_at is NULL after a claiming settle")
	}
	// A second settle finds the run no longer running: nothing more.
	if f.settle(t, ctx, true) {
		t.Error("a second settle moved the run again")
	}
	if _, _, _, _, ok := f.callbackRow(t); !ok {
		t.Error("the callback row is gone")
	}
}

func TestSettleWithoutAClaimWritesNoCallbackIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, nil)
	if !f.settle(t, ctx, false) {
		t.Fatal("SettleRun did not move the running run")
	}
	if _, _, _, _, ok := f.callbackRow(t); ok {
		t.Error("a settle without a claim wrote a callback row")
	}
	if f.claimedAt(t).Valid {
		t.Error("callback_claimed_at set without a claim")
	}
}

// The settle carries its tenant: another tenant's id settles nothing and
// claims nothing.
func TestSettleNeedsTheOwningTenantIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	other := uniqueTenant("cb-other")
	var otherID pgtype.UUID
	if err := f.pg.Pool.QueryRow(ctx, `INSERT INTO tenants (name, display_name) VALUES ($1, $1) RETURNING id`, other).Scan(&otherID); err != nil {
		t.Fatal(err)
	}
	moved, err := f.sched.SettleRun(ctx, scheduler.RunSettle{
		RunID: f.runUUID(), TenantID: uuidText(otherID),
		From: domain.DagRunStateRunning, To: domain.DagRunStateFailed, ClaimCallback: true,
	})
	if err != nil || moved {
		t.Fatalf("SettleRun as another tenant = %v, %v; want false, nil", moved, err)
	}
	if _, _, _, _, ok := f.callbackRow(t); ok {
		t.Error("another tenant's settle wrote a callback row")
	}
}

// The claim and the callback row are all or nothing (ADR 0113, section 2):
// the settle's connection is killed before the statement, while it runs and
// after it committed; the run is settled with its row, or neither.
func TestSettleClaimIsAllOrNothingWhenItsConnectionDiesIntegration(t *testing.T) {
	for _, point := range []string{"before", "during", "after"} {
		t.Run(point, func(t *testing.T) {
			f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
			if point == "during" {
				// Hold the insert inside the settle statement until its
				// backend is terminated.
				fn := fmt.Sprintf("cb_hold_%d", time.Now().UnixNano())
				f.exec(t, fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN IF NEW.dag_run_id = '%s' THEN PERFORM pg_sleep(30); END IF; RETURN NEW; END $$`, fn, f.runUUID()))
				f.exec(t, fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON task_instances FOR EACH ROW EXECUTE FUNCTION %s()`, fn, fn))
				t.Cleanup(func() {
					f.exec(t, fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON task_instances`, fn))
					f.exec(t, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s()`, fn))
				})
			}
			conn, err := f.pg.Pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var pid int
			if err := conn.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			q := queries.New(conn)
			args := queries.StampDagRunStateParams{
				RunID: f.runRow, TenantID: f.tenant,
				FromState: queries.DagRunStateRunning, State: queries.DagRunStateFailed, ClaimCallback: true,
			}
			kill := func() {
				if _, err := f.pg.Pool.Exec(context.Background(), `SELECT pg_terminate_backend($1)`, pid); err != nil {
					t.Fatal(err)
				}
			}
			switch point {
			case "before":
				kill()
				_, _ = q.StampDagRunState(ctx, args) //nolint:errcheck // the connection is gone
			case "during":
				done := make(chan error, 1)
				go func() { _, err := q.StampDagRunState(ctx, args); done <- err }()
				time.Sleep(500 * time.Millisecond)
				kill()
				if err := <-done; err == nil {
					t.Fatal("the settle finished although its backend was terminated")
				}
			case "after":
				if _, err := q.StampDagRunState(ctx, args); err != nil {
					t.Fatal(err)
				}
				kill()
			}
			// The backend is gone: close the connection rather than hand it
			// back to the pool.
			_ = conn.Hijack().Close(context.Background()) //nolint:errcheck // the backend was terminated
			var state string
			if err := f.pg.Pool.QueryRow(context.Background(), `SELECT state::text FROM dag_runs WHERE id = $1`, f.runRow).Scan(&state); err != nil {
				t.Fatal(err)
			}
			_, _, _, _, hasRow := f.callbackRow(t)
			claimed := f.claimedAt(t).Valid
			settled := state == "failed"
			if settled != hasRow || settled != claimed {
				t.Fatalf("after a kill %s the settle: run %s, callback row %v, claimed %v; want all or nothing", point, state, hasRow, claimed)
			}
			if want := point == "after"; settled != want {
				t.Errorf("after a kill %s the settle: settled %v, want %v", point, settled, want)
			}
		})
	}
}

// A clear that re-opens the run parks the callback attempt; the next claiming
// settle revives it as a new try, with no collision on the unique key.
func TestClearParksTheCallbackAndTheNextSettleRevivesItIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	f.settle(t, ctx, true)
	f.exec(t, `UPDATE task_instances SET state = 'failed', error_message = 'boom' WHERE dag_run_id = $1 AND type = 'dag_callback'`, f.runRow)
	_, _, epoch1, _, _ := f.callbackRow(t)

	n, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, nil, true, domain.ClearOptions{ResetDagRun: true})
	if err != nil {
		t.Fatalf("clear: %v", err)
	}
	if n != 2 {
		t.Errorf("clear reset %d task instances, want the 2 failed tasks only", n)
	}
	state, try, epoch, _, ok := f.callbackRow(t)
	if !ok || state != "removed" || try != 2 || epoch != epoch1+1 {
		t.Fatalf("parked callback = %s try %d epoch %d; want removed, 2, %d", state, try, epoch, epoch1+1)
	}
	if f.claimedAt(t).Valid {
		t.Error("callback_claimed_at survived the re-open")
	}
	var archived string
	if err := f.pg.Pool.QueryRow(ctx, `
		SELECT h.state::text FROM task_instance_history h JOIN task_instances ti ON ti.id = h.task_instance_id
		WHERE ti.dag_run_id = $1 AND ti.type = 'dag_callback' AND h.try_number = 1`, f.runRow).Scan(&archived); err != nil || archived != "failed" {
		t.Errorf("archived try 1 = %q, %v; want failed", archived, err)
	}

	f.exec(t, `UPDATE dag_runs SET state = 'running' WHERE id = $1`, f.runRow)
	f.settle(t, ctx, true)
	state, try, _, maxTries, _ := f.callbackRow(t)
	if state != "scheduled" || try != 2 || maxTries != 2 {
		t.Fatalf("revived callback = %s try %d max %d; want scheduled, 2, 2", state, try, maxTries)
	}
}

// A user's mark back to queued re-opens the run: it parks the callback
// attempt too. A mark to failed claims nothing and leaves it alone.
func TestMarkRunParksTheCallbackOnlyWhenItReopensIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	f.settle(t, ctx, true)
	if err := f.repo.SetDagRunState(ctx, "default", f.dagID, f.runID, "failed"); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _, _ := f.callbackRow(t); state != "scheduled" {
		t.Fatalf("after a mark failed the callback is %s, want scheduled", state)
	}
	if !f.claimedAt(t).Valid {
		t.Error("a mark failed dropped the scheduler's claim")
	}
	if err := f.repo.SetDagRunState(ctx, "default", f.dagID, f.runID, "queued"); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _, _ := f.callbackRow(t); state != "removed" {
		t.Fatalf("after a mark queued the callback is %s, want removed", state)
	}
}

// The task-id keyed reads and resets of the API and the planner never see the
// callback attempt (ADR 0113, sections 2 and 3).
func TestCallbackAttemptIsExcludedFromTaskReadsAndResetsIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	f.settle(t, ctx, true)
	f.exec(t, `UPDATE task_instances SET state = 'failed' WHERE dag_run_id = $1 AND type = 'dag_callback'`, f.runRow)

	tis, total, err := f.repo.ListTaskInstances(ctx, "default", f.dagID, f.runID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, ti := range tis {
		if ti.TaskID == domain.DagCallbackTaskID {
			t.Error("ListTaskInstances returned the callback attempt")
		}
	}
	if total != 2 {
		t.Errorf("ListTaskInstances total = %d, want 2", total)
	}
	_, cnt, err := f.repo.ListTaskInstancesWithFilter(ctx, "default", f.dagID, f.runID, domain.TaskInstanceFilter{Limit: 100})
	if err != nil || cnt != 2 {
		t.Errorf("ListTaskInstancesWithFilter total = %d, %v; want 2", cnt, err)
	}
	grid, err := f.repo.TaskInstancesForRuns(ctx, "default", f.dagID, []string{f.runID})
	if err != nil {
		t.Fatal(err)
	}
	for _, ti := range grid {
		if ti.TaskID == domain.DagCallbackTaskID {
			t.Error("the grid read returned the callback attempt")
		}
	}
	// A clear of every failed task without re-opening resets the tasks and
	// leaves the callback attempt as it is.
	if _, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, nil, true, domain.ClearOptions{}); err != nil {
		t.Fatal(err)
	}
	if state, try, _, _, _ := f.callbackRow(t); state != "failed" || try != 1 {
		t.Errorf("clear without reset_dag_runs moved the callback to %s try %d", state, try)
	}
	// Naming the reserved id resets nothing.
	if n, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, []string{domain.DagCallbackTaskID}, false, domain.ClearOptions{}); err != nil || n != 0 {
		t.Errorf("clear naming the callback = %d, %v; want 0", n, err)
	}
	if state, _, _, _, _ := f.callbackRow(t); state != "failed" {
		t.Errorf("clear naming the callback moved it to %s", state)
	}
	// The planner's read leaves it out.
	f.exec(t, `UPDATE dag_runs SET state = 'running' WHERE id = $1`, f.runRow)
	runs, err := f.sched.ActiveRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.RunID == f.runUUID() {
			if _, seen := r.States[domain.DagCallbackTaskID]; seen {
				t.Error("ActiveRuns carries the callback attempt in the run's states")
			}
			if len(r.DagCallbacks) != 1 || r.DagCallbacks[0] != domain.DagCallbackOnFailure {
				t.Errorf("ActiveRuns DagCallbacks = %v", r.DagCallbacks)
			}
		}
	}
}

// The dispatch page lists the callbacks that can start now, with what the
// step needs to dispatch them: scheduled, of a tenant that is not suspended,
// past their dispatch backoff by the database's clock. Anything else waits
// off the page, so it never keeps a dispatchable callback from starting.
func TestDispatchableCallbacksPageIntegration(t *testing.T) {
	due, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	due.settle(t, ctx, true)
	backedOff, _ := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	backedOff.settle(t, ctx, true)
	backedOff.exec(t, `UPDATE task_instances SET next_dispatch_at = now() + interval '1 hour' WHERE dag_run_id = $1 AND type = 'dag_callback'`, backedOff.runRow)
	queued, _ := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	queued.settle(t, ctx, true)
	queued.exec(t, `UPDATE task_instances SET state = 'queued' WHERE dag_run_id = $1 AND type = 'dag_callback'`, queued.runRow)
	suspended := suspendedCallbackFixture(t)

	page, err := due.sched.DispatchableDagCallbacks(ctx, 100000)
	if err != nil {
		t.Fatalf("DispatchableDagCallbacks: %v", err)
	}
	listed := map[string]scheduler.DagCallbackAttempt{}
	for _, cb := range page {
		listed[cb.RunID] = cb
	}
	cb, ok := listed[due.runUUID()]
	if !ok {
		t.Fatal("the due callback is not on the dispatch page")
	}
	if cb.DagID != due.dagID || cb.TenantID != uuidText(due.tenant) || cb.State != domain.TaskStateScheduled || cb.TryNumber != 1 {
		t.Errorf("due callback = %+v", cb)
	}
	if cb.Task.TaskID != domain.DagCallbackTaskID || cb.Task.ExecutionTimeoutSeconds == nil || *cb.Task.ExecutionTimeoutSeconds != 30 {
		t.Errorf("callback task = %+v", cb.Task)
	}
	for name, f := range map[string]callbackFixture{"backed off": backedOff, "queued": queued, "suspended": suspended} {
		if _, ok := listed[f.runUUID()]; ok {
			t.Errorf("the %s callback is on the dispatch page", name)
		}
	}
	backedOff.exec(t, `UPDATE task_instances SET next_dispatch_at = now() - interval '1 second' WHERE dag_run_id = $1 AND type = 'dag_callback'`, backedOff.runRow)
	page, err = due.sched.DispatchableDagCallbacks(ctx, 100000)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, cb := range page {
		found = found || cb.RunID == backedOff.runUUID()
	}
	if !found {
		t.Error("a callback past its backoff is not on the dispatch page")
	}
}

// suspendedCallbackFixture is a run of a suspended tenant with a claimed
// callback attempt waiting in scheduled.
func suspendedCallbackFixture(t *testing.T) callbackFixture {
	t.Helper()
	pg := openPG(t)
	name := uniqueTenant("cb-held")
	if _, err := pg.Pool.Exec(context.Background(), `INSERT INTO tenants (name, display_name) VALUES ($1, $1)`, name); err != nil {
		t.Fatal(err)
	}
	f, ctx := newCallbackFixtureIn(t, name, []string{domain.DagCallbackOnFailure})
	f.settle(t, ctx, true)
	f.exec(t, `UPDATE tenants SET suspended_at = now(), suspension_mode = 'hold' WHERE name = $1`, name)
	return f
}

// The deadline sweep lists, by the database's clock, every callback attempt
// that waited past its DAG's start_within since its claim, whatever page
// the dispatch step reads and whether or not its tenant is suspended. A run
// with no claim time has no deadline to pass.
func TestDeadlineSweepListsOnlyCallbacksPastTheirDeadlineIntegration(t *testing.T) {
	late, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	late.settle(t, ctx, true)
	late.exec(t, `UPDATE task_instances SET state = 'queued' WHERE dag_run_id = $1 AND type = 'dag_callback'`, late.runRow)
	late.exec(t, `UPDATE dag_runs SET callback_claimed_at = now() - interval '3 minutes' WHERE id = $1`, late.runRow)
	fresh, _ := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	fresh.settle(t, ctx, true)
	unclaimed, _ := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	unclaimed.settle(t, ctx, true)
	unclaimed.exec(t, `UPDATE dag_runs SET callback_claimed_at = NULL WHERE id = $1`, unclaimed.runRow)
	held := suspendedCallbackFixture(t)
	held.exec(t, `UPDATE dag_runs SET callback_claimed_at = now() - interval '3 minutes' WHERE id = $1`, held.runRow)

	swept := pastDeadline(t, ctx, late)
	cb, ok := swept[late.runUUID()]
	if !ok {
		t.Fatal("the late callback is not swept")
	}
	if cb.StartWithin != 120*time.Second || cb.TenantID != uuidText(late.tenant) || cb.State != domain.TaskStateQueued || cb.TryNumber != 1 {
		t.Errorf("late callback = %+v", cb)
	}
	if _, ok := swept[held.runUUID()]; !ok {
		t.Error("a suspended tenant's late callback is not swept")
	}
	for name, f := range map[string]callbackFixture{"fresh": fresh, "unclaimed": unclaimed} {
		if _, ok := swept[f.runUUID()]; ok {
			t.Errorf("the %s callback is swept", name)
		}
	}
	foreign := cb
	foreign.TenantID = "00000000-0000-0000-0000-000000000001"
	if ok, err := late.sched.FailDagCallbackNotStarted(ctx, foreign, "x"); err != nil || ok {
		t.Errorf("FailDagCallbackNotStarted as another tenant = %v, %v; want false", ok, err)
	}
	if ok, err := late.sched.FailDagCallbackNotStarted(ctx, cb, "the callback did not start within 2m"); err != nil || !ok {
		t.Fatalf("FailDagCallbackNotStarted = %v, %v", ok, err)
	}
	if state, _, _, _, _ := late.callbackRow(t); state != "failed" {
		t.Errorf("callback is %s after its deadline, want failed", state)
	}
	if _, ok := pastDeadline(t, ctx, late)[late.runUUID()]; ok {
		t.Error("a failed callback is still swept")
	}
}

func pastDeadline(t *testing.T, ctx context.Context, f callbackFixture) map[string]scheduler.DagCallbackAttempt {
	t.Helper()
	got, err := f.sched.DagCallbacksPastStartDeadline(ctx, 100000)
	if err != nil {
		t.Fatalf("DagCallbacksPastStartDeadline: %v", err)
	}
	out := map[string]scheduler.DagCallbackAttempt{}
	for _, cb := range got {
		out[cb.RunID] = cb
	}
	return out
}

// The dispatcher's invariant check (ADR 0113, section 2) lists a recently
// settled run that is claimed and has no live callback attempt; a claimed
// run with its attempt, and a parked one, are not listed.
func TestClaimedRunsWithoutCallbackIntegration(t *testing.T) {
	broken, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	broken.settle(t, ctx, true)
	broken.exec(t, `DELETE FROM task_instances WHERE dag_run_id = $1 AND type = 'dag_callback'`, broken.runRow)
	t.Cleanup(func() {
		broken.exec(t, `UPDATE dag_runs SET callback_claimed_at = NULL WHERE id = $1`, broken.runRow)
	})
	whole, _ := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	whole.settle(t, ctx, true)
	got, err := broken.sched.ClaimedRunsWithoutCallback(ctx, 100000)
	if err != nil {
		t.Fatalf("ClaimedRunsWithoutCallback: %v", err)
	}
	listed := map[string]string{}
	for _, r := range got {
		listed[r.RunID] = r.TenantID
	}
	if tenant, ok := listed[broken.runUUID()]; !ok || tenant != uuidText(broken.tenant) {
		t.Errorf("the claimed run without its attempt: listed %v (tenant %q)", ok, tenant)
	}
	if _, ok := listed[whole.runUUID()]; ok {
		t.Error("a claimed run with its attempt is listed")
	}
}

// The capability gate (ADR 0113, section 6): claims open only while every
// replica seen within the window reports the capability.
func TestReplicaCapabilityGateIntegration(t *testing.T) {
	_, _, ctx := openRepo(t)
	pg := openPG(t)
	reg := storage.NewControlPlaneReplicas(pg)
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM control_plane_replicas`); err != nil {
		t.Fatal(err)
	}
	open, err := reg.AllReport(ctx, "dag_callbacks", time.Minute)
	if err != nil || open {
		t.Fatalf("AllReport with no replica = %v, %v; want closed", open, err)
	}
	if err = reg.Record(ctx, "pod-a", "v0.7.0", []string{"dag_callbacks"}); err != nil {
		t.Fatal(err)
	}
	if open, err = reg.AllReport(ctx, "dag_callbacks", time.Minute); err != nil || !open {
		t.Fatalf("AllReport with one capable replica = %v, %v; want open", open, err)
	}
	if err = reg.Record(ctx, "pod-b", "v0.6.9", nil); err != nil {
		t.Fatal(err)
	}
	if open, _ = reg.AllReport(ctx, "dag_callbacks", time.Minute); open {
		t.Fatal("AllReport open while a replica lacks the capability")
	}
	if _, err = pg.Pool.Exec(ctx, `UPDATE control_plane_replicas SET seen_at = now() - interval '10 minutes' WHERE replica = 'pod-b'`); err != nil {
		t.Fatal(err)
	}
	if open, _ = reg.AllReport(ctx, "dag_callbacks", time.Minute); !open {
		t.Error("a replica not seen within the window still closes the gate")
	}
	// The scheduler's gate, CallbacksEnabled, also reads the sessions of the
	// database role, which other tests share: it is covered with a role of
	// its own in callback_gate_sessions_integration_test.go.
}

// settleForTest settles a run the way the leader does, without a claim,
// reading the run's tenant first.
func settleForTest(t *testing.T, ctx context.Context, s *storage.SchedulerStore, runID string, from, to domain.DagRunState) (bool, error) {
	t.Helper()
	var tenant string
	if err := openPG(t).Pool.QueryRow(ctx, `SELECT tenant_id::text FROM dag_runs WHERE id = $1`, runID).Scan(&tenant); err != nil {
		return false, err
	}
	return s.SettleRun(ctx, scheduler.RunSettle{RunID: runID, TenantID: tenant, From: from, To: to})
}

// Parking a callback attempt that is queued or running fences it: the clear
// moves it to removed with a new epoch, so the old attempt's token matches no
// live row and its agent is told to stop (ADR 0113, section 7).
func TestParkingFencesALiveCallbackAttemptIntegration(t *testing.T) {
	for _, live := range []string{"queued", "running"} {
		t.Run(live, func(t *testing.T) {
			f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
			f.settle(t, ctx, true)
			f.exec(t, `UPDATE task_instances SET state = $2::task_state, attempt_epoch = 4 WHERE dag_run_id = $1 AND type = 'dag_callback'`, f.runRow, live)
			if _, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, nil, true, domain.ClearOptions{ResetDagRun: true}); err != nil {
				t.Fatal(err)
			}
			state, try, epoch, _, _ := f.callbackRow(t)
			if state != "removed" || try != 2 || epoch != 5 {
				t.Fatalf("parked %s callback = %s try %d epoch %d; want removed, 2, 5", live, state, try, epoch)
			}
		})
	}
}

// The waiting-age metric counts tasks only: a callback attempt waiting on its
// settled run is not a task of the DAG waiting for a slot (ADR 0113).
func TestOldestWaitingAgesLeaveCallbacksOutIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	f.settle(t, ctx, true)
	f.exec(t, `UPDATE task_instances SET scheduled_at = now() - interval '400 days' WHERE dag_run_id = $1 AND type = 'dag_callback'`, f.runRow)
	t.Cleanup(func() {
		f.exec(t, `UPDATE task_instances SET state = 'failed' WHERE dag_run_id = $1 AND type = 'dag_callback'`, f.runRow)
	})
	ages, err := storage.NewTaskWaitStore(f.pg).OldestWaiting(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range ages {
		if a.State == "scheduled" && a.AgeSeconds > 399*24*3600 {
			t.Fatalf("OldestWaiting counts the callback attempt: %+v", a)
		}
	}
}

// Parking a callback attempt that never started archives nothing: there is
// no try to show, no log and no outcome (ADR 0113, section 7). Its try still
// moves on, so the next claim gets a new one.
func TestParkingANeverStartedCallbackArchivesNothingIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	f.settle(t, ctx, true)
	if _, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, nil, true, domain.ClearOptions{ResetDagRun: true}); err != nil {
		t.Fatal(err)
	}
	if state, try, _, _, _ := f.callbackRow(t); state != "removed" || try != 2 {
		t.Fatalf("parked callback = %s try %d; want removed, 2", state, try)
	}
	var n int
	if err := f.pg.Pool.QueryRow(ctx, `
		SELECT count(*) FROM task_instance_history h JOIN task_instances ti ON ti.id = h.task_instance_id
		WHERE ti.dag_run_id = $1 AND ti.type = 'dag_callback'`, f.runRow).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("parking a never started callback archived %d tries, want 0", n)
	}
}

// A clear that re-opens a run while the leader's settle of it is in flight
// parks the callback attempt the settle wrote (ADR 0113, section 7). The
// settle holds the run row when the clear starts; the clear must wait for it
// and then park what it committed, never re-open the run and leave a live
// callback attempt on it.
func TestClearRacingTheSettleParksItsCallbackIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	tx, err := f.pg.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }() //nolint:errcheck // committed below
	var settlePID int
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&settlePID); err != nil {
		t.Fatal(err)
	}
	if n, err := queries.New(tx).StampDagRunState(ctx, queries.StampDagRunStateParams{
		RunID: f.runRow, TenantID: f.tenant, FromState: queries.DagRunStateRunning,
		State: queries.DagRunStateFailed, ClaimCallback: true,
	}); err != nil || n != 1 {
		t.Fatalf("settle = %d, %v", n, err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, nil, true, domain.ClearOptions{ResetDagRun: true})
		done <- err
	}()
	// The clear is waiting on the settle's lock of the run.
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		if err := f.pg.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, settlePID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("the clear finished while the settle held the run: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the clear never waited on the settle")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("clear: %v", err)
	}
	var state string
	if err := f.pg.Pool.QueryRow(ctx, `SELECT state::text FROM dag_runs WHERE id = $1`, f.runRow).Scan(&state); err != nil {
		t.Fatal(err)
	}
	cbState, _, _, _, ok := f.callbackRow(t)
	if state != "queued" || !ok || cbState != "removed" || f.claimedAt(t).Valid {
		t.Fatalf("after the race: run %s, callback %s (present %v), claimed %v; want queued, removed, unclaimed",
			state, cbState, ok, f.claimedAt(t).Valid)
	}
}

// The revive branch of the settle is all or nothing too (ADR 0113, sections
// 2 and 7): after a clear parked the callback attempt, the next claiming
// settle's connection is killed before the statement, while it revives the
// parked row and after it committed; the run is settled with its revived
// attempt, or neither.
func TestSettleReviveIsAllOrNothingWhenItsConnectionDiesIntegration(t *testing.T) {
	for _, point := range []string{"before", "during", "after"} {
		t.Run(point, func(t *testing.T) {
			f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
			f.settle(t, ctx, true)
			if _, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, nil, true, domain.ClearOptions{ResetDagRun: true}); err != nil {
				t.Fatal(err)
			}
			f.exec(t, `UPDATE task_instances SET state = 'failed' WHERE dag_run_id = $1 AND type = 'task'`, f.runRow)
			f.exec(t, `UPDATE dag_runs SET state = 'running' WHERE id = $1`, f.runRow)
			if point == "during" {
				fn := fmt.Sprintf("cb_revive_hold_%d", time.Now().UnixNano())
				f.exec(t, fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN IF NEW.dag_run_id = '%s' AND NEW.type = 'dag_callback' THEN PERFORM pg_sleep(30); END IF; RETURN NEW; END $$`, fn, f.runUUID()))
				f.exec(t, fmt.Sprintf(`CREATE TRIGGER %s BEFORE UPDATE ON task_instances FOR EACH ROW EXECUTE FUNCTION %s()`, fn, fn))
				t.Cleanup(func() {
					f.exec(t, fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON task_instances`, fn))
					f.exec(t, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s()`, fn))
				})
			}
			conn, err := f.pg.Pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var pid int
			if err := conn.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			q := queries.New(conn)
			args := queries.StampDagRunStateParams{
				RunID: f.runRow, TenantID: f.tenant,
				FromState: queries.DagRunStateRunning, State: queries.DagRunStateFailed, ClaimCallback: true,
			}
			kill := func() {
				if _, err := f.pg.Pool.Exec(context.Background(), `SELECT pg_terminate_backend($1)`, pid); err != nil {
					t.Fatal(err)
				}
			}
			switch point {
			case "before":
				kill()
				_, _ = q.StampDagRunState(ctx, args) //nolint:errcheck // the connection is gone
			case "during":
				done := make(chan error, 1)
				go func() { _, err := q.StampDagRunState(ctx, args); done <- err }()
				time.Sleep(500 * time.Millisecond)
				kill()
				if err := <-done; err == nil {
					t.Fatal("the settle finished although its backend was terminated")
				}
			case "after":
				if _, err := q.StampDagRunState(ctx, args); err != nil {
					t.Fatal(err)
				}
				kill()
			}
			_ = conn.Hijack().Close(context.Background()) //nolint:errcheck // the backend was terminated
			var state string
			if err := f.pg.Pool.QueryRow(context.Background(), `SELECT state::text FROM dag_runs WHERE id = $1`, f.runRow).Scan(&state); err != nil {
				t.Fatal(err)
			}
			cbState, try, _, _, _ := f.callbackRow(t)
			revived := cbState == "scheduled"
			settled := state == "failed"
			claimed := f.claimedAt(t).Valid
			if settled != revived || settled != claimed || try != 2 {
				t.Fatalf("after a kill %s the revive: run %s, callback %s try %d, claimed %v; want all or nothing on try 2", point, state, cbState, try, claimed)
			}
			if want := point == "after"; settled != want {
				t.Errorf("after a kill %s the revive: settled %v, want %v", point, settled, want)
			}
		})
	}
}

// The run's callbacks read (ADR 0113, section 3) lists each try of the run's
// callback attempt, oldest first: the archived ones from the history and the
// current one, which carries the callback its settle claimed. Another tenant
// does not find the run.
func TestListDagCallbackTriesIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	if tries, err := f.repo.ListDagCallbackTries(ctx, "default", f.dagID, f.runID); err != nil || len(tries) != 0 {
		t.Fatalf("tries before a claim = %v, %v; want none", tries, err)
	}
	f.settle(t, ctx, true)
	f.exec(t, `UPDATE task_instances SET state = 'failed', started_at = now() - interval '1 minute', ended_at = now(), error_message = 'boom'
		WHERE dag_run_id = $1 AND type = 'dag_callback'`, f.runRow)
	if _, err := f.repo.ClearTaskInstances(ctx, "default", f.dagID, f.runID, nil, true, domain.ClearOptions{ResetDagRun: true}); err != nil {
		t.Fatal(err)
	}
	f.exec(t, `UPDATE task_instances SET state = 'failed' WHERE dag_run_id = $1 AND type = 'task'`, f.runRow)
	f.exec(t, `UPDATE dag_runs SET state = 'running' WHERE id = $1`, f.runRow)
	f.settle(t, ctx, true)
	tries, err := f.repo.ListDagCallbackTries(ctx, "default", f.dagID, f.runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(tries) != 2 {
		t.Fatalf("tries = %+v; want 2", tries)
	}
	if tries[0].TryNumber != 1 || tries[0].State != domain.TaskStateFailed || tries[0].ErrorMessage != "boom" || tries[0].StartedAt == nil || tries[0].EndedAt == nil {
		t.Errorf("try 1 = %+v", tries[0])
	}
	if tries[1].TryNumber != 2 || tries[1].State != domain.TaskStateScheduled || tries[1].Kind != domain.DagCallbackOnFailure || tries[1].ScheduledAt == nil {
		t.Errorf("try 2 = %+v", tries[1])
	}
	other := uniqueTenant("cb-reader")
	f.exec(t, `INSERT INTO tenants (name, display_name) VALUES ($1, $1)`, other)
	if _, err := f.repo.ListDagCallbackTries(ctx, other, f.dagID, f.runID); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("tries as another tenant: err = %v, want not found", err)
	}
}
