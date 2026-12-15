//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/planfeed"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// planChangesOf reads the plan_changes rows naming key.
func planChangesOf(t *testing.T, pg *storage.Postgres, ctx context.Context, key string) []storage.PlanChange {
	t.Helper()
	rows, err := pg.Pool.Query(ctx, `SELECT kind, key::text FROM plan_changes WHERE key = $1::uuid ORDER BY xid`, key)
	if err != nil {
		t.Fatalf("read plan_changes: %v", err)
	}
	defer rows.Close()
	var got []storage.PlanChange
	for rows.Next() {
		var c storage.PlanChange
		if err := rows.Scan(&c.Kind, &c.Key); err != nil {
			t.Fatalf("scan plan_changes: %v", err)
		}
		got = append(got, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

// recordPlanChanges turns the feed's switch on for the test and puts back
// what it found after it.
func recordPlanChanges(t *testing.T, pg *storage.Postgres, ctx context.Context) {
	t.Helper()
	var was *time.Time
	if err := pg.Pool.QueryRow(ctx, `SELECT enabled_until FROM plan_changes_switch WHERE id`).Scan(&was); err != nil {
		t.Fatalf("read plan_changes_switch: %v", err)
	}
	feed := storage.NewPlanFeedStore(pg)
	if _, err := feed.EnableRecording(ctx, time.Now().Add(5*time.Minute)); err != nil {
		t.Fatalf("EnableRecording: %v", err)
	}
	t.Cleanup(func() {
		if _, err := pg.Pool.Exec(context.Background(), `UPDATE plan_changes_switch SET enabled_until = $1 WHERE id`, was); err != nil {
			t.Errorf("restore plan_changes_switch: %v", err)
		}
	})
}

func runIDsOf(changes []storage.PlanChange, kind storage.PlanChangeKind) map[string]int {
	out := map[string]int{}
	for _, c := range changes {
		if c.Kind == kind {
			out[c.Key]++
		}
	}
	return out
}

// With the switch as the migration leaves it, or expired, a planner write
// records nothing (ADR 0115 section 1).
func TestPlanChangesRecordNothingWhileTheSwitchIsOff(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	for _, until := range []any{nil, time.Now().Add(-time.Second)} {
		if _, err := pg.Pool.Exec(ctx, `UPDATE plan_changes_switch SET enabled_until = $1 WHERE id`, until); err != nil {
			t.Fatal(err)
		}
		dagID := fmt.Sprintf("feed_off_%d", time.Now().UnixNano())
		runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
		if err := sched.ApplyTransition(ctx, runUUID, "load", domain.TaskStateSuccess); err != nil {
			t.Fatalf("ApplyTransition: %v", err)
		}
		if got := planChangesOf(t, pg, ctx, runUUID); len(got) != 0 {
			t.Errorf("switch %v: plan changes = %+v, want none", until, got)
		}
	}
}

// With the switch on, a run's insert and a task instance's state change
// each name the run, once per transaction however many rows it touched.
func TestPlanChangesRecordPlannerWrites(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	dagID := fmt.Sprintf("feed_on_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	before := len(planChangesOf(t, pg, ctx, runUUID))
	if before == 0 {
		t.Fatal("creating the run and its task instance recorded nothing")
	}
	tx, err := pg.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"queued", "running"} {
		if _, err := tx.Exec(ctx, `UPDATE task_instances SET state = $2::task_state WHERE dag_run_id = $1::uuid`, runUUID, state); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := planChangesOf(t, pg, ctx, runUUID)
	if added := len(got) - before; added != 1 || got[len(got)-1].Kind != storage.PlanChangeRun {
		t.Errorf("one transaction of two state changes added %d rows (%+v), want one run row", added, got)
	}
}

// Columns the planner does not read, and a rewrite of the same value, add
// nothing: heartbeats, log pointers and an idempotent state write.
func TestPlanChangesIgnoreWritesThePlannerDoesNotSee(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	dagID := fmt.Sprintf("feed_quiet_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	before := len(planChangesOf(t, pg, ctx, runUUID))
	for _, stmt := range []string{
		`UPDATE task_instances SET last_heartbeat_at = now() WHERE dag_run_id = $1::uuid`,
		`UPDATE task_instances SET state = state, try_number = try_number WHERE dag_run_id = $1::uuid`,
		`UPDATE dag_runs SET conf = '{"x": 1}'::jsonb WHERE id = $1::uuid`,
	} {
		if _, err := pg.Pool.Exec(ctx, stmt, runUUID); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	if got := planChangesOf(t, pg, ctx, runUUID); len(got) != before {
		t.Errorf("writes the planner does not read added %d rows: %+v", len(got)-before, got[before:])
	}
}

// A DAG's pause, a pool's slots and a tenant's suspension each name their
// own row.
func TestPlanChangesRecordDagPoolAndTenantWrites(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	dagID := fmt.Sprintf("feed_dag_%d", time.Now().UnixNano())
	seedRunningTask(t, repo, sched, ctx, dagID, "load")
	var dagUUID, poolUUID, tenantUUID string
	if err := pg.Pool.QueryRow(ctx, `SELECT id::text, tenant_id::text FROM dags WHERE dag_id = $1`, dagID).Scan(&dagUUID, &tenantUUID); err != nil {
		t.Fatal(err)
	}
	if err := pg.Pool.QueryRow(ctx, `INSERT INTO pools (tenant_id, name, slots) VALUES ($1::uuid, $2, 4) RETURNING id::text`, tenantUUID, dagID).Scan(&poolUUID); err != nil {
		t.Fatal(err)
	}
	stmts := []struct {
		sql, key string
		kind     storage.PlanChangeKind
	}{
		{`UPDATE dags SET is_paused = NOT is_paused WHERE id = $1::uuid`, dagUUID, storage.PlanChangeDag},
		{`UPDATE pools SET slots = slots + 1 WHERE id = $1::uuid`, poolUUID, storage.PlanChangePool},
	}
	for _, s := range stmts {
		if _, err := pg.Pool.Exec(ctx, s.sql, s.key); err != nil {
			t.Fatalf("%s: %v", s.sql, err)
		}
		if got := runIDsOf(planChangesOf(t, pg, ctx, s.key), s.kind); got[s.key] == 0 {
			t.Errorf("%s recorded no kind %d row", s.sql, s.kind)
		}
	}
	other := uniqueTenant("feed-t")
	var otherUUID string
	if err := pg.Pool.QueryRow(ctx, `INSERT INTO tenants (name, display_name) VALUES ($1, $1) RETURNING id::text`, other).Scan(&otherUUID); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE tenants SET suspension_mode = 'drain', suspended_at = now() WHERE id = $1::uuid`, otherUUID); err != nil {
		t.Fatal(err)
	}
	if got := runIDsOf(planChangesOf(t, pg, ctx, otherUUID), storage.PlanChangeTenant); got[otherUUID] == 0 {
		t.Error("a tenant's suspension recorded no tenant row")
	}
	before := len(planChangesOf(t, pg, ctx, otherUUID))
	if _, err := pg.Pool.Exec(ctx, `UPDATE tenants SET display_name = 'x' WHERE id = $1::uuid`, otherUUID); err != nil {
		t.Fatal(err)
	}
	if got := planChangesOf(t, pg, ctx, otherUUID); len(got) != before {
		t.Errorf("a tenant's display name added %d rows", len(got)-before)
	}
}

// feedPool opens a pool of its own for the feed's reader, so an open
// transaction on the test's pool is another session.
func feedPool(t *testing.T, ctx context.Context) *storage.Postgres {
	t.Helper()
	pg, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: os.Getenv("DATABASE_URL")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	return pg
}

// feedReader reads the feed as the leader does, in one snapshot on its own
// pool, and prunes it.
type feedReader struct {
	views *storage.SchedulerStore
	*storage.PlanFeedStore
}

func newFeedReader(pg *storage.Postgres) feedReader {
	return feedReader{views: storage.NewSchedulerStore(pg), PlanFeedStore: storage.NewPlanFeedStore(pg)}
}

// Read returns the feed rows committed since prev and the read's snapshot.
func (r feedReader) Read(ctx context.Context, prev storage.FeedSnapshot) ([]storage.PlanChange, storage.FeedSnapshot, error) {
	got, err := r.views.ReadViewChanges(ctx, prev, scheduler.ChangeRequest{})
	return got.Changes, got.Snapshot, err
}

// A transaction in flight at a read is read once it commits, by the next
// read, and a read returns its own snapshot (ADR 0115 section 2, step 1).
func TestPlanFeedReadsATransactionInFlightOnceItCommits(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	feed := newFeedReader(feedPool(t, ctx))
	dagID := fmt.Sprintf("feed_inflight_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	_, watermark, err := feed.Read(ctx, storage.FeedSnapshot{})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}

	tx, err := pg.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // cleanup
	if _, err := tx.Exec(ctx, `UPDATE task_instances SET state = 'queued' WHERE dag_run_id = $1::uuid`, runUUID); err != nil {
		t.Fatal(err)
	}
	changes, watermark, err := feed.Read(ctx, watermark)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if runIDsOf(changes, storage.PlanChangeRun)[runUUID] != 0 {
		t.Fatal("a read saw the row of a transaction that has not committed")
	}
	// The transaction in flight is either in the snapshot's xip or at or
	// above its xmax (Postgres 14 and later take xmax from the latest
	// completed transaction); the next read covers both, and it is never
	// below xmin, so the prune keeps it.
	var inflight uint64
	if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text::bigint`).Scan(&inflight); err != nil {
		t.Fatal(err)
	}
	if inflight < watermark.Xmin || (inflight < watermark.Xmax && !slices.Contains(watermark.Xip, inflight)) {
		t.Fatalf("transaction %d in flight is not covered by snapshot %s", inflight, watermark)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	changes, _, err = feed.Read(ctx, watermark)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if runIDsOf(changes, storage.PlanChangeRun)[runUUID] == 0 {
		t.Error("the next read missed the row of the transaction that was in flight")
	}
}

// The ADR's prune test: a transaction held open across a read and committed
// before the prune keeps its rows through the prune, and the next read sees
// them, because the prune deletes only below the watermark's xmin.
func TestPlanFeedPruneKeepsTheRowsOfATransactionInFlight(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	feed := newFeedReader(feedPool(t, ctx))
	dagID := fmt.Sprintf("feed_prune_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")

	tx, err := pg.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // cleanup
	if _, err := tx.Exec(ctx, `UPDATE task_instances SET state = 'queued' WHERE dag_run_id = $1::uuid`, runUUID); err != nil {
		t.Fatal(err)
	}
	// A later transaction commits first, so the one in flight sits below the
	// read's xmax, in its xip: the rows the prune must not take.
	laterRun := seedRunningTask(t, repo, sched, ctx, dagID+"_later", "load")
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET state = 'queued' WHERE dag_run_id = $1::uuid`, laterRun); err != nil {
		t.Fatal(err)
	}
	_, watermark, err := feed.Read(ctx, storage.FeedSnapshot{})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	var inflight uint64
	if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text::bigint`).Scan(&inflight); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(watermark.Xip, inflight) {
		t.Fatalf("transaction %d is not in the read's xip (%s)", inflight, watermark)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for {
		n, err := feed.Prune(ctx, watermark, 1000)
		if err != nil {
			t.Fatalf("Prune: %v", err)
		}
		if n == 0 {
			break
		}
	}
	if got := planChangesOf(t, pg, ctx, runUUID); len(got) == 0 {
		t.Fatal("the prune deleted the rows of a transaction in flight at the read")
	}
	changes, _, err := feed.Read(ctx, watermark)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if runIDsOf(changes, storage.PlanChangeRun)[runUUID] == 0 {
		t.Error("the read after the prune missed the rows of the transaction in flight")
	}
	// Once a later watermark's xmin is past it, the prune takes it. Other
	// sessions may hold the horizon back for a moment, so retry.
	deadline := time.Now().Add(15 * time.Second)
	for len(planChangesOf(t, pg, ctx, runUUID)) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("rows below a later watermark's xmin survived the prune: %+v", planChangesOf(t, pg, ctx, runUUID))
		}
		_, later, err := feed.Read(ctx, watermark)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := feed.Prune(ctx, later, 100000); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// A session tagged with a term that is not the lease's cannot prune the
// feed: a deposed leader must not delete rows the new leader has not read.
func TestPlanFeedPruneIsFencedByTheLeaseTerm(t *testing.T) {
	_, _, _, _, ctx := openExecPG(t)
	pool := feedPool(t, ctx)
	conn, err := pool.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT set_config('dexaflow.leader_term', ((SELECT term FROM scheduler_lease WHERE id = 1) - 1)::text, false)`); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, `SELECT set_config('dexaflow.leader_term', '', false)`) //nolint:errcheck // cleanup
	_, err = conn.Exec(ctx, `DELETE FROM plan_changes WHERE false`)
	if !storage.IsStaleLeaderTerm(err) {
		t.Fatalf("a prune from an older term: err=%v, want stale_leader_term", err)
	}
	_, err = conn.Exec(ctx, `UPDATE plan_changes_switch SET enabled_until = enabled_until WHERE id`)
	if !storage.IsStaleLeaderTerm(err) {
		t.Fatalf("a switch write from an older term: err=%v, want stale_leader_term", err)
	}
}

// Enabling reports whether recording was already on, and the horizon passes
// an id taken after it once no older transaction is still running.
func TestPlanFeedSwitchAndHorizon(t *testing.T) {
	pg, _, _, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx) // restores the switch after the test
	feed := storage.NewPlanFeedStore(pg)
	if _, err := feed.DisableRecording(ctx); err != nil {
		t.Fatal(err)
	}
	wasOn, err := feed.EnableRecording(ctx, time.Now().Add(time.Minute))
	if err != nil || wasOn {
		t.Fatalf("EnableRecording after a disable = %v, %v; want off before", wasOn, err)
	}
	wasOn, err = feed.EnableRecording(ctx, time.Now().Add(time.Minute))
	if err != nil || !wasOn {
		t.Fatalf("EnableRecording while on = %v, %v; want on before", wasOn, err)
	}
	xid, err := feed.HorizonXid(ctx)
	if err != nil || xid == 0 {
		t.Fatalf("HorizonXid = %d, %v; want a transaction id", xid, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		passed, err := feed.HorizonPassed(ctx, xid)
		if err != nil {
			t.Fatal(err)
		}
		if passed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the horizon never passed the id taken after the switch")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// racingSwitch is the feed's store with a first switch that a writer races:
// the writer takes its transaction id after the switch's, runs its trigger
// before the switch commits, so it reads the switch as off and records
// nothing, and stays open after the switch committed.
type racingSwitch struct {
	*storage.PlanFeedStore
	t       *testing.T
	pg      *storage.Postgres
	runUUID string
	writer  pgx.Tx
}

func (r *racingSwitch) EnableRecording(ctx context.Context, until time.Time) (bool, error) {
	if r.writer != nil {
		return r.PlanFeedStore.EnableRecording(ctx, until)
	}
	sw, err := r.pg.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer sw.Rollback(ctx) //nolint:errcheck // committed below
	if _, err := sw.Exec(ctx, `UPDATE plan_changes_switch SET enabled_until = $1 WHERE id`, until); err != nil {
		return false, err
	}
	var switchXid uint64
	if err := sw.QueryRow(ctx, `SELECT pg_current_xact_id()::text::bigint`).Scan(&switchXid); err != nil {
		return false, err
	}
	w, err := r.pg.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	r.writer = w
	r.t.Cleanup(func() { _ = w.Rollback(context.Background()) }) //nolint:errcheck // committed by the test
	var writerXid uint64
	if err := w.QueryRow(ctx, `SELECT pg_current_xact_id()::text::bigint`).Scan(&writerXid); err != nil {
		return false, err
	}
	if writerXid <= switchXid {
		r.t.Fatalf("writer %d is not after the switch %d", writerXid, switchXid)
	}
	if _, err := w.Exec(ctx, `UPDATE task_instances SET state = 'queued' WHERE dag_run_id = $1::uuid`, r.runUUID); err != nil {
		return false, err
	}
	return false, sw.Commit(ctx)
}

// A READ COMMITTED writer whose transaction id is above the switch's and
// whose trigger ran before the switch committed wrote no feed row: Begin
// stays not ready until it ends, though the horizon has passed the
// switch's own id (ADR 0115 section 2).
func TestBeginWaitsForAWriterThatReadTheSwitchAsOff(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx) // restores the switch after the test
	if _, err := storage.NewPlanFeedStore(pg).DisableRecording(ctx); err != nil {
		t.Fatal(err)
	}
	dagID := fmt.Sprintf("feed_race_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	store := &racingSwitch{PlanFeedStore: storage.NewPlanFeedStore(feedPool(t, ctx)), t: t, pg: pg, runUUID: runUUID}
	feed := planfeed.New(store, nil)
	for range 5 {
		ready, err := feed.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if ready {
			t.Fatal("Begin is ready while a writer that read the switch as off still runs")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if store.writer == nil {
		t.Fatal("the racing switch never ran")
	}
	if err := store.writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := planChangesOf(t, pg, ctx, runUUID); len(got) != 0 {
		t.Fatalf("the writer recorded %+v; it must have read the switch as off", got)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		ready, err := feed.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if ready {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("Begin never got ready once the writer ended")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Migration 068 can be applied again over itself, as its header says: a
// retry after a lock timeout, or a forced version, never fails on what a
// first pass created.
func TestPlanChangesMigrationCanBeRepeated(t *testing.T) {
	pg, _, _, _, ctx := openExecPG(t)
	up, err := os.ReadFile("../../migrations/068_plan_changes.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, string(up)); err != nil {
		t.Fatalf("applying 068 again: %v", err)
	}
}
