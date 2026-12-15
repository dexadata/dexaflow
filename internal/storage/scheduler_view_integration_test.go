//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

func viewRun(runs []scheduler.RunState, runID string) (scheduler.RunState, bool) {
	for _, r := range runs {
		if r.RunID == runID {
			return r, true
		}
	}
	return scheduler.RunState{}, false
}

// LoadView reads every active run as ActiveRuns does, with the order key,
// and returns the snapshot it read them in (ADR 0115 section 2).
func TestLoadViewReadsActiveRunsInOneSnapshot(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	runUUID := seedRunningTask(t, repo, sched, ctx, fmt.Sprintf("view_load_%d", time.Now().UnixNano()), "load")
	runs, snap, err := sched.LoadView(ctx)
	if err != nil {
		t.Fatalf("LoadView: %v", err)
	}
	run, ok := viewRun(runs, runUUID)
	if !ok {
		t.Fatal("LoadView missed an active run")
	}
	if run.QueuedAt.IsZero() || run.States["load"] != domain.TaskStateRunning {
		t.Errorf("run = queued_at %v, states %v; want its queued_at and running", run.QueuedAt, run.States)
	}
	if snap.Xmax == 0 || snap.Xmax < snap.Xmin {
		t.Errorf("snapshot = %s, want a valid one", snap)
	}
	full, err := sched.ActiveRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fromFull, _ := viewRun(full, runUUID); fromFull.States["load"] != run.States["load"] || !fromFull.QueuedAt.Equal(run.QueuedAt) {
		t.Errorf("ActiveRuns and LoadView project the run differently: %+v vs %+v", fromFull, run)
	}
}

// ReadViewChanges reloads the runs written since the snapshot, and only
// those; the next read from its snapshot names nothing new.
func TestReadViewChangesReloadsTheRunsWrittenSinceTheSnapshot(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	runUUID := seedRunningTask(t, repo, sched, ctx, fmt.Sprintf("view_changes_%d", time.Now().UnixNano()), "load")
	_, snap, err := sched.LoadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := sched.ApplyTransition(ctx, runUUID, "load", domain.TaskStateFailed); err != nil {
		t.Fatal(err)
	}
	got, err := sched.ReadViewChanges(ctx, snap, scheduler.ChangeRequest{})
	if err != nil {
		t.Fatalf("ReadViewChanges: %v", err)
	}
	run, ok := viewRun(got.Set.Runs, runUUID)
	if !ok || run.States["load"] != domain.TaskStateFailed {
		t.Fatalf("reloaded runs = %+v, want the written run with load failed", got.Set.Runs)
	}
	again, err := sched.ReadViewChanges(ctx, got.Snapshot, scheduler.ChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := viewRun(again.Set.Runs, runUUID); ok {
		t.Error("the next read reloaded a run nothing wrote since its snapshot")
	}
}

// A DAG row reloads every active run of the DAG, a run that finished is
// gone, and a run asked for is reloaded without a feed row.
func TestReadViewChangesExpandsDagRowsAndListsFinishedRuns(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	dagID := fmt.Sprintf("view_dag_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	_, snap, err := sched.LoadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE dags SET is_paused = true WHERE dag_id = $1`, dagID); err != nil {
		t.Fatal(err)
	}
	got, err := sched.ReadViewChanges(ctx, snap, scheduler.ChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if run, ok := viewRun(got.Set.Runs, runUUID); !ok || !run.Held {
		t.Fatalf("a paused DAG reloaded %+v, want its run held", got.Set.Runs)
	}
	asked, err := sched.ReadViewChanges(ctx, got.Snapshot, scheduler.ChangeRequest{Reload: []string{runUUID}})
	if err != nil {
		t.Fatal(err)
	}
	reloaded, ok := viewRun(asked.Set.Runs, runUUID)
	if !ok {
		t.Fatal("a run asked for was not reloaded")
	}
	settle := scheduler.RunSettle{RunID: runUUID, TenantID: reloaded.TenantID, From: domain.DagRunStateRunning, To: domain.DagRunStateSuccess}
	if moved, err := sched.SettleRun(ctx, settle); err != nil || !moved {
		t.Fatalf("SettleRun: %v %v", moved, err)
	}
	done, err := sched.ReadViewChanges(ctx, asked.Snapshot, scheduler.ChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(done.Set.Gone, runUUID) {
		t.Errorf("gone = %v, want the finished run", done.Set.Gone)
	}
}

// A run named both by id and through its DAG, or its tenant, is reloaded
// once, and a settled run of a named DAG is not reloaded.
func TestReadViewChangesReadsARunNamedTwiceOnce(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	dagID := fmt.Sprintf("view_twice_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	_, snap, err := sched.LoadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE dags SET max_active_runs = max_active_runs + 1 WHERE dag_id = $1`, dagID); err != nil {
		t.Fatal(err)
	}
	got, err := sched.ReadViewChanges(ctx, snap, scheduler.ChangeRequest{Reload: []string{runUUID}})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, r := range got.Set.Runs {
		if r.RunID == runUUID {
			n++
		}
	}
	if n != 1 {
		t.Errorf("the run named by id and by its DAG was read %d times, want once", n)
	}
	tenantID := ""
	for _, r := range got.Set.Runs {
		if r.RunID == runUUID {
			tenantID = r.TenantID
		}
	}
	settle := scheduler.RunSettle{RunID: runUUID, TenantID: tenantID, From: domain.DagRunStateRunning, To: domain.DagRunStateSuccess}
	if moved, err := sched.SettleRun(ctx, settle); err != nil || !moved {
		t.Fatalf("SettleRun: %v %v", moved, err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE dags SET max_active_runs = max_active_runs + 1 WHERE dag_id = $1`, dagID); err != nil {
		t.Fatal(err)
	}
	settled, err := sched.ReadViewChanges(ctx, got.Snapshot, scheduler.ChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := viewRun(settled.Set.Runs, runUUID); ok {
		t.Error("a settled run of a named DAG was reloaded as active")
	}
}

// The full read of shadow mode and the resync's pages see the snapshot the
// feed was read in: a write committed after it shows in none of them, and is
// read by the next call.
func TestReadViewChangesFullAndResyncShareTheFeedSnapshot(t *testing.T) {
	pg, repo, sched, _, ctx := openExecPG(t)
	recordPlanChanges(t, pg, ctx)
	runUUID := seedRunningTask(t, repo, sched, ctx, fmt.Sprintf("view_full_%d", time.Now().UnixNano()), "load")
	_, snap, err := sched.LoadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var paged []scheduler.RunState
	written := false
	got, err := sched.ReadViewChanges(ctx, snap, scheduler.ChangeRequest{Full: true, Resync: func(page []scheduler.RunState) error {
		if !written {
			// Another session commits while the snapshot is open.
			if err := sched.ApplyTransition(ctx, runUUID, "load", domain.TaskStateSuccess); err != nil {
				return err
			}
			written = true
		}
		paged = append(paged, page...)
		return nil
	}})
	if err != nil {
		t.Fatalf("ReadViewChanges: %v", err)
	}
	full, ok := viewRun(got.Set.Full, runUUID)
	if !ok || full.States["load"] != domain.TaskStateRunning {
		t.Errorf("full read = %+v, want the run still running", full)
	}
	page, ok := viewRun(paged, runUUID)
	if !ok || page.States["load"] != domain.TaskStateRunning {
		t.Errorf("resync page = %+v, want the run still running in the snapshot", page)
	}
	next, err := sched.ReadViewChanges(ctx, got.Snapshot, scheduler.ChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if run, ok := viewRun(next.Set.Runs, runUUID); !ok || run.States["load"] != domain.TaskStateSuccess {
		t.Errorf("the next read = %+v, want the write committed during the snapshot", next.Set.Runs)
	}
}

// The resync pages through more active runs than one page holds and hands
// each active run over once.
func TestReadViewChangesResyncPagesEveryActiveRunOnce(t *testing.T) {
	_, repo, sched, _, ctx := openExecPG(t)
	dagID := fmt.Sprintf("view_pages_%d", time.Now().UnixNano())
	registerSpec(t, repo, ctx, dagID, []domain.TaskSpec{{TaskID: "a", Type: domain.TaskTypePython}})
	for i := range 3 {
		if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
			RunID: fmt.Sprintf("r%d", i), State: domain.DagRunStateQueued, RunType: "manual",
			LogicalDate: time.Now().UTC().Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}
	all, err := sched.ActiveRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	if _, err := sched.ReadViewChanges(ctx, storage.FeedSnapshot{}, scheduler.ChangeRequest{Resync: func(page []scheduler.RunState) error {
		for _, r := range page {
			seen[r.RunID]++
		}
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		if seen[r.RunID] != 1 {
			t.Errorf("run %s paged %d times, want once", r.RunID, seen[r.RunID])
		}
	}
}

// ServerIdentity reads the system identifier, the current timeline (from
// the WAL file name of the current WAL position, which a promotion moves at
// once, unlike pg_control_checkpoint's) and the server's start time, which
// the leader compares across ticks to see a failover or a restart.
func TestPlanFeedServerIdentity(t *testing.T) {
	pg, _, _, _, ctx := openExecPG(t)
	id, err := storage.NewPlanFeedStore(pg).ServerIdentity(ctx)
	if err != nil {
		t.Fatalf("ServerIdentity: %v", err)
	}
	if id.SystemIdentifier == "" || id.Timeline < 1 || id.StartedAt.IsZero() {
		t.Errorf("identity = %+v, want a system identifier, a timeline and a start time", id)
	}
	var walTimeline string
	if err := pg.Pool.QueryRow(ctx, `SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)`).Scan(&walTimeline); err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("%08X", id.Timeline); want != walTimeline {
		t.Errorf("timeline %s, want the current WAL file's %s", want, walTimeline)
	}
	again, err := storage.NewPlanFeedStore(pg).ServerIdentity(context.Background())
	if err != nil || !again.Equal(id) {
		t.Errorf("a second read = %+v, %v; want %+v", again, err, id)
	}
}
