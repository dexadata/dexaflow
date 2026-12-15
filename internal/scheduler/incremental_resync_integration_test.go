//go:build integration

package scheduler_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/planfeed"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// oneDAGSource is the feed's view source narrowed to one DAG, as oneDAGStore
// narrows the store, so the leader of a test never plans the runs of other
// tests sharing the database.
type oneDAGSource struct {
	*planfeed.Source
	dagID  string
	loaded bool
}

func (s *oneDAGSource) mine(runs []scheduler.RunState) []scheduler.RunState {
	var out []scheduler.RunState
	for _, r := range runs {
		if r.DagID == s.dagID {
			out = append(out, r)
		}
	}
	return out
}

func (s *oneDAGSource) Load(ctx context.Context) ([]scheduler.RunState, error) {
	runs, err := s.Source.Load(ctx)
	if err != nil {
		return nil, err
	}
	s.loaded = true
	return s.mine(runs), nil
}

func (s *oneDAGSource) Changes(ctx context.Context, req scheduler.ChangeRequest) (scheduler.ChangeSet, error) {
	if page := req.Resync; page != nil {
		req.Resync = func(runs []scheduler.RunState) error { return page(s.mine(runs)) }
	}
	set, err := s.Source.Changes(ctx, req)
	set.Runs, set.Full = s.mine(set.Runs), s.mine(set.Full)
	return set, err
}

// resyncDrift counts the resync's drift by field and records nothing else.
type resyncDrift struct {
	mu     sync.Mutex
	fields map[string]int
}

func (d *resyncDrift) RecordSchedulerResyncDrift(field string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fields[field]++
}

func (d *resyncDrift) count(field string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.fields[field]
}

func (*resyncDrift) RecordSchedulerShadowDrift(string)           {}
func (*resyncDrift) RecordSchedulerDecision(string)              {}
func (*resyncDrift) RecordTaskTransition(string, string, string) {}
func (*resyncDrift) RecordUndispatchable(string)                 {}
func (*resyncDrift) RecordSchedulerStepDown(string)              {}
func (*resyncDrift) ObserveSchedulerReacquire(time.Duration)     {}
func (*resyncDrift) RecordAlert(string, string, string)          {}
func (*resyncDrift) ObserveSchedulerLoop(time.Duration)          {}
func (*resyncDrift) RecordTaskRetry(string, string)              {}
func (*resyncDrift) RecordSchedulerWokenTick()                   {}
func (*resyncDrift) ObserveScheduleDelay(time.Duration)          {}

// A feed row lost before the leader reads it leaves the kept view stale
// until the resync: the resync counts the drift, replaces the run, and the
// tick then plans it (ADR 0115 section 3 and its acceptance).
func TestResyncRepairsARunWhoseFeedRowWasDeletedIntegration(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx := context.Background()
	pg, perr := storage.NewPostgres(ctx, config.DatabaseSection{URL: dsn})
	if perr != nil {
		t.Fatal(perr)
	}
	t.Cleanup(pg.Close)
	var was *time.Time
	if err := pg.Pool.QueryRow(ctx, `SELECT enabled_until FROM plan_changes_switch WHERE id`).Scan(&was); err != nil {
		t.Fatalf("read plan_changes_switch: %v", err)
	}
	t.Cleanup(func() {
		if _, err := pg.Pool.Exec(context.Background(), `UPDATE plan_changes_switch SET enabled_until = $1 WHERE id`, was); err != nil {
			t.Errorf("restore plan_changes_switch: %v", err)
		}
	})

	repo := storage.NewRepository(pg)
	store := storage.NewSchedulerStore(pg)
	dagID := fmt.Sprintf("resync_repair_%d", time.Now().UnixNano())
	tasks := []domain.TaskSpec{{TaskID: "a", Type: domain.TaskTypePython, Entrypoint: "dag:a"}}
	spec := domain.DAGSpec{SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}
	hash, herr := spec.CanonicalHash()
	if herr != nil {
		t.Fatal(herr)
	}
	if _, err := repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "r1", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("CreateDagRun: %v", err)
	}
	runs, rerr := oneDAGStore{store, dagID}.ActiveRuns(ctx)
	if rerr != nil || len(runs) != 1 {
		t.Fatalf("ActiveRuns = %d runs, %v; want the one created", len(runs), rerr)
	}
	runUUID := runs[0].RunID
	if err := store.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("MaterializeTasks: %v", err)
	}
	for _, st := range []domain.TaskState{domain.TaskStateQueued, domain.TaskStateRunning} {
		if err := store.ApplyTransition(ctx, runUUID, "a", st); err != nil {
			t.Fatalf("ApplyTransition to %s: %v", st, err)
		}
	}
	runState := func() string {
		t.Helper()
		var st string
		if err := pg.Pool.QueryRow(ctx, `SELECT state FROM dag_runs WHERE id = $1::uuid`, runUUID).Scan(&st); err != nil {
			t.Fatal(err)
		}
		return st
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	feed := planfeed.New(storage.NewPlanFeedStore(pg), nil)
	feed.SetLogger(logger)
	src := &oneDAGSource{Source: planfeed.NewSource(feed, store), dagID: dagID}
	sched := scheduler.NewScheduler(oneDAGStore{store, dagID}, logger, time.Second)
	drift := &resyncDrift{fields: map[string]int{}}
	sched.SetRecorder(drift)
	sched.SetLeading(true)
	sched.SetIncrementalTick(scheduler.IncrementalOn, src)
	sched.SetResyncInterval(time.Minute)
	now := time.Now().UTC()
	scheduler.SetClock(sched, func() time.Time { return now })
	step := func() {
		t.Helper()
		tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := sched.Step(tctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Step: %v", err)
		}
	}

	// The leader loads its view once the horizon has passed the switch.
	deadline := time.Now().Add(30 * time.Second)
	for !src.loaded {
		if time.Now().After(deadline) {
			t.Fatal("the view never loaded")
		}
		step()
		time.Sleep(50 * time.Millisecond)
	}

	// The task finishes, and the feed row that says so is lost.
	if err := store.ApplyTransition(ctx, runUUID, "a", domain.TaskStateSuccess); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM plan_changes WHERE key = $1::uuid`, runUUID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	step()
	if got := runState(); got != string(domain.DagRunStateRunning) {
		t.Fatalf("before the resync the run is %s; want running, since the view missed the change", got)
	}
	if n := drift.count("states"); n != 0 {
		t.Fatalf("drift before the resync = %d, want 0", n)
	}

	// The resync finds the run's task state differs, counts it, and the
	// tick finishes the run from the fresh value.
	now = now.Add(time.Minute)
	step()
	if n := drift.count("states"); n != 1 {
		t.Errorf("resync drift on states = %d, want 1 (%v)", n, drift.fields)
	}
	for i := 0; i < 3 && runState() != string(domain.DagRunStateSuccess); i++ {
		now = now.Add(time.Second)
		step()
	}
	if got := runState(); got != string(domain.DagRunStateSuccess) {
		t.Errorf("after the resync the run is %s, want success", got)
	}
}
