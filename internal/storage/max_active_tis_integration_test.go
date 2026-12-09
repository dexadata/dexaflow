//go:build integration

package storage_test

import (
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
)

// TestMaxActiveTisPerDagHoldsAcrossRunsIntegration (#2428): a task with
// max_active_tis_per_dag=1 is active in one run at a time over the real store
// and tick, while a sibling task without the cap runs in every run. The cap
// survives the store's spec round trip, so the pinned version carries it.
func TestMaxActiveTisPerDagHoldsAcrossRunsIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	dagID := fmt.Sprintf("max_tis_%d", time.Now().UnixNano())
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{
			{TaskID: "load", Type: domain.TaskTypePython, Entrypoint: "dag:load", MaxActiveTisPerDag: 1},
			{TaskID: "free", Type: domain.TaskTypePython, Entrypoint: "dag:free"},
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
	for _, id := range []string{"r1", "r2", "r3"} {
		createRun(t, ctx, repo, dagID, id, domain.DagRunStateQueued)
	}

	sched := scheduler.NewScheduler(store, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Millisecond)
	sched.SetDispatcher(noopDispatcher{})
	sched.SetLeading(true)
	for i := 0; i < 5; i++ {
		if err = sched.Step(ctx); err != nil {
			t.Fatalf("step: %v", err)
		}
	}
	loadActive, freeActive := 0, 0
	for _, runID := range []string{"r1", "r2", "r3"} {
		states := taskStates(t, ctx, repo, dagID, runID)
		if st := states["load"]; st == domain.TaskStateQueued || st == domain.TaskStateRunning {
			loadActive++
		}
		if st := states["free"]; st == domain.TaskStateQueued || st == domain.TaskStateRunning {
			freeActive++
		}
	}
	if loadActive != 1 {
		t.Errorf("load active in %d runs, want 1 under max_active_tis_per_dag=1", loadActive)
	}
	if freeActive != 3 {
		t.Errorf("free active in %d runs, want 3: it has no cap", freeActive)
	}
}
