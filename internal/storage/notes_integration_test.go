//go:build integration

// Package storage_test: the UI's note editor stores run and task instance
// notes (#2755). The PATCH used to answer 200 and drop the note.
package storage_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestUserNotesOnRunsAndTaskInstances(t *testing.T) {
	repo, store, ctx := openRepo(t)
	dagID := fmt.Sprintf("notes_%d", time.Now().UnixNano())
	spec := verdictSpec(dagID)
	hash, _ := spec.CanonicalHash()
	if _, err := repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		t.Fatal(err)
	}
	createRun(t, ctx, repo, dagID, "r1", domain.DagRunStateRunning)
	if err := store.MaterializeTasks(ctx, activeRuns(t, ctx, store, dagID)["r1"].RunID, spec.Tasks); err != nil {
		t.Fatal(err)
	}
	note := func(s string) *string { return &s }

	if err := repo.SetDagRunNote(ctx, "default", dagID, "r1", note("vendor fix")); err != nil {
		t.Fatal(err)
	}
	run, err := repo.GetDagRun(ctx, "default", dagID, "r1")
	if err != nil || run.Note != "vendor fix" {
		t.Fatalf("run note = %q (%v)", run.Note, err)
	}
	if err := repo.SetDagRunNote(ctx, "default", dagID, "r1", nil); err != nil {
		t.Fatal(err)
	}
	if run, _ = repo.GetDagRun(ctx, "default", dagID, "r1"); run.Note != "" {
		t.Errorf("cleared run note = %q", run.Note)
	}
	if err := repo.SetDagRunNote(ctx, "default", dagID, "nope", note("x")); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("note on a missing run: %v, want not found", err)
	}

	if err := repo.SetTaskInstanceNote(ctx, "default", dagID, "r1", "wait", nil, note("flaky upstream")); err != nil {
		t.Fatal(err)
	}
	minusOne := -1
	if err := repo.SetTaskInstanceNote(ctx, "default", dagID, "r1", "todo", &minusOne, note("by index")); err != nil {
		t.Fatal(err)
	}
	tis, _, err := repo.ListTaskInstances(ctx, "default", dagID, "r1", 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, ti := range tis {
		got[ti.TaskID] = ti.Note
	}
	if got["wait"] != "flaky upstream" || got["todo"] != "by index" || got["run"] != "" {
		t.Errorf("task notes = %v", got)
	}
	seven := 7
	if err := repo.SetTaskInstanceNote(ctx, "default", dagID, "r1", "wait", &seven, note("x")); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("note on a map index the task does not have: %v, want not found", err)
	}
	if err := repo.SetTaskInstanceNote(ctx, "default", dagID, "r1", "ghost", nil, note("x")); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("note on a missing task: %v, want not found", err)
	}
	// Another tenant cannot reach the run.
	if err := repo.SetDagRunNote(ctx, "other-tenant", dagID, "r1", note("x")); err == nil {
		t.Error("a note crossed tenants")
	}
}
