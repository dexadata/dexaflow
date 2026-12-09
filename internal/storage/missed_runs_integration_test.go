//go:build integration

// A skipped schedule slot is recorded as a failed run (#2631), and the time
// since which the scheduler answers for a DAG's slots moves when the DAG is
// unpaused, its schedule changes, or a run is deleted. Skips without
// DATABASE_URL.

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
)

func TestMissedRunsAreRecordedAsFailedRunsIntegration(t *testing.T) {
	repo, store, ctx := openRepo(t)
	dagID := fmt.Sprintf("missed_%d", time.Now().UnixNano())
	register := func(schedule string) {
		t.Helper()
		spec := domain.DAGSpec{
			SchemaVersion: "1.0", DagID: dagID, DagVersion: "v-" + schedule, Image: "img:v1", Schedule: &schedule,
			Tasks:  []domain.TaskSpec{{TaskID: "a", Type: domain.TaskTypePython}},
			Alerts: &domain.AlertsConfig{OnFailure: []domain.AlertRule{{Type: "slack", Conn: "ops"}}},
		}
		hash, err := spec.CanonicalHash()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
			t.Fatalf("register %s: %v", dagID, err)
		}
	}
	listed := func() scheduler.ScheduledDAG {
		t.Helper()
		dags, err := store.ScheduledDAGs(ctx, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range dags {
			if d.DagID == dagID {
				if d.TrackedSince == nil {
					t.Fatal("ScheduledDAGs returned no TrackedSince")
				}
				return d
			}
		}
		t.Fatalf("%s is not listed", dagID)
		return scheduler.ScheduledDAG{}
	}
	moved := func(t *testing.T, before scheduler.ScheduledDAG, what string, want bool) scheduler.ScheduledDAG {
		t.Helper()
		after := listed()
		if got := after.TrackedSince.After(*before.TrackedSince); got != want {
			t.Fatalf("%s: TrackedSince moved=%v (%s -> %s), want %v", what, got, before.TrackedSince, after.TrackedSince, want)
		}
		return after
	}

	register("@hourly")
	d := listed()
	tenant := d.TenantID

	base := time.Date(2026, 3, 4, 6, 0, 0, 0, time.UTC)
	if err := store.CreateScheduledRun(ctx, tenant, dagID, base.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	slots := []time.Time{base, base.Add(time.Hour), base.Add(2 * time.Hour)}
	runs, err := store.CreateMissedRuns(ctx, tenant, dagID, slots, "Missed schedule slot: test")
	if err != nil {
		t.Fatalf("CreateMissedRuns: %v", err)
	}
	if len(runs) != 2 {
		t.Fatalf("created %d runs, want 2: the slot whose run exists is left alone", len(runs))
	}
	for i, want := range []time.Time{base, base.Add(2 * time.Hour)} {
		r := runs[i]
		if r.LogicalDate != want.Format(time.RFC3339) || r.DisplayRunID != "scheduled__"+want.Format(time.RFC3339) {
			t.Errorf("run %d = %s at %s, want the slot %s, oldest first", i, r.DisplayRunID, r.LogicalDate, want)
		}
		if r.Alerts == nil || len(r.Alerts.OnFailure) != 1 || r.RunID == "" || r.TenantID != tenant {
			t.Errorf("run %d lacks what an alert needs: %+v", i, r)
		}
		got, gerr := repo.GetDagRun(ctx, "default", dagID, r.DisplayRunID)
		if gerr != nil {
			t.Fatal(gerr)
		}
		if got.State != domain.DagRunStateFailed || got.Note != "Missed schedule slot: test" || got.EndedAt == nil {
			t.Errorf("run %s = %s, note %q, ended %v; want failed with the note", r.DisplayRunID, got.State, got.Note, got.EndedAt)
		}
	}
	kept, err := repo.GetDagRun(ctx, "default", dagID, "scheduled__"+base.Add(time.Hour).Format(time.RFC3339))
	if err != nil || kept.State != domain.DagRunStateQueued {
		t.Fatalf("the existing run = %+v, %v; want it left queued", kept, err)
	}

	// Clearing a missed run runs its slot.
	missedID := runs[0].DisplayRunID
	if _, err := repo.ClearTaskInstances(ctx, "default", dagID, missedID, nil, false, domain.ClearOptions{ResetDagRun: true}); err != nil {
		t.Fatalf("clearing a missed run: %v", err)
	}
	if got, err := repo.GetDagRun(ctx, "default", dagID, missedID); err != nil || got.State != domain.DagRunStateQueued {
		t.Fatalf("cleared missed run = %s, %v; want queued", got.State, err)
	}

	t.Run("a redeploy with the same schedule keeps it", func(t *testing.T) {
		d = listed()
		time.Sleep(10 * time.Millisecond)
		register("@hourly")
		d = moved(t, d, "same schedule", false)
	})
	t.Run("a schedule change moves it", func(t *testing.T) {
		time.Sleep(10 * time.Millisecond)
		register("@daily")
		d = moved(t, d, "schedule change", true)
	})
	t.Run("pausing keeps it, unpausing moves it", func(t *testing.T) {
		time.Sleep(10 * time.Millisecond)
		if _, err := repo.SetPaused(ctx, "default", dagID, true); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.SetPaused(ctx, "default", dagID, false); err != nil {
			t.Fatal(err)
		}
		d = moved(t, d, "unpause", true)
		time.Sleep(10 * time.Millisecond)
		if _, err := repo.SetPaused(ctx, "default", dagID, false); err != nil {
			t.Fatal(err)
		}
		d = moved(t, d, "unpausing an unpaused DAG", false)
	})
	t.Run("deleting a run moves it", func(t *testing.T) {
		time.Sleep(10 * time.Millisecond)
		if err := repo.DeleteDagRun(ctx, "default", dagID, runs[1].DisplayRunID); err != nil {
			t.Fatal(err)
		}
		d = moved(t, d, "run delete", true)
	})
}
