//go:build integration

package storage_test

import (
	"context"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// listedIn returns the scheduled DAGs of tenant the list holds at now, by dag_id.
func listedIn(ctx context.Context, t *testing.T, sched *storage.SchedulerStore, tenantID string, now time.Time) map[string]scheduler.ScheduledDAG {
	t.Helper()
	dags, err := sched.ScheduledDAGs(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]scheduler.ScheduledDAG{}
	for _, d := range dags {
		if d.TenantID == tenantID {
			out[d.DagID] = d
		}
	}
	return out
}

// TestScheduledDAGsListsOnlyDAGsThatMayBeDue covers #2175: a DAG with no
// stored next due time is listed, and one with a time later than now is left
// out until that time.
func TestScheduledDAGsListsOnlyDAGsThatMayBeDue(t *testing.T) {
	// Arrange
	repo, sched, ctx := openRepo(t)
	hourly := "@hourly"
	tenant := limitedTenant(ctx, t, repo, "nextrun", domain.TenantLimitsUpdate{})
	for _, id := range []string{"later", "unknown"} {
		if err := registerIn(ctx, t, repo, tenant, id, "v1", &hourly); err != nil {
			t.Fatal(err)
		}
	}
	tid := tenantUUID(ctx, t, tenant)
	now := time.Now().UTC().Truncate(time.Second)
	first := listedIn(ctx, t, sched, tid, now)

	// Act
	if err := sched.SetNextRunAt(ctx, tid, "later", first["later"].ScheduleEpoch, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	// Assert
	if len(first) != 2 || first["unknown"].NextRunAt != nil {
		t.Fatalf("first list = %v, want both DAGs with no stored time", first)
	}
	atNow := listedIn(ctx, t, sched, tid, now)
	if _, ok := atNow["later"]; ok {
		t.Error("a DAG due in an hour is listed now")
	}
	if _, ok := atNow["unknown"]; !ok {
		t.Error("a DAG with no stored time is not listed")
	}
	inTwoHours := listedIn(ctx, t, sched, tid, now.Add(2*time.Hour))
	if d, ok := inTwoHours["later"]; !ok || d.NextRunAt == nil || !d.NextRunAt.Equal(now.Add(time.Hour)) {
		t.Errorf("two hours later, later = %+v (listed %v), want it listed with its stored time", d, ok)
	}
}

// TestNextRunIsClearedByAChangeDuringATick: a new current version, a deleted
// run and a cleared history each clear the stored time and move the epoch, so
// a time computed from the DAG as it was before the change is dropped.
func TestNextRunIsClearedByAChangeDuringATick(t *testing.T) {
	hourly := "@hourly"
	for _, tc := range []struct {
		name   string
		change func(ctx context.Context, t *testing.T, repo *storage.Repository, tenant string)
	}{
		{name: "new version", change: func(ctx context.Context, t *testing.T, repo *storage.Repository, tenant string) {
			daily := "@daily"
			if err := registerIn(ctx, t, repo, tenant, "etl", "v2", &daily); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "deleted run", change: func(ctx context.Context, t *testing.T, repo *storage.Repository, tenant string) {
			if err := repo.DeleteDagRun(ctx, tenant, "etl", "m1"); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "cleared history", change: func(ctx context.Context, t *testing.T, repo *storage.Repository, tenant string) {
			if _, err := repo.ClearDagHistory(ctx, tenant, "etl", nil); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			repo, sched, ctx := openRepo(t)
			tenant := limitedTenant(ctx, t, repo, "nextrunchange", domain.TenantLimitsUpdate{})
			if err := registerIn(ctx, t, repo, tenant, "etl", "v1", &hourly); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.CreateDagRun(ctx, tenant, "etl", domain.DagRun{
				RunID: "m1", LogicalDate: time.Now().UTC(), State: domain.DagRunStateQueued, RunType: "manual",
			}); err != nil {
				t.Fatal(err)
			}
			tid := tenantUUID(ctx, t, tenant)
			now := time.Now().UTC()
			listed := listedIn(ctx, t, sched, tid, now)["etl"]

			// Act
			tc.change(ctx, t, repo, tenant)
			err := sched.SetNextRunAt(ctx, tid, "etl", listed.ScheduleEpoch, now.Add(time.Hour))

			// Assert
			if err != nil {
				t.Fatal(err)
			}
			after, ok := listedIn(ctx, t, sched, tid, now)["etl"]
			if !ok || after.NextRunAt != nil || after.ScheduleEpoch == listed.ScheduleEpoch {
				t.Errorf("after the change: listed %v, %+v; want listed with no stored time and a new epoch (was %d)", ok, after, listed.ScheduleEpoch)
			}
		})
	}
}

// TestSetNextRunAtSkipsALockedDAG: a register or a retention delete holds the
// DAG's row lock until it commits. The tick's write is only a hint, so it must
// not wait for that lock: it skips the DAG, which keeps the earlier time it
// had (never later than the truth), and returns at once.
func TestSetNextRunAtSkipsALockedDAG(t *testing.T) {
	// Arrange
	repo, sched, ctx := openRepo(t)
	hourly := "@hourly"
	tenant := limitedTenant(ctx, t, repo, "nextrunlocked", domain.TenantLimitsUpdate{})
	if err := registerIn(ctx, t, repo, tenant, "etl", "v1", &hourly); err != nil {
		t.Fatal(err)
	}
	tid := tenantUUID(ctx, t, tenant)
	now := time.Now().UTC().Truncate(time.Second)
	listed := listedIn(ctx, t, sched, tid, now)["etl"]
	tx, err := adminPool(ctx, t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM dags WHERE tenant_id = $1 AND dag_id = 'etl' FOR NO KEY UPDATE`, tid); err != nil {
		t.Fatal(err)
	}

	// Act
	writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err = sched.SetNextRunAt(writeCtx, tid, "etl", listed.ScheduleEpoch, now.Add(time.Hour))

	// Assert
	if err != nil {
		t.Fatalf("SetNextRunAt on a locked DAG: %v, want it skipped at once", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if d := listedIn(ctx, t, sched, tid, now)["etl"]; d.NextRunAt != nil {
		t.Errorf("stored %s through a lock, want the write skipped", d.NextRunAt)
	}
}

// TestScheduledDAGsCarriesTheScheduleTimezone covers #2453: the zone a DAG's
// cron is read in reaches the scheduler from the registered spec, and a new
// version that drops it falls back to UTC.
func TestScheduledDAGsCarriesTheScheduleTimezone(t *testing.T) {
	// Arrange
	repo, sched, ctx := openRepo(t)
	daily := "0 6 * * *"
	tenant := limitedTenant(ctx, t, repo, "schedtz", domain.TenantLimitsUpdate{})
	register := func(version, tz string) {
		t.Helper()
		spec := domain.DAGSpec{
			SchemaVersion: "1.0", DagID: "sp", DagVersion: version, Image: "img:" + version,
			Schedule: &daily, ScheduleTZ: tz,
			Tasks: []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypeBash, Entrypoint: "true"}},
		}
		hash, err := spec.CanonicalHash()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.RegisterDagVersion(ctx, tenant, spec, hash); err != nil {
			t.Fatal(err)
		}
	}
	tid := tenantUUID(ctx, t, tenant)
	now := time.Now().UTC()

	// Act
	register("v1", "America/Sao_Paulo")
	first := listedIn(ctx, t, sched, tid, now)["sp"]
	register("v2", "")
	second := listedIn(ctx, t, sched, tid, now)["sp"]

	// Assert
	if first.Timezone != "America/Sao_Paulo" {
		t.Errorf("v1 Timezone = %q, want America/Sao_Paulo", first.Timezone)
	}
	if loc, err := domain.ScheduleLocation(second.Timezone); err != nil || loc != time.UTC {
		t.Errorf("v2 Timezone = %q (%v, %v), want UTC", second.Timezone, loc, err)
	}
}
