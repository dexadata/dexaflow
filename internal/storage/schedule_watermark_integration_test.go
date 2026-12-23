//go:build integration

package storage_test

import (
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// With dag_clear_keeps_schedule a history clear keeps the schedule's place
// (#2872): the scheduler continues after the newest cleared run instead of
// starting over, a later run moves the place on, and reset_schedule starts
// over on purpose. Deregistering always starts over.
func TestHistoryClearKeepsTheSchedulesPlaceIntegration(t *testing.T) {
	repo, sched, ctx := openRepo(t)
	repo.Configure(storage.WithClearKeepsSchedule(true))
	hourly := "@hourly"
	tenant := limitedTenant(ctx, t, repo, "watermark", domain.TenantLimitsUpdate{})
	if err := registerIn(ctx, t, repo, tenant, "etl", "v1", &hourly); err != nil {
		t.Fatal(err)
	}
	tid := tenantUUID(ctx, t, tenant)
	base := time.Date(2026, 3, 4, 6, 0, 0, 0, time.UTC)
	for _, at := range []time.Time{base, base.Add(time.Hour)} {
		if err := sched.CreateScheduledRun(ctx, tid, "etl", at); err != nil {
			t.Fatal(err)
		}
	}
	lastLogical := func(what string) *time.Time {
		t.Helper()
		d, ok := listedIn(ctx, t, sched, tid, time.Now().Add(time.Hour))["etl"]
		if !ok {
			t.Fatalf("%s: etl is not listed", what)
		}
		return d.LastLogical
	}
	reset := false
	if _, err := repo.ClearDagHistory(ctx, tenant, "etl", nil); err != nil {
		t.Fatal(err)
	}
	if got := lastLogical("after a clear"); got == nil || !got.Equal(base.Add(time.Hour)) {
		t.Fatalf("after a clear the schedule continues from %v, want %v", got, base.Add(time.Hour))
	}
	if _, err := repo.ClearDagHistory(ctx, tenant, "etl", &reset); err != nil {
		t.Fatal(err)
	}
	if got := lastLogical("after a clear with nothing to clear"); got == nil || !got.Equal(base.Add(time.Hour)) {
		t.Errorf("a second clear moved the place to %v", got)
	}
	if err := sched.CreateScheduledRun(ctx, tid, "etl", base.Add(3*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := lastLogical("after a new run"); got == nil || !got.Equal(base.Add(3*time.Hour)) {
		t.Errorf("a run after the clear left the place at %v", got)
	}
	reset = true
	if _, err := repo.ClearDagHistory(ctx, tenant, "etl", &reset); err != nil {
		t.Fatal(err)
	}
	if got := lastLogical("after reset_schedule"); got != nil {
		t.Errorf("reset_schedule left the place at %v, want none", got)
	}

	if err := sched.CreateScheduledRun(ctx, tid, "etl", base); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ClearDagHistory(ctx, tenant, "etl", nil); err != nil {
		t.Fatal(err)
	}
	if err := repo.DeleteDag(ctx, tenant, "etl"); err != nil {
		t.Fatal(err)
	}
	if err := registerIn(ctx, t, repo, tenant, "etl", "v1", &hourly); err != nil {
		t.Fatal(err)
	}
	if got := lastLogical("after a deregister"); got != nil {
		t.Errorf("a deregistered DAG kept its place %v", got)
	}
}

// Without the setting a clear starts the schedule over, as before, unless
// the request asks to keep it (reset_schedule=false).
func TestHistoryClearStartsOverByDefaultIntegration(t *testing.T) {
	repo, sched, ctx := openRepo(t)
	hourly := "@hourly"
	tenant := limitedTenant(ctx, t, repo, "watermark-off", domain.TenantLimitsUpdate{})
	if err := registerIn(ctx, t, repo, tenant, "etl", "v1", &hourly); err != nil {
		t.Fatal(err)
	}
	tid := tenantUUID(ctx, t, tenant)
	base := time.Date(2026, 3, 4, 6, 0, 0, 0, time.UTC)
	if err := sched.CreateScheduledRun(ctx, tid, "etl", base); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ClearDagHistory(ctx, tenant, "etl", nil); err != nil {
		t.Fatal(err)
	}
	if d := listedIn(ctx, t, sched, tid, time.Now().Add(time.Hour))["etl"]; d.LastLogical != nil {
		t.Errorf("a clear without the setting kept the place %v", d.LastLogical)
	}
	if err := sched.CreateScheduledRun(ctx, tid, "etl", base); err != nil {
		t.Fatal(err)
	}
	reset := false
	if _, err := repo.ClearDagHistory(ctx, tenant, "etl", &reset); err != nil {
		t.Fatal(err)
	}
	if d := listedIn(ctx, t, sched, tid, time.Now().Add(time.Hour))["etl"]; d.LastLogical == nil || !d.LastLogical.Equal(base) {
		t.Errorf("reset_schedule=false left the place at %v, want %v", d.LastLogical, base)
	}
}

// The place a clear keeps is the newest scheduled run, never later than the
// clear: a manual run with a logical date in the future, which the scheduler
// used to wait for, does not become a place the schedule stays stuck at once
// its history is cleared (#2872).
func TestHistoryClearKeepsOnlyAScheduledPlaceIntegration(t *testing.T) {
	repo, sched, ctx := openRepo(t)
	repo.Configure(storage.WithClearKeepsSchedule(true))
	hourly := "@hourly"
	tenant := limitedTenant(ctx, t, repo, "watermark-manual", domain.TenantLimitsUpdate{})
	if err := registerIn(ctx, t, repo, tenant, "etl", "v1", &hourly); err != nil {
		t.Fatal(err)
	}
	tid := tenantUUID(ctx, t, tenant)
	base := time.Date(2026, 3, 4, 6, 0, 0, 0, time.UTC)
	if err := sched.CreateScheduledRun(ctx, tid, "etl", base); err != nil {
		t.Fatal(err)
	}
	future := time.Now().UTC().Add(30 * 24 * time.Hour).Truncate(time.Hour)
	if _, err := repo.CreateDagRun(ctx, tenant, "etl", domain.DagRun{
		RunID: "manual_future", State: domain.DagRunStateQueued, RunType: "manual", LogicalDate: future,
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := repo.ClearDagHistory(ctx, tenant, "etl", nil); err != nil {
		t.Fatal(err)
	}

	d, ok := listedIn(ctx, t, sched, tid, time.Now().Add(time.Hour))["etl"]
	if !ok {
		t.Fatal("etl is not listed")
	}
	if d.LastLogical == nil || !d.LastLogical.Equal(base) {
		t.Errorf("after the clear the schedule continues from %v, want the newest scheduled run %v", d.LastLogical, base)
	}
}
