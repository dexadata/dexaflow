//go:build integration

package storage_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/tenantctx"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// On the Postgres datastore a push writes the value and its index row in one
// transaction (ADR 0117, #2732): an index row that cannot be written (here a
// run that does not exist) leaves no orphan value behind.
func TestXComPushOnPostgresIsAtomicWithTheIndexIntegration(t *testing.T) {
	pg := openPG(t)
	ctx := context.Background()
	var tenant string
	if err := pg.Pool.QueryRow(ctx, `SELECT id::text FROM tenants WHERE name = 'default'`).Scan(&tenant); err != nil {
		t.Fatalf("reading the default tenant: %v", err)
	}
	backend := xcom.NewPostgresBackend(pg.Pool)
	svc := xcom.NewService(backend, storage.NewXComIndex(pg), time.Hour)
	key := xcom.Key{TenantID: tenant, DagID: "atomic_dag", RunID: uuid.NewString(), TaskID: "t", Name: "return_value"}
	t.Cleanup(func() { _ = backend.Delete(context.Background(), key.String()) })

	if err := svc.Push(ctx, key, []byte(`1`), "", nil); err == nil {
		t.Fatal("Push for a run that does not exist succeeded")
	}
	if _, err := backend.Fetch(ctx, key.String()); !errors.Is(err, xcom.ErrNotFound) {
		t.Errorf("Fetch after a failed index write = %v, want ErrNotFound (an orphan value)", err)
	}
}

// With row level security on, a connection bound to one tenant reads only its
// own rows of xcom_values, even through a query with no tenant predicate
// (ADR 0104, #2732).
func TestRowSecurityHidesOtherTenantsXComValues(t *testing.T) {
	f := newRLSFixture(t)
	ctx := context.Background()
	var a, b string
	if err := f.admin.Pool.QueryRow(ctx, `SELECT (SELECT id::text FROM tenants WHERE name = $1), (SELECT id::text FROM tenants WHERE name = $2)`, f.a, f.b).Scan(&a, &b); err != nil {
		t.Fatalf("reading tenant ids: %v", err)
	}
	backend := xcom.NewPostgresBackend(f.admin.Pool)
	keys := []string{
		xcom.Key{TenantID: a, DagID: "rls_dag", RunID: uuid.NewString(), TaskID: "t", Name: "v"}.String(),
		xcom.Key{TenantID: b, DagID: "rls_dag", RunID: uuid.NewString(), TaskID: "t", Name: "v"}.String(),
	}
	for _, k := range keys {
		if err := backend.Push(ctx, k, xcom.Entry{Value: []byte(`1`), CreatedAt: time.Now()}, time.Hour); err != nil {
			t.Fatalf("Push: %v", err)
		}
	}
	t.Cleanup(func() { _ = backend.DeleteMany(context.Background(), keys) })

	if out := f.rls(t, "on"); !strings.Contains(out, "row level security: on") {
		t.Fatalf("rls on printed %q", out)
	}
	t.Cleanup(func() { f.rls(t, "off") })
	pg := f.appPool(t)
	count := func(ctx context.Context) int {
		t.Helper()
		var n int
		if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM xcom_values WHERE xcom_key = ANY($1)`, keys).Scan(&n); err != nil {
			t.Fatalf("counting xcom_values: %v", err)
		}
		return n
	}
	if n := count(tenantctx.With(ctx, f.a)); n != 1 {
		t.Errorf("bound to %s, saw %d values, want only its own 1", f.a, n)
	}
	if n := count(ctx); n != 2 {
		t.Errorf("unbound, saw %d values, want both tenants' 2", n)
	}
	// A query that names a partition is held to the policy too.
	var slot int16
	if err := f.admin.Pool.QueryRow(ctx, `SELECT expiry_slot FROM xcom_values WHERE xcom_key = $1`, keys[1]).Scan(&slot); err != nil {
		t.Fatalf("reading the slot: %v", err)
	}
	var direct int
	if err := pg.Pool.QueryRow(tenantctx.With(ctx, f.a), fmt.Sprintf(`SELECT count(*) FROM xcom_values_s%02d WHERE xcom_key = ANY($1)`, slot), keys[1:]).Scan(&direct); err != nil {
		t.Fatalf("counting the partition: %v", err)
	}
	if direct != 0 {
		t.Errorf("bound to %s, a query on partition %d saw the other tenant's value", f.a, slot)
	}
	app := xcom.NewPostgresBackend(pg.Pool)
	if _, found, err := app.FetchMany(tenantctx.With(ctx, f.a), keys); err != nil || !found[0] || found[1] {
		t.Errorf("bound to %s, FetchMany found %v (%v), want only its own value", f.a, found, err)
	}
}

// On the Postgres datastore, deleting a run deletes its values from
// xcom_values with it, as the Redis backend does (#2360, #2732).
func TestDeleteDagRunDeletesItsPostgresXComValuesIntegration(t *testing.T) {
	repo, sched, pg, ctx := openInfra(t)
	backend := xcom.NewPostgresBackend(pg.Pool)
	repo.Configure(storage.WithXComBackend(backend))
	dagID := "delete_run_pg_xcom_" + uuid.NewString()[:8]
	tasks := []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}}
	runUUID := seedClearRun(t, repo, sched, ctx,
		domain.DAGSpec{DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}, tasks)
	var tenant string
	if err := pg.Pool.QueryRow(ctx, `SELECT id::text FROM tenants WHERE name = 'default'`).Scan(&tenant); err != nil {
		t.Fatalf("reading the default tenant: %v", err)
	}
	svc := xcom.NewService(backend, storage.NewXComIndex(pg), time.Hour)
	key := xcom.Key{TenantID: tenant, DagID: dagID, RunID: runUUID, TaskID: "t", Name: "return_value"}
	if err := svc.Push(ctx, key, []byte(`1`), "", nil); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if _, err := backend.Fetch(ctx, key.String()); err != nil {
		t.Fatalf("Fetch before the delete: %v", err)
	}
	if err := repo.DeleteDagRun(ctx, "default", dagID, "r1"); err != nil {
		t.Fatalf("DeleteDagRun: %v", err)
	}
	if _, err := backend.Fetch(ctx, key.String()); !errors.Is(err, xcom.ErrNotFound) {
		t.Errorf("Fetch after the run was deleted = %v, want ErrNotFound", err)
	}
}
