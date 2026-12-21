//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/storage"
)

// gateRoleURL creates a login role that may read and write the replica
// registry only, and returns the test database's URL as that role. The gate
// reads the sessions of its own role, so a role of its own keeps the other
// tests' sessions out of this test. It is not a superuser: the gate must work
// for an application role on managed Postgres, which reads the full row of
// pg_stat_activity only for its own sessions.
func gateRoleURL(t *testing.T) string {
	t.Helper()
	base := os.Getenv("DATABASE_URL")
	if base == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	admin := openPG(t)
	ctx := context.Background()
	role := fmt.Sprintf("dexaflow_gate_%d", time.Now().UnixNano())
	for _, stmt := range []string{
		`CREATE ROLE ` + role + ` LOGIN PASSWORD 'gate' NOSUPERUSER NOBYPASSRLS`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON control_plane_replicas TO ` + role,
	} {
		if _, err := admin.Pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = admin.Pool.Exec(c, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1`, role)
		_, _ = admin.Pool.Exec(c, `DROP OWNED BY `+role)
		_, _ = admin.Pool.Exec(c, `DROP ROLE `+role)
	})
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, "gate")
	return u.String()
}

// openSession opens one connection as the URL's role with application_name
// name ("" sends none), as a replica of another release would.
func openSession(t *testing.T, dsn, name string) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	delete(cfg.RuntimeParams, "application_name")
	if name != "" {
		cfg.RuntimeParams["application_name"] = name
	}
	conn, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// The callback gate stays closed while a session of the previous release is
// connected (ADR 0113, section 6): that release never writes the replica
// registry, so the registry alone opens the gate during a rolling upgrade.
// Every pool of this release names its sessions with its capabilities; a
// session of the same role without them is taken for an older replica,
// except the admin tools the gate knows by name.
func TestCallbackGateStaysClosedWhileAnOldSessionIsConnectedIntegration(t *testing.T) {
	dsn := gateRoleURL(t)
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: dsn})
	if err != nil {
		t.Fatalf("connect as the gate role: %v", err)
	}
	t.Cleanup(pg.Close)
	reg := storage.NewControlPlaneReplicas(pg)
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM control_plane_replicas`); err != nil {
		t.Fatal(err)
	}
	if err := reg.Record(ctx, "pod-new", "v0.6.2", []string{storage.CapabilityDagCallbacks}); err != nil {
		t.Fatal(err)
	}
	open := func() bool {
		t.Helper()
		ok, err := reg.CallbacksEnabled(ctx)
		if err != nil {
			t.Fatalf("CallbacksEnabled: %v", err)
		}
		return ok
	}
	if !open() {
		t.Fatal("the gate is closed with only this release connected")
	}
	for _, name := range []string{"", "dexaflow-leader/7", "billing-etl"} {
		old := openSession(t, dsn, name)
		if open() {
			t.Errorf("the gate is open while a session named %q, with no capabilities, is connected", name)
		}
		_ = old.Close(ctx)
		// The backend leaves pg_stat_activity a moment after the client
		// closes, so the gate opens again within a short wait, not at once.
		if !eventually(open) {
			t.Errorf("the gate stayed closed after the session named %q left", name)
		}
	}
	for _, name := range []string{"psql", "pg_dump", "dexaflow-leader/7;caps=dag_callbacks", "dexaflow/0.6.3;caps=other,dag_callbacks"} {
		s := openSession(t, dsn, name)
		if !open() {
			t.Errorf("a session named %q closes the gate", name)
		}
		_ = s.Close(ctx)
	}
	// The registry still counts: a replica that reports no capability
	// closes the gate whatever the sessions say.
	if err := reg.Record(ctx, "pod-old", "v0.6.1", nil); err != nil {
		t.Fatal(err)
	}
	if open() {
		t.Error("the gate is open while a registered replica lacks the capability")
	}
}

// eventually reports whether cond holds within five seconds.
func eventually(cond func() bool) bool {
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
	}
}

// A session a tool of this release opens outside a pool (the key-migration
// lock `dexaflow lite` holds while it runs) is named like the pools' sessions,
// so it never keeps the callback gate closed: unnamed, it read as a replica
// of an older release, and no DAG-level callback ever ran in Lite.
func TestConnectSessionKeepsTheCallbackGateOpenIntegration(t *testing.T) {
	dsn := gateRoleURL(t)
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: dsn})
	if err != nil {
		t.Fatalf("connect as the gate role: %v", err)
	}
	t.Cleanup(pg.Close)
	reg := storage.NewControlPlaneReplicas(pg)
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM control_plane_replicas`); err != nil {
		t.Fatal(err)
	}
	if err := reg.Record(ctx, "pod-new", "v0.6.3", []string{storage.CapabilityDagCallbacks}); err != nil {
		t.Fatal(err)
	}
	conn, err := storage.ConnectSession(ctx, dsn)
	if err != nil {
		t.Fatalf("ConnectSession: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	if n, names, err := reg.SessionsLack(ctx, storage.CapabilityDagCallbacks); err != nil || n != 0 {
		t.Errorf("SessionsLack = %d %v (err %v), want 0 with a ConnectSession session open", n, names, err)
	}
	if ok, err := reg.CallbacksEnabled(ctx); err != nil || !ok {
		t.Errorf("CallbacksEnabled = %v (err %v), want open with a ConnectSession session open", ok, err)
	}
}
