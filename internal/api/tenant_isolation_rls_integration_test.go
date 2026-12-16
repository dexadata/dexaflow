//go:build integration

package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/migrator"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/tenantctx"
)

// The tenant isolation suite (#2315) with row level security on (ADR 0104):
// every route still serves its own tenant when the policies filter the rows,
// and still gives nothing of another tenant.

// rowSecurityDatabase creates a migrated database of its own with row level
// security on, and returns the options a server with
// database.row_level_security connects with. The database is its own because
// `rls on` changes the tables for every session, and other packages test the
// shared one with the policies off. The role is its own because Postgres
// exempts superusers, which the test DSN's role is in CI, from every policy.
func rowSecurityDatabase(t *testing.T) storage.DatabaseOptions {
	t.Helper()
	shared := sharedDatabase(t)
	ctx := context.Background()
	name := fmt.Sprintf("dexaflow_api_rls_%d", time.Now().UnixNano())
	admin := execSQL(t, shared.URL)
	admin("CREATE DATABASE " + name)
	t.Cleanup(func() { admin("DROP DATABASE " + name + " WITH (FORCE)") })

	u, err := url.Parse(shared.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	for _, args := range [][]string{{"up"}, {"rls", "on"}} {
		var out, errOut bytes.Buffer
		if code := migrator.Main(ctx, append([]string{"-database", u.String()}, args...), &out, &errOut, "test"); code != 0 {
			t.Fatalf("dexaflow-migrate %v exited %d: %s", args, code, errOut.String())
		}
	}

	owner := execSQL(t, u.String())
	owner("CREATE ROLE " + name + " LOGIN PASSWORD 'rls' NOSUPERUSER NOBYPASSRLS")
	t.Cleanup(func() {
		owner("DROP OWNED BY " + name)
		owner("DROP ROLE " + name)
	})
	owner("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO " + name)
	owner("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO " + name)
	u.User = url.UserPassword(name, "rls")
	return storage.DatabaseOptions{URL: u.String(), RowLevelSecurity: true}
}

// execSQL returns a function that runs one statement on a connection of its
// own, so nothing stays connected to the database being dropped.
func execSQL(t *testing.T, dsn string) func(stmt string) {
	t.Helper()
	return func(stmt string) {
		t.Helper()
		ctx := context.Background()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer func() { _ = conn.Close(ctx) }()
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
}

// requireRowSecurity fails unless the policies hold the suite's own role: the
// boot check passes, and a query without a tenant predicate, bound to A, does
// not see B's variable. Without it the suite would pass with the barrier off.
func requireRowSecurity(t *testing.T, pg *storage.Postgres, tenantA, tenantB, variableOfB string) {
	t.Helper()
	ctx := context.Background()
	if err := pg.CheckRowSecurity(ctx); err != nil {
		t.Fatalf("row level security: %v", err)
	}
	for tenant, want := range map[string]int{tenantA: 0, tenantB: 1} {
		var n int
		if err := pg.Pool.QueryRow(tenantctx.With(ctx, tenant),
			`SELECT count(*) FROM variables WHERE key = $1`, variableOfB).Scan(&n); err != nil {
			t.Fatalf("an unscoped read bound to %s: %v", tenant, err)
		}
		if n != want {
			t.Fatalf("an unscoped read bound to %s saw %d of B's variables, want %d", tenant, n, want)
		}
	}
}

// unscopedVariables is a variable store whose list forgets its tenant
// predicate: the future mistake the policies are there for.
type unscopedVariables struct {
	VariableStore
	pg *storage.Postgres
}

func (s unscopedVariables) ListVariablesFiltered(ctx context.Context, _, _, _ string, _, _ int) ([]domain.Variable, int, error) {
	rows, err := s.pg.Pool.Query(ctx, `SELECT key FROM variables`)
	if err != nil {
		return nil, 0, fmt.Errorf("reading the variables: %w", err)
	}
	vars, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (domain.Variable, error) {
		var v domain.Variable
		return v, r.Scan(&v.Key)
	})
	if err != nil {
		return nil, 0, fmt.Errorf("reading the variables: %w", err)
	}
	return vars, len(vars), nil
}

func (s unscopedVariables) ListVariables(ctx context.Context, _ string, _, _ int) ([]domain.Variable, int, error) {
	return s.ListVariablesFiltered(ctx, "", "", "", 0, 0)
}

// checkRequestsAreBound fails when a request reaches storage without its
// caller's tenant on the connection: the sign-in middleware does the binding,
// and the rest of the suite passes without it because every query is scoped.
func checkRequestsAreBound(t *testing.T, f crossTenantFixture, pg *storage.Postgres) {
	t.Helper()
	key := "xt_bound_" + f.suffix
	xtExpect(t, f.b, http.MethodPost, "/api/v2/variables", fmt.Sprintf(`{"key":%q,"value":"b"}`, key), http.StatusCreated)
	list := func(tenant string) string {
		srv := newTestServer(Dependencies{
			Auth:   AuthDeps{Authenticator: &fakeAuthn{user: &auth.User{ID: "u-" + tenant, TenantID: tenant, Roles: []string{"admin"}}}},
			Stores: StoreDeps{Variables: unscopedVariables{VariableStore: f.repo, pg: pg}},
		})
		return xtExpect(t, srv, http.MethodGet, "/api/v2/variables", "", http.StatusOK)
	}
	if body := list(f.tenantA); strings.Contains(body, key) {
		t.Errorf("an unscoped query in A's request read B's variable: the request is not bound to its tenant: %s", clip(body))
	}
	if body := list(f.tenantB); !strings.Contains(body, key) {
		t.Errorf("an unscoped query in B's request misses B's variable: %s", clip(body))
	}
}

// TestTenantIsolationRowSecurityIntegration runs the whole suite on a
// database that enforces the tenant policies.
func TestTenantIsolationRowSecurityIntegration(t *testing.T) {
	db := rowSecurityDatabase(t)
	t.Run("every route", func(t *testing.T) {
		f := newRouteWalkFixture(t, db)
		requireRowSecurity(t, f.pg, f.tenantA, f.tenantB, f.variable)
		f.walk(t)
	})
	t.Run("requests are bound", func(t *testing.T) {
		pg, err := storage.NewPostgres(context.Background(), db)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(pg.Close)
		checkRequestsAreBound(t, newCrossTenantFixture(t, db), pg)
	})
	t.Run("admin CRUD", func(t *testing.T) {
		checkCrossTenantAdminCRUD(t, newCrossTenantFixture(t, db))
	})
	t.Run("DAG source, import errors and event logs", func(t *testing.T) {
		checkCrossTenantDagReads(t, newCrossTenantFixture(t, db))
	})
}
