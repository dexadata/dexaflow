//go:build integration

package serverapp

import (
	"context"
	"log/slog"
	"net/url"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5" // registers the "pgx5" migrate scheme
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/migrations"
)

// secretScopingMigration is the migration that recorded each install's
// default (069_secret_use_permission): permissive when DAGs were registered
// already, enforce otherwise.
const secretScopingMigration = 69

// TestSecretScopingEnforcedOnAnInstallWithDAGsBefore069 replays the upgrade
// #3070 is about: a database that had a DAG version when migration 069 ran,
// which recorded permissive, boots a 0.7.0 server with auth.secret_scoping
// unset. The server runs enforce and warns once, naming the command that lists
// the DAGs that declare nothing.
func TestSecretScopingEnforcedOnAnInstallWithDAGsBefore069(t *testing.T) {
	for _, tc := range []struct {
		name     string
		withDAGs bool
		recorded string
		warn     bool
	}{
		{"install with DAGs before 069", true, "permissive", true},
		{"install without DAGs before 069", false, "enforce", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dbURL := scratchDatabase(t)
			m := migratorFor(t, dbURL)
			if err := m.Migrate(secretScopingMigration - 1); err != nil {
				t.Fatalf("migrate to %d: %v", secretScopingMigration-1, err)
			}
			pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: dbURL})
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			t.Cleanup(pg.Close)
			if tc.withDAGs {
				if _, err = pg.Pool.Exec(ctx, `
					WITH d AS (
						INSERT INTO dags (tenant_id, dag_id)
						SELECT id, 'reads_secrets' FROM tenants WHERE name = 'default'
						RETURNING id)
					INSERT INTO dag_versions (dag_id, version, image_reference, spec, spec_hash)
					SELECT id, 'v1', 'img:v1', '{"dag_id":"reads_secrets","tasks":[{"task_id":"t"}]}', 'h1' FROM d`); err != nil {
					t.Fatalf("seed a DAG before %d: %v", secretScopingMigration, err)
				}
			}
			if err = m.Up(); err != nil {
				t.Fatalf("up: %v", err)
			}
			if policy, _, rerr := storage.SecretScopingDefault(ctx, pg); rerr != nil || policy != tc.recorded {
				t.Fatalf("migration %d recorded %q (err %v), want %q", secretScopingMigration, policy, rerr, tc.recorded)
			}

			var buf strings.Builder
			cfg := &config.ServerConfig{}
			if err = resolveSecretScoping(ctx, cfg, databaseSecretScopingDefault(pg), slog.New(slog.NewTextHandler(&buf, nil))); err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if cfg.Auth.SecretScoping != config.SecretScopingEnforce {
				t.Errorf("auth.secret_scoping = %q, want enforce on every cluster install", cfg.Auth.SecretScoping)
			}
			warned := strings.Contains(buf.String(), "level=WARN") && strings.Contains(buf.String(), "dexaflow admin dags undeclared-secrets")
			if warned != tc.warn {
				t.Errorf("warned with the listing command = %v, want %v; log:\n%s", warned, tc.warn, buf.String())
			}
		})
	}
}

// migratorFor opens a golang-migrate migrator over dbURL with the embedded
// migrations, closed when the test ends.
func migratorFor(t *testing.T, dbURL string) *migrate.Migrate {
	t.Helper()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Scheme = "pgx5"
	src, err := iofs.New(migrations.Files, ".")
	if err != nil {
		t.Fatalf("loading migrations: %v", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, u.String())
	if err != nil {
		t.Fatalf("migrator: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })
	return m
}
