//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestSecretUseGateIntegration runs the register's and the rollback's
// secret-use gate against the stored current version, under the DAG's row
// lock: a deploy-only register of a new DAG that declares nothing is stored
// declared-only under its own hash, a redeploy of a whole-vault DAG is not,
// and a rollback that would widen the current version is refused.
func TestSecretUseGateIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	deployOnly := domain.SecretUseGate{Policy: "permissive"}
	suffix := fmt.Sprint(time.Now().UnixNano())
	spec := func(dagID, version string, vars ...string) domain.DAGSpec {
		return domain.DAGSpec{SchemaVersion: "1.0", DagID: dagID, DagVersion: version, Image: "img:v1", Variables: vars,
			Tasks: []domain.TaskSpec{{TaskID: "t", Type: "python", Entrypoint: "dag:a"}}}
	}
	register := func(s domain.DAGSpec, gate func(*domain.DAGSpec, *domain.DAGSpec) error) (domain.DagRegistered, string, error) {
		hash, err := s.CanonicalHash()
		if err != nil {
			t.Fatal(err)
		}
		got, err := repo.RegisterDagVersionAs(ctx, "default", domain.DagRegistration{Spec: s, SpecHash: hash, SecretGate: gate})
		return got, hash, err
	}
	declaredOnly := func(dagID, version string) bool {
		conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		var v *bool
		if err := conn.QueryRow(ctx, `SELECT (v.spec->>'variables_declared_only')::boolean FROM dag_versions v JOIN dags d ON d.id = v.dag_id
			WHERE d.dag_id = $1 AND v.version = $2`, dagID, version).Scan(&v); err != nil {
			t.Fatalf("reading %s %s: %v", dagID, version, err)
		}
		return v != nil && *v
	}

	// A new DAG by a deploy-only principal.
	fresh := "secret_gate_fresh_" + suffix
	got, hash, err := register(spec(fresh, "v1"), deployOnly.Stamp)
	if err != nil || !got.Created {
		t.Fatalf("new dag register: %+v %v", got, err)
	}
	if got.SpecHash == hash || !declaredOnly(fresh, "v1") {
		t.Fatalf("new undeclared dag: stored hash %s (request %s), declared-only %v; want a marked version under its own hash", got.SpecHash, hash, declaredOnly(fresh, "v1"))
	}

	// A whole-vault DAG an admin registered keeps the vault on a deploy-only redeploy.
	whole := "secret_gate_whole_" + suffix
	if _, _, err := register(spec(whole, "v1"), nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := register(spec(whole, "v2"), deployOnly.Stamp); err != nil {
		t.Fatalf("redeploy of a whole-vault dag: %v", err)
	}
	if declaredOnly(whole, "v2") {
		t.Fatal("a redeploy that keeps the whole vault must not be marked")
	}

	// Narrow it with an admin register that declares one variable, then a deploy-only
	// rollback to the whole-vault version is a widening.
	key := "secret_gate_var_" + suffix
	if err := repo.SetVariable(ctx, "default", domain.Variable{Key: key, Value: "x"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := register(spec(whole, "v3", key), nil); err != nil {
		t.Fatal(err)
	}
	_, err = repo.SetCurrentDagVersionAs(ctx, "default", domain.DagSetCurrent{
		DagID: whole, Selector: domain.DagVersionSelector{Version: "v2"}, SecretGate: deployOnly.Check,
	})
	if !errors.Is(err, domain.ErrSecretUseDenied) {
		t.Fatalf("widening rollback: err = %v, want ErrSecretUseDenied", err)
	}
	// Declaring a secret the current version does not reach is refused too.
	other := "secret_gate_other_" + suffix
	if err := repo.SetVariable(ctx, "default", domain.Variable{Key: other, Value: "y"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := register(spec(whole, "v4", key, other), deployOnly.Stamp); !errors.Is(err, domain.ErrSecretUseDenied) {
		t.Fatalf("new secret by a deploy-only principal: err = %v", err)
	}
	// Without a gate (a principal with the use grants) the rollback goes through.
	if _, err := repo.SetCurrentDagVersionAs(ctx, "default", domain.DagSetCurrent{DagID: whole, Selector: domain.DagVersionSelector{Version: "v2"}}); err != nil {
		t.Fatalf("rollback with use grants: %v", err)
	}
}

// TestSecretScopingDefaultIntegration reads the install default migration
// 069 recorded on the test database.
func TestSecretScopingDefaultIntegration(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	_, _, ctx := openRepo(t)
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	policy, found, err := storage.SecretScopingDefault(ctx, pg)
	if err != nil || !found || (policy != "enforce" && policy != "permissive") {
		t.Fatalf("default = %q found=%v err=%v", policy, found, err)
	}
}
