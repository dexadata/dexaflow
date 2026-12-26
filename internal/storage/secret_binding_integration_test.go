//go:build integration

package storage_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/secrets"
	"github.com/dexadata/dexaflow/internal/storage"
)

// rawDB is a direct connection, to read and move ciphertext the way a writer
// with database access but no key would.
func rawDB(t *testing.T, ctx context.Context) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) }) //nolint:errcheck // test teardown
	return conn
}

func storedPassword(t *testing.T, ctx context.Context, db *pgx.Conn, tenant, connID string) string {
	t.Helper()
	var pw string
	if err := db.QueryRow(ctx, `SELECT c.password FROM connections c JOIN tenants t ON t.id = c.tenant_id WHERE t.name = $1 AND c.conn_id = $2`, tenant, connID).Scan(&pw); err != nil {
		t.Fatalf("reading %s/%s: %v", tenant, connID, err)
	}
	return pw
}

func setStoredPassword(t *testing.T, ctx context.Context, db *pgx.Conn, tenant, connID, pw string) {
	t.Helper()
	if _, err := db.Exec(ctx, `UPDATE connections c SET password = $3 FROM tenants t WHERE t.id = c.tenant_id AND t.name = $1 AND c.conn_id = $2`, tenant, connID, pw); err != nil {
		t.Fatal(err)
	}
}

// A connection password copied to another connection's row, or to the same
// conn_id in another tenant, no longer decrypts there (#2808): the task of
// the other tenant never receives it.
func TestMovedSecretDoesNotDecryptIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	db := rawDB(t, ctx)
	repo.Configure(storage.WithCipher(mustCipher(t, "a-fresh-per-install-key-32byte!!")))
	other := secondTenant(t, ctx, repo)
	for _, c := range []struct{ tenant, id, pw string }{
		{"default", "aad_source", "s3cret"}, {"default", "aad_target", "mine"}, {other, "aad_source", "theirs"},
	} {
		if err := repo.SetConnection(ctx, c.tenant, domain.Connection{ConnID: c.id, ConnType: "postgres", Password: c.pw}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = repo.DeleteConnection(context.Background(), c.tenant, c.id) }) //nolint:errcheck // cleanup
	}
	moved := storedPassword(t, ctx, db, "default", "aad_source")
	if !strings.HasPrefix(moved, secrets.BoundPrefix) {
		t.Fatalf("stored password %q, want a v2 ciphertext", moved)
	}
	setStoredPassword(t, ctx, db, "default", "aad_target", moved)
	setStoredPassword(t, ctx, db, other, "aad_source", moved)

	home, err := repo.SecretConnectionURIs(ctx, tenantUUID(ctx, t, "default"))
	if err != nil {
		t.Fatal(err)
	}
	if u, ok := home["aad_target"]; ok {
		t.Errorf("a password moved to another row decrypted there: %s", u)
	}
	if u := home["aad_source"]; !strings.Contains(u, "s3cret") {
		t.Errorf("the source row delivered %q, want its own password", u)
	}
	theirs, err := repo.SecretConnectionURIs(ctx, tenantUUID(ctx, t, other))
	if err != nil {
		t.Fatal(err)
	}
	if u, ok := theirs["aad_source"]; ok {
		t.Errorf("the other tenant's task received the moved password: %s", u)
	}
}

// A sealed variable value copied to another key no longer opens there.
func TestMovedVariableDoesNotDecryptIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	db := rawDB(t, ctx)
	repo.Configure(storage.WithCipher(mustCipher(t, "a-fresh-per-install-key-32byte!!")),
		storage.WithVariableEncryption(storage.VariableEncryptionOn))
	for _, k := range []string{"aad_var_a", "aad_var_b"} {
		if err := repo.SetVariable(ctx, "default", domain.Variable{Key: k, Value: "value of " + k}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = repo.DeleteVariable(context.Background(), "default", k) }) //nolint:errcheck // cleanup
	}
	if _, err := db.Exec(ctx, `UPDATE variables v SET value = (SELECT value FROM variables WHERE key = 'aad_var_a' AND tenant_id = v.tenant_id) FROM tenants t WHERE t.id = v.tenant_id AND t.name = 'default' AND v.key = 'aad_var_b'`); err != nil {
		t.Fatal(err)
	}
	if got, err := repo.GetVariable(ctx, "default", "aad_var_b"); err == nil {
		t.Errorf("a value moved to another key opened there: %+v", got)
	}
}

// A v1 value written before #2808 still reads; the boot sweep rewrites it as
// v2, and with secret_ciphertext_format v1 it rewrites v2 values back to v1,
// so an operator can roll back below the release that writes v2.
func TestSweepConvertsBetweenFormatsIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	clearConnections(t, repo, ctx)
	db := rawDB(t, ctx)
	key := mustCipher(t, "a-fresh-per-install-key-32byte!!")
	repo.Configure(storage.WithCipher(secrets.WithFallback(key)), storage.WithCiphertextFormat(secrets.FormatV1))
	if err := repo.SetConnection(ctx, "default", domain.Connection{ConnID: "prod_db", ConnType: "postgres", Password: "hunter2", Extra: `{"a":1}`}); err != nil {
		t.Fatal(err)
	}
	if pw := storedPassword(t, ctx, db, "default", "prod_db"); secrets.IsBound(pw) {
		t.Fatalf("format v1 wrote %q", pw)
	}
	repo.Configure(storage.WithCiphertextFormat(secrets.FormatV2))
	tid := tenantUUID(ctx, t, "default")
	if uris, err := repo.SecretConnectionURIs(ctx, tid); err != nil || !strings.Contains(uris["prod_db"], "hunter2") {
		t.Fatalf("v1 read = %v, %v", uris, err)
	}
	res, err := repo.ReencryptSecrets(ctx)
	if err != nil || res.Converted != 1 || res.Migrated != 0 {
		t.Fatalf("sweep to v2 = %+v, %v; want 1 row converted and no key moved", res, err)
	}
	if pw := storedPassword(t, ctx, db, "default", "prod_db"); !secrets.IsBound(pw) {
		t.Errorf("after the sweep the password is %q, want v2", pw)
	}
	if again, _ := repo.ReencryptSecrets(ctx); again.Migrated != 0 || again.Converted != 0 {
		t.Errorf("a second sweep rewrote rows: %+v", again)
	}
	repo.Configure(storage.WithCiphertextFormat(secrets.FormatV1))
	if res, err := repo.ReencryptSecrets(ctx); err != nil || res.Converted != 1 {
		t.Fatalf("sweep back to v1 = %+v, %v", res, err)
	}
	if pw := storedPassword(t, ctx, db, "default", "prod_db"); secrets.IsBound(pw) {
		t.Errorf("after the v1 sweep the password is %q", pw)
	}
	if got, err := repo.GetConnection(ctx, "default", "prod_db"); err != nil || got.Extra != `{"a":1}` {
		t.Errorf("after the round trip = %+v, %v", got, err)
	}
	if uris, err := repo.SecretConnectionURIs(ctx, tid); err != nil || !strings.Contains(uris["prod_db"], "hunter2") {
		t.Errorf("after the round trip the password = %v, %v", uris, err)
	}
}
