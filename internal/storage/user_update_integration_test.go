//go:build integration

package storage_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// userUpdateEnv is a fresh tenant with the built-in roles for one test.
type userUpdateEnv struct {
	ctx    context.Context
	pg     *storage.Postgres
	repo   *storage.Repository
	tenant string
}

func newUserUpdateEnv(t *testing.T) *userUpdateEnv {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: url})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	repo := storage.NewRepository(pg)
	tenant := fmt.Sprintf("uupd_%d", time.Now().UnixNano())
	if _, err := repo.EnsureTenant(ctx, tenant, tenant, 8, domain.TenantLimitsUpdate{}); err != nil {
		t.Fatalf("EnsureTenant: %v", err)
	}
	return &userUpdateEnv{ctx: ctx, pg: pg, repo: repo, tenant: tenant}
}

func (e *userUpdateEnv) user(t *testing.T, name string, roles ...string) domain.User {
	t.Helper()
	u, err := e.repo.CreateUser(e.ctx, e.tenant, name+"@"+e.tenant+".test", name+"-password-1", roles)
	if err != nil {
		t.Fatalf("CreateUser %s: %v", name, err)
	}
	return u
}

func (e *userUpdateEnv) audits(t *testing.T, userID string) []string {
	t.Helper()
	rows, err := e.pg.Pool.Query(e.ctx, `SELECT action FROM audit_log WHERE resource_type = 'user' AND resource_id = $1 ORDER BY id`, userID)
	if err != nil {
		t.Fatalf("reading audit: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

func rolesPtr(r ...string) *[]string { return &r }
func boolPtr(b bool) *bool           { return &b }
func stringPtr(s string) *string     { return &s }

// TestUpdateUserReplacesRolesIntegration pins #2229: the role set is replaced
// and audited, the answer and the per-request reload see it, and an unknown
// role changes nothing.
func TestUpdateUserReplacesRolesIntegration(t *testing.T) {
	e := newUserUpdateEnv(t)
	admin := e.user(t, "admin", "admin")
	bob := e.user(t, "bob", "viewer")

	got, err := e.repo.UpdateUser(e.ctx, e.tenant, admin.ID, bob.ID, domain.UserChange{Roles: rolesPtr("operator", "editor", "editor")})
	if err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	if strings.Join(got.Roles, ",") != "editor,operator" {
		t.Errorf("roles = %v, want editor,operator", got.Roles)
	}
	p, _, err := e.repo.FindUserByID(e.ctx, bob.ID)
	if err != nil || len(p.Roles) != 2 {
		t.Fatalf("reload = %+v, %v", p, err)
	}
	if a := e.audits(t, bob.ID); len(a) != 1 || a[0] != "user.roles_set" {
		t.Errorf("audit = %v, want [user.roles_set]", a)
	}

	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, admin.ID, bob.ID, domain.UserChange{Roles: rolesPtr("viewer", "boss")}); !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("unknown role err = %v, want ErrValidation", err)
	}
	p, _, _ = e.repo.FindUserByID(e.ctx, bob.ID)
	if len(p.Roles) != 2 {
		t.Errorf("an unknown role changed the roles to %v", p.Roles)
	}

	got, err = e.repo.UpdateUser(e.ctx, e.tenant, admin.ID, bob.ID, domain.UserChange{Roles: rolesPtr()})
	if err != nil || len(got.Roles) != 0 {
		t.Errorf("empty set = %+v, %v; want no roles", got, err)
	}
}

// TestUpdateUserSetsThePasswordIntegration: the new password signs in, the old
// one does not, and the sessions issued before are cut off.
func TestUpdateUserSetsThePasswordIntegration(t *testing.T) {
	e := newUserUpdateEnv(t)
	admin := e.user(t, "admin", "admin")
	bob := e.user(t, "bob", "viewer")
	authn := auth.NewJWTAuthenticator(e.repo, "user-update-test-secret-0123456789", time.Hour)
	if _, err := authn.IssueToken(e.ctx, auth.Credentials{Tenant: e.tenant, Username: bob.Email, Password: "bob-password-1"}); err != nil {
		t.Fatalf("old password before the change: %v", err)
	}
	before := time.Now().Add(-time.Second)

	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, admin.ID, bob.ID, domain.UserChange{Password: stringPtr("bob-new-password")}); err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	if _, err := authn.IssueToken(e.ctx, auth.Credentials{Tenant: e.tenant, Username: bob.Email, Password: "bob-password-1"}); err == nil {
		t.Error("the old password still signs in")
	}
	if _, err := authn.IssueToken(e.ctx, auth.Credentials{Tenant: e.tenant, Username: bob.Email, Password: "bob-new-password"}); err != nil {
		t.Errorf("the new password does not sign in: %v", err)
	}
	p, _, err := e.repo.FindUserByID(e.ctx, bob.ID)
	if err != nil || !p.SessionsValidAfter.After(before) {
		t.Errorf("session cutoff = %v (%v), want it stamped by the change", p.SessionsValidAfter, err)
	}
	if a := e.audits(t, bob.ID); len(a) != 1 || a[0] != "user.password_set" {
		t.Errorf("audit = %v, want [user.password_set]", a)
	}
}

// TestUpdateUserKeepsAnActiveAdminIntegration: no change may leave a tenant
// that had an active admin with none, whether by roles or deactivation, and a
// refused change leaves everything as it was.
func TestUpdateUserKeepsAnActiveAdminIntegration(t *testing.T) {
	e := newUserUpdateEnv(t)
	alice := e.user(t, "alice", "admin")
	bob := e.user(t, "bob", "viewer")

	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, alice.ID, alice.ID, domain.UserChange{Roles: rolesPtr("viewer")}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("demoting the last admin err = %v, want ErrConflict", err)
	}
	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, bob.ID, alice.ID, domain.UserChange{IsActive: boolPtr(false)}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("deactivating the last admin err = %v, want ErrConflict", err)
	}
	p, active, _ := e.repo.FindUserByID(e.ctx, alice.ID)
	if !active || len(p.Roles) != 1 || p.Roles[0] != "admin" {
		t.Fatalf("a refused change still changed the admin: %+v active=%v", p, active)
	}
	if a := e.audits(t, alice.ID); len(a) != 0 {
		t.Errorf("a refused change was audited: %v", a)
	}

	// A second admin makes the demotion fine, and then that one is the last.
	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, alice.ID, bob.ID, domain.UserChange{Roles: rolesPtr("admin")}); err != nil {
		t.Fatalf("promoting bob: %v", err)
	}
	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, bob.ID, alice.ID, domain.UserChange{Roles: rolesPtr("viewer")}); err != nil {
		t.Fatalf("demoting alice with bob admin: %v", err)
	}
	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, alice.ID, bob.ID, domain.UserChange{IsActive: boolPtr(false)}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("deactivating bob, now the last admin, err = %v, want ErrConflict", err)
	}
}

// TestUpdateUserWithoutAnyAdminStillChangesUsersIntegration: a tenant that
// never had an active admin is not stuck; the rule only stops losing one.
func TestUpdateUserWithoutAnyAdminStillChangesUsersIntegration(t *testing.T) {
	e := newUserUpdateEnv(t)
	bob := e.user(t, "bob", "viewer")
	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, "", bob.ID, domain.UserChange{IsActive: boolPtr(false)}); err != nil {
		t.Fatalf("deactivating in a tenant with no admin: %v", err)
	}
}

// TestUpdateUserAdminsDemotingEachOtherIntegration: two admins demoting each
// other at the same time cannot both succeed.
func TestUpdateUserAdminsDemotingEachOtherIntegration(t *testing.T) {
	e := newUserUpdateEnv(t)
	for range 5 {
		a := e.user(t, fmt.Sprintf("a%d", time.Now().UnixNano()), "admin")
		b := e.user(t, fmt.Sprintf("b%d", time.Now().UnixNano()), "admin")
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, pair := range [][2]string{{a.ID, b.ID}, {b.ID, a.ID}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[i] = e.repo.UpdateUser(e.ctx, e.tenant, pair[0], pair[1], domain.UserChange{IsActive: boolPtr(false)})
			}()
		}
		wg.Wait()
		ok := 0
		for _, err := range errs {
			if err == nil {
				ok++
			} else if !errors.Is(err, domain.ErrConflict) {
				t.Fatalf("unexpected err: %v", err)
			}
		}
		// Earlier rounds left one active admin each, so both may pass here
		// only while another admin stays; what must hold is that one is left.
		var n int
		if err := e.pg.Pool.QueryRow(e.ctx, `SELECT count(*) FROM users u JOIN user_roles ur ON ur.user_id = u.id JOIN roles r ON r.id = ur.role_id JOIN tenants t ON t.id = u.tenant_id WHERE t.name = $1 AND u.is_active AND r.name = 'admin'`, e.tenant).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatalf("both deactivations passed and left no active admin (%d succeeded)", ok)
		}
	}
}

// TestUpdateUserSingleSignOnUserIntegration: roles and passwords of a single
// sign-on user come from its identity provider and are refused; it can still
// be deactivated.
func TestUpdateUserSingleSignOnUserIntegration(t *testing.T) {
	e := newUserUpdateEnv(t)
	admin := e.user(t, "admin", "admin")
	sso, err := e.repo.CreateOIDCUser(e.ctx, e.tenant, "sso@"+e.tenant+".test", "https://idp.example", "sub-"+e.tenant, []string{"viewer"})
	if err != nil {
		t.Fatalf("CreateOIDCUser: %v", err)
	}
	for name, ch := range map[string]domain.UserChange{
		"roles":    {Roles: rolesPtr("admin")},
		"password": {Password: stringPtr("a-local-password")},
	} {
		if _, err := e.repo.UpdateUser(e.ctx, e.tenant, admin.ID, sso.ID, ch); !errors.Is(err, domain.ErrConflict) {
			t.Errorf("%s on an SSO user err = %v, want ErrConflict", name, err)
		}
	}
	if _, err := e.repo.UpdateUser(e.ctx, e.tenant, admin.ID, sso.ID, domain.UserChange{IsActive: boolPtr(false)}); err != nil {
		t.Errorf("deactivating an SSO user: %v", err)
	}
}

// TestUpdateUserOfAnotherTenantIsNotFoundIntegration: the change is scoped to
// the caller's tenant.
func TestUpdateUserOfAnotherTenantIsNotFoundIntegration(t *testing.T) {
	e := newUserUpdateEnv(t)
	other := newUserUpdateEnv(t)
	admin := e.user(t, "admin", "admin")
	victim := other.user(t, "victim", "admin")
	for _, id := range []string{victim.ID, "not-a-uuid"} {
		if _, err := e.repo.UpdateUser(e.ctx, e.tenant, admin.ID, id, domain.UserChange{Roles: rolesPtr("viewer")}); !errors.Is(err, domain.ErrNotFound) {
			t.Errorf("user %s err = %v, want ErrNotFound", id, err)
		}
	}
	p, _, _ := other.repo.FindUserByID(other.ctx, victim.ID)
	if len(p.Roles) != 1 || p.Roles[0] != "admin" {
		t.Errorf("the other tenant's user changed: %+v", p)
	}
}
