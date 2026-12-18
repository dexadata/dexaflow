//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// TestLinkOIDCIdentityByEmailIntegration pins the link of an SSO identity to an
// account an operator pre-created (#1166): the identity is bound, the local
// password removed, the roles held before the link reported, and the account
// then resolves by the identity alone.
func TestLinkOIDCIdentityByEmailIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	stamp := time.Now().UnixNano()
	email := fmt.Sprintf("link-%d@example.com", stamp)
	subject := fmt.Sprintf("sub-link-%d", stamp)
	created, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// The IdP sends the address in another case: the link still finds it.
	got, err := repo.LinkOIDCIdentityByEmail(ctx, "default", strings.ToUpper(email), "https://idp.example", subject)
	if err != nil {
		t.Fatalf("LinkOIDCIdentityByEmail: %v", err)
	}
	if got.User.ID != created.ID || got.User.TenantID != "default" || got.User.Email != email {
		t.Errorf("linked user = %+v, want id %s in default with %s", got.User, created.ID, email)
	}
	if !got.PasswordCleared {
		t.Error("PasswordCleared = false for an account that had a password")
	}
	if len(got.User.Roles) != 1 || got.User.Roles[0] != "viewer" {
		t.Errorf("roles before the link = %v, want [viewer]", got.User.Roles)
	}

	found, active, err := repo.FindUserByOIDCSubject(ctx, "https://idp.example", subject)
	if err != nil || !active || found.ID != created.ID {
		t.Fatalf("FindUserByOIDCSubject after link = %+v, %v, %v; want the linked account, active", found, active, err)
	}
	has, err := repo.LocalPasswordUserExists(ctx, "default", email)
	if err != nil {
		t.Fatal(err)
	}
	if has {
		t.Error("the local password still works after the link")
	}

	// A second link of the same account, by any identity, is refused.
	if _, err := repo.LinkOIDCIdentityByEmail(ctx, "default", email, "https://idp.example", subject+"-other"); !errors.Is(err, auth.ErrLinkAlreadyLinked) {
		t.Errorf("relink err = %v, want ErrLinkAlreadyLinked", err)
	}
}

// TestLinkOIDCIdentityByEmailRefusalsIntegration pins every case the rows
// themselves rule out, and that a refusal writes nothing.
func TestLinkOIDCIdentityByEmailRefusalsIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	stamp := time.Now().UnixNano()
	addr := func(tag string) string { return fmt.Sprintf("link-%s-%d@example.com", tag, stamp) }
	mustCreate := func(email string, roles ...string) domain.User {
		t.Helper()
		u, err := repo.CreateUser(ctx, "default", email, "s3cret-password", roles)
		if err != nil {
			t.Fatalf("CreateUser %s: %v", email, err)
		}
		return u
	}

	mustCreate(addr("amb"))
	mustCreate(strings.ToUpper(addr("amb")))
	actor := mustCreate(addr("actor"), "admin")
	inactive := mustCreate(addr("off"), "viewer")
	if _, err := repo.SetUserActive(ctx, "default", actor.ID, inactive.ID, false); err != nil {
		t.Fatalf("SetUserActive: %v", err)
	}
	mustCreate(addr("admin"), "admin")
	taken := fmt.Sprintf("sub-taken-%d", stamp)
	if _, err := repo.CreateOIDCUser(ctx, "default", addr("sso"), "https://idp.example", taken, []string{"viewer"}); err != nil {
		t.Fatalf("CreateOIDCUser: %v", err)
	}
	mustCreate(addr("free"), "viewer")
	other := secondTenant(t, ctx, repo)

	for _, tc := range []struct {
		name, tenant, email, subject string
		want                         error
	}{
		{"no account holds the address", "default", addr("absent"), fmt.Sprintf("s1-%d", stamp), auth.ErrUserNotFound},
		{"two spellings of the address", "default", addr("amb"), fmt.Sprintf("s2-%d", stamp), auth.ErrLinkAmbiguous},
		{"an inactive account", "default", addr("off"), fmt.Sprintf("s3-%d", stamp), auth.ErrLinkInactive},
		{"an account with an OIDC identity", "default", addr("sso"), fmt.Sprintf("s4-%d", stamp), auth.ErrLinkAlreadyLinked},
		{"an administrator", "default", addr("admin"), fmt.Sprintf("s5-%d", stamp), auth.ErrLinkPrivileged},
		{"another tenant's account", other, addr("free"), fmt.Sprintf("s6-%d", stamp), auth.ErrUserNotFound},
		{"a subject bound to another account", "default", addr("free"), taken, domain.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := repo.LinkOIDCIdentityByEmail(ctx, tc.tenant, tc.email, "https://idp.example", tc.subject)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if tc.subject == taken {
				return
			}
			if _, _, ferr := repo.FindUserByOIDCSubject(ctx, "https://idp.example", tc.subject); !errors.Is(ferr, auth.ErrUserNotFound) {
				t.Errorf("a refused link bound the subject (lookup err = %v)", ferr)
			}
		})
	}

	// The refused conflict left the free account untouched: password intact,
	// still linkable.
	has, err := repo.LocalPasswordUserExists(ctx, "default", addr("free"))
	if err != nil || !has {
		t.Errorf("free account lost its password after a refused link (has=%v, err=%v)", has, err)
	}
}

// TestLinkOIDCIdentityRefusesUserAdminsIntegration: a custom role that can
// write users can create accounts and grant any role, so it reaches admin and
// the link refuses it, as it refuses the admin role itself.
func TestLinkOIDCIdentityRefusesUserAdminsIntegration(t *testing.T) {
	f, repo, ctx := newTenantPredicateFixture(t)
	stamp := time.Now().UnixNano()
	email := fmt.Sprintf("link-useradmin-%d@example.com", stamp)
	u, err := repo.CreateUser(ctx, "default", email, "s3cret-password", nil)
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	f.exec(t, `WITH r AS (
	    INSERT INTO roles (tenant_id, name) VALUES ($1, $2) RETURNING id
	), g AS (
	    INSERT INTO role_permissions (role_id, permission_id)
	    SELECT r.id, p.id FROM r, permissions p WHERE p.action = 'write' AND p.resource = 'user'
	)
	INSERT INTO user_roles (user_id, role_id) SELECT $3::uuid, r.id FROM r`,
		f.owner, fmt.Sprintf("useradmin-%d", stamp), u.ID)

	_, err = repo.LinkOIDCIdentityByEmail(ctx, "default", email, "https://idp.example", fmt.Sprintf("sub-ua-%d", stamp))
	if !errors.Is(err, auth.ErrLinkPrivileged) {
		t.Fatalf("err = %v, want ErrLinkPrivileged", err)
	}
}

// TestLinkOIDCIdentitySeesAGrantItWaitedForIntegration: an admin grant still
// uncommitted when the link starts makes the link wait on the user row; once
// the grant commits, the link must see it and refuse, not decide on the
// snapshot it took before waiting.
func TestLinkOIDCIdentitySeesAGrantItWaitedForIntegration(t *testing.T) {
	f, repo, ctx := newTenantPredicateFixture(t)
	stamp := time.Now().UnixNano()
	email := fmt.Sprintf("link-race-%d@example.com", stamp)
	u, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	grant, err := f.pg.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = grant.Rollback(ctx) }() //nolint:errcheck // committed below on the success path
	if _, err := grant.Exec(ctx, `INSERT INTO user_roles (user_id, role_id)
	    SELECT $1::uuid, id FROM roles WHERE tenant_id = $2 AND name = 'admin'`, u.ID, f.owner); err != nil {
		t.Fatalf("grant admin: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, lerr := repo.LinkOIDCIdentityByEmail(ctx, "default", email, "https://idp.example", fmt.Sprintf("sub-race-%d", stamp))
		done <- lerr
	}()
	select {
	case lerr := <-done:
		t.Fatalf("the link finished (err = %v) while an uncommitted grant held the user row", lerr)
	case <-time.After(300 * time.Millisecond):
	}
	if err := grant.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case lerr := <-done:
		if !errors.Is(lerr, auth.ErrLinkPrivileged) {
			t.Fatalf("err = %v, want ErrLinkPrivileged: the grant committed while the link waited", lerr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the link did not finish after the grant committed")
	}
}

// TestLinkOIDCIdentityNeedsProviderAndSubjectIntegration: an empty provider
// or subject is refused before anything is read or written (an empty provider
// would otherwise leave a row with a subject and no provider, outside the
// identity's unique constraint).
func TestLinkOIDCIdentityNeedsProviderAndSubjectIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	email := fmt.Sprintf("link-empty-%d@example.com", time.Now().UnixNano())
	if _, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"}); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	for _, tc := range [][2]string{{"", "sub"}, {"https://idp.example", ""}} {
		if _, err := repo.LinkOIDCIdentityByEmail(ctx, "default", email, tc[0], tc[1]); !errors.Is(err, domain.ErrValidation) {
			t.Errorf("provider %q subject %q: err = %v, want ErrValidation", tc[0], tc[1], err)
		}
	}
	has, err := repo.LocalPasswordUserExists(ctx, "default", email)
	if err != nil || !has {
		t.Errorf("a refused link touched the account (has password=%v, err=%v)", has, err)
	}
}

// The account changes hands at the link, so what the old password opened
// ends with it: the sessions (sessions_valid_after, set to the end of the
// previous second so the login's own session survives) and the live API
// tokens, which the link revokes and counts.
func TestLinkOIDCIdentityEndsSessionsAndTokensIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	stamp := time.Now().UnixNano()
	email := fmt.Sprintf("link-sessions-%d@example.com", stamp)
	created, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	newStoredToken(t, ctx, repo, "default", created.ID, fmt.Sprintf("ci-%d", stamp))

	before := time.Now()
	got, err := repo.LinkOIDCIdentityByEmail(ctx, "default", email, "https://idp.example", fmt.Sprintf("sub-sessions-%d", stamp))
	if err != nil {
		t.Fatalf("LinkOIDCIdentityByEmail: %v", err)
	}
	if got.TokensRevoked != 1 {
		t.Errorf("TokensRevoked = %d, want 1", got.TokensRevoked)
	}

	// FindUserByID is the per-request reload that applies the cutoff.
	u, _, err := repo.FindUserByID(ctx, created.ID)
	if err != nil {
		t.Fatalf("FindUserByID: %v", err)
	}
	cutoff := u.SessionsValidAfter
	if cutoff.IsZero() {
		t.Fatal("the link left sessions_valid_after unset: sessions opened with the password survive it")
	}
	after := time.Now()
	// The cutoff is the second before the link's: every session the password
	// opened before that second ends, and the one minted in it does not.
	if c := cutoff.Unix(); c < before.Unix()-1 || c > after.Unix()-1 {
		t.Errorf("cutoff second %d outside [%d, %d]: one second before the link", c, before.Unix()-1, after.Unix()-1)
	}
}

// A later cutoff already stored is never moved back: an account deactivated
// and reactivated (or given a new password) in the link's own second keeps the
// cutoff that ended its sessions, rather than the link's earlier one.
func TestLinkOIDCIdentityKeepsALaterCutoffIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	stamp := time.Now().UnixNano()
	email := fmt.Sprintf("link-cutoff-%d@example.com", stamp)
	created, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if _, err = repo.SetUserActive(ctx, "default", "", created.ID, false); err != nil {
		t.Fatalf("deactivate: %v", err)
	}
	if _, err = repo.SetUserActive(ctx, "default", "", created.ID, true); err != nil {
		t.Fatalf("reactivate: %v", err)
	}
	before, _, err := repo.FindUserByID(ctx, created.ID)
	if err != nil {
		t.Fatalf("FindUserByID: %v", err)
	}
	if _, err = repo.LinkOIDCIdentityByEmail(ctx, "default", email, "https://idp.example", fmt.Sprintf("sub-cutoff-%d", stamp)); err != nil {
		t.Fatalf("LinkOIDCIdentityByEmail: %v", err)
	}
	after, _, err := repo.FindUserByID(ctx, created.ID)
	if err != nil {
		t.Fatalf("FindUserByID: %v", err)
	}
	if after.SessionsValidAfter.Before(before.SessionsValidAfter) {
		t.Errorf("the link moved the cutoff back from %v to %v: sessions the deactivation ended come back",
			before.SessionsValidAfter, after.SessionsValidAfter)
	}
}
