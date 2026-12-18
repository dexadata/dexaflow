//go:build integration

package api

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/storage"
)

// linkRepo is a repository over the integration database.
func linkRepo(t *testing.T) *storage.Repository {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	pg, err := storage.NewPostgres(context.Background(), storage.DatabaseOptions{URL: url})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	return storage.NewRepository(pg)
}

// The whole link over the real repository (#1166): an account created with a
// password, as `dexaflow auth create-user` does, and a first SSO login that
// sends its address in another case. The login binds to that account, the
// next login finds it by subject, the password is gone, and the roles are the
// mapped ones.
func TestOIDCLinkPreCreatedAccountIntegration(t *testing.T) {
	ctx := context.Background()
	repo := linkRepo(t)
	suffix := time.Now().UnixNano()
	email := fmt.Sprintf("link_api_%d@corp.example", suffix)
	subject := fmt.Sprintf("subject-%d", suffix)
	created, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"}) // gitleaks:allow: test fixture, not a credential
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.LinkByEmail = true
	audit := &fakeAuthAudit{}
	srv := oidcServer(t, f, cfg, repo, audit, nil)
	claims := func(c jwt.MapClaims) {
		c["sub"] = subject
		c["email"] = "Link_API_" + email[len("link_api_"):]
	}

	assertLoginSucceeded(t, driveCallback(t, srv, f, cfg, claims), "first login, link")
	assertLoginSucceeded(t, driveCallback(t, srv, f, cfg, claims), "second login, by subject")

	u, active, err := repo.FindUserByOIDCSubject(ctx, f.issuer, subject)
	if err != nil || !active {
		t.Fatalf("FindUserByOIDCSubject = %v, active=%v", err, active)
	}
	if u.ID != created.ID {
		t.Errorf("identity bound to %s, want the pre-created account %s", u.ID, created.ID)
	}
	if !slices.Equal(u.Roles, []string{"editor"}) {
		t.Errorf("roles = %v, want the mapped [editor]", u.Roles)
	}
	if has, err := repo.LocalPasswordUserExists(ctx, "default", email); err != nil || has {
		t.Errorf("LocalPasswordUserExists = %v, %v: the link must remove the local password", has, err)
	}
	if e, ok := audit.linkEvent(); !ok || e.extra["password_cleared"] != "true" || e.userID != created.ID {
		t.Errorf("oidc.link event = %+v (found %v)", e, ok)
	}
}

// An administrator created with a password is never claimed by an address
// match, over the real repository too, and keeps its password.
func TestOIDCLinkRefusesAdminAccountIntegration(t *testing.T) {
	ctx := context.Background()
	repo := linkRepo(t)
	suffix := time.Now().UnixNano()
	email := fmt.Sprintf("link_api_admin_%d@corp.example", suffix)
	if _, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"admin"}); err != nil { // gitleaks:allow: test fixture, not a credential
		t.Fatalf("CreateUser: %v", err)
	}

	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.LinkByEmail = true
	cfg.JITProvisioning = true
	audit := &fakeAuthAudit{}
	srv := oidcServer(t, f, cfg, repo, audit, nil)

	rec := driveCallback(t, srv, f, cfg, func(c jwt.MapClaims) {
		c["sub"] = fmt.Sprintf("subject-%d", suffix)
		c["email"] = email
	})

	assertLoginDenied(t, rec, "admin account")
	if !audit.hasReason(auditOIDCLoginFailure, reasonLinkPrivileged) {
		t.Errorf("refusal not audited as %s: %+v", reasonLinkPrivileged, audit.events)
	}
	if has, err := repo.LocalPasswordUserExists(ctx, "default", email); err != nil || !has {
		t.Errorf("LocalPasswordUserExists = %v, %v: the admin must keep its password", has, err)
	}
}

// The link ends the sessions the password opened and keeps the one the login
// mints, over the real authenticator and repository: the cutoff sits at the
// end of the second before the link, and a session from an earlier second is
// refused while the new SSO session is accepted.
func TestOIDCLinkEndsPasswordSessionsKeepsSSOSessionIntegration(t *testing.T) {
	ctx := context.Background()
	repo := linkRepo(t)
	suffix := time.Now().UnixNano()
	email := fmt.Sprintf("link_api_sess_%d@corp.example", suffix)
	if _, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"}); err != nil { // gitleaks:allow: test fixture, not a credential
		t.Fatalf("CreateUser: %v", err)
	}
	authn := auth.NewJWTAuthenticator(repo, testHS256Secret, time.Hour)
	old, err := authn.IssueToken(ctx, auth.Credentials{Tenant: "default", Username: email, Password: "s3cret-password"}) // gitleaks:allow: test fixture, not a credential
	if err != nil {
		t.Fatalf("password login: %v", err)
	}
	if _, err := authn.Authenticate(ctx, old); err != nil {
		t.Fatalf("the password session is refused before the link: %v", err)
	}
	// JWT times are whole seconds: start the link in a later second than the
	// password session, which is the case the cutoff ends.
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second + 50*time.Millisecond)))

	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.LinkByEmail = true
	srv := oidcServer(t, f, cfg, repo, &fakeAuthAudit{}, nil)
	rec := driveCallback(t, srv, f, cfg, func(c jwt.MapClaims) {
		c["sub"] = fmt.Sprintf("subject-sess-%d", suffix)
		c["email"] = email
	})
	assertLoginSucceeded(t, rec, "link")

	if _, err := authn.Authenticate(ctx, old); err == nil {
		t.Error("the session the password opened still works after the link")
	}
	ck := sessionCookie(rec)
	if ck == nil {
		t.Fatal("no session cookie")
	}
	if _, err := authn.Authenticate(ctx, ck.Value); err != nil {
		t.Errorf("the SSO session minted by the link is refused: %v", err)
	}
}
