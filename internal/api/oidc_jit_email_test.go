package api

import (
	"errors"
	"testing"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// An operator pre-created alice with `dexaflow auth create-user`, which writes
// her address with no OIDC identity. With JIT on, her first SSO login used to
// insert a second row: refused by users_email_per_tenant when the case matched
// (and misread as a failed double-provision, jit_failed), accepted as a silent
// duplicate account when the IdP sent the address in another case. Both must
// now be refused as email_in_use, and no user created (#1166).
func TestOIDCJITRefusesAddressOfExistingUser(t *testing.T) {
	cases := map[string]string{
		"same case":  "alice@corp.example",
		"other case": "Alice@Corp.Example",
	}
	for name, idpEmail := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFakeIDP(t)
			cfg := baseOIDCConfig(f)
			cfg.JITProvisioning = true
			store := newFakeOIDCStore()
			store.seedLocal(&auth.User{ID: "local-alice", TenantID: "default", Email: "alice@corp.example", Roles: []string{"viewer"}})
			audit := &fakeAuthAudit{}
			srv := oidcServer(t, f, cfg, store, audit, nil)

			rec := driveCallback(t, srv, f, cfg, func(c jwt.MapClaims) { c["email"] = idpEmail })

			assertLoginDenied(t, rec, "JIT on, address of an existing user")
			if !audit.hasReason(auditOIDCLoginFailure, "email_in_use") {
				t.Error("refusal not audited as email_in_use")
			}
			if audit.hasReason(auditOIDCLoginFailure, "jit_failed") {
				t.Error("the address collision was audited as jit_failed")
			}
			if len(store.created) != 0 {
				t.Errorf("created %d users, want 0: a second account for the same address", len(store.created))
			}
		})
	}
}

// The IdP's address is stored lowercased and trimmed, the way the user API
// stores it, so the database's exact-text uniqueness and every later lookup
// see one address, not two spellings of it.
func TestOIDCJITStoresNormalizedEmail(t *testing.T) {
	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.JITProvisioning = true
	store := newFakeOIDCStore()
	audit := &fakeAuthAudit{}
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, func(c jwt.MapClaims) { c["email"] = " Bob@Corp.Example " })

	assertLoginSucceeded(t, rec, "JIT on, mixed-case address")
	if len(store.created) != 1 {
		t.Fatalf("created %d users, want 1", len(store.created))
	}
	if got := store.created[0].email; got != "bob@corp.example" {
		t.Errorf("stored email = %q, want bob@corp.example", got)
	}
}

// A database fault on the address check refuses the login rather than
// provisioning blind.
func TestOIDCJITEmailCheckFailureRefuses(t *testing.T) {
	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.JITProvisioning = true
	store := newFakeOIDCStore()
	store.emailErr = errors.New("db down")
	audit := &fakeAuthAudit{}
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginDenied(t, rec, "address check failed")
	if !audit.hasReason(auditOIDCLoginFailure, "user_lookup_failed") {
		t.Error("refusal not audited as user_lookup_failed")
	}
	if len(store.created) != 0 {
		t.Error("a user was created although the address check failed")
	}
}

// The conflict retry exists for one case: a concurrent login of the same
// identity committed first. It must apply the same checks as a returning user:
// an inactive row is refused as inactive and a row of another tenant as
// tenant_mismatch, never turned into a session.
func TestOIDCJITConflictRetryChecksFoundUser(t *testing.T) {
	cases := []struct {
		name   string
		user   *auth.User
		active bool
		reason string
	}{
		{"inactive", &auth.User{ID: "race-1", TenantID: "default", Email: "alice@corp.example"}, false, "inactive"},
		{"other tenant", &auth.User{ID: "race-2", TenantID: "other", Email: "alice@corp.example"}, true, "tenant_mismatch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeIDP(t)
			cfg := baseOIDCConfig(f)
			cfg.JITProvisioning = true
			store := newFakeOIDCStore()
			store.createErr = domain.ErrConflict
			store.beforeCreate = func(s *fakeOIDCStore) { s.seed(cfg.Issuer, "subject-123", tc.user, tc.active) }
			audit := &fakeAuthAudit{}
			srv := oidcServer(t, f, cfg, store, audit, nil)

			rec := driveCallback(t, srv, f, cfg, nil)

			assertLoginDenied(t, rec, tc.name)
			if !audit.hasReason(auditOIDCLoginFailure, tc.reason) {
				t.Errorf("refusal not audited as %s", tc.reason)
			}
			if _, ok := store.lastReconcile(tc.user.ID); ok {
				t.Error("roles were reconciled onto a row the login must not reach")
			}
		})
	}
}

// A concurrent login of the same identity that committed first is still
// resolved: the retry finds the row and the login proceeds on it.
func TestOIDCJITConflictRetryResolvesConcurrentLogin(t *testing.T) {
	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.JITProvisioning = true
	store := newFakeOIDCStore()
	store.createErr = domain.ErrConflict
	store.beforeCreate = func(s *fakeOIDCStore) {
		s.seed(cfg.Issuer, "subject-123", &auth.User{ID: "race-ok", TenantID: "default", Email: "alice@corp.example"}, true)
	}
	audit := &fakeAuthAudit{}
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginSucceeded(t, rec, "concurrent login")
	if _, ok := store.lastReconcile("race-ok"); !ok {
		t.Error("the session is not bound to the row the concurrent login created")
	}
}

// A conflict whose retry finds no row for this identity is another account
// that took the address between the check and the insert: email_in_use.
func TestOIDCJITConflictWithoutIdentityIsEmailInUse(t *testing.T) {
	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.JITProvisioning = true
	store := newFakeOIDCStore()
	store.createErr = domain.ErrConflict
	audit := &fakeAuthAudit{}
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginDenied(t, rec, "address taken concurrently")
	if !audit.hasReason(auditOIDCLoginFailure, "email_in_use") {
		t.Error("refusal not audited as email_in_use")
	}
}
