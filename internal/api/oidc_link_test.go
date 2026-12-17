package api

import (
	"errors"
	"slices"
	"testing"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
)

// linkEvent returns the oidc.link audit event, if one was written.
func (a *fakeAuthAudit) linkEvent() (authEvent, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range a.events {
		if e.action == auditOIDCLink {
			return e, true
		}
	}
	return authEvent{}, false
}

// linkSetup is a server with auth.oidc.link_by_email on and alice
// pre-created with `dexaflow auth create-user` as a viewer.
func linkSetup(t *testing.T, edit func(*config.OIDCSection)) (*fakeIDP, config.OIDCSection, *fakeOIDCStore, *fakeAuthAudit) {
	t.Helper()
	f := newFakeIDP(t)
	cfg := baseOIDCConfig(f)
	cfg.JITProvisioning = true
	cfg.LinkByEmail = true
	if edit != nil {
		edit(&cfg)
	}
	store := newFakeOIDCStore()
	store.seedLocal(&auth.User{ID: "local-alice", TenantID: "default", Email: "alice@corp.example", Roles: []string{"viewer"}})
	return f, cfg, store, &fakeAuthAudit{}
}

// An administrator pre-creates alice with `dexaflow auth create-user`, which
// writes a row with her email and no OIDC identity. Her first SSO login misses
// FindUserByOIDCSubject. With auth.oidc.link_by_email on, the login must
// resolve to the existing row, without creating a second user (#1166, the
// test first written for #2669).
func TestOIDCJITOnPreCreatedUserWithSameEmailSignsIn(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	if audit.hasReason(auditOIDCLoginFailure, "jit_failed") {
		t.Error("the email conflict with the pre-created user was misread as a failed double-provision (reason=jit_failed)")
	}
	assertLoginSucceeded(t, rec, "JIT-on pre-created user")
	if len(store.created) != 0 {
		t.Errorf("created %d users, want 0: the login must resolve to the pre-created row", len(store.created))
	}
	if _, ok := store.lastReconcile("local-alice"); !ok {
		t.Error("the session is not bound to the pre-created user local-alice")
	}
}

// The link is the audited event an operator reviews: which account, which
// identity, that the local password is gone, and the roles the login replaced.
// D5 reconciliation then sets the mapped roles, as on every SSO login.
func TestOIDCLinkAuditsAndReconcilesRoles(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	store.tokens["local-alice"] = 2
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginSucceeded(t, rec, "link")
	e, ok := audit.linkEvent()
	if !ok {
		t.Fatal("no oidc.link audit event")
	}
	if e.userID != "local-alice" || e.outcome != "success" || e.tenant != "default" {
		t.Errorf("link event = %+v, want local-alice / success / default", e)
	}
	if e.extra["password_cleared"] != "true" {
		t.Errorf("password_cleared = %q, want true", e.extra["password_cleared"])
	}
	if e.extra["previous_roles"] != "viewer" {
		t.Errorf("previous_roles = %q, want viewer", e.extra["previous_roles"])
	}
	if e.extra["subject"] != "subject-123" {
		t.Errorf("subject = %q, want the identity it bound, subject-123", e.extra["subject"])
	}
	if e.extra["roles"] != "editor" {
		t.Errorf("roles = %q, want the mapped editor", e.extra["roles"])
	}
	if e.extra["tokens_revoked"] != "2" {
		t.Errorf("tokens_revoked = %q, want 2", e.extra["tokens_revoked"])
	}
	roles, _ := store.lastReconcile("local-alice")
	if !slices.Equal(roles, []string{"editor"}) {
		t.Errorf("reconciled roles = %v, want the mapped [editor]", roles)
	}
	if !slices.Equal(store.linked, []string{"local-alice"}) {
		t.Errorf("linked = %v, want [local-alice]", store.linked)
	}
}

// The link is what makes JIT off mean what D4 says: an administrator
// pre-creates the account and the first login binds to it. No account is
// created either way.
func TestOIDCLinkWorksWithJITOff(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, func(c *config.OIDCSection) { c.JITProvisioning = false })
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginSucceeded(t, rec, "link with JIT off")
	if len(store.created) != 0 {
		t.Errorf("created %d users with JIT off", len(store.created))
	}
}

// The IdP may send the address in another case or with spaces; the account
// is found by the address the user API stores, lowercased and trimmed.
func TestOIDCLinkMatchesAddressWithoutCase(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, func(c jwt.MapClaims) { c["email"] = " Alice@Corp.Example " })

	assertLoginSucceeded(t, rec, "link, other case")
	if !slices.Equal(store.linked, []string{"local-alice"}) {
		t.Errorf("linked = %v, want [local-alice]", store.linked)
	}
}

// Off by default: the store is never asked to link, and the address of an
// existing account stays refused as email_in_use.
func TestOIDCLinkOffNeverLinks(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, func(c *config.OIDCSection) { c.LinkByEmail = false })
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginDenied(t, rec, "link off")
	if store.linkCalls != 0 {
		t.Errorf("LinkOIDCIdentityByEmail called %d times with the link off", store.linkCalls)
	}
	if !audit.hasReason(auditOIDCLoginFailure, reasonEmailInUse) {
		t.Error("refusal not audited as email_in_use")
	}
}

// With no account holding the address, the login goes on to JIT, or is
// refused as before when JIT is off.
func TestOIDCLinkNoAccountFallsThroughToJIT(t *testing.T) {
	t.Run("jit on provisions", func(t *testing.T) {
		f, cfg, _, audit := linkSetup(t, nil)
		store := newFakeOIDCStore()
		srv := oidcServer(t, f, cfg, store, audit, nil)

		rec := driveCallback(t, srv, f, cfg, nil)

		assertLoginSucceeded(t, rec, "no account, JIT on")
		if store.linkCalls != 1 || len(store.created) != 1 {
			t.Errorf("linkCalls=%d created=%d, want 1 and 1", store.linkCalls, len(store.created))
		}
	})
	t.Run("jit off refuses", func(t *testing.T) {
		f, cfg, _, audit := linkSetup(t, func(c *config.OIDCSection) { c.JITProvisioning = false })
		store := newFakeOIDCStore()
		srv := oidcServer(t, f, cfg, store, audit, nil)

		rec := driveCallback(t, srv, f, cfg, nil)

		assertLoginDenied(t, rec, "no account, JIT off")
		if !audit.hasReason(auditOIDCLoginFailure, "no_user_jit_off") {
			t.Error("refusal not audited as no_user_jit_off")
		}
	})
}

// A break-glass address is the local way back in when the IdP is the thing
// that is broken. Linking would remove its password, so it is refused before
// the store is asked, whatever the case or spaces of either spelling.
func TestOIDCLinkRefusesBreakGlassAddress(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, func(c *config.OIDCSection) {
		c.BreakGlassEmails = []string{" ALICE@corp.example"}
	})
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, func(c jwt.MapClaims) { c["email"] = "Alice@Corp.Example" })

	assertLoginDenied(t, rec, "break-glass address")
	if !audit.hasReason(auditOIDCLoginFailure, reasonLinkBreakGlass) {
		t.Error("refusal not audited as link_refused_break_glass")
	}
	if store.linkCalls != 0 || len(store.created) != 0 {
		t.Errorf("linkCalls=%d created=%d, want 0 and 0", store.linkCalls, len(store.created))
	}
}

// Every refusal of the store is its own audited reason, the browser sees the
// same generic denial, and nothing falls through to JIT.
func TestOIDCLinkRefusals(t *testing.T) {
	cases := map[string]struct {
		stage  func(*fakeOIDCStore)
		reason string
	}{
		"inactive account": {
			stage:  func(s *fakeOIDCStore) { s.inactive["local-alice"] = true },
			reason: reasonLinkInactive,
		},
		"admin account": {
			stage:  func(s *fakeOIDCStore) { s.local["default|alice@corp.example"].Roles = []string{"admin"} },
			reason: reasonLinkPrivileged,
		},
		"two spellings": {
			stage: func(s *fakeOIDCStore) {
				s.seedLocal(&auth.User{ID: "local-alice-2", TenantID: "default", Email: "Alice@corp.example"})
			},
			reason: reasonLinkAmbiguous,
		},
		"address of another identity": {
			stage: func(s *fakeOIDCStore) {
				delete(s.local, "default|alice@corp.example")
				s.seed("https://other-issuer", "someone-else", &auth.User{ID: "sso-alice", TenantID: "default", Email: "alice@corp.example"}, true)
			},
			reason: reasonLinkAlreadyLinked,
		},
		"database fault": {
			stage:  func(s *fakeOIDCStore) { s.linkErr = errors.New("connection reset") },
			reason: reasonLinkFailed,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f, cfg, store, audit := linkSetup(t, nil)
			tc.stage(store)
			srv := oidcServer(t, f, cfg, store, audit, nil)

			rec := driveCallback(t, srv, f, cfg, nil)

			assertLoginDenied(t, rec, name)
			if !audit.hasReason(auditOIDCLoginFailure, tc.reason) {
				t.Errorf("refusal not audited as %s: %+v", tc.reason, audit.events)
			}
			if len(store.created) != 0 || len(store.linked) != 0 || len(store.reconciled) != 0 {
				t.Errorf("created=%d linked=%v reconciled=%d, want none", len(store.created), store.linked, len(store.reconciled))
			}
			if _, ok := audit.linkEvent(); ok {
				t.Error("a refused link wrote an oidc.link event")
			}
		})
	}
}

// Two logins of the same new identity race (a double click on the IdP's
// consent page). The other one linked first, so this one finds the account
// already carrying an identity: it is this identity, and the login resolves
// to it with the checks of a returning user.
func TestOIDCLinkConcurrentLoginOfSameIdentity(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	store.beforeLink = func(s *fakeOIDCStore) {
		s.beforeLink = nil
		if _, err := s.LinkOIDCIdentityByEmail(t.Context(), "default", "alice@corp.example", f.issuer, "subject-123"); err != nil {
			t.Fatalf("staging the concurrent link: %v", err)
		}
	}
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginSucceeded(t, rec, "concurrent link of the same identity")
	if _, ok := store.lastReconcile("local-alice"); !ok {
		t.Error("the session is not bound to local-alice")
	}
}

// After the link the identity is a returning user: the next login resolves by
// subject and never asks for a link again.
func TestOIDCLinkedUserReturnsBySubject(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	srv := oidcServer(t, f, cfg, store, audit, nil)

	assertLoginSucceeded(t, driveCallback(t, srv, f, cfg, nil), "first login")
	assertLoginSucceeded(t, driveCallback(t, srv, f, cfg, nil), "second login")

	if store.linkCalls != 1 {
		t.Errorf("LinkOIDCIdentityByEmail called %d times, want 1", store.linkCalls)
	}
}

// A conflict on the identity's own pair with no row for it (a subject bound
// elsewhere between the lookups) is resolved like a JIT conflict, by subject,
// and refused when the subject is not this login's.
func TestOIDCLinkConflictWithoutIdentityIsRefused(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	store.linkErr = domain.ErrConflict
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, nil)

	assertLoginDenied(t, rec, "link conflict")
	if !audit.hasReason(auditOIDCLoginFailure, reasonLinkAlreadyLinked) {
		t.Error("conflict not audited as link_already_linked")
	}
}

// An account created without a password (an earlier SSO account whose
// identity was removed by hand, say) reports password_cleared=false: the
// event says what the link did, not what it usually does.
func TestOIDCLinkAuditsAnAccountWithoutPassword(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	store.noPassword["local-alice"] = true
	srv := oidcServer(t, f, cfg, store, audit, nil)

	assertLoginSucceeded(t, driveCallback(t, srv, f, cfg, nil), "link, no password")
	if e, _ := audit.linkEvent(); e.extra["password_cleared"] != "false" {
		t.Errorf("password_cleared = %q, want false", e.extra["password_cleared"])
	}
}

// The session carries the address the account holds, not the IdP's spelling
// of it: one account, one address, whatever case the IdP sends.
func TestOIDCLinkSessionCarriesStoredAddress(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, nil)
	srv := oidcServer(t, f, cfg, store, audit, nil)

	rec := driveCallback(t, srv, f, cfg, func(c jwt.MapClaims) { c["email"] = "Alice@Corp.Example" })

	assertLoginSucceeded(t, rec, "link, other case")
	ck := sessionCookie(rec)
	if ck == nil {
		t.Fatal("no session cookie")
	}
	var claims jwt.MapClaims
	if _, err := jwt.ParseWithClaims(ck.Value, &claims, func(*jwt.Token) (any, error) {
		return []byte(testHS256Secret), nil
	}); err != nil {
		t.Fatalf("parse minted token: %v", err)
	}
	if claims["email"] != "alice@corp.example" {
		t.Errorf("session email = %v, want the stored alice@corp.example", claims["email"])
	}
}

// A mapped role that does not exist fails the login before anything is
// written: no account is linked under a configuration that would then refuse
// to reconcile it.
func TestOIDCLinkNotAttemptedWithUnknownRole(t *testing.T) {
	f, cfg, store, audit := linkSetup(t, func(c *config.OIDCSection) { c.RoleMappings = map[string]string{"data-eng": "no-such-role"} })
	srv := oidcServer(t, f, cfg, store, audit, nil)

	assertLoginDenied(t, driveCallback(t, srv, f, cfg, nil), "unknown mapped role")
	if store.linkCalls != 0 {
		t.Errorf("LinkOIDCIdentityByEmail called %d times before the roles were validated", store.linkCalls)
	}
}

// When the account turns out to carry this identity already (a concurrent
// login linked it), it is still checked like a returning user: deactivated
// or in another tenant, the login is refused.
func TestOIDCLinkConcurrentLinkStillChecksTheAccount(t *testing.T) {
	cases := map[string]struct {
		edit   func(*auth.User, *fakeOIDCStore, string)
		reason string
	}{
		"deactivated meanwhile": {
			edit:   func(_ *auth.User, s *fakeOIDCStore, k string) { s.active[k] = false },
			reason: "inactive",
		},
		"other tenant": {
			edit:   func(u *auth.User, _ *fakeOIDCStore, _ string) { u.TenantID = "other" },
			reason: "tenant_mismatch",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f, cfg, store, audit := linkSetup(t, nil)
			store.linkErr = auth.ErrLinkAlreadyLinked
			u := &auth.User{ID: "local-alice", TenantID: "default", Email: "alice@corp.example"}
			store.seed(f.issuer, "subject-123", u, true)
			tc.edit(u, store, key(f.issuer, "subject-123"))
			// The subject lookup must miss first, so the login reaches the link:
			// stage the row only for the conflict lookup.
			staged := store.users[key(f.issuer, "subject-123")]
			delete(store.users, key(f.issuer, "subject-123"))
			store.beforeLink = func(s *fakeOIDCStore) { s.users[key(f.issuer, "subject-123")] = staged }
			srv := oidcServer(t, f, cfg, store, audit, nil)

			assertLoginDenied(t, driveCallback(t, srv, f, cfg, nil), name)
			if !audit.hasReason(auditOIDCLoginFailure, tc.reason) {
				t.Errorf("refusal not audited as %s: %+v", tc.reason, audit.events)
			}
		})
	}
}
