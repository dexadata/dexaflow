package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

// emailPassAuthn issues a token only for one specific email+password, so the
// break-glass tests can distinguish an allowlisted success from a rejection.
type emailPassAuthn struct{ email, pass string }

func (a emailPassAuthn) IssueToken(_ context.Context, c auth.Credentials) (string, error) {
	if c.Username == a.email && c.Password == a.pass {
		return "session-token", nil
	}
	return "", auth.ErrInvalidCredentials
}

func (a emailPassAuthn) Authenticate(context.Context, string) (*auth.User, error) {
	return &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}, nil
}

// breakGlassServer builds a server in OIDC break-glass mode: the credential path
// admits only the given allowlisted email (with the given password).
func breakGlassServer(allow []string, authn auth.Authenticator, audit AuthAuditWriter) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{
			Logger:       discardLogger(),
			HealthChecks: map[string]HealthChecker{},
		},
		Server: ServerDeps{
			CORSOrigins: []string{"*"},
		},
		Auth: AuthDeps{
			Authenticator: authn,
			RateLimiter:   auth.NewRateLimiter(50, time.Minute),
			TokenTTLSecs:  3600,
			AuthAudit:     audit,
			OIDCEnabled:   true,
			OIDCSettings:  OIDCSettings{BreakGlassEmails: allow},
		},
	})
}

// Under OIDC, an EMPTY break-glass allowlist must mean SSO-only: every password
// login is rejected. The bug (ADR 0060 sibling / #826 companion): newBreakGlass
// returned nil for an empty list, leaving POST /auth/token fully open for every
// password user (e.g. the seeded admin) — the exact bypass SSO exists to close.
func TestBreakGlassOIDCEmptyAllowlistDeniesAllPasswordLogins(t *testing.T) {
	authn := emailPassAuthn{email: "admin@corp.example", pass: "right"}
	audit := &fakeAuthAudit{}
	srv := breakGlassServer(nil, authn, audit) // OIDC mode, empty allowlist

	rec := do(srv, http.MethodPost, "/auth/token", `{"username":"admin@corp.example","password":"right"}`)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("password login under OIDC with empty allowlist = %d, want 401 (SSO-only)", rec.Code)
	}
	if !audit.has(auditBreakGlass, "denied") {
		t.Error("SSO-only denial was not audited")
	}
}

func TestBreakGlassAllowsOnlyAllowlistedEmail(t *testing.T) {
	authn := emailPassAuthn{email: "admin@corp.example", pass: "right"}
	audit := &fakeAuthAudit{}
	srv := breakGlassServer([]string{"admin@corp.example"}, authn, audit)

	t.Run("allowlisted email + right password → 200, audited success", func(t *testing.T) {
		rec := do(srv, http.MethodPost, "/auth/token", `{"username":"admin@corp.example","password":"right"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("break-glass login = %d, want 200", rec.Code)
		}
		if !audit.has(auditBreakGlass, "success") {
			t.Error("break-glass success was not audited")
		}
	})

	t.Run("non-allowlisted email → 401, audited denied", func(t *testing.T) {
		rec := do(srv, http.MethodPost, "/auth/token", `{"username":"someone@corp.example","password":"right"}`)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("non-break-glass login = %d, want 401", rec.Code)
		}
		if !audit.has(auditBreakGlass, "denied") {
			t.Error("break-glass denial was not audited")
		}
	})

	t.Run("allowlisted email + wrong password → 401, audited", func(t *testing.T) {
		rec := do(srv, http.MethodPost, "/auth/token", `{"username":"admin@corp.example","password":"wrong"}`)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("wrong password = %d, want 401", rec.Code)
		}
		if !audit.has(auditBreakGlass, "bad_credentials") {
			t.Error("break-glass bad-credential attempt was not audited")
		}
	})
}

// TestJWTModeCredentialPathUngated locks that with no OIDC configured (the
// default), /auth/token is ungated: any credential the authenticator accepts
// works, with no break-glass gating. The sign-in is audited as auth.login
// (#2228), never as a break-glass event.
func TestJWTModeCredentialPathUngated(t *testing.T) {
	audit := &fakeAuthAudit{}
	// No BreakGlassEmails, no OIDCFlow → bg is nil, path ungated.
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{
			Logger:       discardLogger(),
			HealthChecks: map[string]HealthChecker{},
		},
		Server: ServerDeps{
			CORSOrigins: []string{"*"},
		},
		Auth: AuthDeps{
			Authenticator: credAuthn{}, // issues for password "right", any username
			RateLimiter:   auth.NewRateLimiter(50, time.Minute),
			TokenTTLSecs:  3600,
			AuthAudit:     audit,
		},
	})

	rec := do(srv, http.MethodPost, "/auth/token", `{"username":"anyone@corp.example","password":"right"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("jwt-mode login = %d, want 200 (ungated)", rec.Code)
	}
	if len(audit.events) != 1 || audit.events[0].action != auditPasswordLogin || audit.events[0].outcome != "success" {
		t.Errorf("jwt mode audit = %+v, want one auth.login success and no break-glass event", audit.events)
	}
}

// TestJWTModeOIDCRoutesAbsent locks that the OIDC endpoints are not registered
// unless a flow was discovered at boot (provider: jwt is the default).
func TestJWTModeOIDCRoutesAbsent(t *testing.T) {
	srv := testServer(&fakeAuthn{})
	for _, path := range []string{"/api/v2/auth/oidc/login", "/api/v2/auth/oidc/callback"} {
		rec := do(srv, http.MethodGet, path, "")
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s in jwt mode = %d, want 404 (route absent)", path, rec.Code)
		}
	}
}

// TestBreakGlassTenantEntryAdmitsOnlyItsTenant locks #2690: an entry
// "tenant/address" lets that address use the password login of its tenant
// only, so a break-glass admin of one tenant is not one in every tenant.
func TestBreakGlassTenantEntryAdmitsOnlyItsTenant(t *testing.T) {
	authn := emailPassAuthn{email: "admin@acme.example", pass: "right"}
	audit := &fakeAuthAudit{}
	srv := breakGlassServer([]string{"acme/admin@acme.example"}, authn, audit)

	rec := do(srv, http.MethodPost, "/auth/token", `{"username":"admin@acme.example","password":"right","tenant":"acme"}`)
	if rec.Code != http.StatusOK {
		t.Errorf("login in the entry's tenant = %d, want 200", rec.Code)
	}
	rec = do(srv, http.MethodPost, "/auth/token", `{"username":"admin@acme.example","password":"right"}`)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("login in the default tenant = %d, want 401", rec.Code)
	}
}

// TestBreakGlassBypassesIAPOnlyInItsTenant locks the IAP side of #2690: a
// bare entry lets a session skip the IAP assertion in the default tenant only,
// as before, and a "tenant/address" entry in its own tenant only.
func TestBreakGlassBypassesIAPOnlyInItsTenant(t *testing.T) {
	bg := newBreakGlass([]string{"ops@corp.example", "acme/admin@acme.example"}, nil, true)

	cases := []struct {
		tenant, email string
		want          bool
	}{
		{"default", "ops@corp.example", true},
		{"acme", "ops@corp.example", false},
		{"acme", "admin@acme.example", true},
		{"default", "admin@acme.example", false},
	}
	for _, c := range cases {
		if got := bg.bypassesIAP(c.tenant, c.email); got != c.want {
			t.Errorf("bypassesIAP(%q, %q) = %v, want %v", c.tenant, c.email, got, c.want)
		}
	}
}
