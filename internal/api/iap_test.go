package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/iap"
)

// fakeIAP stands in for *iap.Verifier: the assertion header's value names
// the identity it verifies to, so a test decides per request what IAP
// "signed". Anything not in ids is refused as invalid, and no header at all
// is ErrMissingAssertion, exactly like the real verifier.
type fakeIAP struct {
	ids map[string]*iap.Identity
	err error
}

// VerifyPassage accepts every known assertion and also "ci-sa", an identity
// the sign-in policy would refuse (no tenant), as IAP lets a service
// account through that has no Workspace domain.
func (f *fakeIAP) VerifyPassage(ctx context.Context, r *http.Request) (*iap.Identity, error) {
	if r.Header.Get(iap.Header) == "alice-outside-policy" {
		return &iap.Identity{Provider: iap.GoogleProvider, Subject: "1001", Email: "alice@corp.example"}, nil
	}
	if r.Header.Get(iap.Header) == "ci-sa" {
		return &iap.Identity{Provider: iap.Issuer, Subject: "sa", Email: "ci@proj.iam.gserviceaccount.com"}, nil
	}
	return f.VerifyRequest(ctx, r)
}

func (f *fakeIAP) VerifyRequest(_ context.Context, r *http.Request) (*iap.Identity, error) {
	raw := r.Header.Get(iap.Header)
	if raw == "" {
		return nil, iap.ErrMissingAssertion
	}
	if f.err != nil {
		return nil, f.err
	}
	id, ok := f.ids[raw]
	if !ok {
		return nil, iap.ErrInvalidAssertion
	}
	return id, nil
}

// iapTokenAuthn authenticates each known token as its user.
type iapTokenAuthn map[string]*auth.User

func (a iapTokenAuthn) IssueToken(context.Context, auth.Credentials) (string, error) {
	return "", auth.ErrInvalidCredentials
}

func (a iapTokenAuthn) Authenticate(_ context.Context, token string) (*auth.User, error) {
	if u, ok := a[token]; ok {
		return u, nil
	}
	return nil, auth.ErrInvalidToken
}

var (
	aliceIAP = &iap.Identity{Provider: iap.GoogleProvider, Subject: "1001", Email: "alice@corp.example", Tenant: "default"}
	bobIAP   = &iap.Identity{Provider: iap.GoogleProvider, Subject: "1002", Email: "bob@corp.example", Tenant: "default"}
	aliceU   = &auth.User{ID: "u-alice", TenantID: "default", Email: "Alice@corp.example", Roles: []string{"viewer"}}
	bobU     = &auth.User{ID: "u-bob", TenantID: "default", Email: "bob@corp.example", Roles: []string{"viewer"}}
	rescueU  = &auth.User{ID: "u-rescue", TenantID: "default", Email: "rescue@corp.example", Roles: []string{"admin"}}
)

type iapEnv struct {
	srv   *gin.Engine
	store *fakeOIDCStore
	audit *fakeAuthAudit
}

func iapServer(t *testing.T, require bool, settings OIDCSettings) iapEnv {
	t.Helper()
	store := newFakeOIDCStore()
	audit := &fakeAuthAudit{}
	authn := iapTokenAuthn{"alice-session": aliceU, "bob-session": bobU, "rescue-session": rescueU}
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger(), HealthChecks: map[string]HealthChecker{}},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator:       authn,
			RateLimiter:         auth.NewRateLimiter(50, time.Minute),
			TokenTTLSecs:        3600,
			OIDCSettings:        settings,
			OIDCUsers:           store,
			AuthAudit:           audit,
			JWTSecret:           testHS256Secret,
			IAPVerifier:         &fakeIAP{ids: map[string]*iap.Identity{"alice": aliceIAP, "bob": bobIAP}},
			IAPRequireAssertion: require,
		},
	})
	return iapEnv{srv: srv, store: store, audit: audit}
}

func iapGet(srv *gin.Engine, path, assertion string, mutate func(*http.Request)) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, http.NoBody)
	if assertion != "" {
		req.Header.Set(iap.Header, assertion)
	}
	if mutate != nil {
		mutate(req)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func withCookie(token string) func(*http.Request) {
	return func(r *http.Request) { r.AddCookie(&http.Cookie{Name: authTokenCookie, Value: token}) }
}

func withBearer(token string) func(*http.Request) {
	return func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) }
}

func TestIAPLoginProvisionsUserAndMintsSession(t *testing.T) {
	env := iapServer(t, true, OIDCSettings{DefaultRole: "viewer", JITProvisioning: true})
	rec := iapGet(env.srv, iapLoginPath+"?next=/dags/etl", "alice", nil)
	if rec.Code != http.StatusFound {
		t.Fatalf("iap login = %d, want 302; body %s", rec.Code, rec.Body)
	}
	if loc := rec.Header().Get("Location"); loc != "/dags/etl" {
		t.Errorf("redirect = %q, want /dags/etl", loc)
	}
	ck := sessionCookie(rec)
	if ck == nil || ck.Value == "" || !ck.HttpOnly {
		t.Fatalf("no HttpOnly session cookie set: %+v", ck)
	}
	if got := tokenRoles(t, ck.Value); len(got) != 1 || got[0] != "viewer" {
		t.Errorf("session roles = %v, want [viewer]", got)
	}
	if len(env.store.created) != 1 {
		t.Fatalf("JIT created %d users, want 1", len(env.store.created))
	}
	// The user row is keyed like a Google OIDC sign-in, so switching provider
	// keeps the same person as the same user.
	c := env.store.created[0]
	if c.provider != iap.GoogleProvider || c.subject != "1001" {
		t.Errorf("provisioned (%q, %q), want (%q, 1001)", c.provider, c.subject, iap.GoogleProvider)
	}
	if !env.audit.has(auditIAPLoginSuccess, "success") {
		t.Error("IAP sign-in success was not audited")
	}
}

func TestIAPLoginRefusesOffOriginNext(t *testing.T) {
	env := iapServer(t, true, OIDCSettings{DefaultRole: "viewer", JITProvisioning: true})
	for _, next := range []string{"https://evil.example/", "//evil.example/x", "/\\evil.example"} {
		rec := iapGet(env.srv, iapLoginPath+"?next="+next, "alice", nil)
		if loc := rec.Header().Get("Location"); loc != "/" {
			t.Errorf("next=%q redirected to %q, want /", next, loc)
		}
	}
}

func TestIAPLoginFailsClosed(t *testing.T) {
	cases := map[string]struct {
		assertion string
		mutate    func(*http.Request)
		reason    string
	}{
		"no assertion": {"", nil, "missing_assertion"},
		"forged":       {"not-a-real-token", nil, reasonTokenInvalid},
		"unsigned email": {"", func(r *http.Request) {
			r.Header.Set("X-Goog-Authenticated-User-Email", "accounts.google.com:alice@corp.example")
		}, "missing_assertion"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			env := iapServer(t, true, OIDCSettings{DefaultRole: "viewer", JITProvisioning: true})
			rec := iapGet(env.srv, iapLoginPath, tc.assertion, tc.mutate)
			if rec.Code != http.StatusFound || !strings.Contains(rec.Header().Get("Location"), ssoErrorParam+"=") {
				t.Fatalf("refusal = %d %q, want 302 to the sign-in page marked refused", rec.Code, rec.Header().Get("Location"))
			}
			if ck := sessionCookie(rec); ck != nil && ck.Value != "" {
				t.Fatal("a refused sign-in set a session cookie")
			}
			if len(env.store.created) != 0 {
				t.Fatal("a refused sign-in provisioned a user")
			}
			if !env.audit.hasReason(auditIAPLoginFailure, tc.reason) {
				t.Errorf("refusal not audited with reason %q", tc.reason)
			}
		})
	}
}

func TestIAPLoginJITOffRefusesUnknownUser(t *testing.T) {
	env := iapServer(t, true, OIDCSettings{DefaultRole: "viewer", JITProvisioning: false})
	rec := iapGet(env.srv, iapLoginPath, "alice", nil)
	if ck := sessionCookie(rec); ck != nil && ck.Value != "" {
		t.Fatal("JIT off still signed an unknown user in")
	}
	if len(env.store.created) != 0 {
		t.Fatal("JIT off still provisioned a user")
	}
}

func TestIAPLoginRefusesInactiveUser(t *testing.T) {
	env := iapServer(t, true, OIDCSettings{DefaultRole: "viewer", JITProvisioning: true})
	env.store.seed(iap.GoogleProvider, "1001", aliceU, false)
	rec := iapGet(env.srv, iapLoginPath, "alice", nil)
	if ck := sessionCookie(rec); ck != nil && ck.Value != "" {
		t.Fatal("an inactive user was signed in")
	}
}

func TestIAPLoginPageRedirectsToIAPSignIn(t *testing.T) {
	env := iapServer(t, true, OIDCSettings{DefaultRole: "viewer"})
	rec := iapGet(env.srv, "/api/v2/auth/login?next=/dags", "", nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != iapLoginPath+"?next=%2Fdags" {
		t.Fatalf("login page = %d %q, want 302 to the IAP sign-in", rec.Code, rec.Header().Get("Location"))
	}
	// A refused sign-in must render the page, never bounce back (loop).
	rec = iapGet(env.srv, "/api/v2/auth/login?"+ssoErrorParam+"="+ssoErrorRefused, "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), iapLoginPath) {
		t.Fatalf("refused page = %d, want 200 rendering the IAP sign-in link", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "/api/v2/auth/oidc/login") {
		t.Error("IAP page still links the OIDC sign-in, which is not registered")
	}
}

func TestIAPGate(t *testing.T) {
	settings := OIDCSettings{DefaultRole: "viewer", BreakGlassEmails: []string{"rescue@corp.example"}}
	cases := []struct {
		name      string
		assertion string
		mutate    func(*http.Request)
		want      int
	}{
		{"cookie with matching assertion", "alice", withCookie("alice-session"), http.StatusOK},
		{"cookie without assertion (bypassed the proxy)", "", withCookie("alice-session"), http.StatusUnauthorized},
		{"cookie with forged assertion", "forged", withCookie("alice-session"), http.StatusUnauthorized},
		{"cookie of another person", "bob", withCookie("alice-session"), http.StatusUnauthorized},
		{"cookie plus unsigned identity headers only", "", func(r *http.Request) {
			withCookie("alice-session")(r)
			r.Header.Set("X-Goog-Authenticated-User-Email", "accounts.google.com:alice@corp.example")
		}, http.StatusUnauthorized},
		{"api token with any valid assertion", "bob", withBearer("alice-session"), http.StatusOK},
		{"api token without assertion", "", withBearer("alice-session"), http.StatusUnauthorized},
		{"api token from a service account outside the sign-in policy", "ci-sa", withBearer("alice-session"), http.StatusOK},
		{"cookie with an assertion the sign-in policy refuses", "ci-sa", withCookie("alice-session"), http.StatusUnauthorized},
		{"cookie whose owner the sign-in policy now refuses", "alice-outside-policy", withCookie("alice-session"), http.StatusUnauthorized},
		{"api token with forged assertion", "forged", withBearer("alice-session"), http.StatusUnauthorized},
		{"bad bearer falls back to cookie of another person", "bob", func(r *http.Request) {
			withBearer("garbage")(r)
			withCookie("alice-session")(r)
		}, http.StatusUnauthorized},
		{"break-glass without assertion", "", withCookie("rescue-session"), http.StatusOK},
		{"no credentials", "alice", nil, http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := iapServer(t, true, settings)
			rec := iapGet(env.srv, "/api/v2/version", tc.assertion, tc.mutate)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tc.want, rec.Body)
			}
			if tc.want == http.StatusUnauthorized && tc.mutate != nil {
				if !env.audit.has(auditIAPRequestDeny, "denied") {
					t.Error("gate refusal was not audited")
				}
				if !clearsSessionCookie(rec) {
					t.Error("gate refusal did not clear the session cookie")
				}
			}
		})
	}
}

func TestIAPGateOffLeavesSessionsAlone(t *testing.T) {
	env := iapServer(t, false, OIDCSettings{DefaultRole: "viewer"})
	if rec := iapGet(env.srv, "/api/v2/version", "", withCookie("alice-session")); rec.Code != http.StatusOK {
		t.Fatalf("require_assertion off: status = %d, want 200", rec.Code)
	}
}

func TestIAPPasswordLoginIsBreakGlassOnly(t *testing.T) {
	env := iapServer(t, true, OIDCSettings{BreakGlassEmails: nil})
	rec := do(env.srv, http.MethodPost, "/auth/token", `{"username":"admin@corp.example","password":"x"}`)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("password login under IAP with no break-glass = %d, want 401", rec.Code)
	}
	if !env.audit.has(auditBreakGlass, "denied") {
		t.Error("password refusal under IAP was not audited")
	}
}

func TestIAPReasons(t *testing.T) {
	for err, want := range map[error]string{
		iap.ErrMissingAssertion:      "missing_assertion",
		iap.ErrExpired:               "token_expired",
		iap.ErrNoSubject:             "token_no_subject",
		iap.ErrNoEmail:               "token_no_email",
		iap.ErrTenantNotAllowed:      "tenant_not_allowed",
		iap.ErrEmailDomainNotAllowed: "email_domain_not_allowed",
		iap.ErrInvalidAssertion:      reasonTokenInvalid,
	} {
		if got := iapReason(err); got != want {
			t.Errorf("iapReason(%v) = %q, want %q", err, got, want)
		}
	}
}

// A break-glass address passes iapGate without an assertion, so the IAP
// sign-in must never mint a session for one: only the password login may.
func TestIAPLoginRefusesBreakGlassAddress(t *testing.T) {
	env := iapServer(t, true, OIDCSettings{DefaultRole: "viewer", JITProvisioning: true, BreakGlassEmails: []string{"ALICE@corp.example"}})
	rec := iapGet(env.srv, iapLoginPath, "alice", nil)
	if setsSessionCookie(rec) {
		t.Fatal("the IAP sign-in minted a session for a break-glass address")
	}
	if len(env.store.created) != 0 {
		t.Fatal("the IAP sign-in provisioned a break-glass address")
	}
	if !env.audit.hasReason(auditIAPLoginFailure, "break_glass_account") {
		t.Error("refusal not audited as break_glass_account")
	}
}
