package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/issuer"
)

const testServiceToken = "service-token-with-at-least-32-characters"

// fakeServiceStore records calls and answers with canned results.
type fakeServiceStore struct {
	tenantCreated bool
	tenantErr     error
	user          *auth.User
	userCreated   bool
	userErr       error

	gotTenant, gotDisplay                     string
	gotPoolSlots                              int
	gotLimits                                 domain.TenantLimitsUpdate
	gotUserTenant, gotEmail, gotProv, gotSubj string
	gotRoles                                  []string

	suspension               domain.TenantSuspension
	suspendErr, resumeErr    error
	readSuspensionErr        error
	gotSuspended, gotResumed string
	gotSuspension            domain.TenantSuspension
}

func (f *fakeServiceStore) SuspendTenant(_ context.Context, tenant string, s domain.TenantSuspension) error {
	f.gotSuspended, f.gotSuspension = tenant, s
	if f.suspendErr == nil {
		f.suspension = domain.TenantSuspension{Mode: s.Mode, Reason: s.Reason, Since: time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC)}
	}
	return f.suspendErr
}

func (f *fakeServiceStore) ResumeTenant(_ context.Context, tenant string) error {
	f.gotResumed = tenant
	if f.resumeErr == nil {
		f.suspension = domain.TenantSuspension{}
	}
	return f.resumeErr
}

func (f *fakeServiceStore) TenantSuspension(_ context.Context, _ string) (domain.TenantSuspension, error) {
	return f.suspension, f.readSuspensionErr
}

func (f *fakeServiceStore) EnsureTenant(_ context.Context, name, displayName string, defaultPoolSlots int, limits domain.TenantLimitsUpdate) (bool, error) {
	f.gotTenant, f.gotDisplay, f.gotPoolSlots, f.gotLimits = name, displayName, defaultPoolSlots, limits
	return f.tenantCreated, f.tenantErr
}

func (f *fakeServiceStore) EnsureIssuerUser(_ context.Context, tenant, email, provider, subject string, roles []string) (found *auth.User, ok bool, err error) {
	f.gotUserTenant, f.gotEmail, f.gotProv, f.gotSubj, f.gotRoles = tenant, email, provider, subject, roles
	return f.user, f.userCreated, f.userErr
}

func serviceServer(t *testing.T, store *fakeServiceStore, withIssuer bool) http.Handler {
	t.Helper()
	return serviceServerWith(t, store, withIssuer, []string{"*"}, nil)
}

// serviceServerWith is serviceServer with the issuer's allowed tenants and an
// audit writer chosen by the test.
func serviceServerWith(t *testing.T, store *fakeServiceStore, withIssuer bool, allowed []string, audit AuthAuditWriter) http.Handler {
	t.Helper()
	gin.SetMode(gin.TestMode)
	deps := Dependencies{
		Observability: ObservabilityDeps{
			Logger: discardLogger(),
		},
		Auth: AuthDeps{
			AuthAudit:     audit,
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"viewer"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Issuers: IssuerDeps{
			ServiceAllowedTenants: allowed,
			ServiceToken:          testServiceToken,
			ServiceTenants:        store,
		},
	}
	if withIssuer {
		deps.Issuers.TrustedIssuer = fakeTrustedIssuer{issuer.Identity{}}
		deps.Issuers.TrustedIssuerUsers = &fakeIssuerUsers{}
		deps.Auth.JWTSecret = testHS256Secret
	}
	return newTestServer(deps)
}

func callService(h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestServiceAPIRequiresTheServiceToken: a user session, a wrong token or no
// token never reaches the store (#1283).
func TestServiceAPIRequiresTheServiceToken(t *testing.T) {
	for name, token := range map[string]string{"none": "", "wrong": "not-the-service-token-but-just-as-long", "user jwt": "a.b.c"} {
		t.Run(name, func(t *testing.T) {
			store := &fakeServiceStore{}
			h := serviceServer(t, store, true)

			rec := callService(h, http.MethodPut, "/api/v2/service/tenants/acme", token, `{}`)

			if rec.Code != http.StatusUnauthorized {
				t.Errorf("status = %d, want 401", rec.Code)
			}
			if store.gotTenant != "" {
				t.Error("the store was called without the service token")
			}
		})
	}
}

// TestServiceAPIAbsentWithoutAToken keeps the default surface: no service
// token configured, no service routes.
func TestServiceAPIAbsentWithoutAToken(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := newTestServer(Dependencies{
		Observability: ObservabilityDeps{
			Logger: discardLogger(),
		},
		Auth: AuthDeps{
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
		},
	})

	rec := callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, `{}`)

	if rec.Code != http.StatusNotFound && rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want the route to be absent", rec.Code)
	}
}

func TestServiceEnsureTenant(t *testing.T) {
	cases := []struct {
		name     string
		store    *fakeServiceStore
		path     string
		body     string
		want     int
		wantBody string
	}{
		{"created", &fakeServiceStore{tenantCreated: true}, "/api/v2/service/tenants/acme", `{"display_name":"Acme Corp"}`, http.StatusCreated, `"created":true`},
		{"already there", &fakeServiceStore{}, "/api/v2/service/tenants/acme", `{}`, http.StatusOK, `"created":false`},
		{"invalid name", &fakeServiceStore{}, "/api/v2/service/tenants/Acme_Corp", `{}`, http.StatusBadRequest, ""},
		{"store failure", &fakeServiceStore{tenantErr: errors.New("db down")}, "/api/v2/service/tenants/acme", `{}`, http.StatusInternalServerError, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := serviceServer(t, tc.store, true)

			rec := callService(h, http.MethodPut, tc.path, testServiceToken, tc.body)

			if rec.Code != tc.want || !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Errorf("got %d %s, want %d containing %q", rec.Code, rec.Body.String(), tc.want, tc.wantBody)
			}
		})
	}
}

// TestServiceEnsureTenantRefusedOnASingleTenantInstall: the refusal of #2762
// is a 403 that names the setting to change, and it is audited.
func TestServiceEnsureTenantRefusedOnASingleTenantInstall(t *testing.T) {
	audit := &fakeAuthAudit{}
	store := &fakeServiceStore{tenantErr: fmt.Errorf("inserting tenant: %w", domain.ErrSingleTenant)}
	h := serviceServerWith(t, store, true, []string{"*"}, audit)

	rec := callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, `{}`)

	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "tenancy.mode: multi") {
		t.Errorf("got %d %s, want 403 naming tenancy.mode: multi", rec.Code, rec.Body.String())
	}
	if len(audit.events) != 1 || audit.events[0].outcome != "failure" ||
		audit.events[0].extra["requested_tenant"] != "acme" || audit.events[0].extra["reason"] != "single_tenant" {
		t.Errorf("audit events = %+v, want one failure naming acme and single_tenant", audit.events)
	}
}

func TestServiceEnsureTenantPassesTheDisplayName(t *testing.T) {
	store := &fakeServiceStore{tenantCreated: true}
	h := serviceServer(t, store, true)

	callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, `{"display_name":"Acme Corp"}`)

	if store.gotTenant != "acme" || store.gotDisplay != "Acme Corp" {
		t.Errorf("store got (%q, %q), want (acme, Acme Corp)", store.gotTenant, store.gotDisplay)
	}
}

// TestServiceEnsureTenantPassesDefaultPoolSlots: default_pool_slots sizes the
// tenant's default pool; leaving it out passes 0, which keeps the copy from the
// default tenant.
func TestServiceEnsureTenantPassesDefaultPoolSlots(t *testing.T) {
	cases := map[string]struct {
		body string
		want int
	}{
		"set":     {`{"default_pool_slots": 8}`, 8},
		"omitted": {`{"display_name":"Acme Corp"}`, 0},
		"no body": {``, 0},
		"null":    {`{"default_pool_slots": null}`, 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := &fakeServiceStore{tenantCreated: true}
			h := serviceServer(t, store, true)

			rec := callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, tc.body)

			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d %s, want 201", rec.Code, rec.Body.String())
			}
			if store.gotPoolSlots != tc.want {
				t.Errorf("store got default pool slots %d, want %d", store.gotPoolSlots, tc.want)
			}
		})
	}
}

// TestServiceEnsureTenantAuditsDefaultPoolSlots: the size is recorded when it
// is given and absent when it is not.
func TestServiceEnsureTenantAuditsDefaultPoolSlots(t *testing.T) {
	for body, want := range map[string]string{`{"default_pool_slots": 8}`: "8", `{}`: ""} {
		audit := &fakeAuthAudit{}
		h := serviceServerWith(t, &fakeServiceStore{tenantCreated: true}, true, []string{"acme"}, audit)

		callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, body)

		if len(audit.events) != 1 {
			t.Fatalf("%s: audit events = %+v, want 1", body, audit.events)
		}
		got, ok := audit.events[0].extra["default_pool_slots"]
		if got != want || ok != (want != "") {
			t.Errorf("%s: audit default_pool_slots = %q (present=%v), want %q", body, got, ok, want)
		}
	}
}

// TestServiceEnsureTenantRejectsBadDefaultPoolSlots: a pool size must be a
// positive count that fits the slots column; anything else is a 400 and never
// reaches the store.
func TestServiceEnsureTenantRejectsBadDefaultPoolSlots(t *testing.T) {
	for _, body := range []string{
		`{"default_pool_slots": 0}`,
		`{"default_pool_slots": -1}`,
		`{"default_pool_slots": 2147483648}`,
		`{"default_pool_slots": "8"}`,
		`{"default_pool_slots": 1.5}`,
	} {
		store := &fakeServiceStore{tenantCreated: true}
		h := serviceServer(t, store, true)

		rec := callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, body)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", body, rec.Code)
		}
		if store.gotTenant != "" {
			t.Errorf("%s: reached the store", body)
		}
	}
}

// TestServiceEnsureUserLinksToTheTrustedIssuer: users the service API makes
// are passwordless and linked under the trusted issuer's provider key, so the
// handoff of #1284 can sign them in.
func TestServiceEnsureUserLinksToTheTrustedIssuer(t *testing.T) {
	store := &fakeServiceStore{user: &auth.User{ID: "u-9", TenantID: "acme", Email: "ana@acme.com", Roles: []string{"operator"}}, userCreated: true}
	h := serviceServer(t, store, true)

	rec := callService(h, http.MethodPut, "/api/v2/service/tenants/acme/users/user-42", testServiceToken,
		`{"email":"ana@acme.com","roles":["operator"]}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d (%s), want 201", rec.Code, rec.Body.String())
	}
	if store.gotUserTenant != "acme" || store.gotSubj != "user-42" || store.gotProv != "issuer:portal" ||
		store.gotEmail != "ana@acme.com" || len(store.gotRoles) != 1 || store.gotRoles[0] != "operator" {
		t.Errorf("store got %+v", store)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["id"] != "u-9" || body["created"] != true {
		t.Errorf("body = %s", rec.Body.String())
	}
}

func TestServiceEnsureUserErrors(t *testing.T) {
	cases := []struct {
		name       string
		store      *fakeServiceStore
		withIssuer bool
		body       string
		want       int
	}{
		{"no trusted issuer", &fakeServiceStore{}, false, `{"email":"a@b.com"}`, http.StatusConflict},
		{"no email", &fakeServiceStore{}, true, `{}`, http.StatusBadRequest},
		{"unknown tenant", &fakeServiceStore{userErr: domain.ErrNotFound}, true, `{"email":"a@b.com"}`, http.StatusNotFound},
		{"unknown role", &fakeServiceStore{userErr: domain.Safef(domain.ErrValidation, "unknown role %q", "boss")}, true, `{"email":"a@b.com","roles":["boss"]}`, http.StatusUnprocessableEntity},
		{"linked elsewhere", &fakeServiceStore{userErr: domain.ErrConflict}, true, `{"email":"a@b.com"}`, http.StatusConflict},
		{"store failure", &fakeServiceStore{userErr: errors.New("db down")}, true, `{"email":"a@b.com"}`, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := serviceServer(t, tc.store, tc.withIssuer)

			rec := callService(h, http.MethodPut, "/api/v2/service/tenants/acme/users/user-42", testServiceToken, tc.body)

			if rec.Code != tc.want {
				t.Errorf("status = %d (%s), want %d", rec.Code, rec.Body.String(), tc.want)
			}
		})
	}
}

// TestServiceEnsureUserStaysInTheIssuersTenants: the service token cannot link
// a user in a tenant the trusted issuer may not sign in to. Such a user could
// never sign in, and the refusal keeps the token from minting accounts (an
// admin in "default", say) outside the issuer's reach.
func TestServiceEnsureUserStaysInTheIssuersTenants(t *testing.T) {
	store := &fakeServiceStore{user: &auth.User{ID: "u-9", TenantID: "default"}, userCreated: true}
	audit := &fakeAuthAudit{}
	h := serviceServerWith(t, store, true, []string{"acme"}, audit)

	rec := callService(h, http.MethodPut, "/api/v2/service/tenants/default/users/user-42", testServiceToken,
		`{"email":"ana@acme.com","roles":["admin"]}`)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d (%s), want 403", rec.Code, rec.Body.String())
	}
	if store.gotUserTenant != "" {
		t.Errorf("store was called for tenant %q, want no call", store.gotUserTenant)
	}
	if !audit.has(auditServiceUserEnsure, "failure") {
		t.Errorf("audit = %+v, want a %s failure", audit.events, auditServiceUserEnsure)
	}
}

// TestServiceAPIIsAudited: creating a tenant and linking a user with roles
// both leave an audit event naming what was done.
func TestServiceAPIIsAudited(t *testing.T) {
	store := &fakeServiceStore{tenantCreated: true, user: &auth.User{ID: "u-9", TenantID: "acme"}, userCreated: true}
	audit := &fakeAuthAudit{}
	h := serviceServerWith(t, store, true, []string{"acme"}, audit)

	callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, `{}`)
	callService(h, http.MethodPut, "/api/v2/service/tenants/acme/users/user-42", testServiceToken,
		`{"email":"ana@acme.com","roles":["operator","viewer"]}`)

	if len(audit.events) != 2 {
		t.Fatalf("audit events = %+v, want 2", audit.events)
	}
	tenant, user := audit.events[0], audit.events[1]
	if tenant.action != auditServiceTenantEnsure || tenant.outcome != "success" || tenant.tenant != "acme" || tenant.extra["created"] != "true" {
		t.Errorf("tenant event = %+v", tenant)
	}
	if user.action != auditServiceUserEnsure || user.outcome != "success" || user.tenant != "acme" || user.userID != "u-9" ||
		user.email != "ana@acme.com" || user.extra["subject"] != "user-42" || user.extra["roles"] != "operator,viewer" || user.extra["created"] != "true" {
		t.Errorf("user event = %+v", user)
	}
}

// TestServiceAPIAuditsFailures: a store failure is recorded as a failure.
func TestServiceAPIAuditsFailures(t *testing.T) {
	store := &fakeServiceStore{tenantErr: errors.New("db down")}
	audit := &fakeAuthAudit{}
	h := serviceServerWith(t, store, true, []string{"*"}, audit)

	callService(h, http.MethodPut, "/api/v2/service/tenants/acme", testServiceToken, `{}`)

	if !audit.has(auditServiceTenantEnsure, "failure") {
		t.Errorf("audit = %+v, want a %s failure", audit.events, auditServiceTenantEnsure)
	}
}

// TestLogSafeDropsLineBreaks locks that a tenant or subject from the request
// cannot start a new log line.
func TestLogSafeDropsLineBreaks(t *testing.T) {
	if got := logSafe("acme\r\nlevel=ERROR forged"); got != "acmelevel=ERROR forged" {
		t.Fatalf("logSafe = %q", got)
	}
}
