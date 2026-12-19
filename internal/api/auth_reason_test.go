package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"

	"github.com/dexadata/dexaflow/internal/auth"
)

// refusingAuthn authenticates "good" and refuses every other token with the
// error refusals names for it.
type refusingAuthn struct{}

var refusals = map[string]error{
	"expired":  errors.Join(auth.ErrInvalidToken, jwt.ErrTokenExpired),
	"inactive": errors.Join(auth.ErrInvalidToken, auth.ErrUserInactive),
	"deleted":  errors.Join(auth.ErrInvalidToken, auth.ErrUserNotFound),
	"revoked":  errors.Join(auth.ErrInvalidToken, auth.ErrSessionRevoked),
	"garbage":  auth.ErrInvalidToken,
}

func (refusingAuthn) IssueToken(context.Context, auth.Credentials) (string, error) { return "", nil }
func (refusingAuthn) Authenticate(_ context.Context, token string) (*auth.User, error) {
	switch token {
	case "good":
		return &auth.User{ID: "u1", TenantID: "default", Roles: []string{"viewer"}}, nil
	case "scoped":
		return &auth.User{ID: "u2", TenantID: "default", Scoped: true, Permissions: []auth.Permission{{Action: "write", Resource: "dag"}}}, nil
	}
	if err, ok := refusals[token]; ok {
		return nil, err
	}
	return nil, auth.ErrInvalidToken
}

// reasonServer is the middleware stack of a protected route, logging JSON to
// buf.
func reasonServer(buf *bytes.Buffer) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequestID(), StructuredLogger(slog.New(slog.NewJSONHandler(buf, nil))), JWTAuth(refusingAuthn{}))
	r.GET("/api/v2/dags", RequirePermission("write", "dag"), func(c *gin.Context) { c.Status(http.StatusOK) })
	r.PATCH("/api/v2/dags", RequireScopedPermission("write", "dag", auth.ScopeRun), func(c *gin.Context) { c.Status(http.StatusOK) })
	return r
}

// TestRefusalsLogTheirReason (#655): every refusal on the request path logs
// a machine-readable auth_reason beside the request id, while the client
// hears the same generic answer it always did, carrying the request id it
// can report.
func TestRefusalsLogTheirReason(t *testing.T) {
	cases := []struct {
		name, method, token, reason, detail string
		status                              int
	}{
		{"no token", http.MethodGet, "", reasonMissingCredentials, "missing bearer token", http.StatusUnauthorized},
		{"expired", http.MethodGet, "expired", reasonTokenExpired, "invalid token", http.StatusUnauthorized},
		{"inactive user", http.MethodGet, "inactive", reasonTokenUserInactive, "invalid token", http.StatusUnauthorized},
		{"deleted user", http.MethodGet, "deleted", reasonTokenUserNotFound, "invalid token", http.StatusUnauthorized},
		{"revoked session", http.MethodGet, "revoked", reasonTokenSessionRevoked, "invalid token", http.StatusUnauthorized},
		{"bad token", http.MethodGet, "garbage", reasonTokenInvalid, "invalid token", http.StatusUnauthorized},
		{"missing permission", http.MethodGet, "good", reasonMissingPermission, "missing permission write:dag", http.StatusForbidden},
		{"missing scope", http.MethodPatch, "scoped", reasonMissingScope, "missing scope " + auth.ScopeRun, http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			req := httptest.NewRequestWithContext(context.Background(), tc.method, "/api/v2/dags", http.NoBody)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			reasonServer(&buf).ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			var p Problem
			if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
				t.Fatalf("body %q: %v", rec.Body.String(), err)
			}
			id := rec.Header().Get(headerRequestID)
			if p.Detail != tc.detail || p.RequestID == "" || p.RequestID != id {
				t.Errorf("problem = %+v, want detail %q and request id %q", p, tc.detail, id)
			}
			var line map[string]any
			if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
				t.Fatalf("log %q: %v", buf.String(), err)
			}
			if line["auth_reason"] != tc.reason || line["request_id"] != id {
				t.Errorf("log = %v, want auth_reason %q and request_id %q", line, tc.reason, id)
			}
			if strings.Contains(rec.Body.String(), tc.reason) && tc.reason != reasonTokenInvalid {
				t.Errorf("the client was told the reason %q: %s", tc.reason, rec.Body.String())
			}
		})
	}
}

// TestInboundRequestIDMustBeSafe (#655): an inbound X-Request-Id is kept only
// when it has the shape of an id, since it is echoed in responses, logs and
// the sign-in page.
func TestInboundRequestIDMustBeSafe(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequestID())
	r.GET("/x", func(c *gin.Context) { c.Status(http.StatusOK) })
	for in, keep := range map[string]bool{
		"trace-1.2:abc_D":        true,
		"<script>":               false,
		"call 555 0100 for help": false,
		strings.Repeat("a", 129): false,
	} {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/x", http.NoBody)
		req.Header.Set(headerRequestID, in)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		got := rec.Header().Get(headerRequestID)
		if (got == in) != keep || got == "" {
			t.Errorf("inbound %q: echoed %q, want kept %v", in, got, keep)
		}
	}
}

// TestPasswordLoginRecordsTheReason (#655): a refused password sign-in tells
// the client "invalid credentials" whatever the cause, and records the cause
// and the request id in the audit row and the log.
func TestPasswordLoginRecordsTheReason(t *testing.T) {
	for _, reason := range []string{auth.LoginUnknownUser, auth.LoginUserInactive, auth.LoginNoPassword, auth.LoginWrongPassword} {
		t.Run(reason, func(t *testing.T) {
			var buf bytes.Buffer
			audit := &fakeAuthAudit{}
			srv := newTestServer(Dependencies{
				Observability: ObservabilityDeps{Logger: slog.New(slog.NewJSONHandler(&buf, nil))},
				Auth: AuthDeps{
					Authenticator: refusingLogin{reason: reason},
					RateLimiter:   auth.NewRateLimiter(100, time.Minute),
					TokenTTLSecs:  3600,
					AuthAudit:     audit,
				},
			})
			rec := do(srv, http.MethodPost, "/auth/token", `{"username":"someone@example.com","password":"x"}`)
			if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), `"invalid credentials"`) || strings.Contains(rec.Body.String(), reason) {
				t.Fatalf("answer = %d %s, want a generic 401", rec.Code, rec.Body.String())
			}
			id := rec.Header().Get(headerRequestID)
			audit.mu.Lock()
			events := append([]authEvent(nil), audit.events...)
			audit.mu.Unlock()
			if len(events) != 1 || events[0].outcome != "bad_credentials" || events[0].extra["reason"] != reason || events[0].extra["request_id"] != id {
				t.Errorf("audit = %+v, want one bad_credentials row with reason %q and request id %q", events, reason, id)
			}
			if !strings.Contains(buf.String(), `"auth_reason":"`+reason+`"`) {
				t.Errorf("log does not carry auth_reason %q:\n%s", reason, buf.String())
			}
		})
	}
}

// refusingLogin refuses every password sign-in with reason.
type refusingLogin struct{ reason string }

func (r refusingLogin) IssueToken(context.Context, auth.Credentials) (string, error) {
	return "", auth.RefuseLogin(r.reason)
}

func (refusingLogin) Authenticate(context.Context, string) (*auth.User, error) {
	return nil, auth.ErrInvalidToken
}

// TestSSORefusalPageShowsTheReference (#655): the sign-in page a refused
// single sign-on lands on shows the request id it carries, and nothing that
// is not shaped like one.
func TestSSORefusalPageShowsTheReference(t *testing.T) {
	page := func(query string, sso bool) string {
		gin.SetMode(gin.TestMode)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v2/auth/login?"+query, http.NoBody)
		return ssoReference(c, sso)
	}
	if got := page("sso_error=1&ref=abc123", true); got != "abc123" {
		t.Errorf("reference = %q, want abc123", got)
	}
	for _, q := range []string{"ref=abc123", "sso_error=1&ref=%3Cb%3Ehi", "sso_error=1"} {
		if got := page(q, true); got != "" {
			t.Errorf("%s: reference = %q, want none", q, got)
		}
	}
	if got := page("sso_error=1&ref=abc123", false); got != "" {
		t.Errorf("without sso: reference = %q, want none", got)
	}
	if got := withSSOReference("http://127.0.0.1:5000/cb?error=access_denied", "abc"); strings.Contains(got, "ref=") {
		t.Errorf("a CLI loopback target got the reference: %q", got)
	}
}

// TestTokenRefusalReasons (#655): each cause an authenticator joins to
// ErrInvalidToken maps to its own reason, API tokens included.
func TestTokenRefusalReasons(t *testing.T) {
	for err, want := range map[error]string{
		errors.Join(auth.ErrInvalidToken, auth.ErrAPITokenNotFound):       reasonAPITokenUnknown,
		errors.Join(auth.ErrInvalidToken, auth.ErrAPITokenRevoked):        reasonAPITokenRevoked,
		errors.Join(auth.ErrInvalidToken, auth.ErrAPITokenExpired):        reasonAPITokenExpired,
		errors.Join(auth.ErrInvalidToken, auth.ErrAPITokenTenantMismatch): reasonAPITokenTenant,
		errors.Join(auth.ErrInvalidToken, auth.ErrTenantlessToken):        reasonTokenTenantless,
		errors.Join(auth.ErrInvalidToken, jwt.ErrTokenExpired):            reasonTokenExpired,
		errors.Join(auth.ErrInvalidToken, auth.ErrUserInactive):           reasonTokenUserInactive,
		auth.ErrInvalidToken: reasonTokenInvalid,
		nil:                  reasonTokenInvalid,
	} {
		if got := tokenRefusalReason(err); got != want {
			t.Errorf("%v: reason = %q, want %q", err, got, want)
		}
	}
}
