package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/reqlimit"
)

// limitTenantAuthn signs a bearer "tenant/anything" in as a user of tenant.
type limitTenantAuthn struct{ *fakeAuthn }

func (limitTenantAuthn) Authenticate(_ context.Context, token string) (*auth.User, error) {
	if strings.HasPrefix(token, "junk") {
		return nil, auth.ErrInvalidToken
	}
	tenant, _, _ := strings.Cut(token, "/")
	return &auth.User{ID: "u-" + tenant, TenantID: tenant, Roles: []string{"admin"}}, nil
}

type limitRecorder struct{ got []string }

func (r *limitRecorder) RecordRequestLimited(tenant, limit string) {
	r.got = append(r.got, tenant+"/"+limit)
}

func limitedServer(l RequestLimits) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}, RequestLimits: l},
		Auth: AuthDeps{
			Authenticator: limitTenantAuthn{&fakeAuthn{}},
			RateLimiter:   auth.NewRateLimiter(1000, time.Minute),
		},
	})
}

func bearerDo(srv *gin.Engine, method, path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, http.NoBody)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// slow is a budget that refills a token every 1000 s: its burst is the budget.
func slow(burst int) reqlimit.Budget { return reqlimit.Budget{Rate: 0.001, Burst: burst} }

func TestRequestLimitsPerTenant(t *testing.T) {
	rec := &limitRecorder{}
	srv := limitedServer(RequestLimits{Limiter: reqlimit.NewLocal(1), PerTenant: slow(3), Recorder: rec})
	for i := range 3 {
		if got := bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/"+strconv.Itoa(i)).Code; got != http.StatusOK {
			t.Fatalf("request %d = %d, want 200 within the budget", i+1, got)
		}
	}
	over := bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/other-token")
	if over.Code != http.StatusTooManyRequests {
		t.Fatalf("over the tenant budget = %d, want 429 whatever the token", over.Code)
	}
	if ra, err := strconv.Atoi(over.Header().Get("Retry-After")); err != nil || ra < 900 {
		t.Errorf("Retry-After = %q, want about 1000 s", over.Header().Get("Retry-After"))
	}
	if got := bearerDo(srv, http.MethodGet, "/api/v2/version", "globex/x").Code; got != http.StatusOK {
		t.Errorf("another tenant = %d, want 200", got)
	}
	if got := bearerDo(srv, http.MethodGet, "/healthz", "acme/x").Code; got == http.StatusTooManyRequests {
		t.Error("/healthz must not spend the budget")
	}
	if got := bearerDo(srv, http.MethodGet, "/api/v2/auth/login", "acme/x").Code; got == http.StatusTooManyRequests {
		t.Error("sign-in routes have their own limits")
	}
	if len(rec.got) != 1 || rec.got[0] != "acme/per_tenant" {
		t.Errorf("recorded %v, want one acme/per_tenant", rec.got)
	}
}

func TestRequestLimitsPerToken(t *testing.T) {
	srv := limitedServer(RequestLimits{Limiter: reqlimit.NewLocal(1), PerToken: slow(2)})
	for range 2 {
		bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/one")
	}
	if got := bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/one").Code; got != http.StatusTooManyRequests {
		t.Fatalf("third request of one token = %d, want 429", got)
	}
	if got := bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/two").Code; got != http.StatusOK {
		t.Errorf("another token of the tenant = %d, want 200", got)
	}
}

func TestRequestLimitsWritesHaveTheirOwnBudget(t *testing.T) {
	srv := limitedServer(RequestLimits{Limiter: reqlimit.NewLocal(1), Writes: slow(1)})
	if got := bearerDo(srv, http.MethodPost, "/api/v2/version", "acme/x").Code; got == http.StatusTooManyRequests {
		t.Fatal("the first write was refused")
	}
	if got := bearerDo(srv, http.MethodPost, "/api/v2/version", "acme/x").Code; got != http.StatusTooManyRequests {
		t.Fatalf("second write = %d, want 429", got)
	}
	if got := bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/x").Code; got != http.StatusOK {
		t.Errorf("a read after the write budget ran out = %d, want 200", got)
	}
}

func TestRequestLimitsOffAddNothing(t *testing.T) {
	srv := limitedServer(RequestLimits{Limiter: reqlimit.NewLocal(1)})
	for range 50 {
		if got := bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/x").Code; got != http.StatusOK {
			t.Fatalf("with no budget a request got %d", got)
		}
	}
}

func TestRetryAfterSecondsRoundsUp(t *testing.T) {
	for d, want := range map[time.Duration]int{0: 1, time.Millisecond: 1, 1500 * time.Millisecond: 2, 3 * time.Second: 3} {
		if got := retryAfterSeconds(d); got != want {
			t.Errorf("retryAfterSeconds(%s) = %d, want %d", d, got, want)
		}
	}
}

// TestRequestLimitsPerTokenKeysTheCredentialThatSignedIn pins that a client
// cannot dodge its credential's budget by sending a fresh junk bearer next
// to a valid session cookie: only the credential that authenticated counts.
func TestRequestLimitsPerTokenKeysTheCredentialThatSignedIn(t *testing.T) {
	srv := limitedServer(RequestLimits{Limiter: reqlimit.NewLocal(1), PerToken: slow(2)})
	got429 := false
	for i := range 6 {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v2/version", http.NoBody)
		req.Header.Set("Authorization", "Bearer junk"+strconv.Itoa(i))
		req.AddCookie(&http.Cookie{Name: "_token", Value: "acme/session"})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code == http.StatusTooManyRequests {
			got429 = true
		}
	}
	if !got429 {
		t.Error("rotating junk bearers next to one session escaped the per-credential budget")
	}
}

func TestRequestLimitsSpareTheHealthRoutes(t *testing.T) {
	srv := limitedServer(RequestLimits{Limiter: reqlimit.NewLocal(1), PerTenant: slow(1)})
	bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/x")
	if got := bearerDo(srv, http.MethodGet, "/api/v2/version", "acme/x").Code; got != http.StatusTooManyRequests {
		t.Fatalf("over the budget = %d, want 429", got)
	}
	for _, p := range []string{"/api/v2/monitor/health", "/healthz", "/readyz"} {
		if got := bearerDo(srv, http.MethodGet, p, "acme/x").Code; got == http.StatusTooManyRequests {
			t.Errorf("%s = 429 for a tenant over its budget", p)
		}
	}
	if !limitedPath("/ui/grid/ti_summaries/x") || limitedPath("/api/v2/auth/token/renew") || limitedPath("/static/app.js") {
		t.Error("limitedPath scope changed")
	}
}
