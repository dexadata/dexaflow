package api

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

// credAuthn issues a token only for password "right"; anything else is invalid
// credentials. It lets the rate-limit tests distinguish a successful login from
// a failed one (fakeAuthn ignores the password).
type credAuthn struct{}

func (credAuthn) IssueToken(_ context.Context, c auth.Credentials) (string, error) {
	if c.Password == "right" {
		return "jwt", nil
	}
	return "", auth.ErrInvalidCredentials
}

func (credAuthn) Authenticate(context.Context, string) (*auth.User, error) {
	return &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}, nil
}

func rateLimitedServer(limit int) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{
			Logger: discardLogger(),
		},
		Server: ServerDeps{
			CORSOrigins: []string{"*"},
		},
		Auth: AuthDeps{
			Authenticator: credAuthn{},
			RateLimiter:   auth.NewRateLimiter(limit, time.Minute),
			TokenTTLSecs:  3600,
		},
	})
}

func TestLoginRateLimitCountsOnlyFailures(t *testing.T) {
	good := `{"username":"admin@leoflow.local","password":"right"}`
	bad := `{"username":"admin@leoflow.local","password":"wrong"}`

	t.Run("successful logins never consume the budget", func(t *testing.T) {
		srv := rateLimitedServer(2) // tiny budget; successes must still all pass
		for i := 0; i < 6; i++ {
			if code := do(srv, http.MethodPost, "/auth/token", good).Code; code != http.StatusOK {
				t.Fatalf("successful login %d = %d, want 200 (a success must not count)", i, code)
			}
		}
	})

	t.Run("mistype a few times then get it right is NOT locked", func(t *testing.T) {
		srv := rateLimitedServer(3)
		for i := 0; i < 2; i++ {
			if code := do(srv, http.MethodPost, "/auth/token", bad).Code; code != http.StatusUnauthorized {
				t.Fatalf("wrong attempt %d = %d, want 401", i, code)
			}
		}
		if code := do(srv, http.MethodPost, "/auth/token", good).Code; code != http.StatusOK {
			t.Fatalf("correct password after mistypes = %d, want 200 (must not be locked)", code)
		}
	})

	t.Run("repeated failures still lock (anti-brute-force intact)", func(t *testing.T) {
		srv := rateLimitedServer(3)
		for i := 0; i < 3; i++ {
			do(srv, http.MethodPost, "/auth/token", bad)
		}
		rec := do(srv, http.MethodPost, "/auth/token", good)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("after exhausting the budget with failures, login = %d, want 429", rec.Code)
		}
		// The refusal says how long to wait (#2726): the rest of the window.
		if ra, err := strconv.Atoi(rec.Header().Get("Retry-After")); err != nil || ra < 1 || ra > 60 {
			t.Errorf("Retry-After = %q, want whole seconds in 1..60", rec.Header().Get("Retry-After"))
		}
	})
}
