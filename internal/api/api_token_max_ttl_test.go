package api

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

// cappedTokenServer is tokenServer with auth.api_tokens.max_ttl set.
func cappedTokenServer(store *fakeAPITokens, maxTTL time.Duration) *gin.Engine {
	gin.SetMode(gin.TestMode)
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Auth: AuthDeps{
			Authenticator:  &fakeAuthn{user: deployerUser()},
			RateLimiter:    auth.NewRateLimiter(100, time.Minute),
			APITokenMaxTTL: maxTTL,
		},
		Stores: StoreDeps{
			Dags:      &fakeDagRepo{},
			DagRuns:   &fakeRunRepo{},
			Versions:  &fakeVersionRepo{created: true, change: rollbackChange()},
			APITokens: store,
		},
	})
}

// TestCreateTokenRespectsTheConfiguredMaximum: a lifetime above
// auth.api_tokens.max_ttl answers 400 and names the limit, the limit itself is
// accepted, and a create that asks for no lifetime gets the shorter of 90 days
// and the limit.
func TestCreateTokenRespectsTheConfiguredMaximum(t *testing.T) {
	const day = 24 * time.Hour
	store := &fakeAPITokens{}
	srv := cappedTokenServer(store, day)

	rec := authGet(srv, http.MethodPost, "/api/v2/apiTokens", `{"name":"ci","scope":"deploy","expires_in_seconds":86401}`)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "86400 (1 day, auth.api_tokens.max_ttl)") {
		t.Errorf("one second over the maximum = %d %s, want 400 naming the limit", rec.Code, rec.Body.String())
	}
	if len(store.created) != 0 {
		t.Fatal("a refused create reached the store")
	}

	if rec := authGet(srv, http.MethodPost, "/api/v2/apiTokens", `{"name":"ci-max","scope":"deploy","expires_in_seconds":86400}`); rec.Code != http.StatusCreated {
		t.Fatalf("exactly the maximum = %d %s, want 201", rec.Code, rec.Body.String())
	}
	if rec := authGet(srv, http.MethodPost, "/api/v2/apiTokens", `{"name":"ci-default","scope":"deploy"}`); rec.Code != http.StatusCreated {
		t.Fatalf("no lifetime = %d %s, want 201", rec.Code, rec.Body.String())
	}
	if len(store.created) != 2 {
		t.Fatalf("store got %d tokens, want 2", len(store.created))
	}
	for i, tok := range store.created {
		if d := time.Until(tok.ExpiresAt); d < day-time.Minute || d > day {
			t.Errorf("token %d expires in %v, want one day", i, d)
		}
	}
}

// TestCreateTokenAboveNinetyDaysNeedsALargerMaximum: the default maximum is
// 90 days, and a larger configured maximum lets a longer lifetime through
// while the default lifetime stays 90 days.
func TestCreateTokenAboveNinetyDaysNeedsALargerMaximum(t *testing.T) {
	const day = 24 * time.Hour
	over := `{"name":"ci","scope":"deploy","expires_in_seconds":7776001}`
	if rec := authGet(cappedTokenServer(&fakeAPITokens{}, 0), http.MethodPost, "/api/v2/apiTokens", over); rec.Code != http.StatusBadRequest {
		t.Errorf("90 days and one second with the default maximum = %d %s, want 400", rec.Code, rec.Body.String())
	}
	store := &fakeAPITokens{}
	srv := cappedTokenServer(store, 365*day)
	if rec := authGet(srv, http.MethodPost, "/api/v2/apiTokens", `{"name":"ci","scope":"deploy","expires_in_seconds":31536000}`); rec.Code != http.StatusCreated {
		t.Fatalf("365 days with a 365-day maximum = %d %s, want 201", rec.Code, rec.Body.String())
	}
	if rec := authGet(srv, http.MethodPost, "/api/v2/apiTokens", `{"name":"ci-default","scope":"deploy"}`); rec.Code != http.StatusCreated {
		t.Fatalf("no lifetime = %d %s, want 201", rec.Code, rec.Body.String())
	}
	if d := time.Until(store.created[1].ExpiresAt); d < 90*day-time.Minute || d > 90*day {
		t.Errorf("default lifetime under a 365-day maximum = %v, want 90 days", d)
	}
}

// TestHumanTTL: whole days read as days, anything else as a Go duration.
func TestHumanTTL(t *testing.T) {
	for d, want := range map[time.Duration]string{
		24 * time.Hour:   "1 day",
		48 * time.Hour:   "2 days",
		2160 * time.Hour: "90 days",
		36 * time.Hour:   "36h0m0s",
		time.Hour:        "1h0m0s",
	} {
		if got := humanTTL(d); got != want {
			t.Errorf("humanTTL(%v) = %q, want %q", d, got, want)
		}
	}
}
