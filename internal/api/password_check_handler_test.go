package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
)

// panickyAuthn panics on the password "panic" and refuses any other.
type panickyAuthn struct{}

func (panickyAuthn) IssueToken(_ context.Context, c auth.Credentials) (string, error) {
	if c.Password == "panic" {
		panic("password check failed")
	}
	return "", auth.ErrInvalidCredentials
}

func (panickyAuthn) Authenticate(context.Context, string) (*auth.User, error) {
	return nil, auth.ErrInvalidToken
}

func passwordCheckServer(authn auth.Authenticator, budget int) http.Handler {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Auth: AuthDeps{
			Authenticator: authn,
			RateLimiter:   auth.NewRateLimiter(budget, time.Minute),
			TokenTTLSecs:  3600,
		},
	})
}

// TestLoginReleasesTheCheckSlotOnPanic: a password check that panics gives its
// slot back, so after more panics than there are slots a sign-in still gets
// checked instead of waiting for a slot that never frees (#2681).
func TestLoginReleasesTheCheckSlotOnPanic(t *testing.T) {
	srv := passwordCheckServer(panickyAuthn{}, 1<<20)
	slots := cap(newPasswordCheckSlots())
	login := func(remote, password string) int {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/auth/token",
			strings.NewReader(`{"username":"admin@leoflow.local","password":"`+password+`"}`))
		req.Header.Set("Content-Type", "application/json")
		req.RemoteAddr = remote
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		return w.Code
	}
	for i := 0; i <= slots; i++ {
		login(fmt.Sprintf("203.0.113.%d:1", i%250), "panic")
	}
	if code := login("198.51.100.1:1", "wrong"); code != http.StatusUnauthorized {
		t.Fatalf("sign-in after %d panicking checks = %d, want 401", slots+1, code)
	}
}

// TestLoginBoundsConcurrentPasswordChecks: sign-ins from more addresses than
// there are slots run at most that many password checks at once (#2681).
func TestLoginBoundsConcurrentPasswordChecks(t *testing.T) {
	g := &gatedAuthn{release: make(chan struct{})}
	srv := passwordCheckServer(g, 1<<20)
	slots := cap(newPasswordCheckSlots())
	attempts := slots + 4
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			loginFrom(srv, fmt.Sprintf("[2001:db8:%x::1]:1", i), "wrong")
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for int(g.checks.Load()) < slots && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	// Give any check over the bound the time to start before counting.
	time.Sleep(100 * time.Millisecond)
	if n := int(g.checks.Load()); n != slots {
		t.Errorf("%d password checks running at once, want the %d slots", n, slots)
	}
	close(g.release)
	wg.Wait()
	if n := int(g.checks.Load()); n != attempts {
		t.Errorf("%d password checks ran in all, want %d", n, attempts)
	}
}

// TestLoginMalformedBodySpendsNothing: a body that does not parse is refused
// before the rate limit, so it does not spend the address's budget (#2681).
func TestLoginMalformedBodySpendsNothing(t *testing.T) {
	srv := passwordCheckServer(panickyAuthn{}, 1)
	for i := 0; i < 3; i++ {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/auth/token", strings.NewReader(`{`))
		req.Header.Set("Content-Type", "application/json")
		req.RemoteAddr = "203.0.113.9:1"
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("malformed body = %d, want 400", w.Code)
		}
	}
	if code := loginFrom(srv, "203.0.113.9:1", "wrong"); code != http.StatusUnauthorized {
		t.Fatalf("first real attempt after malformed bodies = %d, want 401", code)
	}
}
