package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
)

// gatedAuthn refuses every password, but only once release is closed, and
// counts the checks that started.
type gatedAuthn struct {
	release chan struct{}
	checks  atomic.Int32
}

func (g *gatedAuthn) IssueToken(context.Context, auth.Credentials) (string, error) {
	g.checks.Add(1)
	<-g.release
	return "", auth.ErrInvalidCredentials
}

func (g *gatedAuthn) Authenticate(context.Context, string) (*auth.User, error) {
	return nil, auth.ErrInvalidToken
}

func loginFrom(srv http.Handler, remote, password string) int {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/auth/token",
		strings.NewReader(`{"username":"admin@leoflow.local","password":"`+password+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = remote
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return w.Code
}

// TestLoginConcurrentFailuresStayWithinTheBudget: N bad logins sent at once
// from one address reach the password check at most budget times; the rest
// are refused with 429 before any hashing (#2681).
func TestLoginConcurrentFailuresStayWithinTheBudget(t *testing.T) {
	const budget, attempts = 3, 12
	g := &gatedAuthn{release: make(chan struct{})}
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Auth: AuthDeps{
			Authenticator: g,
			RateLimiter:   auth.NewRateLimiter(budget, time.Minute),
			TokenTTLSecs:  3600,
		},
	})
	codes := make(chan int, attempts)
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes <- loginFrom(srv, "203.0.113.7:1234", "wrong")
		}()
	}
	// The attempts over the budget answer without waiting on the gate.
	deadline := time.After(10 * time.Second)
	for refused := 0; refused < attempts-budget; {
		select {
		case code := <-codes:
			if code != http.StatusTooManyRequests {
				t.Fatalf("an attempt returned %d before the gate opened, want 429", code)
			}
			refused++
		case <-deadline:
			t.Fatalf("only %d of %d attempts over the budget were refused up front; %d reached the password check",
				refused, attempts-budget, g.checks.Load())
		}
	}
	close(g.release)
	wg.Wait()
	close(codes)
	for code := range codes {
		if code != http.StatusUnauthorized {
			t.Errorf("a checked attempt returned %d, want 401", code)
		}
	}
	if n := g.checks.Load(); n != budget {
		t.Fatalf("%d password checks ran, want the budget of %d", n, budget)
	}
}

// TestLoginBudgetIsPerIPv6Slash64: addresses in one IPv6 /64 share one
// budget, so rotating within it buys no fresh attempts; another /64 has its
// own (#2681).
func TestLoginBudgetIsPerIPv6Slash64(t *testing.T) {
	srv := rateLimitedServer(2)
	for _, remote := range []string{"[2001:db8:1:2::1]:1000", "[2001:db8:1:2::2]:1000"} {
		if code := loginFrom(srv, remote, "wrong"); code != http.StatusUnauthorized {
			t.Fatalf("failure from %s = %d, want 401", remote, code)
		}
	}
	if code := loginFrom(srv, "[2001:db8:1:2:ffff::9]:1000", "right"); code != http.StatusTooManyRequests {
		t.Fatalf("a third address in the same /64 = %d, want 429: the /64 shares one budget", code)
	}
	if code := loginFrom(srv, "[2001:db8:1:3::1]:1000", "right"); code != http.StatusOK {
		t.Fatalf("an address in another /64 = %d, want 200", code)
	}
}
