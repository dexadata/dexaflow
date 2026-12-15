package serverapp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
)

// noUsers is a user store with no user in it.
type noUsers struct{}

func (noUsers) FindUserByLogin(context.Context, string, string) (found *auth.User, passwordHash string, err error) {
	return nil, "", auth.ErrUserNotFound
}

func (noUsers) FindUserByID(context.Context, string) (found *auth.User, active bool, err error) {
	return nil, false, auth.ErrUserNotFound
}

// TestServerTrustsTheDevTokenOnlyInLite: the authenticator a server builds
// trusts a dev-subject token with no user row only when it runs as Lite; the
// cluster edition and a server with no edition refuse it.
func TestServerTrustsTheDevTokenOnlyInLite(t *testing.T) {
	const secret = "jwt-authenticator-test-secret-0123456789"
	tok, err := auth.MintUserToken(secret, time.Hour, auth.User{ID: auth.DevTokenSubject, TenantID: "acme", Roles: []string{"admin"}})
	if err != nil {
		t.Fatal(err)
	}
	for edition, trusted := range map[string]bool{config.EditionLite: true, config.EditionCluster: false, "": false} {
		cfg := &config.ServerConfig{}
		cfg.UI.Edition = edition
		cfg.Auth.JWT.Secret = secret
		cfg.Auth.JWT.TokenTTLSeconds = 900
		_, err := newJWTAuthenticator(cfg, noUsers{}).Authenticate(context.Background(), tok)
		if trusted && err != nil {
			t.Errorf("edition %q: Lite's own dev token must be trusted, got %v", edition, err)
		}
		if !trusted && !errors.Is(err, auth.ErrInvalidToken) {
			t.Errorf("edition %q: a dev token with no user row must be refused, got %v", edition, err)
		}
	}
}

// oneUser is a user store holding one active user with password "pw".
type oneUser struct{ hash string }

func (s oneUser) FindUserByLogin(context.Context, string, string) (found *auth.User, passwordHash string, err error) {
	return &auth.User{ID: "u1", TenantID: "acme", Roles: []string{"viewer"}}, s.hash, nil
}

func (oneUser) FindUserByID(context.Context, string) (found *auth.User, active bool, err error) {
	return &auth.User{ID: "u1", TenantID: "acme", Roles: []string{"viewer"}}, true, nil
}

// TestServerSessionsLiveTheConfiguredTTL: a sign-in on the authenticator the
// server builds expires auth.jwt.token_ttl_seconds later.
func TestServerSessionsLiveTheConfiguredTTL(t *testing.T) {
	hash, err := auth.HashPassword("pw")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.ServerConfig{}
	cfg.UI.Edition = config.EditionCluster
	cfg.Auth.JWT.Secret = "jwt-authenticator-test-secret-0123456789"
	cfg.Auth.JWT.TokenTTLSeconds = 900
	before := time.Now()
	tok, err := newJWTAuthenticator(cfg, oneUser{hash: hash}).IssueToken(context.Background(), auth.Credentials{Tenant: "acme", Username: "u", Password: "pw"})
	if err != nil {
		t.Fatal(err)
	}
	var claims jwt.RegisteredClaims
	if _, _, err := jwt.NewParser().ParseUnverified(tok, &claims); err != nil {
		t.Fatal(err)
	}
	if claims.IssuedAt == nil || claims.IssuedAt.Before(before.Truncate(time.Second)) {
		t.Fatalf("token iat = %v, want at or after the sign-in", claims.IssuedAt)
	}
	if got := claims.ExpiresAt.Sub(claims.IssuedAt.Time); got != 900*time.Second {
		t.Errorf("session lives %v, want 15m", got)
	}
}
