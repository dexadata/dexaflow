package serverapp

import (
	"context"
	"errors"
	"testing"
	"time"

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
