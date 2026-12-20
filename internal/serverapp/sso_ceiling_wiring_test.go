package serverapp

import (
	"context"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
)

// TestServerAuthenticatorAppliesTheSSOCeiling locks the wiring of #2687: the
// server's authenticator bounds the renewal of a single sign-on session by
// auth.jwt.sso_max_lifetime_seconds, and leaves a password session of the
// same age to auth.jwt.max_lifetime_seconds.
func TestServerAuthenticatorAppliesTheSSOCeiling(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Auth.JWT.Secret = "test-secret-test-secret-test-secret"
	cfg.Auth.JWT.TokenTTLSeconds = 3600
	cfg.Auth.JWT.SSOMaxLifetimeSeconds = 1
	authn := newJWTAuthenticator(cfg, nil)
	user := auth.User{ID: "u1", TenantID: "default"}
	sso, err := auth.MintSSOUserToken(cfg.Auth.JWT.Secret, time.Hour, user)
	if err != nil {
		t.Fatal(err)
	}
	password, err := auth.MintUserToken(cfg.Auth.JWT.Secret, time.Hour, user)
	if err != nil {
		t.Fatal(err)
	}
	// JWT times have whole seconds: wait until the origin is surely more
	// than one second old.
	time.Sleep(2100 * time.Millisecond)
	if _, ok, rerr := authn.RenewUserToken(context.Background(), sso, time.Hour, 24*time.Hour); rerr != nil || ok {
		t.Errorf("SSO session past its ceiling: ok %v, err %v; want refused", ok, rerr)
	}
	if _, ok, rerr := authn.RenewUserToken(context.Background(), password, time.Hour, 24*time.Hour); rerr != nil || !ok {
		t.Errorf("password session: ok %v, err %v; want renewed", ok, rerr)
	}
}
