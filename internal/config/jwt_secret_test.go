package config

import (
	"strings"
	"testing"
)

// testJWTSecret is long enough for the cluster edition's minimum.
const testJWTSecret = "test-jwt-secret-0123456789abcdef0123"

// TestClusterRefusesWeakJWTSecret: the cluster edition refuses a short JWT
// secret and the example secrets from the repository; Lite and a server with
// no edition keep accepting them.
func TestClusterRefusesWeakJWTSecret(t *testing.T) {
	for _, tc := range []struct {
		name, edition, secret, wantErr string
	}{
		{"cluster short", EditionCluster, "e2e-secret", "at least 32"},
		{"pro alias short", EditionProAlias, "x", "at least 32"},
		{"cluster example", EditionCluster, "dev-insecure-jwt-secret-change-me", "example value"},
		{"cluster strong", EditionCluster, testJWTSecret, ""},
		{"lite short", EditionLite, "e2e-secret", ""},
		{"no edition example", "", "dev-secret-change-me", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := ServerConfig{}
			c.UI.Edition = tc.edition
			c.Auth.JWT.Secret = tc.secret
			err := c.validateJWTSecretStrength()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("want accepted, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want an error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
