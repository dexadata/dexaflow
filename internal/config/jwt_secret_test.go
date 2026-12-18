package config

import (
	"strings"
	"testing"
)

// testJWTSecret is long enough for the cluster edition's minimum.
const testJWTSecret = "test-jwt-secret-0123456789abcdef0123" // gitleaks:allow: test fixture, not a credential

// TestClusterRefusesWeakJWTSecret: every server that is not Lite refuses a
// short JWT secret and the example secrets from the repository; a local Lite
// keeps accepting them.
func TestClusterRefusesWeakJWTSecret(t *testing.T) {
	for _, tc := range []struct {
		name, edition, secret, wantErr string
	}{
		{"cluster short", EditionCluster, "e2e-secret", "at least 32"},
		{"pro alias short", EditionProAlias, "x", "at least 32"},
		{"cluster example", EditionCluster, "dev-insecure-jwt-secret-change-me", "example value"},
		{"cluster strong", EditionCluster, testJWTSecret, ""},
		{"cluster exactly 32 bytes", EditionCluster, strings.Repeat("k", 32), ""},
		{"cluster 31 bytes", EditionCluster, strings.Repeat("k", 31), "is 31 bytes"},
		{"lite short", EditionLite, "e2e-secret", ""},
		{"local lite example", EditionLite, "dev-insecure-jwt-secret-change-me", ""},
		{"no edition short", "", "e2e-secret", "at least 32"},
		{"no edition example", "", "dev-secret-change-me", "example value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := ServerConfig{}
			c.Server.HTTPAddr = "127.0.0.1:8088"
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

// TestExposedLiteRefusesTheExampleJWTSecret: a Lite server reachable from
// other machines refuses the example secret an install without its own one
// falls back to, since anyone could sign a token for it, and a short secret.
func TestExposedLiteRefusesTheExampleJWTSecret(t *testing.T) {
	c := ServerConfig{}
	c.UI.Edition = EditionLite
	c.Server.HTTPAddr = "0.0.0.0:8088"
	c.Auth.JWT.Secret = "dev-insecure-jwt-secret-change-me"
	if err := c.validateJWTSecretStrength(); err == nil || !strings.Contains(err.Error(), "example value") {
		t.Fatalf("an exposed Lite server must refuse the example secret, got %v", err)
	}
	c.Auth.JWT.Secret = "e2e-secret"
	if err := c.validateJWTSecretStrength(); err == nil || !strings.Contains(err.Error(), "at least 32") {
		t.Fatalf("an exposed Lite server must refuse a short secret (#2723), got %v", err)
	}
	c.Auth.JWT.Secret = testJWTSecret
	if err := c.validateJWTSecretStrength(); err != nil {
		t.Fatalf("an exposed Lite server keeps a strong secret, got %v", err)
	}
}

// TestValidateRefusesAWeakJWTSecret: Validate itself runs the check, so a
// server cannot boot on a short secret whatever loads its configuration.
func TestValidateRefusesAWeakJWTSecret(t *testing.T) {
	for _, edition := range []string{EditionCluster, ""} {
		t.Setenv("DEXAFLOW_AUTH_JWT_SECRET", strings.Repeat("k", 31))
		t.Setenv("DEXAFLOW_UI_EDITION", edition)
		c, err := LoadServer("", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "at least 32") {
			t.Errorf("edition %q with a 31-byte secret: Validate = %v, want refused", edition, err)
		}
	}
}

// TestPreviousJWTSecretsMeetTheSameStrength: a previous secret still verifies
// tokens during a rotation, so it is held to the rules of the current one, and
// the error names the entry.
func TestPreviousJWTSecretsMeetTheSameStrength(t *testing.T) {
	for _, tc := range []struct {
		name, edition, addr string
		prev                []string
		wantErr             string
	}{
		{"cluster strong previous", EditionCluster, "0.0.0.0:8088", []string{strings.Repeat("p", 32)}, ""},
		{"cluster short previous", EditionCluster, "0.0.0.0:8088", []string{strings.Repeat("p", 32), "old-secret"}, "auth.jwt.previous_secrets[1] is 10 bytes"},
		{"cluster example previous", EditionCluster, "0.0.0.0:8088", []string{"dev-secret-change-me"}, "auth.jwt.previous_secrets[0] is an example value"},
		{"no edition short previous", "", "127.0.0.1:8088", []string{strings.Repeat("p", 31)}, "previous_secrets[0] is 31 bytes"},
		{"local lite short previous", EditionLite, "127.0.0.1:8088", []string{"old"}, ""},
		{"local lite example previous", EditionLite, "127.0.0.1:8088", []string{"dev-secret-change-me"}, ""},
		{"exposed lite example previous", EditionLite, "0.0.0.0:8088", []string{"dev-secret-change-me"}, "previous_secrets[0] is an example value"},
		{"exposed lite short previous", EditionLite, "0.0.0.0:8088", []string{"old"}, "previous_secrets[0] is 3 bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := ServerConfig{}
			c.Server.HTTPAddr = tc.addr
			c.UI.Edition = tc.edition
			c.Auth.JWT.Secret = testJWTSecret
			c.Auth.JWT.PreviousSecrets = tc.prev
			err := c.validateJWTSecretStrength()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("want accepted, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}
