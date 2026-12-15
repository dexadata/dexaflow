package cli

import (
	"testing"
)

// isLowerHex reports whether r is a lowercase hex digit (0-9, a-f). Used in the
// secret-shape assertion below; extracted so the loop body is a single positive
// predicate (staticcheck QF1001).
func isLowerHex(r rune) bool {
	return (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')
}

// TestGenerateJWTSecretLengthAndHex: the secret is 32 random bytes hex-encoded
// (64 chars, all lowercase hex), and each call returns a new value — so
// `dexaflow setup` rotates it on every fresh install (#121).
func TestGenerateJWTSecretLengthAndHex(t *testing.T) {
	t.Parallel()
	a, err := generateJWTSecret()
	if err != nil {
		t.Fatalf("generateJWTSecret err = %v", err)
	}
	if len(a) != 64 {
		t.Errorf("secret length = %d, want 64 hex chars (32 bytes)", len(a))
	}
	for _, r := range a {
		if !isLowerHex(r) {
			t.Errorf("secret %q must be lowercase hex; bad rune %q", a, r)
			break
		}
	}
	b, _ := generateJWTSecret()
	if a == b {
		t.Errorf("two calls must produce different secrets (rotation property), got %q twice", a)
	}
}

// TestResolveLiteJWTSecretPrefersConfig: a configured per-install secret is
// returned verbatim — it is what makes a reinstall invalidate prior tokens.
func TestResolveLiteJWTSecretPrefersConfig(t *testing.T) {
	t.Parallel()
	got := resolveLiteJWTSecret("install-X-secret")
	if got != "install-X-secret" {
		t.Errorf("resolveLiteJWTSecret with a configured secret must return it, got %q", got)
	}
}

// TestResolveLiteJWTSecretLegacyFallback: an empty config (legacy install with
// no `jwt_secret` field) signs with a random secret made once for the run, the
// same on every call, and never the constant printed in the repository.
func TestResolveLiteJWTSecretLegacyFallback(t *testing.T) {
	t.Parallel()
	got := resolveLiteJWTSecret("")
	if got == devJWTSecret || len(got) < 32 {
		t.Errorf("empty config must sign with a random secret, got %q", got)
	}
	if again := resolveLiteJWTSecret(""); again != got {
		t.Errorf("the run's secret changed between calls: %q then %q", got, again)
	}
}
