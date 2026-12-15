package config

import (
	"strings"
	"testing"
)

// TestJWTPreviousSecretsBindAndValidate (#2689): the comma-separated env var
// binds to the list, and the list refuses blank entries, padded entries, the
// current secret and more than four entries.
func TestJWTPreviousSecretsBindAndValidate(t *testing.T) {
	current := strings.Repeat("x", 40)
	old1, old2 := strings.Repeat("a", 40), strings.Repeat("b", 40)
	t.Setenv("DEXAFLOW_AUTH_JWT_SECRET", current)
	t.Setenv("DEXAFLOW_AUTH_JWT_PREVIOUS_SECRETS", old1+","+old2)
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Auth.JWT.PreviousSecrets; len(got) != 2 || got[0] != old1 || got[1] != old2 {
		t.Fatalf("PreviousSecrets = %q, want the two secrets", got)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("two previous secrets: %v", err)
	}

	cases := map[string][]string{
		"blank":           {old1, " "},
		"padded":          {old1 + " "},
		"current":         {current},
		"five":            {old1, old2, "c" + old1, "d" + old1, "e" + old1},
		"empty in middle": {old1, "", old2},
	}
	for name, prev := range cases {
		bad := validServerConfig(t)
		bad.Auth.JWT.PreviousSecrets = prev
		if err := bad.Validate(); err == nil || !strings.Contains(err.Error(), "auth.jwt.previous_secrets") {
			t.Errorf("%s: Validate = %v, want an auth.jwt.previous_secrets error", name, err)
		}
	}
	c = validServerConfig(t)
	c.Auth.JWT.PreviousSecrets = []string{old1, old2, "c" + old1, "d" + old1}
	if err := c.Validate(); err != nil {
		t.Errorf("four previous secrets: %v", err)
	}
}
