package config

import (
	"fmt"
	"strings"
)

// maxJWTPreviousSecrets bounds auth.jwt.previous_secrets: a rotation needs
// one, and every entry is one more key each token is tried against.
const maxJWTPreviousSecrets = 4

// validateJWTPreviousSecrets checks auth.jwt.previous_secrets: at most four
// entries, none blank, none with surrounding spaces (a stray space after a
// comma in the env var would make a secret that verifies nothing), and none
// equal to auth.jwt.secret.
func (c *ServerConfig) validateJWTPreviousSecrets() error {
	prev := c.Auth.JWT.PreviousSecrets
	if len(prev) > maxJWTPreviousSecrets {
		return fmt.Errorf("auth.jwt.previous_secrets has %d entries; at most %d are accepted, remove the ones older than auth.jwt.max_lifetime_seconds", len(prev), maxJWTPreviousSecrets)
	}
	for i, s := range prev {
		switch {
		case strings.TrimSpace(s) == "":
			return fmt.Errorf("auth.jwt.previous_secrets[%d] is empty", i)
		case strings.TrimSpace(s) != s:
			return fmt.Errorf("auth.jwt.previous_secrets[%d] starts or ends with whitespace, a trailing newline included; remove it, or recreate the secret without it", i)
		case s == c.Auth.JWT.Secret:
			return fmt.Errorf("auth.jwt.previous_secrets[%d] is the current auth.jwt.secret; list only the secrets it replaced", i)
		}
	}
	return nil
}
