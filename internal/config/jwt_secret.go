package config

import "fmt"

// minClusterJWTSecretBytes is the shortest auth.jwt.secret a server accepts
// unless it is a Lite one that only its own machine reaches. The secret signs every session, API, agent and CI token with
// HS256, so one token a task pod or a log exposes lets anyone test guesses
// offline; 32 bytes (256 bits, RFC 7518 3.2) puts a random secret out of reach.
const minClusterJWTSecretBytes = 32

// publicJWTSecrets are the secrets a user could run on without choosing one:
// the compose demo's and the one Lite installs without their own fell back to
// before 0.6.1. A server reachable by others that runs on one signs tokens anyone can
// forge.
var publicJWTSecrets = map[string]bool{
	"dev-secret-change-me":              true,
	"dev-insecure-jwt-secret-change-me": true,
}

// validateJWTSecretStrength refuses a JWT secret anyone could know or guess
// on every server except a Lite one that only its own machine reaches: one of
// the public example secrets, or one shorter than minClusterJWTSecretBytes. A
// server that is not Lite, a server with no edition included, is held to it
// whatever address it listens on. Lite makes its own random secret (#2723).
//
// The same rules hold for every auth.jwt.previous_secrets entry: a previous
// secret still verifies tokens, so a weak one keeps forged tokens working for
// the whole rotation.
func (c *ServerConfig) validateJWTSecretStrength() error {
	if err := c.checkJWTSecretStrength("auth.jwt.secret", c.Auth.JWT.Secret); err != nil {
		return err
	}
	for i, prev := range c.Auth.JWT.PreviousSecrets {
		if err := c.checkJWTSecretStrength(fmt.Sprintf("auth.jwt.previous_secrets[%d]", i), prev); err != nil {
			return err
		}
	}
	return nil
}

// checkJWTSecretStrength applies the rules above to one secret named key.
func (c *ServerConfig) checkJWTSecretStrength(key, secret string) error {
	if secret == "" {
		return nil
	}
	localLite := c.UI.Edition == EditionLite && isLoopbackListenAddr(c.Server.HTTPAddr)
	if publicJWTSecrets[secret] && !localLite {
		return fmt.Errorf("%s is an example value printed in the Dexaflow repository: set a random one, for example `openssl rand -hex 32`", key)
	}
	if !localLite && len(secret) < minClusterJWTSecretBytes {
		return fmt.Errorf("%s is %d bytes; a server that other machines can reach needs at least %d: set a random one, for example `openssl rand -hex 32`", key, len(secret), minClusterJWTSecretBytes)
	}
	return nil
}
