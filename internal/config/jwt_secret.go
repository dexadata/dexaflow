package config

import "fmt"

// minClusterJWTSecretBytes is the shortest auth.jwt.secret the cluster edition
// accepts. The secret signs every session, API, agent and CI token with
// HS256, so one token a task pod or a log exposes lets anyone test guesses
// offline; 32 bytes (256 bits, RFC 7518 3.2) puts a random secret out of reach.
const minClusterJWTSecretBytes = 32

// publicJWTSecrets are secrets printed in this repository's examples. A
// cluster that runs on one of them signs tokens anyone can forge.
var publicJWTSecrets = map[string]bool{
	"dev-secret-change-me":                  true,
	"dev-insecure-jwt-secret-change-me":     true,
	"e2e-insecure-jwt-secret-please-change": true,
}

// validateJWTSecretStrength refuses, on the cluster edition, a JWT secret
// shorter than minClusterJWTSecretBytes or one of the public example secrets.
// Lite signs only for its own machine and the binary's own default, and a
// server without an edition (the compose demo, tests) is left as it was.
func (c *ServerConfig) validateJWTSecretStrength() error {
	secret := c.Auth.JWT.Secret
	if secret == "" || !c.ClusterEdition() {
		return nil
	}
	if publicJWTSecrets[secret] {
		return fmt.Errorf("auth.jwt.secret is an example value printed in the Dexaflow repository: set a random one, for example `openssl rand -hex 32`")
	}
	if len(secret) < minClusterJWTSecretBytes {
		return fmt.Errorf("auth.jwt.secret is %d bytes; the cluster edition needs at least %d: set a random one, for example `openssl rand -hex 32`", len(secret), minClusterJWTSecretBytes)
	}
	return nil
}
