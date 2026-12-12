package config

import "fmt"

// minClusterJWTSecretBytes is the shortest auth.jwt.secret the cluster edition
// accepts. The secret signs every session, API, agent and CI token with
// HS256, so one token a task pod or a log exposes lets anyone test guesses
// offline; 32 bytes (256 bits, RFC 7518 3.2) puts a random secret out of reach.
const minClusterJWTSecretBytes = 32

// publicJWTSecrets are the secrets a user could run on without choosing one:
// the compose demo's and the one a Lite install without its own falls back
// to. A server reachable by others that runs on one signs tokens anyone can
// forge.
var publicJWTSecrets = map[string]bool{
	"dev-secret-change-me":              true,
	"dev-insecure-jwt-secret-change-me": true,
}

// validateJWTSecretStrength refuses a JWT secret anyone could know or guess:
// one of the public example secrets on every server except a Lite one that
// only its own machine reaches, and, on the cluster edition, one shorter than
// minClusterJWTSecretBytes. Lite on loopback signs only for its own machine;
// a server with no edition keeps accepting a short secret its tests use.
func (c *ServerConfig) validateJWTSecretStrength() error {
	secret := c.Auth.JWT.Secret
	if secret == "" {
		return nil
	}
	localLite := c.UI.Edition == EditionLite && isLoopbackListenAddr(c.Server.HTTPAddr)
	if publicJWTSecrets[secret] && !localLite {
		return fmt.Errorf("auth.jwt.secret is an example value printed in the Dexaflow repository: set a random one, for example `openssl rand -hex 32`")
	}
	if c.ClusterEdition() && len(secret) < minClusterJWTSecretBytes {
		return fmt.Errorf("auth.jwt.secret is %d bytes; the cluster edition needs at least %d: set a random one, for example `openssl rand -hex 32`", len(secret), minClusterJWTSecretBytes)
	}
	return nil
}
