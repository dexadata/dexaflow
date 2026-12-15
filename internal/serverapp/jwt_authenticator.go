package serverapp

import (
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
)

// newJWTAuthenticator builds the server's token authenticator over store.
// Only `dexaflow lite` mints the dev token, so every other server refuses it
// when no user row backs it: there it can only be forged.
func newJWTAuthenticator(cfg *config.ServerConfig, store auth.UserStore) *auth.JWTAuthenticator {
	authn := auth.NewJWTAuthenticator(store, cfg.Auth.JWT.Secret, time.Duration(cfg.Auth.JWT.TokenTTLSeconds)*time.Second)
	if cfg.UI.Edition != config.EditionLite {
		authn.RefuseDevSubject()
	}
	return authn
}
