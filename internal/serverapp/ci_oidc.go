package serverapp

import (
	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/cioidc"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/observability"
)

// withCIOIDC turns on the CI OIDC exchange (ADR 0092) in deps when
// auth.ci_oidc lists an issuer, and returns deps unchanged otherwise: the
// verifier serves the exchange and the deploy defaults, and the request
// authenticator learns to resolve the sessions it issues, in front of the
// one deps already has. roles reads the role a rule names; m counts the
// exchanges (nil: not counted). It makes no network call. A rule that is
// valid but loose (cioidc.Warnings) is logged once as a WARN.
func withCIOIDC(deps api.Dependencies, cfg *config.ServerConfig, roles auth.RolePermissionStore, m *observability.Metrics) api.Dependencies {
	if !cfg.Auth.CIOIDC.Enabled() {
		return deps
	}
	issuers := cfg.Auth.CIOIDC.CIIssuers()
	if logger := deps.Observability.Logger; logger != nil {
		for _, w := range cioidc.Warnings(issuers) {
			logger.Warn("auth.ci_oidc rule admits more jobs than it may mean to",
				"issuer", w.Issuer, "rule", w.At, "detail", w.Message)
		}
	}
	v := cioidc.New(issuers)
	ci := auth.NewCISessionAuthenticator(deps.Auth.Authenticator, cfg.Auth.JWT.Secret, v, roles)
	ci.AcceptPreviousSecrets(cfg.Auth.JWT.PreviousSecrets)
	deps.Auth.Authenticator = ci
	deps.Issuers.CIOIDC = v
	deps.Issuers.CIOIDCRoles = roles
	deps.Issuers.CIOIDCSessionTTL = cfg.Auth.CIOIDC.SessionTTL()
	if m != nil {
		deps.Issuers.CIOIDCExchanges = m
	}
	return deps
}
