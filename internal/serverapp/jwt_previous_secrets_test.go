package serverapp

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/cioidc"
	"github.com/dexadata/dexaflow/internal/config"
)

// TestCIOIDCAcceptsSessionsOfAPreviousSecret (#2689): the CI session
// authenticator withCIOIDC builds verifies sessions signed with a secret in
// auth.jwt.previous_secrets, and refuses them once it is removed.
func TestCIOIDCAcceptsSessionsOfAPreviousSecret(t *testing.T) {
	old := strings.Repeat("o", 40)
	for _, listed := range []bool{true, false} {
		t.Setenv("DEXAFLOW_AUTH_JWT_SECRET", strings.Repeat("s", 40))
		t.Setenv("DEXAFLOW_AUTH_JWT_PREVIOUS_SECRETS", map[bool]string{true: old, false: ""}[listed])
		t.Setenv("DEXAFLOW_AUTH_CI_OIDC_ISSUERS", `[{"name":"github-acme","provider":"github","issuer":"https://token.actions.githubusercontent.com",`+
			`"audience":"dexaflow-acme","tenant":"acme","rules":[{"claims":{"repository":"acme/dags","ref":"refs/heads/main"},"role":"deployer"}]}]`)
		cfg, err := config.LoadServer("", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		deps := withCIOIDC(api.Dependencies{
			Observability: api.ObservabilityDeps{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
			Auth:          api.AuthDeps{Authenticator: auth.NewJWTAuthenticator(nil, cfg.Auth.JWT.Secret, time.Hour)},
		}, cfg, ciRoles{}, nil)
		fp, ok := cioidc.New(cfg.Auth.CIOIDC.CIIssuers()).Fingerprint("github-acme")
		if !ok {
			t.Fatal("no fingerprint for github-acme")
		}
		tok, _, err := auth.MintCISession(old, time.Hour, time.Now(), auth.CISession{
			Issuer: "github-acme", Fingerprint: fp, Tenant: "acme", Subject: "repo:acme/dags:ref:refs/heads/main",
			Role: "deployer", Scopes: []string{auth.ScopeDeploy},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = deps.Auth.Authenticator.Authenticate(context.Background(), tok)
		if listed && err != nil {
			t.Errorf("a CI session of a listed previous secret = %v, want accepted", err)
		}
		if !listed && err == nil {
			t.Error("a CI session of an unlisted secret was accepted")
		}
	}
}
