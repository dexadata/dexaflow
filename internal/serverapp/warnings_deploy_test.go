package serverapp

import (
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
)

// keysOf lists the config keys of ws, one per warning.
func keysOf(ws []configWarning) []string {
	out := make([]string, 0, len(ws))
	for _, w := range ws {
		out = append(out, w.Key)
	}
	return out
}

// An image allowlist entry that ends in "*" with no path boundary before it
// admits a sibling repository in the same path component: ghcr.io/acme*
// admits ghcr.io/acme-tools, though no longer ghcr.io/acme-evil/x (#2827).
// Boot warns about each such entry, global and per tenant.
func TestDeployWarningsNameAnUnboundedImagePrefix(t *testing.T) {
	t.Parallel()
	cfg := &config.ServerConfig{}
	cfg.Executor.Defaults.ExecutionAllowlist.Images = []string{"ghcr.io/acme*", "ghcr.io/team/*", "ghcr.io/etl:*", "ghcr.io/x@sha256:abc"}
	cfg.Executor.Defaults.ExecutionAllowlist.Tenants = map[string]domain.TenantExecutionAllowlist{
		"blue": {Images: []string{"quay.io/blue*"}},
	}
	ws := deployWarnings(cfg)
	msgs := make([]string, 0, len(ws))
	for _, w := range ws {
		msgs = append(msgs, w.Value)
	}
	joined := strings.Join(msgs, " ")
	if !strings.Contains(joined, "ghcr.io/acme*") || !strings.Contains(joined, "quay.io/blue*") {
		t.Errorf("warnings %v, want ghcr.io/acme* and the tenant's quay.io/blue*", msgs)
	}
	for _, bounded := range []string{"ghcr.io/team/*", "ghcr.io/etl:*"} {
		if strings.Contains(joined, bounded) {
			t.Errorf("warned about %s, which stops at a boundary: %v", bounded, msgs)
		}
	}
	if len(ws) != 2 {
		t.Errorf("warnings %v (keys %v), want two", msgs, keysOf(ws))
	}
	// deploy registers repo@sha256:..., so the advice ends an entry with @*,
	// not with :*, which a deployed image never matches.
	if len(ws) > 0 && (!strings.Contains(ws[0].Msg, "@*") || !strings.Contains(ws[0].Msg, "by digest") || strings.Contains(ws[0].Msg, ":* (")) {
		t.Errorf("advice %q; want @* for what deploy registers, by digest", ws[0].Msg)
	}
	// The example must be one the entry admits: the "*" no longer crosses a "/".
	if len(ws) > 0 && strings.Contains(ws[0].Msg, "-other/x") {
		t.Errorf("advice %q names a sibling path the entry refuses", ws[0].Msg)
	}
}

// deploy.defaults.registry outside execution_allowlist.images means every
// image a project pushes there is refused at register (#2827).
func TestDeployWarningsNameARegistryTheAllowlistRefuses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		registry string
		images   []string
		want     bool
	}{
		{"outside", "ghcr.io/acme", []string{"quay.io/acme/*"}, true},
		{"inside", "ghcr.io/acme", []string{"ghcr.io/acme/*"}, false},
		{"one repository inside", "ghcr.io/acme", []string{"ghcr.io/acme/etl:*"}, false},
		{"one exact image inside", "ghcr.io/acme", []string{"ghcr.io/acme/etl:v1"}, false},
		{"sibling only", "ghcr.io/acme", []string{"ghcr.io/acme-evil/*"}, true},
		{"unbounded prefix of the registry", "ghcr.io/acme", []string{"ghcr.io/acme*"}, false},
		{"prefix inside the registry path", "ghcr.io/acme", []string{"ghcr.io/acme/team-*"}, false},
		{"prefix that stops mid component", "ghcr.io/acme", []string{"ghcr.io/ac*"}, true},
		{"no allowlist", "ghcr.io/acme", nil, false},
		{"no registry", "", []string{"quay.io/acme/*"}, false},
	} {
		cfg := &config.ServerConfig{}
		cfg.Executor.Defaults.ExecutionAllowlist.Images = tc.images
		cfg.Deploy.Defaults.Registry = tc.registry
		got := false
		for _, w := range deployWarnings(cfg) {
			if w.Key == "deploy.defaults.registry" {
				got = true
			}
		}
		if got != tc.want {
			t.Errorf("%s: registry warning = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// auth.trusted_issuer.deploy_audience makes the trusted issuer the only way
// to deploy, so a CI OIDC exchange can never deploy: boot says so when both
// are set (#2830).
func TestDeployWarningsNameCIOIDCUnderADeployAudience(t *testing.T) {
	t.Parallel()
	cfg := &config.ServerConfig{}
	cfg.Auth.TrustedIssuer.DeployAudience = "dexaflow-deploy"
	if got := keysOf(deployWarnings(cfg)); len(got) != 0 {
		t.Errorf("warnings %v with no CI OIDC issuer, want none", got)
	}
	cfg.Auth.CIOIDC.Issuers = []config.CIOIDCIssuerSection{{}}
	found := false
	for _, w := range deployWarnings(cfg) {
		if w.Key == "auth.trusted_issuer.deploy_audience" && w.MissingKey == "" && strings.Contains(w.Msg, "auth.ci_oidc") {
			found = true
		}
	}
	if !found {
		t.Errorf("no warning naming auth.ci_oidc under a deploy audience: %v", deployWarnings(cfg))
	}
}
