package serverapp

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/config"
)

// TestCIOIDCLogsLooseRulesAtBoot (#2685): a rule with no branch is logged once
// as a WARN that names the entry and the rule; a pinned rule logs nothing.
func TestCIOIDCLogsLooseRulesAtBoot(t *testing.T) {
	for _, c := range []struct {
		name, rule string
		warns      bool
	}{
		{"no branch", `{"claims":{"repository":"acme/dags"},"role":"deployer"}`, true},
		{"branch pinned", `{"claims":{"repository":"acme/dags","ref":"refs/heads/main"},"role":"deployer"}`, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("DEXAFLOW_AUTH_JWT_SECRET", strings.Repeat("s", 40))
			t.Setenv("DEXAFLOW_AUTH_CI_OIDC_ISSUERS", `[{"name":"github-acme","provider":"github","issuer":"https://token.actions.githubusercontent.com",`+
				`"audience":"dexaflow-acme","tenant":"acme","rules":[`+c.rule+`]}]`)
			cfg, err := config.LoadServer("", nil)
			if err != nil {
				t.Fatal(err)
			}
			if err = cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			withCIOIDC(api.Dependencies{Observability: api.ObservabilityDeps{Logger: slog.New(slog.NewTextHandler(&buf, nil))}}, cfg, ciRoles{}, nil)
			out := buf.String()
			if got := strings.Count(out, "level=WARN"); got != map[bool]int{true: 1, false: 0}[c.warns] {
				t.Fatalf("log = %q, want warns=%v", out, c.warns)
			}
			if c.warns && (!strings.Contains(out, "issuer=github-acme") || !strings.Contains(out, "issuers[0].rules[0]")) {
				t.Errorf("log = %q, want it to name the entry and the rule", out)
			}
		})
	}
}
