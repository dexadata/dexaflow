package config

import (
	"slices"
	"strings"
	"testing"
)

// The per-tenant allowlist is read from YAML out of band (issue #2686), like
// executor.policy, with its "*" key intact.
func TestExecutionAllowlistTenantsAreReadVerbatim(t *testing.T) {
	c, err := loadPolicyConfig(t, "server.yaml", `
executor:
  defaults:
    execution_allowlist:
      service_accounts: [shared, team-a-runner]
      tenants:
        team-a:
          service_accounts: [team-a-runner]
          images: ["registry.example.com/team-a/*"]
        "*":
          service_accounts: [none]
`)
	if err != nil {
		t.Fatal(err)
	}
	got := c.Executor.Defaults.ExecutionAllowlist.Tenants
	if a, ok := got["team-a"]; !ok || !slices.Equal(a.ServiceAccounts, []string{"team-a-runner"}) || !slices.Equal(a.Images, []string{"registry.example.com/team-a/*"}) {
		t.Fatalf("tenants = %+v, want team-a with its lists", got)
	}
	if star := got["*"]; !slices.Equal(star.ServiceAccounts, []string{"none"}) {
		t.Fatalf(`tenants["*"] = %+v`, star)
	}
	policy := c.Executor.Defaults.ExecutionAllowlist.ExecutionPolicyConfig()
	if len(policy.Tenants) != 2 {
		t.Fatalf("ExecutionPolicyConfig dropped the tenants: %+v", policy.Tenants)
	}
	if err := c.Validate(); err != nil && strings.Contains(err.Error(), "execution_allowlist") {
		t.Fatalf("valid tenant allowlist refused: %v", err)
	}
}

// A bad tenant entry stops the boot, like a bad global list.
func TestExecutionAllowlistTenantsAreValidated(t *testing.T) {
	c, err := loadPolicyConfig(t, "server.yaml", `
executor:
  defaults:
    execution_allowlist:
      tenants:
        team-a:
          service_accounts: [none, other]
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.validateExecutionAllowlist(); err == nil || !strings.Contains(err.Error(), "tenants.team-a.service_accounts") {
		t.Fatalf("validateExecutionAllowlist = %v, want a refusal naming the tenant entry", err)
	}
}
