package domain

import (
	"strings"
	"testing"
)

func tenantPolicy(t *testing.T, cfg ExecutionPolicyConfig) *ExecutionPolicy {
	t.Helper()
	p, err := ParseExecutionPolicy(cfg)
	if err != nil {
		t.Fatalf("ParseExecutionPolicy: %v", err)
	}
	return p
}

func saTask(sa string) TaskSpec {
	return TaskSpec{TaskID: "t", Execution: &Execution{ServiceAccount: sa}}
}

// A tenant's entry limits the ServiceAccounts its DAGs may name, and another
// tenant's ServiceAccount is refused (issue #2686).
func TestTenantAllowlistRefusesAnotherTenantsServiceAccount(t *testing.T) {
	p := tenantPolicy(t, ExecutionPolicyConfig{Tenants: map[string]TenantExecutionAllowlist{
		"team-a": {ServiceAccounts: []string{"team-a-sa"}},
		"team-b": {ServiceAccounts: []string{"team-b-sa"}},
	}})
	a := p.ForTenant("team-a")
	if err := a.CheckTask(saTask("team-a-sa")); err != nil {
		t.Errorf("own ServiceAccount refused: %v", err)
	}
	err := a.CheckTask(saTask("team-b-sa"))
	if err == nil || !strings.Contains(err.Error(), "execution_allowlist.tenants.team-a.service_accounts") || !strings.Contains(err.Error(), "team-b-sa") {
		t.Errorf("another tenant's ServiceAccount: got %v, want a refusal naming the tenant and the account", err)
	}
	if err := a.CheckServiceAccount("team-b-sa"); err == nil {
		t.Error("CheckServiceAccount allowed another tenant's ServiceAccount")
	}
	if err := a.CheckServiceAccount("team-a-sa"); err != nil {
		t.Errorf("CheckServiceAccount refused the tenant's own account: %v", err)
	}
	// A task that names no ServiceAccount runs as the operator's default and
	// is not checked, as with the global list.
	if err := a.CheckTask(saTask("")); err != nil {
		t.Errorf("task without a ServiceAccount refused: %v", err)
	}
}

// The tenant list narrows the global one: a ServiceAccount must be on both.
func TestTenantAllowlistNarrowsTheGlobalList(t *testing.T) {
	p := tenantPolicy(t, ExecutionPolicyConfig{
		ServiceAccounts: []string{"shared", "team-a-sa"},
		Tenants: map[string]TenantExecutionAllowlist{
			"team-a": {ServiceAccounts: []string{"team-a-sa", "not-global"}},
		},
	})
	a := p.ForTenant("team-a")
	if err := a.CheckServiceAccount("team-a-sa"); err != nil {
		t.Errorf("account on both lists refused: %v", err)
	}
	if err := a.CheckServiceAccount("shared"); err == nil {
		t.Error("account only on the global list allowed for a tenant with its own list")
	}
	if err := a.CheckServiceAccount("not-global"); err == nil {
		t.Error("account only on the tenant list allowed past the global list")
	}
}

// A tenant with no entry falls back to "*", and with no "*" only the global
// list applies.
func TestTenantAllowlistFallsBackToStar(t *testing.T) {
	p := tenantPolicy(t, ExecutionPolicyConfig{Tenants: map[string]TenantExecutionAllowlist{
		"team-a": {ServiceAccounts: []string{"team-a-sa"}},
		"*":      {ServiceAccounts: []string{"none"}},
	}})
	if err := p.ForTenant("team-c").CheckServiceAccount("team-a-sa"); err == nil {
		t.Error(`tenant without an entry was not held to "*"`)
	}
	if err := p.ForTenant("team-c").CheckTask(saTask("")); err != nil {
		t.Errorf(`"none" refused a task that names no ServiceAccount: %v`, err)
	}
	open := tenantPolicy(t, ExecutionPolicyConfig{Tenants: map[string]TenantExecutionAllowlist{
		"team-a": {ServiceAccounts: []string{"team-a-sa"}},
	}})
	if err := open.ForTenant("team-c").CheckServiceAccount("anything"); err != nil {
		t.Errorf("tenant without an entry and no \"*\" was restricted: %v", err)
	}
}

// Tenant image lists work like the global one: exact or "*"-terminated prefix,
// and on top of the global list.
func TestTenantAllowlistRestrictsImages(t *testing.T) {
	p := tenantPolicy(t, ExecutionPolicyConfig{
		Images: []string{"registry.example.com/*"},
		Tenants: map[string]TenantExecutionAllowlist{
			"team-a": {Images: []string{"registry.example.com/team-a/*"}},
		},
	})
	a := p.ForTenant("team-a")
	if err := a.CheckImage("registry.example.com/team-a/etl:1"); err != nil {
		t.Errorf("tenant image refused: %v", err)
	}
	err := a.CheckImage("registry.example.com/team-b/etl:1")
	if err == nil || !strings.Contains(err.Error(), `image "registry.example.com/team-b/etl:1" is not in executor.defaults.execution_allowlist.tenants.team-a.images (`) {
		t.Errorf("another tenant's image: got %v, want a refusal naming the tenant entry", err)
	}
	if err := p.ForTenant("team-b").CheckImage("registry.example.com/team-b/etl:1"); err != nil {
		t.Errorf("tenant without an entry held to another tenant's list: %v", err)
	}
	if err := p.ForTenant("team-b").CheckImage("docker.io/x:1"); err == nil {
		t.Error("global image list not applied to a tenant without an entry")
	}
	spec := &DAGSpec{Image: "registry.example.com/team-b/etl:1", Tasks: []TaskSpec{saTask("")}}
	if err := a.CheckSpec(spec); err == nil {
		t.Error("CheckSpec did not apply the tenant image list")
	}
}

// An explicitly empty ServiceAccounts list allows none, as "none" does and as
// an empty fields list does: writing it to lock a tenant down never opens it.
func TestTenantAllowlistExplicitEmptyServiceAccountsAllowsNone(t *testing.T) {
	p := tenantPolicy(t, ExecutionPolicyConfig{Tenants: map[string]TenantExecutionAllowlist{
		"team-a": {ServiceAccounts: []string{}},
	}})
	if err := p.ForTenant("team-a").CheckServiceAccount("anything"); err == nil {
		t.Error("an explicitly empty ServiceAccounts list allowed a named account")
	}
}

// Tenants alone make a policy, and a nil policy or an unknown tenant on a
// policy without tenant entries allows everything.
func TestTenantAllowlistParse(t *testing.T) {
	if p := tenantPolicy(t, ExecutionPolicyConfig{Tenants: map[string]TenantExecutionAllowlist{
		"team-a": {ServiceAccounts: []string{"x"}},
	}}); p == nil {
		t.Fatal("a tenant entry alone produced no policy")
	}
	var none *ExecutionPolicy
	if none.ForTenant("team-a") != nil {
		t.Error("nil policy narrowed to a non-nil one")
	}
	global := tenantPolicy(t, ExecutionPolicyConfig{ServiceAccounts: []string{"x"}})
	if global.ForTenant("team-a") != global {
		t.Error("policy without tenant entries did not return itself")
	}
	if p := tenantPolicy(t, ExecutionPolicyConfig{Tenants: map[string]TenantExecutionAllowlist{"team-a": {}}}); p.ForTenant("team-a").CheckServiceAccount("any") != nil {
		t.Error("an empty tenant entry restricted ServiceAccounts")
	}
	for name, cfg := range map[string]ExecutionPolicyConfig{
		"blank tenant":      {Tenants: map[string]TenantExecutionAllowlist{" ": {ServiceAccounts: []string{"x"}}}},
		"blank account":     {Tenants: map[string]TenantExecutionAllowlist{"a": {ServiceAccounts: []string{""}}}},
		"none with others":  {Tenants: map[string]TenantExecutionAllowlist{"a": {ServiceAccounts: []string{"none", "x"}}}},
		"bad image":         {Tenants: map[string]TenantExecutionAllowlist{"a": {Images: []string{"a*b"}}}},
		"not a tenant name": {Tenants: map[string]TenantExecutionAllowlist{"Team-A": {ServiceAccounts: []string{"x"}}}},
		"duplicate after trim": {Tenants: map[string]TenantExecutionAllowlist{
			"team-a": {ServiceAccounts: []string{"x"}}, "team-a" + " ": {ServiceAccounts: []string{"y"}},
		}},
		"explicit empty images": {Tenants: map[string]TenantExecutionAllowlist{"a": {Images: []string{}}}},
	} {
		if _, err := ParseExecutionPolicy(cfg); err == nil {
			t.Errorf("%s: parsed, want an error", name)
		} else if !strings.Contains(err.Error(), "execution_allowlist.tenants") {
			t.Errorf("%s: error %q does not name execution_allowlist.tenants", name, err)
		}
	}
}
