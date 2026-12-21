package serverapp

import (
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
)

// No warm pod is built for an image the target's tenant may not run (#2686),
// whatever the target source.
func TestWarmPodSpecFuncRefusesAnImageTheTenantMayNotRun(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Executor.Defaults.ExecutionAllowlist.Tenants = map[string]domain.TenantExecutionAllowlist{
		"team-a": {Images: []string{"reg/team-a/*"}},
	}
	build := warmPodSpecFunc(cfg, auth.NewJWTAuthenticator(nil, "secret", time.Hour), "cp:9000", nil)
	if _, err := build(executor.WarmTarget{DagVersionID: "dv", Image: "reg/team-b/dag:v1", TenantName: "team-a"}); err == nil {
		t.Error("warm pod built for an image the tenant may not run")
	}
	if _, err := build(executor.WarmTarget{DagVersionID: "dv", Image: "reg/team-a/dag:v1", TenantName: "team-a"}); err != nil {
		t.Errorf("warm pod refused for the tenant's own image: %v", err)
	}
}

// A forced ServiceAccount must pass every tenant entry, or the executor's
// re-check would refuse every task of that tenant after its token was minted.
func TestForcePolicyServiceAccountMustPassEveryTenantEntry(t *testing.T) {
	for name, tc := range map[string]struct {
		tenants map[string]domain.TenantExecutionAllowlist
		ok      bool
	}{
		"listed for every tenant": {map[string]domain.TenantExecutionAllowlist{"team-a": {ServiceAccounts: []string{"sandboxed"}}}, true},
		"tenant lists another":    {map[string]domain.TenantExecutionAllowlist{"team-a": {ServiceAccounts: []string{"team-a-sa"}}}, false},
		"star allows none":        {map[string]domain.TenantExecutionAllowlist{"*": {ServiceAccounts: []string{"none"}}}, false},
		"entry without accounts":  {map[string]domain.TenantExecutionAllowlist{"team-a": {Images: []string{"reg/*"}}}, true},
	} {
		cfg := &config.ServerConfig{}
		cfg.Executor.Policy = []byte("force:\n  service_account: sandboxed\n")
		cfg.Executor.Defaults.ExecutionAllowlist.Tenants = tc.tenants
		_, err := forcePolicy(cfg)
		if (err == nil) != tc.ok {
			t.Errorf("%s: forcePolicy error = %v, want ok=%v", name, err, tc.ok)
		}
	}
}
