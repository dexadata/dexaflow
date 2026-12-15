package storage

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
)

// A version whose image its tenant may not run gets no warm pool (issue
// #2686), as one the global image list refuses already does (#537 C2): a warm
// pod would run that image before any task reached it.
func TestWarmTargetsHonourTheTenantImageList(t *testing.T) {
	policy, err := domain.ParseExecutionPolicy(domain.ExecutionPolicyConfig{Tenants: map[string]domain.TenantExecutionAllowlist{
		"team-a": {Images: []string{"registry.example.com/team-a/*"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	exec := config.ExecutionSection{WarmPoolsEnabled: true, MinIdleWorkers: 1, MaxPoolSize: 4}
	got := warmTargets([]activeWarmVersion{
		{dagVersionID: "own", image: "registry.example.com/team-a/etl:1", tenantName: "team-a"},
		{dagVersionID: "foreign", image: "registry.example.com/team-b/etl:1", tenantName: "team-a"},
		{dagVersionID: "other-tenant", image: "registry.example.com/team-b/etl:1", tenantName: "team-b"},
	}, exec, policy)
	ids := map[string]string{}
	for _, w := range got {
		ids[w.DagVersionID] = w.TenantName
	}
	if _, ok := ids["foreign"]; ok {
		t.Error("a version with an image its tenant may not run got a warm target")
	}
	if ids["own"] != "team-a" || ids["other-tenant"] != "team-b" {
		t.Errorf("targets = %+v, want own (team-a) and other-tenant (team-b), each carrying its tenant name", got)
	}
}
