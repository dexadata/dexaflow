package cli

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// The tenant image refusal (#2686) leaves a placeholder digest to the register
// exactly as the global one does: it names the same kind of list.
func TestAllowlistMayTakeTheDigestReadsTheTenantRefusal(t *testing.T) {
	const digest = "sha256:" + "0000000000000000000000000000000000000000000000000000000000000000"
	ref := "reg.example.com/team/etl@sha256:" + "1111111111111111111111111111111111111111111111111111111111111111"
	for name, tc := range map[string]struct {
		cfg  domain.ExecutionPolicyConfig
		want bool
	}{
		"global digest entry": {domain.ExecutionPolicyConfig{Images: []string{"reg.example.com/team/etl@" + digest}}, true},
		"tenant digest entry": {domain.ExecutionPolicyConfig{Tenants: map[string]domain.TenantExecutionAllowlist{
			"team-a": {Images: []string{"reg.example.com/team/etl@" + digest}},
		}}, true},
		"tenant other repository": {domain.ExecutionPolicyConfig{Tenants: map[string]domain.TenantExecutionAllowlist{
			"team-a": {Images: []string{"reg.example.com/team-b/*"}},
		}}, false},
	} {
		p, err := domain.ParseExecutionPolicy(tc.cfg)
		if err != nil {
			t.Fatal(err)
		}
		refusal := p.ForTenant("team-a").CheckImage(ref)
		if refusal == nil {
			t.Fatalf("%s: the placeholder was not refused", name)
		}
		if got := allowlistMayTakeTheDigest(refusal.Error(), ref); got != tc.want {
			t.Errorf("%s: allowlistMayTakeTheDigest(%q) = %v, want %v", name, refusal, got, tc.want)
		}
	}
}
