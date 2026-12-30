package serverapp

import (
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
)

// TestWarmPodSpecFuncAppliesDefaultResources (#3124): without a unit, a warm
// pod gets the limits a task that declares nothing gets on a dedicated pod.
// With executor.defaults.resources alone that is the L0 default; before, the
// warm pod was left without any request or limit, so the same task ran capped
// on a dedicated pod and uncapped on a warm worker.
func TestWarmPodSpecFuncAppliesDefaultResources(t *testing.T) {
	authn := auth.NewJWTAuthenticator(nil, "secret", time.Hour)
	target := executor.WarmTarget{DagVersionID: "dv-1", Image: "reg/dag:v1"}
	cases := []struct {
		name                           string
		resCPU, resMem, limCPU, limMem string
		want                           *domain.ResourceQuantity
	}{
		{name: "resources only", resCPU: "500m", resMem: "512Mi", want: &domain.ResourceQuantity{CPU: "500m", Memory: "512Mi"}},
		{name: "resources win over the default limits, as on a dedicated pod", resCPU: "500m", resMem: "512Mi", limCPU: "2", limMem: "4Gi",
			want: &domain.ResourceQuantity{CPU: "500m", Memory: "512Mi"}},
		{name: "default limits fill the dimension resources leave empty", resCPU: "500m", limMem: "4Gi",
			want: &domain.ResourceQuantity{CPU: "500m", Memory: "4Gi"}},
		{name: "limits only, as before", limCPU: "2", limMem: "4Gi", want: &domain.ResourceQuantity{CPU: "2", Memory: "4Gi"}},
		{name: "nothing configured leaves the warm pod unsized"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := &config.ServerConfig{}
			d := &cfg.Executor.Defaults
			d.ResourcesCPU, d.ResourcesMemory, d.LimitsCPU, d.LimitsMemory = c.resCPU, c.resMem, c.limCPU, c.limMem
			spec, err := warmPodSpecFunc(cfg, authn, "cp:9000", nil)(target)
			if err != nil {
				t.Fatalf("warmPodSpecFunc: %v", err)
			}
			if c.want == nil {
				if spec.Resources != nil {
					t.Fatalf("Resources = %+v; want nil", spec.Resources)
				}
				return
			}
			if spec.Resources == nil || !reflect.DeepEqual(spec.Resources.Limits, c.want) {
				t.Fatalf("Resources = %+v; want limits %+v", spec.Resources, c.want)
			}
		})
	}
}

// TestWarmPolicyMatchesWarmPodSize (#3124): the placement decision and the
// warm pod spec come from the same limits. A task that declares nothing fits;
// a task that a dedicated pod would give another limit than the warm pod has
// takes a dedicated pod instead of running under the warm pod's.
func TestWarmPolicyMatchesWarmPodSize(t *testing.T) {
	cfg := config.PlatformDefaultsSection{ResourcesCPU: "500m", ResourcesMemory: "512Mi"}
	policy := domain.WarmPolicy{Enabled: true, Sizing: platformDefaults(cfg).Sizing()}
	v := domain.WarmVersion{Image: "reg/dag:v1"}

	if r := policy.DedicatedReason(v, domain.TaskSpec{TaskID: "plain"}); r != "" {
		t.Errorf("a task with no resources: reason %q; want warm placement", r)
	}
	big := domain.TaskSpec{TaskID: "big", Resources: &domain.Resources{Requests: &domain.ResourceQuantity{CPU: "1"}}}
	if r := policy.DedicatedReason(v, big); r == "" {
		t.Errorf("a task requesting 1 CPU was placed on a 500m warm pod; want a dedicated pod")
	}
	// A smaller declared limit would be raised to the warm pod's on a warm
	// worker, so it takes a dedicated pod too (#3127); the same limits fit.
	small := domain.TaskSpec{TaskID: "small", Resources: &domain.Resources{Limits: &domain.ResourceQuantity{CPU: "250m", Memory: "256Mi"}}}
	if r := policy.DedicatedReason(v, small); r == "" {
		t.Errorf("a task with a 250m limit was placed on a 500m warm pod; want a dedicated pod")
	}
	same := domain.TaskSpec{TaskID: "same", Resources: &domain.Resources{Limits: &domain.ResourceQuantity{CPU: "0.5", Memory: "512Mi"}}}
	if r := policy.DedicatedReason(v, same); r != "" {
		t.Errorf("a task with the warm pod's limits: reason %q; want warm placement", r)
	}
}
