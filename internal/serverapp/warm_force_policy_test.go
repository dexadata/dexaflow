package serverapp

import (
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/executor"
)

// TestWarmPodSpecCarriesTheForcePolicy locks the #1479 wiring: the warm pod
// spec carries every field executor.policy forces on a task pod, the service
// account included, so a warm worker runs where, as whom and with the labels
// a dedicated pod would.
func TestWarmPodSpecCarriesTheForcePolicy(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Executor.TaskServiceAccount = "dexaflow-task"
	policy, err := dispatch.ParseForcePolicy([]byte(`
force:
  runtime_class_name: gvisor
  service_account: sandboxed
  node_selector:
    pool: tasks
  tolerations:
    - key: dedicated
      operator: Equal
      value: tasks
      effect: NoSchedule
  labels:
    team: data
  annotations:
    example.com/owner: platform
`))
	if err != nil {
		t.Fatal(err)
	}
	authn := auth.NewJWTAuthenticator(nil, "secret", time.Hour)

	spec, err := warmPodSpecFunc(cfg, authn, "cp:9000", policy)(executor.WarmTarget{DagVersionID: "dv-1", Image: "reg/dag:v1"})

	if err != nil {
		t.Fatalf("warmPodSpecFunc: %v", err)
	}
	if spec.RuntimeClassName == nil || *spec.RuntimeClassName != "gvisor" {
		t.Errorf("RuntimeClassName = %v, want gvisor", spec.RuntimeClassName)
	}
	if spec.ServiceAccount != "sandboxed" {
		t.Errorf("ServiceAccount = %q, want the forced sandboxed", spec.ServiceAccount)
	}
	if !reflect.DeepEqual(spec.NodeSelector, map[string]string{"pool": "tasks"}) || len(spec.Tolerations) != 1 {
		t.Errorf("placement = %v, %v", spec.NodeSelector, spec.Tolerations)
	}
	if spec.Labels["team"] != "data" || spec.Annotations["example.com/owner"] != "platform" {
		t.Errorf("metadata = %v, %v", spec.Labels, spec.Annotations)
	}

	plain, err := warmPodSpecFunc(cfg, authn, "cp:9000", nil)(executor.WarmTarget{DagVersionID: "dv-1", Image: "reg/dag:v1"})
	if err != nil {
		t.Fatal(err)
	}
	if plain.RuntimeClassName != nil || plain.NodeSelector != nil || plain.ServiceAccount != "dexaflow-task" {
		t.Errorf("no policy: rc %v, selector %v, sa %q", plain.RuntimeClassName, plain.NodeSelector, plain.ServiceAccount)
	}
}
