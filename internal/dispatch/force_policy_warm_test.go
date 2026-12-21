package dispatch

import (
	"reflect"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestForcePolicyForcesLabelsAndAnnotations locks #1479: the policy may set
// pod labels and annotations on every task pod, merged over the task's with
// the policy's keys winning, so a NetworkPolicy or an admission policy can
// select every task pod by one label.
func TestForcePolicyForcesLabelsAndAnnotations(t *testing.T) {
	p := mustForcePolicy(t, `
force:
  labels:
    team: data
    sandbox: "true"
  annotations:
    example.com/owner: platform
`)
	task := domain.TaskSpec{TaskID: "t", Execution: &domain.Execution{
		Labels:      map[string]string{"team": "mine", "app": "etl"},
		Annotations: map[string]string{"note": "x"},
	}}

	got, forced := p.Apply(task)

	if !forced {
		t.Fatal("Apply reported nothing forced")
	}
	wantLabels := map[string]string{"team": "data", "sandbox": "true", "app": "etl"}
	if !reflect.DeepEqual(got.Execution.Labels, wantLabels) {
		t.Errorf("labels = %v, want %v", got.Execution.Labels, wantLabels)
	}
	wantAnn := map[string]string{"example.com/owner": "platform", "note": "x"}
	if !reflect.DeepEqual(got.Execution.Annotations, wantAnn) {
		t.Errorf("annotations = %v, want %v", got.Execution.Annotations, wantAnn)
	}
	if task.Execution.Labels["team"] != "mine" {
		t.Error("Apply wrote through the task's labels")
	}
	if s := strings.Join(p.Summary(), ","); !strings.Contains(s, "labels") || !strings.Contains(s, "annotations") {
		t.Errorf("Summary = %q, want labels and annotations", s)
	}
}

// TestParseForcePolicyRefusesBadMetadata locks the validation of the new
// fields: a reserved key, or one Kubernetes would refuse, stops the boot.
func TestParseForcePolicyRefusesBadMetadata(t *testing.T) {
	for name, doc := range map[string]string{
		"reserved label":      "force:\n  labels:\n    leoflow.io/run-id: x\n",
		"reserved annotation": "force:\n  annotations:\n    dexaflow.io/x: y\n",
		"bad label key":       "force:\n  labels:\n    'bad key': a\n",
		"bad label value":     "force:\n  labels:\n    a: 'has space'\n",
		"bad annotation key":  "force:\n  annotations:\n    'bad key': a\n",
	} {
		if _, err := ParseForcePolicy([]byte(doc)); err == nil {
			t.Errorf("%s: want an error for %q", name, doc)
		}
	}
	// An annotation value is free text.
	mustForcePolicy(t, "force:\n  annotations:\n    example.com/why: 'free text, with spaces'\n")
}

// TestForcePolicyWarmFields locks what a warm pod carries (#1479, ADR 0063
// Amendment A): every field the policy forces, so a warm worker runs where,
// as whom and under the runtime class and labels a dedicated pod would.
func TestForcePolicyWarmFields(t *testing.T) {
	p := mustForcePolicy(t, `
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
`)

	w := p.WarmFields()

	want := WarmFields{
		RuntimeClassName: "gvisor",
		ServiceAccount:   "sandboxed",
		NodeSelector:     map[string]string{"pool": "tasks"},
		Tolerations:      []map[string]any{{"key": "dedicated", "operator": "Equal", "value": "tasks", "effect": "NoSchedule"}},
		Labels:           map[string]string{"team": "data"},
		Annotations:      map[string]string{"example.com/owner": "platform"},
	}
	if !reflect.DeepEqual(w, want) {
		t.Errorf("WarmFields = %+v, want %+v", w, want)
	}
	w.NodeSelector["pool"] = "changed"
	if p.WarmFields().NodeSelector["pool"] != "tasks" {
		t.Error("WarmFields shares the policy's maps")
	}
	var none *ForcePolicy
	if !reflect.DeepEqual(none.WarmFields(), WarmFields{}) {
		t.Error("a nil policy forces nothing on warm pods")
	}
}
