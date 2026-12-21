package executor

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// TestBuildWarmPodCarriesPlacement locks #1479 (ADR 0063 Amendment A): a warm
// pod carries the runtime class, node selector and tolerations the operator
// forces, so a task placed on it runs where, and under the sandbox, a
// dedicated pod would.
func TestBuildWarmPodCarriesPlacement(t *testing.T) {
	spec := baseWarmSpec()
	rc := "gvisor"
	spec.RuntimeClassName = &rc
	spec.NodeSelector = map[string]string{"pool": "tasks"}
	spec.Tolerations = []map[string]any{{"key": "dedicated", "operator": "Equal", "value": "tasks", "effect": "NoSchedule"}}
	spec.Labels = map[string]string{"team": "data"}

	pod := BuildWarmPod(spec)

	if pod.Spec.RuntimeClassName == nil || *pod.Spec.RuntimeClassName != "gvisor" {
		t.Errorf("runtimeClassName = %v, want gvisor", pod.Spec.RuntimeClassName)
	}
	if !reflect.DeepEqual(pod.Spec.NodeSelector, map[string]string{"pool": "tasks"}) {
		t.Errorf("nodeSelector = %v", pod.Spec.NodeSelector)
	}
	want := []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "tasks", Effect: corev1.TaintEffectNoSchedule}}
	if !reflect.DeepEqual(pod.Spec.Tolerations, want) {
		t.Errorf("tolerations = %+v, want %+v", pod.Spec.Tolerations, want)
	}
	if pod.Labels["team"] != "data" {
		t.Errorf("labels = %v, want team=data", pod.Labels)
	}
}

// TestBuildWarmPodWithoutPlacementIsUnchanged locks that a warm pod with no
// forced placement leaves the fields unset, as before.
func TestBuildWarmPodWithoutPlacementIsUnchanged(t *testing.T) {
	pod := BuildWarmPod(baseWarmSpec())

	if pod.Spec.RuntimeClassName != nil || pod.Spec.NodeSelector != nil || pod.Spec.Tolerations != nil {
		t.Errorf("placement set without a policy: rc %v, selector %v, tolerations %v",
			pod.Spec.RuntimeClassName, pod.Spec.NodeSelector, pod.Spec.Tolerations)
	}
}
