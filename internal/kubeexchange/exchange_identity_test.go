package kubeexchange

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/executor"
)

// annotatedPod is a task pod in ns with an identity annotation.
func annotatedPod(ns string, created time.Time) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p", Namespace: ns, UID: "uid-1", CreationTimestamp: metav1.NewTime(created),
		Annotations: map[string]string{executor.AgentIdentityAnnotation: `{"ti":"ti-1","tenant":"acme"}`},
	}}
}

// TestPodResolverRefusesPodsOutsideTheTaskNamespace (#2688): a token whose
// ServiceAccount is in another namespace, or in none, is refused before the
// pod is read, even when a pod of that name with a valid annotation exists
// there; the task namespace still resolves.
func TestPodResolverRefusesPodsOutsideTheTaskNamespace(t *testing.T) {
	now := time.Now()
	cs := fake.NewClientset(annotatedPod("other", now), annotatedPod("leoflow", now))
	r := NewPodResolver(cs, "leoflow")
	for _, ns := range []string{"other", ""} {
		_, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: ns, PodName: "p", PodUID: "uid-1"})
		if err == nil || !strings.Contains(err.Error(), "not the task namespace") {
			t.Errorf("reviewed namespace %q: err = %v, want a refusal", ns, err)
		}
		if _, err := r.ResolveTaskInstance(context.Background(), agentrpc.ReviewedPod{Namespace: ns, PodName: "p", PodUID: "uid-1"}); err == nil {
			t.Errorf("reviewed namespace %q: ResolveTaskInstance resolved", ns)
		}
	}
	for _, a := range cs.Actions() {
		if a.GetNamespace() != "leoflow" && a.GetVerb() == "get" {
			t.Errorf("the resolver read a pod in %q", a.GetNamespace())
		}
	}
	if id, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"}); err != nil || id.TaskInstanceID != "ti-1" {
		t.Errorf("task namespace: %+v, %v", id, err)
	}
}

// TestPodResolverWithoutNamespaceUsesDefault: a resolver built with no task
// namespace reads "default", where the executor then creates pods.
func TestPodResolverWithoutNamespaceUsesDefault(t *testing.T) {
	r := NewPodResolver(fake.NewClientset(annotatedPod("default", time.Now())), "")
	if _, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "default", PodName: "p", PodUID: "uid-1"}); err != nil {
		t.Errorf("default namespace: %v", err)
	}
	if _, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"}); err == nil {
		t.Error("a pod outside default resolved")
	}
}

// TestPodResolverReportsTheTaskPodCreation: the attempt of a task pod began
// when the pod was created; a warm worker reports none.
func TestPodResolverReportsTheTaskPodCreation(t *testing.T) {
	created := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	warm := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "w", Namespace: "leoflow", UID: "uid-w", CreationTimestamp: metav1.NewTime(created),
		Labels: map[string]string{executor.WarmWorkerLabel: executor.WarmWorkerLabelValue, executor.WarmDagVersionLabel: "dv-1"},
	}}
	r := NewPodResolver(fake.NewClientset(annotatedPod("leoflow", created), warm), "leoflow")
	_, since, err := r.ResolveAgentSince(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"})
	if err != nil || !since.Equal(created) {
		t.Errorf("task pod: since = %v, %v, want %v", since, err, created)
	}
	_, since, err = r.ResolveAgentSince(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "w", PodUID: "uid-w"})
	if err != nil || !since.IsZero() {
		t.Errorf("warm pod: since = %v, %v, want zero", since, err)
	}
	if _, _, err := r.ResolveAgentSince(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "missing", PodUID: "x"}); err == nil {
		t.Error("a missing pod resolved")
	}
}
