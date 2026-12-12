package executor

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// TestPodInformerCachedPod serves the token exchange's pod read (#1623): a
// task pod in the cache is a hit, with the identity annotation the exchange
// reads; another namespace, an unknown name and a cold cache are misses that
// send the exchange to a live GET.
func TestPodInformerCachedPod(t *testing.T) {
	p := informerPod("p-run", "run-a", "extract", corev1.PodRunning)
	p.Annotations = map[string]string{AgentIdentityAnnotation: `{"ti":"ti-1"}`}
	cs := fake.NewClientset(p)
	pi := NewPodInformer(cs, "leoflow")
	if _, ok := pi.CachedPod("leoflow", "p-run"); ok {
		t.Error("a cache that has not synced reported a hit")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pi.Start(ctx)
	if !pi.WaitForCacheSync(ctx) {
		t.Fatal("cache did not sync")
	}
	got, ok := pi.CachedPod("leoflow", "p-run")
	if !ok || got.Annotations[AgentIdentityAnnotation] == "" {
		t.Errorf("CachedPod = %v, %v; want the pod with its identity annotation", got, ok)
	}
	if _, ok := pi.CachedPod("other", "p-run"); ok {
		t.Error("another namespace reported a hit")
	}
	if _, ok := pi.CachedPod("leoflow", "nope"); ok {
		t.Error("an unknown pod reported a hit")
	}
}

// TestWarmPodInformerCachedPod is the same read for warm workers, whose labels
// the exchange resolves the worker identity from.
func TestWarmPodInformerCachedPod(t *testing.T) {
	w := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "warm-1", Namespace: "leoflow",
		Labels: map[string]string{warmWorkerLabelKey: warmWorkerLabelVal, warmDagVersionLabelKey: "dv1"},
	}}
	wi, err := NewWarmPodInformer(fake.NewClientset(w), "leoflow")
	if err != nil {
		t.Fatalf("NewWarmPodInformer: %v", err)
	}
	if _, ok := wi.CachedPod("leoflow", "warm-1"); ok {
		t.Error("a cache that has not synced reported a hit")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wi.Start(ctx)
	if !wi.WaitForCacheSync(ctx) {
		t.Fatal("cache did not sync")
	}
	got, ok := wi.CachedPod("leoflow", "warm-1")
	if !ok || got.Labels[warmDagVersionLabelKey] != "dv1" {
		t.Errorf("CachedPod = %v, %v; want the warm pod with its labels", got, ok)
	}
	if _, ok := wi.CachedPod("other", "warm-1"); ok {
		t.Error("another namespace reported a hit")
	}
}
