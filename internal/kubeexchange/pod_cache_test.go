package kubeexchange

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/executor"
)

// countGets counts the pod GETs a fake clientset serves.
func countGets(cs *fake.Clientset) *int {
	n := 0
	cs.PrependReactor("get", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
		n++
		return false, nil, nil
	})
	return &n
}

func taskPod(uid string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p", Namespace: "leoflow", UID: types.UID("uid-" + uid),
		Annotations: map[string]string{executor.AgentIdentityAnnotation: `{"ti":"ti-` + uid + `","tenant":"acme","dag":"ETL","run":"r","task":"t","try":1}`},
	}}
}

// staticCache is a PodLookup over a fixed set of pods.
func staticCache(pods ...*corev1.Pod) PodLookup {
	return func(ns, name string) (*corev1.Pod, bool) {
		for _, p := range pods {
			if p.Namespace == ns && p.Name == name {
				return p, true
			}
		}
		return nil, false
	}
}

// TestPodResolverReadsTheCacheFirst is #1623 item 2: a bootstrap cost a
// TokenReview and a pod GET; with an informer cache holding the pod the
// exchange makes no GET.
func TestPodResolverReadsTheCacheFirst(t *testing.T) {
	pod := taskPod("1")
	cs := fake.NewClientset(pod)
	gets := countGets(cs)
	r := NewPodResolver(cs, "leoflow")
	r.AddPodCache(staticCache(pod))
	id, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"})
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if id.TaskInstanceID != "ti-1" {
		t.Errorf("ti = %q, want ti-1", id.TaskInstanceID)
	}
	if *gets != 0 {
		t.Errorf("made %d pod GETs with the pod in the cache, want 0", *gets)
	}
}

// TestPodResolverFallsBackToAGetOnACacheMiss: a pod created a moment ago may
// not be in the cache yet; the exchange then reads it live, as before.
func TestPodResolverFallsBackToAGetOnACacheMiss(t *testing.T) {
	pod := taskPod("1")
	cs := fake.NewClientset(pod)
	gets := countGets(cs)
	r := NewPodResolver(cs, "leoflow")
	r.AddPodCache(staticCache())
	if _, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"}); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if *gets != 1 {
		t.Errorf("made %d pod GETs on a cache miss, want 1", *gets)
	}
}

// TestPodResolverDoesNotTrustAStaleCachedPod: when the cache holds an older
// pod of the same name (another UID), the identity comes from a live GET of
// the reviewed pod, never from the stale one.
func TestPodResolverDoesNotTrustAStaleCachedPod(t *testing.T) {
	stale := taskPod("old")
	live := taskPod("new")
	cs := fake.NewClientset(live)
	gets := countGets(cs)
	r := NewPodResolver(cs, "leoflow")
	r.AddPodCache(staticCache(stale))
	id, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-new"})
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if id.TaskInstanceID != "ti-new" || *gets != 1 {
		t.Errorf("ti = %q after %d GETs, want ti-new from one live GET", id.TaskInstanceID, *gets)
	}
}

// TestPodResolverReadsLiveWithoutAReviewedUID: the UID is what proves a cached
// pod is the reviewed one; a review without it is resolved live.
func TestPodResolverReadsLiveWithoutAReviewedUID(t *testing.T) {
	pod := taskPod("1")
	cs := fake.NewClientset(pod)
	gets := countGets(cs)
	r := NewPodResolver(cs, "leoflow")
	// A cached pod with no UID either: only the guard on the reviewed UID
	// keeps the two empty values from matching.
	noUID := pod.DeepCopy()
	noUID.UID = ""
	r.AddPodCache(staticCache(noUID))
	if _, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p"}); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if *gets != 1 {
		t.Errorf("made %d pod GETs without a reviewed UID, want 1", *gets)
	}
}

// TestPodResolverTriesEveryCache: the task pod informer and the warm pod
// informer each hold one kind of pod; a pod in the second is still a hit.
func TestPodResolverTriesEveryCache(t *testing.T) {
	pod := taskPod("1")
	cs := fake.NewClientset(pod)
	gets := countGets(cs)
	r := NewPodResolver(cs, "leoflow")
	r.AddPodCache(staticCache())
	r.AddPodCache(staticCache(pod))
	if _, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"}); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if *gets != 0 {
		t.Errorf("made %d pod GETs with the pod in the second cache, want 0", *gets)
	}
}
