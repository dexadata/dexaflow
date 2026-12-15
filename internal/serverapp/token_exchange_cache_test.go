package serverapp

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/executor"
	"github.com/dexadata/dexaflow/internal/kubeexchange"
)

// TestTokenExchangeReadsThePodCachesItIsHanded locks the wiring of #1623: the
// pod caches setupK8sDispatch hands the exchange reach its resolver, which then
// resolves a pod the apiserver (here, an empty fake) does not serve.
func TestTokenExchangeReadsThePodCachesItIsHanded(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Auth.AgentTokenTransport = config.AgentTokenTransportExchange
	cfg.Executor.Type = "kubernetes"
	cfg.Executor.TaskNamespace = "leoflow"
	xchg, err := buildTokenExchange(cfg, func() (kubernetes.Interface, error) { return fake.NewClientset(), nil })
	if err != nil || xchg == nil {
		t.Fatalf("buildTokenExchange: %v, %v", xchg, err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p", Namespace: "leoflow", UID: "u1",
		Annotations: map[string]string{executor.AgentIdentityAnnotation: `{"ti":"ti-1","tenant":"acme","dag":"d","run":"r","task":"t","try":1}`},
	}}
	xchg.podCaches().add(func(ns, name string) (*corev1.Pod, bool) {
		if ns == "leoflow" && name == "p" {
			return pod, true
		}
		return nil, false
	})
	id, err := xchg.resolver.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "u1"})
	if err != nil || id.TaskInstanceID != "ti-1" {
		t.Errorf("ResolveAgent = %+v, %v; want ti-1 from the handed cache", id, err)
	}
}

// TestPodCacheSinkWithoutExchangeDropsCaches: with the env-var transport
// there is no exchange, and handing it a cache is a no-op, not a panic.
func TestPodCacheSinkWithoutExchangeDropsCaches(t *testing.T) {
	var x *tokenExchange
	x.podCaches().add(kubeexchange.PodLookup(func(string, string) (*corev1.Pod, bool) { return nil, false }))
}

// TestPodCacheSinkHandsBuiltInformers: setupK8sDispatch hands the exchange
// the task pod informer and, with event refill, the warm pod informer; a nil
// informer (api-only role, refill off) hands nothing.
func TestPodCacheSinkHandsBuiltInformers(t *testing.T) {
	var got int
	sink := podCacheSink(func(kubeexchange.PodLookup) { got++ })
	sink.addTaskPods(nil)
	sink.addWarmPods(nil)
	if got != 0 {
		t.Fatalf("nil informers handed %d caches, want 0", got)
	}
	cs := fake.NewClientset()
	sink.addTaskPods(executor.NewPodInformer(cs, "leoflow"))
	wi, err := executor.NewWarmPodInformer(cs, "leoflow")
	if err != nil {
		t.Fatalf("NewWarmPodInformer: %v", err)
	}
	sink.addWarmPods(wi)
	if got != 2 {
		t.Errorf("handed %d caches, want the task and warm informers", got)
	}
}
