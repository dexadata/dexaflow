package serverapp

import (
	"context"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/executor"
)

// TestTokenExchangeVerifiesPodIdentitySignatures locks the wiring of #2688:
// the exchange the scheduler side builds refuses a pod created after the
// upgrade grace without a signature, or with one made by another key, and
// resolves one signed with the key the executor is given, also during a
// secret rotation.
func TestTokenExchangeVerifiesPodIdentitySignatures(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Auth.AgentTokenTransport = config.AgentTokenTransportExchange
	cfg.Executor.Type = "kubernetes"
	cfg.Executor.TaskNamespace = "leoflow"
	cfg.Auth.JWT.Secret = "current"
	cfg.Auth.JWT.PreviousSecrets = []string{"before"}

	const raw = `{"ti":"ti-1","tenant":"acme","dag":"d","run":"r","task":"t","try":1}`
	late := time.Now().Add(time.Hour)
	pod := func(name, sig string) *corev1.Pod {
		ann := map[string]string{executor.AgentIdentityAnnotation: raw}
		if sig != "" {
			ann[executor.AgentIdentitySignatureAnnotation] = sig
		}
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "leoflow", UID: types.UID("uid-" + name), CreationTimestamp: metav1.NewTime(late), Annotations: ann,
		}}
	}
	sign := func(secret, name string) string {
		c := &config.ServerConfig{}
		c.Auth.JWT.Secret = secret
		at := late.Unix()
		return strconv.FormatInt(at, 10) + "." + podIdentityMAC(c).Sign(executor.TaskIdentityPayload(name, at, raw))
	}
	cs := fake.NewClientset(pod("signed", sign("current", "signed")), pod("rotated", sign("before", "rotated")),
		pod("unsigned", ""), pod("forged", sign("other", "forged")))
	xchg, err := buildTokenExchange(cfg, func() (kubernetes.Interface, error) { return cs, nil })
	if err != nil || xchg == nil {
		t.Fatalf("buildTokenExchange: %v, %v", xchg, err)
	}
	for name, ok := range map[string]bool{"signed": true, "rotated": true, "unsigned": false, "forged": false} {
		_, err := xchg.resolver.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: name, PodUID: "uid-" + name})
		if (err == nil) != ok {
			t.Errorf("%s pod: err = %v, want resolved %v", name, err, ok)
		}
	}
}

// TestDispatchSignsThePodsTheExchangeVerifies locks the signing side of
// #2688: the task pods and warm pods the scheduler side creates carry a
// signature the exchange it builds accepts, so a dropped signer cannot leave
// every pod refused once it outlives the upgrade.
func TestDispatchSignsThePodsTheExchangeVerifies(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Auth.AgentTokenTransport = config.AgentTokenTransportExchange
	cfg.Executor.Type = "kubernetes"
	cfg.Executor.TaskNamespace = "leoflow"
	cfg.Auth.JWT.Secret = "current"

	cs := fake.NewClientset()
	// The apiserver stamps the creation time; the fake one does not.
	cs.PrependReactor("create", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		p := a.(k8stesting.CreateAction).GetObject().(*corev1.Pod)
		p.CreationTimestamp = metav1.NewTime(time.Now().Add(time.Second))
		p.UID = types.UID("uid-" + p.Name)
		return false, nil, nil
	})
	xchg, err := buildTokenExchange(cfg, func() (kubernetes.Interface, error) { return cs, nil })
	if err != nil || xchg == nil {
		t.Fatalf("buildTokenExchange: %v, %v", xchg, err)
	}

	req := executor.Request{
		TaskInstanceID: "ti-1", TenantID: "acme", DagID: "d", RunID: "r", TaskID: "t", TryNumber: 1,
		Image: "img:v1", ControlPlaneAddr: "cp:9000", AgentTokenTransport: config.AgentTokenTransportExchange,
	}
	if _, err = newTaskPodExecutor(cs, cfg).Execute(context.Background(), req); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	spec := func(w executor.WarmTarget) (executor.WarmPodSpec, error) {
		return executor.WarmPodSpec{DagVersionID: w.DagVersionID, TenantID: "acme", Image: w.Image, BootstrapToken: "tok"}, nil
	}
	if _, err = newWarmPodClient(cs, cfg, spec).CreateWarmPod(context.Background(), executor.WarmTarget{DagVersionID: "dv1", Image: "img"}, "", ""); err != nil {
		t.Fatalf("CreateWarmPod: %v", err)
	}
	pods, err := cs.CoreV1().Pods("leoflow").List(context.Background(), metav1.ListOptions{})
	if err != nil || len(pods.Items) != 2 {
		t.Fatalf("pods = %v, %v", pods, err)
	}
	for _, p := range pods.Items {
		if _, err := xchg.resolver.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: p.Name, PodUID: string(p.UID)}); err != nil {
			t.Errorf("pod %s: %v", p.Name, err)
		}
	}
}
