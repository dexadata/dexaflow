package serverapp

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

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
	late := time.Now().Add(unsignedPodGrace + time.Hour)
	pod := func(name, sig string) *corev1.Pod {
		ann := map[string]string{executor.AgentIdentityAnnotation: raw}
		if sig != "" {
			ann[executor.AgentIdentitySignatureAnnotation] = sig
		}
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "leoflow", UID: types.UID("uid-" + name), CreationTimestamp: metav1.NewTime(late), Annotations: ann,
		}}
	}
	signed := podIdentityMAC(cfg).Sign(executor.TaskIdentityPayload(raw))
	old := &config.ServerConfig{}
	old.Auth.JWT.Secret = "before"
	signedBefore := podIdentityMAC(old).Sign(executor.TaskIdentityPayload(raw))
	other := &config.ServerConfig{}
	other.Auth.JWT.Secret = "other"
	forged := podIdentityMAC(other).Sign(executor.TaskIdentityPayload(raw))

	cs := fake.NewClientset(pod("signed", signed), pod("rotated", signedBefore), pod("unsigned", ""), pod("forged", forged))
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
