package executor

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// prefixSigner is a recognizable stand-in for the control plane's MAC.
type prefixSigner struct{}

func (prefixSigner) Sign(payload []byte) string { return "sig:" + string(payload) }

// TestTaskPodCarriesItsIdentitySignature (#2688): under the exchange
// transport the task pod the executor creates carries the signature of the
// exact identity annotation it carries.
func TestTaskPodCarriesItsIdentitySignature(t *testing.T) {
	cs := fake.NewClientset()
	e := NewKubernetesExecutor(cs, "leoflow")
	e.SetIdentitySigner(prefixSigner{})
	req := sampleReq()
	req.AgentTokenTransport = agentTransportExchange
	if _, err := e.Execute(context.Background(), req); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	pods, err := cs.CoreV1().Pods("leoflow").List(context.Background(), metav1.ListOptions{})
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("pods = %v, %v", pods, err)
	}
	ann := pods.Items[0].Annotations
	raw := ann[AgentIdentityAnnotation]
	if raw == "" {
		t.Fatal("no identity annotation")
	}
	if got, want := ann[AgentIdentitySignatureAnnotation], "sig:"+string(TaskIdentityPayload(raw)); got != want {
		t.Errorf("signature = %q, want %q", got, want)
	}
}

// TestEnvVarTaskPodCarriesNoSignature: the env-var transport stamps no
// identity, so there is nothing to sign.
func TestEnvVarTaskPodCarriesNoSignature(t *testing.T) {
	cs := fake.NewClientset()
	e := NewKubernetesExecutor(cs, "leoflow")
	e.SetIdentitySigner(prefixSigner{})
	if _, err := e.Execute(context.Background(), sampleReq()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	pods, _ := cs.CoreV1().Pods("leoflow").List(context.Background(), metav1.ListOptions{})
	if _, ok := pods.Items[0].Annotations[AgentIdentitySignatureAnnotation]; ok {
		t.Error("an env-var pod must carry no signature")
	}
}

// TestWarmPodCarriesItsIdentitySignature (#2688): a warm pod carries the
// signature of the dag_version and tenant labels the exchange reads.
func TestWarmPodCarriesItsIdentitySignature(t *testing.T) {
	cs := fake.NewClientset()
	newSpec := func(t WarmTarget) (WarmPodSpec, error) {
		return WarmPodSpec{DagVersionID: t.DagVersionID, TenantID: "acme-uuid", Image: t.Image, BootstrapToken: "tok"}, nil
	}
	k := NewKubernetesWarmPods(cs, "leoflow", newSpec)
	k.SetIdentitySigner(prefixSigner{})
	if _, err := k.CreateWarmPod(context.Background(), WarmTarget{DagVersionID: "dv1", Image: "img"}, "", ""); err != nil {
		t.Fatalf("CreateWarmPod: %v", err)
	}
	pods, _ := cs.CoreV1().Pods("leoflow").List(context.Background(), metav1.ListOptions{})
	pod := pods.Items[0]
	want := "sig:" + string(WarmIdentityPayload(pod.Labels[WarmDagVersionLabel], pod.Labels[WarmTenantLabel]))
	if pod.Labels[WarmTenantLabel] == "" || pod.Labels[WarmDagVersionLabel] == "" {
		t.Fatalf("labels = %v, want the tenant and dag_version", pod.Labels)
	}
	if got := pod.Annotations[AgentIdentitySignatureAnnotation]; got != want {
		t.Errorf("signature = %q, want %q", got, want)
	}
}
