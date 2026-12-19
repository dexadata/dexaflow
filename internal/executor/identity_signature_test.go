package executor

import (
	"context"
	"testing"
	"time"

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
	at, sig, ok := ParseIdentitySignature(ann[AgentIdentitySignatureAnnotation])
	if !ok {
		t.Fatalf("signature %q does not parse", ann[AgentIdentitySignatureAnnotation])
	}
	if d := time.Since(time.Unix(at, 0)); d < -time.Second || d > time.Minute {
		t.Errorf("signed at %d, want about now", at)
	}
	if want := "sig:" + string(TaskIdentityPayload(pods.Items[0].Name, at, raw)); sig != want {
		t.Errorf("signature = %q, want %q", sig, want)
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
	if pod.Labels[WarmTenantLabel] == "" || pod.Labels[WarmDagVersionLabel] == "" || pod.Name == "" {
		t.Fatalf("pod %q labels = %v, want a name, the tenant and dag_version", pod.Name, pod.Labels)
	}
	at, sig, ok := ParseIdentitySignature(pod.Annotations[AgentIdentitySignatureAnnotation])
	if !ok {
		t.Fatalf("signature %q does not parse", pod.Annotations[AgentIdentitySignatureAnnotation])
	}
	if want := "sig:" + string(WarmIdentityPayload(pod.Name, at, pod.Labels[WarmDagVersionLabel], pod.Labels[WarmTenantLabel])); sig != want {
		t.Errorf("signature = %q, want %q", sig, want)
	}
}

// TestIdentityPayloadsBindThePodAndTheSigningTime (#2688): the same identity
// signed for another pod name or at another time is another payload, so a
// signature cannot be copied onto a second pod.
func TestIdentityPayloadsBindThePodAndTheSigningTime(t *testing.T) {
	base := string(TaskIdentityPayload("p", 10, "a"))
	for name, other := range map[string][]byte{
		"pod":  TaskIdentityPayload("q", 10, "a"),
		"time": TaskIdentityPayload("p", 11, "a"),
		"kind": WarmIdentityPayload("p", 10, "a", ""),
	} {
		if string(other) == base {
			t.Errorf("a different %s gives the same payload", name)
		}
	}
	warm := string(WarmIdentityPayload("w", 10, "dv", "t"))
	for name, other := range map[string][]byte{
		"pod":    WarmIdentityPayload("x", 10, "dv", "t"),
		"time":   WarmIdentityPayload("w", 11, "dv", "t"),
		"tenant": WarmIdentityPayload("w", 10, "dv", "u"),
	} {
		if string(other) == warm {
			t.Errorf("a different warm %s gives the same payload", name)
		}
	}
}

// TestParseIdentitySignature: only "<unix seconds>.<mac>" parses.
func TestParseIdentitySignature(t *testing.T) {
	if at, sig, ok := ParseIdentitySignature("1700000000.abc"); !ok || at != 1700000000 || sig != "abc" {
		t.Errorf("valid value = %d %q %v", at, sig, ok)
	}
	for _, v := range []string{"", "abc", "x.abc", "1700000000.", "1700000000"} {
		if _, _, ok := ParseIdentitySignature(v); ok {
			t.Errorf("%q parses, want refused", v)
		}
	}
}

// TestDeclaredAnnotationsCannotSetTheSignature (#2688): an annotation a DAG or
// the operator declares under the signature's key never replaces the
// signature the executor stamps, nor stands in for one.
func TestDeclaredAnnotationsCannotSetTheSignature(t *testing.T) {
	cs := fake.NewClientset()
	e := NewKubernetesExecutor(cs, "leoflow")
	e.SetIdentitySigner(prefixSigner{})
	req := sampleReq()
	req.AgentTokenTransport = agentTransportExchange
	req.Execution.Annotations = map[string]string{AgentIdentitySignatureAnnotation: "1.forged"}
	if _, err := e.Execute(context.Background(), req); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	pods, _ := cs.CoreV1().Pods("leoflow").List(context.Background(), metav1.ListOptions{})
	if got := pods.Items[0].Annotations[AgentIdentitySignatureAnnotation]; got == "1.forged" {
		t.Errorf("signature = %q, the declared one", got)
	}
}
