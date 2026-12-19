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
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/executor"
)

// signedPods returns a task pod and a warm pod created at created, signed
// with mac when it is not nil.
func signedPods(mac *auth.PodIdentityMAC, created time.Time) (task, warm *corev1.Pod) {
	task = annotatedPod("leoflow", created)
	warm = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "w", Namespace: "leoflow", UID: "uid-w", CreationTimestamp: metav1.NewTime(created),
		Labels: map[string]string{
			executor.WarmWorkerLabel: executor.WarmWorkerLabelValue, executor.WarmDagVersionLabel: "dv1",
			executor.WarmTenantLabel: "acme",
		},
		Annotations: map[string]string{},
	}}
	if mac != nil {
		task.Annotations[executor.AgentIdentitySignatureAnnotation] = mac.Sign(executor.TaskIdentityPayload(task.Annotations[executor.AgentIdentityAnnotation]))
		warm.Annotations[executor.AgentIdentitySignatureAnnotation] = mac.Sign(executor.WarmIdentityPayload("dv1", "acme"))
	}
	return task, warm
}

func resolveBoth(r *PodResolver) (taskErr, warmErr error) {
	_, taskErr = r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"})
	_, warmErr = r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "w", PodUID: "uid-w"})
	return taskErr, warmErr
}

// TestResolverVerifiesTheIdentitySignature (#2688): with a verifier set, a
// pod signed by the control plane resolves, and one whose identity was edited
// after signing, or signed with another secret, is refused, task and warm.
func TestResolverVerifiesTheIdentitySignature(t *testing.T) {
	mac := auth.NewPodIdentityMAC("secret", nil)
	boot := time.Now()
	created := boot.Add(time.Minute)

	task, warm := signedPods(mac, created)
	r := NewPodResolver(fake.NewClientset(task, warm), "leoflow")
	r.SetIdentityVerifier(mac, boot)
	if terr, werr := resolveBoth(r); terr != nil || werr != nil {
		t.Fatalf("signed pods: task %v, warm %v", terr, werr)
	}

	task, warm = signedPods(mac, created)
	task.Annotations[executor.AgentIdentityAnnotation] = `{"ti":"ti-1","tenant":"other"}`
	warm.Labels[executor.WarmTenantLabel] = "other"
	r = NewPodResolver(fake.NewClientset(task, warm), "leoflow")
	r.SetIdentityVerifier(mac, boot)
	if terr, werr := resolveBoth(r); terr == nil || werr == nil || !strings.Contains(terr.Error(), "signature") {
		t.Errorf("edited identity: task %v, warm %v; want both refused", terr, werr)
	}

	task, warm = signedPods(auth.NewPodIdentityMAC("someone else", nil), created)
	r = NewPodResolver(fake.NewClientset(task, warm), "leoflow")
	r.SetIdentityVerifier(mac, boot)
	if terr, werr := resolveBoth(r); terr == nil || werr == nil {
		t.Errorf("foreign signature: task %v, warm %v; want both refused", terr, werr)
	}
	if _, err := r.ResolveTaskInstance(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"}); err == nil {
		t.Error("ResolveTaskInstance must verify too")
	}
}

// TestResolverAcceptsUnsignedPodsFromBeforeIt: a pod created before the
// resolver started (by a control plane that did not sign yet, during an
// upgrade) resolves unsigned; one created after it must be signed.
func TestResolverAcceptsUnsignedPodsFromBeforeIt(t *testing.T) {
	mac := auth.NewPodIdentityMAC("secret", nil)
	boot := time.Now()

	task, warm := signedPods(nil, boot.Add(-time.Minute))
	r := NewPodResolver(fake.NewClientset(task, warm), "leoflow")
	r.SetIdentityVerifier(mac, boot)
	if terr, werr := resolveBoth(r); terr != nil || werr != nil {
		t.Errorf("unsigned pods from before: task %v, warm %v", terr, werr)
	}

	task, warm = signedPods(nil, boot.Add(time.Minute))
	r = NewPodResolver(fake.NewClientset(task, warm), "leoflow")
	r.SetIdentityVerifier(mac, boot)
	if terr, werr := resolveBoth(r); terr == nil || werr == nil || !strings.Contains(terr.Error(), "no identity signature") {
		t.Errorf("unsigned pods from after: task %v, warm %v; want both refused", terr, werr)
	}
}
