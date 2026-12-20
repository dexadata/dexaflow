package kubeexchange

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/executor"
)

// signature is the annotation value the executor stamps for payload signed
// at at.
func signature(mac *auth.PodIdentityMAC, at time.Time, payload func(int64) []byte) string {
	return strconv.FormatInt(at.Unix(), 10) + "." + mac.Sign(payload(at.Unix()))
}

// signedPods returns a task pod "p" and a warm pod "w" created at created,
// signed with mac at created when mac is not nil.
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
		signPods(mac, created, task, warm)
	}
	return task, warm
}

// signPods signs task and warm, as named, at at.
func signPods(mac *auth.PodIdentityMAC, at time.Time, task, warm *corev1.Pod) {
	raw := task.Annotations[executor.AgentIdentityAnnotation]
	task.Annotations[executor.AgentIdentitySignatureAnnotation] = signature(mac, at, func(s int64) []byte {
		return executor.TaskIdentityPayload(task.Name, s, raw)
	})
	warm.Annotations[executor.AgentIdentitySignatureAnnotation] = signature(mac, at, func(s int64) []byte {
		return executor.WarmIdentityPayload(warm.Name, s, "dv1", "acme")
	})
}

func resolveBoth(r *PodResolver) (taskErr, warmErr error) {
	_, taskErr = r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"})
	_, warmErr = r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "w", PodUID: "uid-w"})
	return taskErr, warmErr
}

// verifying is a resolver over pods that verifies with mac from boot, its
// clock reading now.
func verifying(mac *auth.PodIdentityMAC, boot, now time.Time, pods ...*corev1.Pod) *PodResolver {
	objs := make([]k8sruntime.Object, 0, len(pods))
	for _, p := range pods {
		objs = append(objs, p)
	}
	r := NewPodResolver(fake.NewClientset(objs...), "leoflow")
	r.SetIdentityVerifier(mac, boot)
	r.now = func() time.Time { return now }
	return r
}

// TestResolverVerifiesTheIdentitySignature (#2688): with a verifier set, a
// pod signed by the control plane resolves, and one whose identity was edited
// after signing, or signed with another secret, is refused, task and warm,
// also when the pod is from before the resolver started.
func TestResolverVerifiesTheIdentitySignature(t *testing.T) {
	mac := auth.NewPodIdentityMAC("secret", nil)
	boot := time.Now()
	for _, created := range []time.Time{boot.Add(time.Minute), boot.Add(-time.Hour)} {
		task, warm := signedPods(mac, created)
		if terr, werr := resolveBoth(verifying(mac, boot, boot, task, warm)); terr != nil || werr != nil {
			t.Fatalf("signed pods created %s: task %v, warm %v", created, terr, werr)
		}

		task, warm = signedPods(mac, created)
		task.Annotations[executor.AgentIdentityAnnotation] = `{"ti":"ti-1","tenant":"other"}`
		warm.Labels[executor.WarmTenantLabel] = "other"
		if terr, werr := resolveBoth(verifying(mac, boot, boot, task, warm)); terr == nil || werr == nil || !strings.Contains(terr.Error(), "signature") {
			t.Errorf("edited identity created %s: task %v, warm %v; want both refused", created, terr, werr)
		}

		task, warm = signedPods(auth.NewPodIdentityMAC("someone else", nil), created)
		r := verifying(mac, boot, boot, task, warm)
		if terr, werr := resolveBoth(r); terr == nil || werr == nil {
			t.Errorf("foreign signature created %s: task %v, warm %v; want both refused", created, terr, werr)
		}
		if _, err := r.ResolveTaskInstance(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p", PodUID: "uid-1"}); err == nil {
			t.Error("ResolveTaskInstance must verify too")
		}

		task, warm = signedPods(mac, created)
		task.Annotations[executor.AgentIdentitySignatureAnnotation] = "not a signature"
		warm.Annotations[executor.AgentIdentitySignatureAnnotation] = "12."
		if terr, werr := resolveBoth(verifying(mac, boot, boot, task, warm)); terr == nil || werr == nil {
			t.Errorf("malformed signature created %s: task %v, warm %v; want both refused", created, terr, werr)
		}
	}
}

// TestResolverRefusesASignatureCopiedFromAnotherPod (#2688): a pod carrying
// the identity and signature of another pod is refused, whether it has
// another name or reuses the name of a deleted pod.
func TestResolverRefusesASignatureCopiedFromAnotherPod(t *testing.T) {
	mac := auth.NewPodIdentityMAC("secret", nil)
	boot := time.Now()
	created := boot.Add(time.Minute)

	task, warm := signedPods(mac, created)
	copyTask, copyWarm := signedPods(nil, created)
	copyTask.Name, copyTask.UID = "p2", "uid-2"
	copyWarm.Name, copyWarm.UID = "w2", "uid-w2"
	for k, v := range task.Annotations {
		copyTask.Annotations[k] = v
	}
	copyWarm.Annotations[executor.AgentIdentitySignatureAnnotation] = warm.Annotations[executor.AgentIdentitySignatureAnnotation]
	r := verifying(mac, boot, boot, task, warm, copyTask, copyWarm)
	if _, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "p2", PodUID: "uid-2"}); err == nil {
		t.Error("a task pod carrying another pod's signature resolved")
	}
	if _, err := r.ResolveAgent(context.Background(), agentrpc.ReviewedPod{Namespace: "leoflow", PodName: "w2", PodUID: "uid-w2"}); err == nil {
		t.Error("a warm pod carrying another pod's signature resolved")
	}

	// The same name, created again long after the signature was made.
	task, warm = signedPods(nil, created.Add(time.Hour))
	signPods(mac, created, task, warm)
	if terr, werr := resolveBoth(verifying(mac, boot, boot, task, warm)); terr == nil || werr == nil || !strings.Contains(terr.Error(), "signed for another pod") {
		t.Errorf("re-created pods: task %v, warm %v; want both refused", terr, werr)
	}
	// A signature made within the skew of the creation verifies.
	task, warm = signedPods(nil, created)
	signPods(mac, created.Add(-SignatureCreationSkew+time.Second), task, warm)
	if terr, werr := resolveBoth(verifying(mac, boot, boot, task, warm)); terr != nil || werr != nil {
		t.Errorf("signed within the skew: task %v, warm %v", terr, werr)
	}
}

// TestResolverAcceptsUnsignedPodsFromBeforeIt: a pod created before the
// resolver started (by a control plane that did not sign yet, during an
// upgrade) resolves unsigned, a warm one only during UnsignedWarmPodGrace;
// one created after it must be signed.
func TestResolverAcceptsUnsignedPodsFromBeforeIt(t *testing.T) {
	mac := auth.NewPodIdentityMAC("secret", nil)
	boot := time.Now()

	task, warm := signedPods(nil, boot.Add(-time.Minute))
	if terr, werr := resolveBoth(verifying(mac, boot, boot.Add(UnsignedWarmPodGrace-time.Second), task, warm)); terr != nil || werr != nil {
		t.Errorf("unsigned pods from before, in the grace: task %v, warm %v", terr, werr)
	}
	terr, werr := resolveBoth(verifying(mac, boot, boot.Add(UnsignedWarmPodGrace), task, warm))
	if terr != nil || werr == nil || !strings.Contains(werr.Error(), "grace") {
		t.Errorf("unsigned pods from before, after the grace: task %v, warm %v; want the task resolved and the warm refused", terr, werr)
	}

	task, warm = signedPods(nil, boot)
	if terr, werr := resolveBoth(verifying(mac, boot, boot, task, warm)); terr == nil || werr == nil || !strings.Contains(terr.Error(), "no identity signature") {
		t.Errorf("unsigned pods from after: task %v, warm %v; want both refused", terr, werr)
	}
}
