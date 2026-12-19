package executor

import (
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// AgentIdentitySignatureAnnotation carries the control plane's signature of the
// identity a pod claims for the agent token exchange (#2688). Its value is
// "<unix seconds>.<mac>": the time the pod was signed, then the signature of
// the pod's name, that time and its identity (the AgentIdentityAnnotation
// payload of a task pod, the dag_version and tenant labels of a warm pod).
// The exchange refuses a pod whose signature does not verify, so a pod
// created or edited by anyone else in the task namespace cannot claim an
// identity of its own choosing, nor carry the signature of another pod.
const AgentIdentitySignatureAnnotation = "leoflow.io/agent-identity-sig"

// IdentitySigner signs the identity payload of a pod. *auth.PodIdentityMAC
// satisfies it.
type IdentitySigner interface {
	Sign(payload []byte) string
}

// TaskIdentityPayload is what a task pod's signature covers: the pod's name,
// the time it was signed, and its AgentIdentityAnnotation value, under a
// prefix that keeps it apart from a warm pod's.
func TaskIdentityPayload(podName string, signedAt int64, annotation string) []byte {
	return []byte("task\x00" + podName + "\x00" + strconv.FormatInt(signedAt, 10) + "\x00" + annotation)
}

// WarmIdentityPayload is what a warm pod's signature covers: the pod's name,
// the time it was signed, and the dag_version pool and tenant the exchange
// reads off its labels.
func WarmIdentityPayload(podName string, signedAt int64, dagVersion, tenant string) []byte {
	return []byte("warm\x00" + podName + "\x00" + strconv.FormatInt(signedAt, 10) + "\x00" + dagVersion + "\x00" + tenant)
}

// ParseIdentitySignature splits an AgentIdentitySignatureAnnotation value
// into the time the pod was signed and its signature. ok is false for a value
// of any other shape.
func ParseIdentitySignature(v string) (signedAt int64, sig string, ok bool) {
	at, sig, found := strings.Cut(v, ".")
	if !found || sig == "" {
		return 0, "", false
	}
	signedAt, err := strconv.ParseInt(at, 10, 64)
	if err != nil {
		return 0, "", false
	}
	return signedAt, sig, true
}

// identitySignature is the AgentIdentitySignatureAnnotation value for a pod
// signed at now whose payload is payload(signedAt).
func identitySignature(signer IdentitySigner, now time.Time, payload func(signedAt int64) []byte) string {
	at := now.Unix()
	return strconv.FormatInt(at, 10) + "." + signer.Sign(payload(at))
}

// signTaskPod stamps the signature of a task pod's name and identity
// annotation. A pod without one (the env-var transport) or a nil signer is
// left as it is.
func signTaskPod(pod *corev1.Pod, signer IdentitySigner, now time.Time) {
	raw, ok := pod.Annotations[AgentIdentityAnnotation]
	if signer == nil || !ok {
		return
	}
	pod.Annotations[AgentIdentitySignatureAnnotation] = identitySignature(signer, now, func(at int64) []byte {
		return TaskIdentityPayload(pod.Name, at, raw)
	})
}

// signWarmPod stamps the signature of a warm pod's name and identity labels.
// A nil signer leaves the pod as it is.
func signWarmPod(pod *corev1.Pod, signer IdentitySigner, now time.Time) {
	if signer == nil {
		return
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[AgentIdentitySignatureAnnotation] = identitySignature(signer, now, func(at int64) []byte {
		return WarmIdentityPayload(pod.Name, at, pod.Labels[WarmDagVersionLabel], pod.Labels[WarmTenantLabel])
	})
}
