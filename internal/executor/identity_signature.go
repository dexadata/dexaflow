package executor

import corev1 "k8s.io/api/core/v1"

// AgentIdentitySignatureAnnotation carries the control plane's signature of the
// identity a pod claims for the agent token exchange (#2688): of the
// AgentIdentityAnnotation payload on a task pod, of the dag_version and tenant
// labels on a warm pod. The exchange refuses a pod whose signature does not
// verify, so a pod created or edited by anyone else in the task namespace
// cannot claim an attempt or a tenant.
const AgentIdentitySignatureAnnotation = "leoflow.io/agent-identity-sig"

// IdentitySigner signs the identity payload of a pod. *auth.PodIdentityMAC
// satisfies it.
type IdentitySigner interface {
	Sign(payload []byte) string
}

// TaskIdentityPayload is what a task pod's signature covers: its
// AgentIdentityAnnotation value, under a prefix that keeps it apart from a
// warm pod's.
func TaskIdentityPayload(annotation string) []byte {
	return []byte("task\x00" + annotation)
}

// WarmIdentityPayload is what a warm pod's signature covers: the dag_version
// pool and the tenant the exchange reads off its labels.
func WarmIdentityPayload(dagVersion, tenant string) []byte {
	return []byte("warm\x00" + dagVersion + "\x00" + tenant)
}

// signTaskPod stamps the signature of a task pod's identity annotation. A pod
// without one (the env-var transport) or a nil signer is left as it is.
func signTaskPod(pod *corev1.Pod, signer IdentitySigner) {
	raw, ok := pod.Annotations[AgentIdentityAnnotation]
	if signer == nil || !ok {
		return
	}
	pod.Annotations[AgentIdentitySignatureAnnotation] = signer.Sign(TaskIdentityPayload(raw))
}

// signWarmPod stamps the signature of a warm pod's identity labels. A nil
// signer leaves the pod as it is.
func signWarmPod(pod *corev1.Pod, signer IdentitySigner) {
	if signer == nil {
		return
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[AgentIdentitySignatureAnnotation] = signer.Sign(
		WarmIdentityPayload(pod.Labels[WarmDagVersionLabel], pod.Labels[WarmTenantLabel]))
}
