// Package kubeexchange implements the Kubernetes-backed half of the agent
// token-exchange transport (ADR 0055 Fix #3): validating a pod's projected
// ServiceAccount token via the apiserver TokenReview API, and resolving the
// reviewed pod to the task-instance identity the control plane stamped on it.
// Both satisfy the mockable interfaces in internal/agentrpc, so the exchange
// handler is unit-tested without a cluster; this concrete code is the Pro/K8s
// implementation the owed real-cluster e2e exercises.
package kubeexchange

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/executor"
)

// boundTokenPodNameKey / boundTokenPodUIDKey are the apiserver "extra" keys a
// bound (pod-scoped) ServiceAccount token carries in the TokenReview response
// (Kubernetes 1.22+ for BoundServiceAccountTokenVolume). ADR 0055 D7 pins these
// as the resolution keys; they are validated end-to-end by the owed real-cluster
// e2e against the target apiserver version.
const (
	boundTokenPodNameKey = "authentication.kubernetes.io/pod-name"
	boundTokenPodUIDKey  = "authentication.kubernetes.io/pod-uid"
)

// TokenReviewer validates a projected SA token against a fixed audience via the
// apiserver TokenReview API. It implements agentrpc.TokenReviewer.
type TokenReviewer struct {
	client   kubernetes.Interface
	audience string
}

var _ agentrpc.TokenReviewer = (*TokenReviewer)(nil)

// NewTokenReviewer builds a reviewer that asks the apiserver to validate tokens
// for the given control-plane audience. A token not valid for that audience is
// rejected by the apiserver (authenticated=false), so audience separation is
// enforced server-side, not by string comparison here.
func NewTokenReviewer(client kubernetes.Interface, audience string) *TokenReviewer {
	return &TokenReviewer{client: client, audience: audience}
}

// ReviewProjectedToken submits the token to the apiserver's TokenReview API,
// scoped to the control-plane audience, and returns the pod it was bound to. This
// is the single apiserver call in the exchange, made once per pod at bootstrap.
func (r *TokenReviewer) ReviewProjectedToken(ctx context.Context, token string) (agentrpc.ReviewedPod, error) {
	review := &authv1.TokenReview{
		Spec: authv1.TokenReviewSpec{Token: token, Audiences: []string{r.audience}},
	}
	out, err := r.client.AuthenticationV1().TokenReviews().Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		return agentrpc.ReviewedPod{}, fmt.Errorf("submitting token review: %w", err)
	}
	return reviewedPodFromStatus(out.Status)
}

// reviewedPodFromStatus extracts the pod reference from an authenticated bound
// token's review status. It is the pure parsing core (unit-tested): an
// unauthenticated review, or an authenticated-but-not-pod-bound token, is an
// error — never a resolvable caller.
func reviewedPodFromStatus(st authv1.TokenReviewStatus) (agentrpc.ReviewedPod, error) {
	if !st.Authenticated {
		if st.Error != "" {
			return agentrpc.ReviewedPod{}, fmt.Errorf("token review: not authenticated: %s", st.Error)
		}
		return agentrpc.ReviewedPod{}, errors.New("token review: not authenticated")
	}
	podName := firstExtra(st.User.Extra, boundTokenPodNameKey)
	if podName == "" {
		return agentrpc.ReviewedPod{}, errors.New("token review: token is not pod-bound (no pod-name in bound-token extra)")
	}
	return agentrpc.ReviewedPod{
		Namespace:      namespaceFromSAUsername(st.User.Username),
		PodName:        podName,
		PodUID:         firstExtra(st.User.Extra, boundTokenPodUIDKey),
		ServiceAccount: st.User.Username,
	}, nil
}

// firstExtra returns the first value of a TokenReview "extra" key, or "".
func firstExtra(extra map[string]authv1.ExtraValue, key string) string {
	if vals, ok := extra[key]; ok && len(vals) > 0 {
		return vals[0]
	}
	return ""
}

// namespaceFromSAUsername pulls the namespace out of a ServiceAccount username of
// the form "system:serviceaccount:<namespace>:<name>". Returns "" if it does not
// match, which the resolver refuses as outside the task namespace.
func namespaceFromSAUsername(username string) string {
	const prefix = "system:serviceaccount:"
	if !strings.HasPrefix(username, prefix) {
		return ""
	}
	parts := strings.Split(strings.TrimPrefix(username, prefix), ":")
	if len(parts) != 2 {
		return ""
	}
	return parts[0]
}

// PodLookup reads a pod from a cache the control plane already keeps (an
// informer), reporting false when it does not hold the pod.
type PodLookup func(namespace, name string) (*corev1.Pod, bool)

// PodResolver maps a reviewed pod to the task-instance identity the control plane
// stamped on it at dispatch. It implements agentrpc.PodTaskResolver.
//
// It reads the pod from the caches added with AddPodCache first, and from the
// apiserver when none holds it, so a bootstrap under the exchange transport
// costs one apiserver call (the TokenReview) instead of two (#1623).
type PodResolver struct {
	client    kubernetes.Interface
	namespace string
	// verifier checks the identity signature the control plane stamps on the
	// pods it creates (#2688); nil checks none. bootedAt is when this
	// resolver began verifying: a pod created before it may carry none, being
	// from a control plane that did not sign yet. now is the clock.
	verifier IdentityVerifier
	bootedAt time.Time
	now      func() time.Time

	mu     sync.RWMutex
	caches []PodLookup
}

// IdentityVerifier checks a pod identity signature. *auth.PodIdentityMAC
// satisfies it.
type IdentityVerifier interface {
	Verify(payload []byte, sig string) bool
}

// SetIdentityVerifier makes the resolver refuse a pod whose identity does not
// carry a valid control-plane signature (#2688), so a pod created or edited
// by anyone else in the task namespace cannot claim an identity of its own
// choosing, nor reuse the signature of another pod: the signature covers the
// pod's name and the time it was signed, which must sit within
// SignatureCreationSkew of the pod's creation.
//
// A pod created before bootedAt and carrying no signature comes from a
// control plane that did not sign yet, during an upgrade. Such a task pod is
// accepted with a warning: its credentials stay bounded by its attempt's
// lifetime ceiling. Such a warm pod, which has no ceiling, is accepted only
// for UnsignedWarmPodGrace after bootedAt, after which the pool replaces it.
// A pod created after bootedAt must be signed. Set it before the exchange
// serves.
func (r *PodResolver) SetIdentityVerifier(v IdentityVerifier, bootedAt time.Time) {
	r.verifier, r.bootedAt = v, bootedAt
	if r.now == nil {
		r.now = time.Now
	}
}

// SignatureCreationSkew is how far apart the time a pod was signed and its
// creation time may sit (#2688). The executor signs a pod right before it
// creates it, so a larger gap means the signature was made for another pod
// of the same name, deleted since.
const SignatureCreationSkew = 5 * time.Minute

// UnsignedWarmPodGrace is how long after the resolver starts verifying an
// unsigned warm pod from before it is still accepted (#2688): long enough for
// a rolling upgrade, after which the warm pool replaces it with a signed one.
const UnsignedWarmPodGrace = 15 * time.Minute

// checkSignature verifies the identity signature of got, whose identity
// payload for a signing time is payload. warm says got is a warm pod.
func (r *PodResolver) checkSignature(ns string, got *corev1.Pod, warm bool, payload func(signedAt int64) []byte) error {
	if r.verifier == nil {
		return nil
	}
	raw := got.Annotations[executor.AgentIdentitySignatureAnnotation]
	created := got.CreationTimestamp.Time
	if raw == "" {
		return r.checkUnsigned(ns, got, warm)
	}
	signedAt, sig, ok := executor.ParseIdentitySignature(raw)
	if !ok || !r.verifier.Verify(payload(signedAt), sig) {
		return fmt.Errorf("pod %s/%s identity signature does not verify", ns, got.Name)
	}
	if gap := created.Sub(time.Unix(signedAt, 0)).Abs(); gap > SignatureCreationSkew {
		return fmt.Errorf("pod %s/%s identity was signed %s away from the pod's creation, more than %s: it was signed for another pod", ns, got.Name, gap.Round(time.Second), SignatureCreationSkew)
	}
	return nil
}

// checkUnsigned decides on a pod that carries no identity signature.
func (r *PodResolver) checkUnsigned(ns string, got *corev1.Pod, warm bool) error {
	created := got.CreationTimestamp.Time
	if !created.Before(r.bootedAt) {
		return fmt.Errorf("pod %s/%s has no identity signature", ns, got.Name)
	}
	if warm && !r.now().Before(r.bootedAt.Add(UnsignedWarmPodGrace)) {
		return fmt.Errorf("warm pod %s/%s has no identity signature and the upgrade grace of %s is over", ns, got.Name, UnsignedWarmPodGrace)
	}
	slog.Warn("accepting a pod without an identity signature: it was created before this control plane signed pods",
		"namespace", ns, "pod", got.Name, "created", created, "warm", warm)
	return nil
}

// AddPodCache adds a cache the resolver reads a reviewed pod from before it
// asks the apiserver. The informers start after the exchange is wired, so
// they are added once they exist; it is safe to call while the exchange
// serves. A cached pod is used only when its UID is the one the TokenReview
// bound the token to, so a stale entry for a reused name is never read.
func (r *PodResolver) AddPodCache(l PodLookup) {
	if l == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.caches = append(r.caches, l)
}

// cachedPod returns the reviewed pod from a cache, or nil. Without a reviewed
// UID nothing proves a cached pod is the one the token is bound to, so the
// caches are not read.
func (r *PodResolver) cachedPod(ns string, pod agentrpc.ReviewedPod) *corev1.Pod {
	if pod.PodUID == "" {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, l := range r.caches {
		if got, ok := l(ns, pod.PodName); ok && got != nil && string(got.UID) == pod.PodUID {
			return got
		}
	}
	return nil
}

var _ agentrpc.PodTaskResolver = (*PodResolver)(nil)

// PodResolver must keep reporting the attempt origin: ExchangeToken finds the
// method by type assertion, so a signature drift would silently mint from now.
var _ agentrpc.AttemptOriginResolver = (*PodResolver)(nil)

// NewPodResolver builds a resolver that reads pods from the task namespace and
// refuses a reviewed pod from any other.
func NewPodResolver(client kubernetes.Interface, namespace string) *PodResolver {
	return &PodResolver{client: client, namespace: namespace}
}

// ResolveAgent fetches the reviewed pod once and resolves it to an agent identity,
// branching on the warm-worker LABEL (ADR 0058 D1): a pod carrying
// executor.WarmWorkerLabel resolves to a WORKER-scoped identity (its dag_version
// pool + tenant from labels, its worker id from the pod name, no task claims); any
// other pod resolves to the task instance the executor stamped on it, exactly as
// ResolveTaskInstance does. A UID mismatch (a name reused by a newer pod) fails
// closed for both flavors.
func (r *PodResolver) ResolveAgent(ctx context.Context, pod agentrpc.ReviewedPod) (auth.AgentIdentity, error) {
	id, _, err := r.ResolveAgentSince(ctx, pod)
	return id, err
}

// ResolveAgentSince is ResolveAgent plus when the attempt began: the creation
// time of a task pod, so a pod that exchanges its token again keeps its
// attempt's credential lifetime ceiling (#2688). A warm worker serves many
// attempts over its life and gets a zero time, which mints from now.
func (r *PodResolver) ResolveAgentSince(ctx context.Context, pod agentrpc.ReviewedPod) (auth.AgentIdentity, time.Time, error) {
	ns, got, err := r.getReviewedPod(ctx, pod)
	if err != nil {
		return auth.AgentIdentity{}, time.Time{}, err
	}
	if got.Labels[executor.WarmWorkerLabel] == executor.WarmWorkerLabelValue {
		payload := func(at int64) []byte {
			return executor.WarmIdentityPayload(got.Name, at, got.Labels[executor.WarmDagVersionLabel], got.Labels[executor.WarmTenantLabel])
		}
		if serr := r.checkSignature(ns, got, true, payload); serr != nil {
			return auth.AgentIdentity{}, time.Time{}, serr
		}
		dagVersion := got.Labels[executor.WarmDagVersionLabel]
		if dagVersion == "" {
			return auth.AgentIdentity{}, time.Time{}, fmt.Errorf("warm pod %s/%s has no %s label", ns, pod.PodName, executor.WarmDagVersionLabel)
		}
		workerID := pod.PodName
		if workerID == "" {
			workerID = pod.PodUID
		}
		return auth.AgentIdentity{
			Scope:        auth.ScopeWarmWorker,
			DagVersionID: dagVersion,
			TenantID:     got.Labels[executor.WarmTenantLabel],
			WorkerID:     workerID,
		}, time.Time{}, nil
	}
	if serr := r.checkSignature(ns, got, false, taskPayload(got)); serr != nil {
		return auth.AgentIdentity{}, time.Time{}, serr
	}
	id, err := taskIdentityFromPod(ns, pod.PodName, got)
	return id, got.CreationTimestamp.Time, err
}

// taskPayload is the signed payload of a task pod for a signing time.
func taskPayload(got *corev1.Pod) func(signedAt int64) []byte {
	return func(at int64) []byte {
		return executor.TaskIdentityPayload(got.Name, at, got.Annotations[executor.AgentIdentityAnnotation])
	}
}

// ResolveTaskInstance resolves the reviewed pod to the task instance the executor
// stamped on it (the shared executor.AgentIdentityAnnotation contract), so the
// minted JWT is scoped to the true attempt rather than a lossy label read. It is
// the pure task path — a warm pod has no task instance and is an error here; the
// exchange takes the warm branch via ResolveAgent instead. A UID mismatch or a
// missing annotation fails closed.
func (r *PodResolver) ResolveTaskInstance(ctx context.Context, pod agentrpc.ReviewedPod) (auth.AgentIdentity, error) {
	ns, got, err := r.getReviewedPod(ctx, pod)
	if err != nil {
		return auth.AgentIdentity{}, err
	}
	if serr := r.checkSignature(ns, got, false, taskPayload(got)); serr != nil {
		return auth.AgentIdentity{}, serr
	}
	return taskIdentityFromPod(ns, pod.PodName, got)
}

// getReviewedPod reads the reviewed pod from the task namespace, from a cache
// when one holds it with the reviewed UID and live otherwise, and guards
// against a stale pod whose name was reused by a newer UID. A token whose
// ServiceAccount lives in another namespace is refused before any read (#2688):
// only the control plane creates task pods, and only in the task namespace, so a
// pod elsewhere cannot be one of them, whatever its annotation says.
func (r *PodResolver) getReviewedPod(ctx context.Context, pod agentrpc.ReviewedPod) (string, *corev1.Pod, error) {
	ns := r.taskNamespace()
	if pod.Namespace != ns {
		return ns, nil, fmt.Errorf("reviewed pod %s is in namespace %q, not the task namespace %q", pod.PodName, pod.Namespace, ns)
	}
	if got := r.cachedPod(ns, pod); got != nil {
		return ns, got, nil
	}
	got, err := r.client.CoreV1().Pods(ns).Get(ctx, pod.PodName, metav1.GetOptions{})
	if err != nil {
		return ns, nil, fmt.Errorf("getting pod %s/%s: %w", ns, pod.PodName, err)
	}
	if pod.PodUID != "" && string(got.UID) != pod.PodUID {
		return ns, nil, fmt.Errorf("pod %s/%s uid mismatch: reviewed %q, current %q (stale pod)", ns, pod.PodName, pod.PodUID, got.UID)
	}
	return ns, got, nil
}

// taskNamespace is the namespace task pods run in: the configured one, or
// "default" when none is, as the executor does.
func (r *PodResolver) taskNamespace() string {
	if r.namespace == "" {
		return "default"
	}
	return r.namespace
}

// taskIdentityFromPod reads the executor-stamped identity annotation off a fetched
// pod into a task-scoped AgentIdentity, failing closed on a missing/empty
// annotation or a missing task instance id.
func taskIdentityFromPod(ns, podName string, got *corev1.Pod) (auth.AgentIdentity, error) {
	raw, ok := got.Annotations[executor.AgentIdentityAnnotation]
	if !ok || raw == "" {
		return auth.AgentIdentity{}, fmt.Errorf("pod %s/%s has no %s annotation", ns, podName, executor.AgentIdentityAnnotation)
	}
	id, err := executor.ParseAgentIdentity(raw)
	if err != nil {
		return auth.AgentIdentity{}, err
	}
	if id.TaskInstanceID == "" {
		return auth.AgentIdentity{}, fmt.Errorf("pod %s/%s identity annotation carries no task instance id", ns, podName)
	}
	out := auth.AgentIdentity{
		TaskInstanceID: id.TaskInstanceID,
		TenantID:       id.TenantID,
		DagID:          id.DagID,
		RunID:          id.RunID,
		TaskID:         id.TaskID,
		TryNumber:      id.TryNumber,
	}
	// A pod annotated before the attempt epoch existed carries none, and the
	// exchanged token stays a legacy one (ADR 0051 amendment): it is never
	// upgraded to the row's current epoch, which may belong to a replacement.
	if id.AttemptEpoch != nil {
		out.AttemptEpoch, out.HasAttemptEpoch = *id.AttemptEpoch, true
	}
	return out, nil
}
