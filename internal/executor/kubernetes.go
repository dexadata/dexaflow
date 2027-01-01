package executor

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/dexadata/dexaflow/internal/domain"
)

// KubernetesExecutor runs each task as an ephemeral pod (ADR 0002).
type KubernetesExecutor struct {
	clientset kubernetes.Interface
	namespace string
	// signer signs the identity annotation of each task pod for the token
	// exchange (#2688); nil stamps no signature.
	signer  IdentitySigner
	staging StagingStore
	// teardown meters a reap teardown that fell back from stop-in-place to
	// delete (ADR 0052 amendment); nil leaves it unmetered.
	teardown DecisionRecorder
	// decisions meters staging and executor decisions and errors; nil leaves it unmetered.
	decisions DecisionRecorder
	// logger logs operational warnings and errors; nil falls back to slog.Default().
	logger *slog.Logger
	// pods meters every task pod create (count by result, API latency); nil
	// leaves it unmetered.
	pods PodCreationRecorder
}

// PodCreationRecorder meters task pod creates. observability.Metrics
// implements it.
type PodCreationRecorder interface {
	// ObservePodCreation records one pod create for dagID: result is "success"
	// or "error" (ADR 0010), d the API call's latency.
	ObservePodCreation(dagID, result string, d time.Duration)
}

// SetPodMetrics wires the recorder that meters task pod creates
// (dexaflow_pods_created_total, dexaflow_task_pod_creation_duration_seconds).
func (e *KubernetesExecutor) SetPodMetrics(r PodCreationRecorder) { e.pods = r }

// SetIdentitySigner makes every task pod this executor creates carry the
// signature of its identity annotation (#2688).
func (e *KubernetesExecutor) SetIdentitySigner(s IdentitySigner) { e.signer = s }

// SetTeardownRecorder wires the recorder that meters
// reap_teardown_delete_fallback: a started pod a reap could not stop in place
// (the patch was refused) and deleted instead.
func (e *KubernetesExecutor) SetTeardownRecorder(r DecisionRecorder) { e.teardown = r }

// SetDecisionRecorder wires the recorder that meters decisions and errors
// (such as staging_pvc_delete_error).
func (e *KubernetesExecutor) SetDecisionRecorder(r DecisionRecorder) { e.decisions = r }

// SetLogger wires the logger used for executor operational messages.
func (e *KubernetesExecutor) SetLogger(l *slog.Logger) { e.logger = l }

func (e *KubernetesExecutor) recordDecision(reason string) {
	if e.decisions != nil {
		e.decisions.RecordSchedulerDecision(reason)
	} else if e.teardown != nil {
		e.teardown.RecordSchedulerDecision(reason)
	}
}

func (e *KubernetesExecutor) log() *slog.Logger {
	if e.logger != nil {
		return e.logger
	}
	return slog.Default()
}

// SetStagingStore wires the metadatabase-backed staging-volume lifecycle store
// (ADR 0022). With no store set, provisioning is not recorded and GC is a no-op.
func (e *KubernetesExecutor) SetStagingStore(s StagingStore) { e.staging = s }

// NewKubernetesExecutor builds an executor creating pods in the given namespace.
func NewKubernetesExecutor(clientset kubernetes.Interface, namespace string) *KubernetesExecutor {
	if namespace == "" {
		namespace = "default"
	}
	return &KubernetesExecutor{clientset: clientset, namespace: namespace}
}

// Execute creates the task pod. The agent inside the pod reports state over gRPC.
// A dispatch failure is classified on this layer, where the apiserver's error
// types are known, into transient Backpressure (a ResourceQuota 403 or an APF
// 429), an Unavailable API (a 5xx, a connection refused or reset, the client
// deadline; ADR 0093) or a permanent Rejected, so the scheduler acts on the disposition without
// importing Kubernetes error types (ADR 0051 Phase 4). The cause is returned
// alongside so its text still feeds the scheduler's note/log.
func (e *KubernetesExecutor) Execute(ctx context.Context, req Request) (Disposition, error) {
	// The operator's execution allowlist (issue #629). The dispatcher already
	// refused a task that breaks it; this keeps any other Request builder from
	// placing a pod the operator did not allow.
	// The service account is checked too, except the operator's default task
	// ServiceAccount the dispatcher filled in for a task that named none: the
	// allowlist does not govern that one.
	authored := req.Execution
	if req.AuthoredExecution != nil {
		authored = *req.AuthoredExecution
	}
	if authored.ServiceAccount != "" && authored.ServiceAccount == req.DefaultServiceAccount {
		authored.ServiceAccount = ""
	}
	if err := req.ExecutionPolicy.CheckTask(domain.TaskSpec{TaskID: req.TaskID, Execution: &authored}); err != nil {
		return Refused, err
	}
	// An admission hook may have changed the service account (ADR 0100 §4); the
	// one the pod runs as must still be on the allowlist.
	if sa := req.Execution.ServiceAccount; req.AuthoredExecution != nil && sa != req.DefaultServiceAccount {
		if err := req.ExecutionPolicy.CheckServiceAccount(sa); err != nil {
			return Refused, fmt.Errorf("task %q: %w", req.TaskID, err)
		}
	}
	if err := req.ExecutionPolicy.CheckImage(req.Image); err != nil {
		return Refused, fmt.Errorf("task %q: %w", req.TaskID, err)
	}
	// Provision the run's shared staging PVC on first use (idempotent), before the
	// pod that mounts it (ADR 0022).
	if req.StagingClaim != "" {
		if err := e.ensureStagingClaim(ctx, req); err != nil {
			cause := fmt.Errorf("provisioning staging volume for task %s: %w", req.TaskID, err)
			return classifyDispatchError(cause), cause
		}
	}
	pod := BuildPod(req)
	signTaskPod(pod, e.signer, time.Now())
	start := time.Now()
	_, err := e.clientset.CoreV1().Pods(e.namespace).Create(ctx, pod, metav1.CreateOptions{})
	disp := Dispatched
	var cause error
	if err != nil {
		cause = fmt.Errorf("creating pod for task %s: %w", req.TaskID, err)
		disp = classifyDispatchError(cause)
	}
	if e.pods != nil {
		result := "success"
		if cause != nil {
			result = "error"
		}
		e.pods.ObservePodCreation(req.DagID, result, time.Since(start))
	}
	return disp, cause
}

// terminationMessagePath is where the task container surfaces its termination
// message. The agent writes its durable outcome record here and the reconciler
// reads it from pod status (ADR 0052); it is the Kubernetes default path, pinned
// explicitly so the contract does not rely on an implicit default.
const terminationMessagePath = "/dev/termination-log"

// pullPolicyOf is the image pull policy of a task or warm container:
// IfNotPresent unless the DAG's build set one.
func pullPolicyOf(declared string) corev1.PullPolicy {
	if declared == "" {
		return corev1.PullIfNotPresent
	}
	return corev1.PullPolicy(declared)
}

// BuildPod constructs the pod spec for a task instance. It is pure (modulo the
// random name suffix) and unit-tested independently of any cluster.
func BuildPod(req Request) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: podName(req),
			Labels: map[string]string{
				"leoflow.io/dag-id":     labelValue(req.DagID),
				"leoflow.io/task-id":    labelValue(req.TaskID),
				"leoflow.io/run-id":     labelValue(req.RunID),
				"leoflow.io/try-number": strconv.Itoa(req.TryNumber),
				// The attempt epoch tells two pods of one try apart (ADR 0051
				// amendment): teardown, presence and the reconciler's settle
				// all pin it, so a superseded pod is never mistaken for its
				// replacement (#1130, #901).
				podLabelAttemptEpoch:   strconv.Itoa(req.AttemptEpoch),
				"leoflow.io/tenant-id": labelValue(req.TenantID),
			},
			Annotations: leaderTermAnnotations(req.LeaderTerm, map[string]string{
				"leoflow.io/task-instance-id": req.TaskInstanceID,
				podAnnotationRawTaskID:        req.TaskID,
			}),
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			// Pod-level hardening: fsGroup for a non-root task so the kubelet makes
			// mounted volumes group-writable by the non-root user. nil (and thus
			// unset) when the task may run as root: see buildPodSecurityContext.
			SecurityContext: buildPodSecurityContext(req.PodSecurity),
			NodeSelector:    req.Execution.NodeSelector,
			Tolerations:     buildTolerations(req.Execution.Tolerations),
			// Placement and scheduling passthrough for a shared cluster (ADR 0054):
			// pin/spread/prioritize task pods and run accelerator (DRA) DAGs. Each
			// is applied verbatim from the declaration, mirroring tolerations; a
			// value left unset stays the zero value so a DAG that declares none is
			// byte-identical to today.
			PriorityClassName:             req.Execution.PriorityClassName,
			TerminationGracePeriodSeconds: req.Execution.TerminationGracePeriodSeconds,
			RuntimeClassName:              req.Execution.RuntimeClassName,
			TopologySpreadConstraints:     decodeStructuredSlice[corev1.TopologySpreadConstraint](req.Execution.TopologySpreadConstraints),
			Affinity:                      buildAffinity(req.Execution.Affinity),
			ResourceClaims:                decodeStructuredSlice[corev1.PodResourceClaim](req.Execution.ResourceClaims),
			// The task pod authenticates to the control plane with its own
			// per-task token over gRPC and never calls the Kubernetes API, so a
			// mounted ServiceAccount token is a credential handed to untrusted
			// code for no reason.
			AutomountServiceAccountToken: ptr(false),
			Containers: []corev1.Container{{
				Name:            "task",
				Image:           req.Image,
				ImagePullPolicy: pullPolicyOf(req.ImagePullPolicy),
				Env:             podEnv(req),
				Resources:       buildResources(req.Resources),
				SecurityContext: buildSecurityContext(req.PodSecurity),
				// Pin the termination-message contract explicitly rather than relying
				// on the Kubernetes default: the agent writes its durable outcome
				// record here before delivering the report, and the reconciler reads
				// it from pod status to recover a success whose report was lost (ADR
				// 0052). FallbackToLogsOnError is deliberately NOT set: it would
				// populate the message from the log tail, which is not a record.
				TerminationMessagePolicy: corev1.TerminationMessageReadFile,
				TerminationMessagePath:   terminationMessagePath,
			}},
		},
	}
	if deadline := podActiveDeadline(req); deadline > 0 {
		pod.Spec.ActiveDeadlineSeconds = &deadline
	}
	if req.Execution.ServiceAccount != "" {
		pod.Spec.ServiceAccountName = req.Execution.ServiceAccount
	}
	if req.Branch {
		// The reconciler settles a success record of a branch task only with
		// its decision (ADR 0064 D6). The key is under the reserved prefix, so
		// the DAG's own labels can neither set nor clear it.
		pod.Labels[podLabelBranch] = "true"
	}
	dropped := mergeMetadata(pod.Labels, req.Execution.Labels)
	dropped = append(dropped, mergeMetadata(pod.Annotations, req.Execution.Annotations)...)
	logDroppedMetadata(dropped, "tenant", req.TenantID, "dag", req.DagID, "run", req.RunID,
		"task", req.TaskID, "try", req.TryNumber, "pod", pod.Name)
	mountWritableTmp(pod, req.PodSecurity)
	mountStagingVolume(pod, req)
	mountSource(pod, req)
	mountAgentTLSCA(pod, req.AgentTLSCAConfigMap)
	mountTaskSecret(pod, req)
	mountAgentToken(pod, agentTokenOf(req))
	return pod
}

// podStartupHeadroom is how much longer than the declared execution timeout the
// pod's deadline runs, to absorb everything that happens between the two clocks
// that bound a task.
//
// The two clocks start at different moments. The kubelet counts
// activeDeadlineSeconds from pod.Status.StartTime, which is stamped BEFORE the
// image pull. The agent starts its own deadline inside its execute step, so
// everything between those two moments is spent on the kubelet's clock and none
// of it on the agent's: the image pull, the volume attach and mount, container
// start, the agent's token bootstrap and exchange, the gRPC dial, Register,
// GetTaskSpec, buildEnv (XCom fan-in and secret resolution, possibly over RPCs
// to an external backend) and the RUNNING report, whose retry has no budget of
// its own. The image pull dominates on a cold node. With the deadline set to the
// timeout itself the kubelet wins by that entire startup cost:
// systematically, on every task, not as a race.
//
// That inversion matters because of the layering: the AGENT owns the semantic
// timeout. It is what interrupts the user process at the boundary the author
// declared and reports "execution_timeout: task exceeded Xs limit", the only
// description that tells an operator a task was killed for running too long.
// The kubelet's deadline is only the backstop for an agent that can no longer
// enforce anything (crashed, wedged, partitioned), so it must never fire first:
// when it does, the pod is gone and the reason degrades to what Kubernetes
// observed from outside (see podFailureReason), which cannot name a timeout.
//
// The value is the dispatch-lost threshold, which is the window in which the
// control plane still presumes healthy startup and defers reaping a queued task.
// It is deliberately NOT a bound on startup: the dispatch-lost reaper checks the
// pod before failing anything and DEFERS while it is Pending or Running (see
// stale_queued_reap.go, #461), so a pod pulling an image for twenty minutes is
// never reaped for being slow. The threshold is where the control plane stops
// assuming a dispatch landed and starts looking: a suspicion threshold. Below
// it, nothing in this system has yet formed a view that the task is unhealthy,
// so the kubelet should not already be spending the author's execution budget.
// That is what makes the number the right size for the headroom, not any
// guarantee that startup fits inside it.
//
// It binds the compile-time DEFAULT (defaultDispatchLostThreshold), not
// ReaperConfig.DispatchLostThreshold, which the reaper reads at runtime. The two
// are the same number today because that field is not operator-tunable: nothing
// outside tests sets it, so this is a reuse of the constant, not a live
// coupling to the reaper's configured value. If a knob for it ever lands, this
// headroom will NOT follow it, and whether it should is a decision to make then:
// a longer reaper threshold widens the window in which a slow-starting pod is
// left alone, which is an argument for widening the headroom with it, but the
// pod deadline is also the operator's protection against an immortal pod.
//
// The termination grace is added on top of this rather than folded into it: the
// grace covers the tail (the agent shutting the child down and delivering its
// report after its own deadline fired), the headroom covers the head. Either
// alone leaves the kubelet able to preempt.
//
// A fixed headroom is not airtight, deliberately: a pathological image pull
// (cold node, multi-gigabyte image, a throttling registry) or a control-plane
// outage spanning the RUNNING pre-flight (which retries without a budget, by
// design) exceeds any constant, and then the kubelet fires first again and the
// timeout diagnosis is lost. The airtight variant is to anchor the AGENT's
// clock at process start instead of at execute, which makes it strictly earlier
// than the kubelet's for any non-negative headroom. That is not done here
// because it would fold the whole startup: the image pull above all, plus the
// token exchange and env build: into the author's declared budget, changing
// what execution_timeout means (it covers task execution).
const podStartupHeadroom = defaultDispatchLostThreshold

// podActiveDeadline returns the task pod's ActiveDeadlineSeconds: the user's
// declared timeout plus startup headroom and termination grace when set,
// otherwise the attempt credential ceiling as a floor, otherwise 0 (no
// deadline). The user's value is never shortened: a declared timeout is the
// author's bound to make, even one above the ceiling, and it is never merely
// matched either: the deadline outlasts it so the agent's own clock fires first
// and the operator sees the timeout named (podStartupHeadroom).
//
// The floor path takes no headroom. It is not a bound the agent races: nothing
// in the pod enforces the credential ceiling from inside, so there is no earlier
// clock to leave room for, and extending the pod past the ceiling only buys time
// in which its lapsed bearer can accomplish nothing.
//
// The floor exists because the agent's RUNNING and terminal reports retry for as
// long as the control plane is unreachable (by design: a report that gives up is
// how a succeeded task ends up marked failed), so a pod with no deadline of its
// own would survive a total control-plane outage indefinitely, pinned Running
// with its requests held and blocking node scale-down. Past the credential
// ceiling the pod can do nothing useful (its bearer stops renewing and lapses)
// so that is the natural bound; a non-positive ceiling is the operator's "no
// ceiling" and applies no floor. When the pod hits the floor the kubelet kills
// it and the reconciler recovers the durable outcome record the agent wrote
// before its first report attempt, so no result is lost, only a stuck pod.
func podActiveDeadline(req Request) int64 {
	if req.TimeoutSeconds > 0 {
		return min(int64(req.TimeoutSeconds)+int64(podStartupHeadroom/time.Second)+podDeadlineGraceTerm(req), maxPodActiveDeadline)
	}
	if req.AttemptLifetimeCeilingSeconds > 0 {
		return min(req.AttemptLifetimeCeilingSeconds, maxPodActiveDeadline)
	}
	return 0
}

// maxPodActiveDeadline is the largest activeDeadlineSeconds the apiserver will
// accept: it validates the field into [1, math.MaxInt32] at pod CREATE (#910).
//
// The clamp matters because the deadline is no longer the user's value but a
// SUM of it with the startup headroom and the grace term. A declared timeout
// near MaxInt32 is absurd on its face: 68 years, so a typo or a generated
// spec, but before the sum it still produced a valid pod, one whose deadline
// nothing would ever reach; with the sum it breaches the bound and the pod is
// rejected at CREATE, turning an absurd-but-harmless declaration into a
// permanently Rejected dispatch. Clamping keeps the harmless outcome. The
// credential-ceiling branch is clamped too: it is an operator-configured int64
// and can breach the bound without any sum at all.
const maxPodActiveDeadline = math.MaxInt32

// maxDeadlineGraceTerm caps how much of a declared terminationGracePeriodSeconds
// the pod deadline will budget (#910).
//
// The declaration is unvalidated: domain.Execution carries it as a bare *int64
// with no bound anywhere, so a DAG may ask for 3600. Added verbatim that puts
// the deadline an hour past the declared execution_timeout, and the kubelet then
// grants that same hour of SIGTERM grace again on top of the deadline, so the
// pod can outlive the timeout its author declared by about two hours. The
// backstop has to stay a backstop.
//
// The term is capped rather than dropped because the tail it budgets is real:
// once the agent's own clock fires it still has to stop the child, write the
// durable outcome record and land one report RPC, and the kubelet must not
// preempt that. But the tail is not proportional to the declared grace. The
// agent gives the child a stop grace between SIGTERM and the SIGKILL of its
// whole process group (#943, #2854): the declaration less stopGraceReserve,
// capped at maxStopGrace (40 s), or the agent's 10 s default when the DAG
// declares none. What is left after that kill is bounded by the agent too: its
// execWaitDelay (10 s) caps the wait for an output pipe held open by a
// descendant that escaped the group. So the worst tail is the stop grace plus
// that delay plus one record write and one RPC, and a minute covers it.
const maxDeadlineGraceTerm = 60

// podDeadlineGraceTerm is the shutdown tail the pod deadline budgets for the
// agent: what the DAG declared, capped at maxDeadlineGraceTerm, else the
// Kubernetes default the kubelet applies to a pod that declares none. It is the
// deadline's grace TERM, not the pod's grace: the pod spec carries the
// declaration verbatim (see BuildPod); only the arithmetic here is bounded.
//
// The default fallback covers a declared 0 as well as an absent declaration. A
// grace-0 pod is SIGKILLed the instant the kubelet decides to stop it, so it has
// no post-deadline tail to size from the declaration at all; falling back keeps
// one arithmetic for every pod whose declaration says nothing usable, and the
// extra seconds cost nothing on a bound that only fires when the agent is dead.
func podDeadlineGraceTerm(req Request) int64 {
	g := req.Execution.TerminationGracePeriodSeconds
	if g == nil || *g <= 0 {
		return corev1.DefaultTerminationGracePeriodSeconds
	}
	return min(*g, maxDeadlineGraceTerm)
}

// Agent-token transport (ADR 0055 Fix #3). The env-var transport keeps the
// plaintext token on the pod spec (today's behavior); the exchange transport
// keeps it OFF and projects a ServiceAccount token instead.
const (
	agentTransportExchange = "exchange"
	// agentTokenVolumeName / agentTokenMountDir / agentTokenFile place the
	// projected ServiceAccount token the agent exchanges for a task-scoped JWT.
	agentTokenVolumeName = "leoflow-agent-token"
	agentTokenMountDir   = "/var/run/leoflow"
	agentTokenFile       = "token"
	// DefaultAgentTokenAudience is the projected token's audience when the request
	// does not set one: the control plane's TokenReviewer validates the projected
	// token against this exact audience on exchange, so both sides share the const.
	DefaultAgentTokenAudience = "leoflow-control-plane"
	// minProjectedTokenExpirationSeconds floors the projected token's lifetime so a
	// very short task's bootstrap credential is not already expired at exchange time
	// (ADR 0055 "Verify at implementation": ~10 min floor). It is also the default.
	minProjectedTokenExpirationSeconds int64 = 600
	// AgentIdentityAnnotation carries the exact (unsanitized) task-instance identity
	// the control plane resolves a reviewed pod to on exchange. Pod labels are
	// sanitized and lossy, so the resolver reads this instead. Written only under
	// the exchange transport, so the env-var default pod spec is unchanged. It is
	// exported so the pod → task-instance resolver reads the SAME contract that
	// wrote it (single-sourced, no drift).
	AgentIdentityAnnotation = "leoflow.io/agent-identity"
)

// PodIdentity is the JSON payload of AgentIdentityAnnotation: the full
// task-instance identity the control plane mints the exchanged JWT for.
type PodIdentity struct {
	TaskInstanceID string `json:"ti"`
	TenantID       string `json:"tenant"`
	DagID          string `json:"dag"`
	RunID          string `json:"run"`
	TaskID         string `json:"task"`
	TryNumber      int    `json:"try"`
	// AttemptEpoch is the execution of TryNumber this pod runs (ADR 0051
	// amendment). nil on a pod created before the epoch existed, which the
	// exchange then mints a legacy token for.
	AttemptEpoch *int `json:"epoch,omitempty"`
}

// ParseAgentIdentity decodes the AgentIdentityAnnotation payload. It is the read
// side of the identity contract mountAgentToken writes, used by the pod →
// task-instance resolver on the exchange path.
func ParseAgentIdentity(raw string) (PodIdentity, error) {
	var id PodIdentity
	if err := json.Unmarshal([]byte(raw), &id); err != nil {
		return PodIdentity{}, fmt.Errorf("decoding agent-identity annotation: %w", err)
	}
	return id, nil
}

// agentToken is the transport-independent description of how an agent's bootstrap
// bearer credential reaches a pod, shared by the task-pod (BuildPod) and warm-pod
// (BuildWarmPod) builders so the token transport is wired one way for both. A task
// pod fills identity so the exchange resolver can map the projected token back to
// its task instance; a warm worker leaves identity nil (it registers under its
// bearer's own identity, not a task instance), so no identity annotation is
// stamped for it.
type agentToken struct {
	transport         string
	token             string
	secretName        string
	secretKey         string
	audience          string
	expirationSeconds int64
	identity          *PodIdentity
}

// agentTokenOf projects a Request's token fields into the shared carrier, stamping
// the task-instance identity so the exchange path is byte-identical to before.
func agentTokenOf(req Request) agentToken {
	epoch := req.AttemptEpoch
	return agentToken{
		transport:         req.AgentTokenTransport,
		token:             req.AgentToken,
		secretName:        req.AgentTokenSecretName,
		secretKey:         req.AgentTokenSecretKey,
		audience:          req.AgentTokenAudience,
		expirationSeconds: req.AgentTokenExpirationSeconds,
		identity: &PodIdentity{
			TaskInstanceID: req.TaskInstanceID, TenantID: req.TenantID, DagID: req.DagID,
			RunID: req.RunID, TaskID: req.TaskID, TryNumber: req.TryNumber,
			AttemptEpoch: &epoch,
		},
	}
}

// usesExchange reports whether the token opted into the projected-token exchange
// transport. Empty / "envvar" is the default (plaintext env var).
func (t agentToken) usesExchange() bool { return t.transport == agentTransportExchange }

// env returns the env var(s) carrying (or pointing at) the agent's bearer
// credential, per the selected transport:
//   - env-var (default): a plaintext LEOFLOW_AGENT_TOKEN, today's behavior.
//   - exchange + SecretKeyRef fallback: LEOFLOW_AGENT_TOKEN sourced from a Secret.
//   - exchange (projected, primary): NO token env var at all, the agent reads the
//     projected token from LEOFLOW_AGENT_TOKEN_PATH and exchanges it. The path and
//     transport marker are added by pathEnv.
func (t agentToken) env() []corev1.EnvVar {
	if !t.usesExchange() {
		return []corev1.EnvVar{{Name: "LEOFLOW_AGENT_TOKEN", Value: t.token}}
	}
	if t.secretName != "" {
		key := t.secretKey
		if key == "" {
			key = agentTokenFile
		}
		return []corev1.EnvVar{{
			Name: "LEOFLOW_AGENT_TOKEN",
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: t.secretName},
				Key:                  key,
			}},
		}}
	}
	return nil // projected primary path: no token env var, only the path (pathEnv).
}

// pathEnv returns the transport marker + token-file path the agent reads under the
// projected exchange path, or nil for the env-var default and the SecretKeyRef
// fallback (whose token is already in LEOFLOW_AGENT_TOKEN), keeping those pod specs
// unchanged.
func (t agentToken) pathEnv() []corev1.EnvVar {
	if !t.usesExchange() || t.secretName != "" {
		return nil
	}
	return []corev1.EnvVar{
		{Name: "LEOFLOW_AGENT_TOKEN_TRANSPORT", Value: agentTransportExchange},
		{Name: "LEOFLOW_AGENT_TOKEN_PATH", Value: agentTokenMountDir + "/" + agentTokenFile},
	}
}

// mountAgentToken projects the ServiceAccount token the agent exchanges (ADR 0055
// Fix #3), and (for a task pod) stamps the identity annotation the control plane
// resolves the pod to on exchange. It is a no-op for the env-var default and for
// the SecretKeyRef fallback (neither projects a token), keeping those pod specs
// unchanged. A warm worker (identity nil) projects the token but stamps no
// task-instance identity: it authenticates its stream under its bootstrap bearer
// and serves any task of its dag_version, so a task identity would be wrong.
func mountAgentToken(pod *corev1.Pod, t agentToken) {
	if !t.usesExchange() || t.secretName != "" {
		return
	}
	audience := t.audience
	if audience == "" {
		audience = DefaultAgentTokenAudience
	}
	exp := t.expirationSeconds
	if exp < minProjectedTokenExpirationSeconds {
		exp = minProjectedTokenExpirationSeconds
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: agentTokenVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{
					ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
						Audience:          audience,
						ExpirationSeconds: ptr(exp),
						Path:              agentTokenFile,
					},
				}},
			},
		},
	})
	c := &pod.Spec.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
		Name: agentTokenVolumeName, MountPath: agentTokenMountDir, ReadOnly: true,
	})
	if t.identity == nil {
		return
	}
	if raw, err := json.Marshal(*t.identity); err == nil {
		pod.Annotations[AgentIdentityAnnotation] = string(raw)
	}
}

// taskSecretVolumeName is the pod volume name for the operator-supplied task
// credential Secret.
const taskSecretVolumeName = "leoflow-task-secret"

// mountTaskSecret mounts an operator-configured Kubernetes Secret (when set)
// read-only into the task pod at req.TaskSecretMountPath. This is how a task
// reads a credential that lives in the cluster's secret store: e.g. a GCP
// service-account key a connection references by key_path, so Dexaflow never
// stores the key itself (ADR 0035).
func mountTaskSecret(pod *corev1.Pod, req Request) {
	if req.TaskSecretName == "" || req.TaskSecretMountPath == "" {
		return
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: taskSecretVolumeName,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: req.TaskSecretName},
		},
	})
	c := &pod.Spec.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
		Name: taskSecretVolumeName, MountPath: req.TaskSecretMountPath, ReadOnly: true,
	})
	if req.TaskSecretAliasPath != "" && req.TaskSecretAliasPath != req.TaskSecretMountPath {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name: taskSecretVolumeName, MountPath: req.TaskSecretAliasPath, ReadOnly: true,
		})
	}
}

// agentCAVolumeName / agentCADir / agentCAFile place the CA the agent uses to
// verify the control plane's gRPC server certificate (issue #58).
const (
	agentCAVolumeName = "leoflow-agent-ca"
	agentCADir        = "/etc/leoflow/tls"
	agentCAFile       = "ca.crt"
)

// mountAgentTLSCA mounts the CA ConfigMap (when configured) into the pod's
// first container so the agent can verify the control plane's TLS cert. Task
// and warm pods both call it; agentTLSCAEnv is the matching env.
func mountAgentTLSCA(pod *corev1.Pod, configMap string) {
	if configMap == "" {
		return
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: agentCAVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: configMap},
			},
		},
	})
	c := &pod.Spec.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: agentCAVolumeName, MountPath: agentCADir, ReadOnly: true})
}

// agentTLSCAEnv states the agent's transport: TLS and where mountAgentTLSCA
// put the CA when one is configured, plaintext otherwise. The plaintext case
// is explicit because the agent's own default is TLS since 0.7.0 (#2810).
func agentTLSCAEnv(configMap string) []corev1.EnvVar {
	if configMap == "" {
		return []corev1.EnvVar{{Name: "LEOFLOW_AGENT_INSECURE", Value: "true"}}
	}
	return []corev1.EnvVar{
		{Name: "LEOFLOW_AGENT_INSECURE", Value: "false"},
		{Name: "LEOFLOW_AGENT_TLS_CA", Value: agentCADir + "/" + agentCAFile},
	}
}

// secretsBackendEnv delivers the operator's external secrets backend (ADR
// 0060) to the agent, when one is configured. Task and warm pods both carry it.
func secretsBackendEnv(backend, kwargs string) []corev1.EnvVar {
	if backend == "" {
		return nil
	}
	return []corev1.EnvVar{
		{Name: "LEOFLOW_SECRETS_BACKEND", Value: backend},
		{Name: "LEOFLOW_SECRETS_BACKEND_KWARGS", Value: kwargs},
	}
}

// writableTmpVolumeName / writableTmpMountPath give a read-only-rootfs pod a
// writable scratch directory at /tmp (issue #741). Pod Security Admission's
// `restricted` profile is happy with a read-only root filesystem, but nothing on
// that filesystem is writable, so an ordinary task (pip cache, matplotlib
// config, temp files) and, worse, the warm agent itself (os.MkdirTemp under /tmp,
// before it can even register) have nowhere to write. The idiomatic pairing is a
// read-only rootfs plus a writable emptyDir mounted at /tmp; emptyDir usage
// counts against the container's ephemeral-storage limit, so a task that sets one
// bounds this too.
const (
	writableTmpVolumeName = "leoflow-tmp"
	writableTmpMountPath  = "/tmp"
)

// mountWritableTmp gives a read-only-rootfs pod somewhere writable at /tmp by
// mounting an emptyDir there. It is a no-op unless ReadOnlyRootFilesystem is set:
// a pod with a writable rootfs already has a writable /tmp, so mounting an
// emptyDir would only change the spec for no reason. This makes
// read_only_task_root_filesystem usable on both task and warm pods.
func mountWritableTmp(pod *corev1.Pod, ps PodSecurity) {
	if !ps.ReadOnlyRootFilesystem {
		return
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name:         writableTmpVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	c := &pod.Spec.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
		Name: writableTmpVolumeName, MountPath: writableTmpMountPath,
	})
}

// SourceAnnotation carries a source-mode task's dag.py on its pod (ADR 0067 §3).
const SourceAnnotation = "leoflow.io/dag-source"

// LeaderTermAnnotation names the scheduler lease term of the leader that
// created a task pod (ADR 0106, point 5).
const LeaderTermAnnotation = "leoflow.io/leader-term"

// leaderTermAnnotations adds LeaderTermAnnotation to annotations when the
// term is known.
func leaderTermAnnotations(term int64, annotations map[string]string) map[string]string {
	if term > 0 {
		annotations[LeaderTermAnnotation] = strconv.FormatInt(term, 10)
	}
	return annotations
}

// SourceMountPath is where a source-mode task's dag.py is projected, and the
// task container's working directory, so `python -m leoflow_runtime` imports
// dag from it as Lite does from its materialized work dir.
const SourceMountPath = "/opt/leoflow/source"

// sourceVolumeName is the downward API volume that projects SourceAnnotation.
const sourceVolumeName = "leoflow-dag-source"

// SourcePackageAnnotation carries a source-mode task's source package, base64
// encoded (ADR 0125), in place of SourceAnnotation.
const SourcePackageAnnotation = "leoflow.io/dag-source-package"

// SourcePackageFile is the name the package is projected as under
// SourceMountPath, which the agent reads (DEXAFLOW_SOURCE_PACKAGE).
const SourcePackageFile = "source-package.b64"

// mountSource ships a source-mode task's dag.py (ADR 0067 §3): the source goes
// in a pod annotation, a downward API volume projects it read-only as dag.py,
// and the container runs from that directory. No new object, RBAC or cleanup:
// the file lives and dies with the pod. Outside source mode the source is
// ignored and the pod is unchanged.
//
// A version with a source package (ADR 0125) ships the package instead,
// projected as SourcePackageFile, and names it and its SHA-256 in the
// container's environment: the agent checks the digest against that value,
// which no later patch of the annotation can change, then extracts the
// package and runs the task from it.
func mountSource(pod *corev1.Pod, req Request) {
	if !req.SourceMode {
		return
	}
	annotation, file := SourceAnnotation, "dag.py"
	if p := req.SourcePackage; p != nil {
		annotation, file = SourcePackageAnnotation, SourcePackageFile
		pod.Annotations[annotation] = p.Data
		c := &pod.Spec.Containers[0]
		c.Env = append(c.Env,
			corev1.EnvVar{Name: "DEXAFLOW_SOURCE_PACKAGE", Value: SourceMountPath + "/" + SourcePackageFile},
			corev1.EnvVar{Name: "DEXAFLOW_SOURCE_PACKAGE_SHA256", Value: p.SHA256},
		)
	} else {
		pod.Annotations[annotation] = req.Source
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: sourceVolumeName,
		VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
			Items: []corev1.DownwardAPIVolumeFile{{
				Path:     file,
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['" + annotation + "']"},
			}},
		}},
	})
	c := &pod.Spec.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
		Name: sourceVolumeName, MountPath: SourceMountPath, ReadOnly: true,
	})
	c.WorkingDir = SourceMountPath
}

// stagingVolumeName is the pod volume name for the per-run staging PVC.
const stagingVolumeName = "leoflow-staging"

// stagingMountPath is where the per-run staging volume is mounted in task pods,
// exposed to user code as LEOFLOW_STAGING_DIR. See ADR 0022.
const stagingMountPath = "/staging"

// mountStagingVolume attaches the run's shared staging PVC (when set) to the task
// container at stagingMountPath, so a run's tasks share large intermediate data.
func mountStagingVolume(pod *corev1.Pod, req Request) {
	if req.StagingClaim == "" {
		return
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: stagingVolumeName,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: req.StagingClaim},
		},
	})
	c := &pod.Spec.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: stagingVolumeName, MountPath: stagingMountPath})
}

// stopGraceReserve is the part of a pod's termination grace the agent keeps
// for itself when it stops a task: the wait for output pipes held by an escaped
// descendant (agent execWaitDelay, 10 s), the durable outcome record and one
// report RPC. The rest is the task's stop grace (#2854).
const stopGraceReserve = 20

// maxStopGrace caps the stop grace as agent.MaxTaskStopGrace does: with the
// reserve it fits the shutdown tail the pod deadline budgets
// (maxDeadlineGraceTerm).
const maxStopGrace = maxDeadlineGraceTerm - stopGraceReserve

// stopGraceEnv tells the agent how long a stopped task has between SIGTERM and
// SIGKILL when the DAG declares its pod's termination grace: that grace less
// stopGraceReserve, within [0, maxStopGrace]. A pod that declares none gets
// the kubelet's default grace, which the agent's own default already fits.
func stopGraceEnv(req Request) []corev1.EnvVar {
	stop, ok := stopGraceSeconds(req)
	if !ok {
		return nil
	}
	return []corev1.EnvVar{{Name: stopGraceEnvName, Value: strconv.FormatInt(stop, 10)}}
}

// stopGraceEnvName is the variable the agent reads its stop grace from
// (agent.TaskStopGraceEnv, which this package does not import).
const stopGraceEnvName = "DEXAFLOW_TASK_STOP_GRACE_SECONDS"

// stopGraceSeconds is the stop grace of stopGraceEnv, and false when the DAG
// declares no termination grace. The pod and the Lite agent both take it from
// here.
func stopGraceSeconds(req Request) (int64, bool) {
	g := req.Execution.TerminationGracePeriodSeconds
	if g == nil {
		return 0, false
	}
	return min(max(*g-stopGraceReserve, 0), maxStopGrace), true
}

func podEnv(req Request) []corev1.EnvVar {
	env := make([]corev1.EnvVar, 0, 4+len(req.Env))
	env = append(env, corev1.EnvVar{Name: "LEOFLOW_CONTROL_PLANE_ADDR", Value: req.ControlPlaneAddr})
	tok := agentTokenOf(req)
	// The bearer credential: a plaintext env var (env-var default), a SecretKeyRef
	// (exchange fallback), or nothing on the pod object (exchange projected path).
	env = append(env, tok.env()...)
	env = append(env,
		corev1.EnvVar{Name: "LEOFLOW_TASK_INSTANCE_ID", Value: req.TaskInstanceID},
		// Tell the pod agent where to write its durable outcome record; it matches
		// the container's TerminationMessagePath. Only the pod path sets this, so
		// Lite (subprocess, no pod) leaves the agent's record writing disabled.
		corev1.EnvVar{Name: "LEOFLOW_TERMINATION_LOG_PATH", Value: terminationMessagePath},
	)
	// Under the exchange transport's projected path, tell the agent to read its
	// bootstrap token from the mounted file and exchange it for a task-scoped JWT.
	// The SecretKeyRef fallback and the env-var default leave these unset (the
	// token is already in LEOFLOW_AGENT_TOKEN), so those pod specs are unchanged.
	env = append(env, tok.pathEnv()...)
	env = append(env, stopGraceEnv(req)...)
	if req.StagingClaim != "" {
		env = append(env, corev1.EnvVar{Name: "LEOFLOW_STAGING_DIR", Value: stagingMountPath})
	}
	env = append(env, agentTLSCAEnv(req.AgentTLSCAConfigMap)...)
	// External secrets backend (ADR 0060): operator-sourced, injected in the
	// leoflow-owned group BEFORE author req.Env below. An author's task env cannot
	// carry LEOFLOW_ keys (stripped at dispatch, #828), so this is never overridable.
	env = append(env, secretsBackendEnv(req.SecretsBackend, req.SecretsBackendKwargs)...)
	for k, v := range req.Env {
		env = append(env, corev1.EnvVar{Name: k, Value: v})
	}
	return env
}

// ptr returns a pointer to v. The Kubernetes API models optional booleans as
// *bool, where nil means "cluster default" and is not the same as false.
func ptr[T any](v T) *T { return &v }

// decodeStructured converts one untyped map: carried verbatim from the DAG spec
// into a typed Kubernetes object via a JSON round-trip (the map keys match the
// target type's JSON field names). ok is false when the entry cannot be
// marshaled or decoded, so callers skip it rather than failing the whole pod
// build, matching how BuildPod treats other optional placement hints.
func decodeStructured[T any](m map[string]any) (out T, ok bool) {
	b, err := json.Marshal(m)
	if err != nil {
		return out, false
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return out, false
	}
	return out, true
}

// decodeStructuredSlice maps decodeStructured over a slice of untyped entries,
// skipping malformed ones. It returns nil when none are declared or none survive,
// so the field stays unset for a DAG that declares none.
func decodeStructuredSlice[T any](raw []map[string]any) []T {
	if len(raw) == 0 {
		return nil
	}
	out := make([]T, 0, len(raw))
	for _, m := range raw {
		if v, ok := decodeStructured[T](m); ok {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// buildTolerations converts a task's declared tolerations: an untyped
// []map[string]any carried verbatim from the DAG spec: into typed pod
// tolerations via a JSON round-trip. A malformed entry is skipped and omission
// stays unset (nil).
func buildTolerations(raw []map[string]any) []corev1.Toleration {
	return decodeStructuredSlice[corev1.Toleration](raw)
}

// buildAffinity converts a task's declared affinity: an untyped map[string]any
// carried verbatim from the DAG spec: into a typed *corev1.Affinity via a JSON
// round-trip. Returns nil when none is declared or the entry is malformed, so the
// field stays unset for a DAG that declares none.
func buildAffinity(m map[string]any) *corev1.Affinity {
	if len(m) == 0 {
		return nil
	}
	if v, ok := decodeStructured[corev1.Affinity](m); ok {
		return &v
	}
	return nil
}

// mergeMetadata overlays operator-declared labels or annotations onto Dexaflow's
// own pod metadata. It is the single merge point for task and warm pods alike.
// A declared key under domain.ReservedMetadataPrefix is dropped whether or not
// Dexaflow set it on this pod: other components decide what a pod is from those
// keys (the token exchange resolves a leoflow.io/warm-worker pod to a
// warm-worker identity for its leoflow.io/dag-version-id pool, the warm-pool
// reconciler lists and counts pods by them), so a DAG may neither add nor
// shadow one. The dropped keys are returned, sorted, for the caller to log with
// the pod's identity. The own map is mutated in place; a nil declared map is a
// no-op.
func mergeMetadata(own, declared map[string]string) (dropped []string) {
	for k, v := range declared {
		if domain.IsReservedMetadataKey(k) {
			dropped = append(dropped, k)
			continue
		}
		if _, taken := own[k]; !taken {
			own[k] = v
		}
	}
	sort.Strings(dropped)
	return dropped
}

// maxLoggedKeyLen bounds a dropped key in the log: the key is author-controlled
// and is dropped before the apiserver would have capped its length.
const maxLoggedKeyLen = 128

// logDroppedMetadata warns once per pod about declared metadata dropped under
// the reserved prefix, with the pod's identity so an operator can find the DAG
// (versions registered before validation refused such keys still dispatch).
// Keys only, never values.
func logDroppedMetadata(dropped []string, identity ...any) {
	if len(dropped) == 0 {
		return
	}
	keys := make([]string, len(dropped))
	for i, k := range dropped {
		if len(k) > maxLoggedKeyLen {
			k = k[:maxLoggedKeyLen] + "..."
		}
		keys[i] = k
	}
	slog.Warn("dropping declared pod metadata under the reserved prefix",
		append(identity, "keys", strings.Join(keys, ","), "prefix", domain.ReservedMetadataPrefix)...)
}

// nonRootFSGroup is the GID the task base image runs as (runtime/Dockerfile:
// USER 65532:65532), the de-facto "nonroot" GID from Google's distroless images
// and the same GID the Helm chart pins for the control-plane and migration pods.
// A non-root task carries it as the pod's fsGroup so the kubelet chowns mounted
// volumes to this group and adds it to the container's supplementary groups:
// without it the per-run staging PVC (ADR 0022) lands root-owned and the
// non-root user cannot write the intermediate data it is meant to share.
const nonRootFSGroup int64 = 65532

// buildPodSecurityContext returns the pod-level security context, or nil when no
// pod-wide setting is needed. It carries fsGroup: a pod-level knob with no
// container-level equivalent: only for a non-root task: a task that may run as
// root writes its volumes as root already, so there is nothing to fix, and
// leaving the context unset skips the kubelet's recursive volume chown and keeps
// the spec byte-identical to before this feature.
func buildPodSecurityContext(ps PodSecurity) *corev1.PodSecurityContext {
	if !ps.RunAsNonRoot {
		return nil
	}
	return &corev1.PodSecurityContext{FSGroup: ptr(nonRootFSGroup)}
}

// buildSecurityContext hardens the task container toward Pod Security Admission's
// `restricted` profile, which requires four things: no privilege escalation,
// every capability dropped, a seccomp profile, and a non-root user.
//
// The first three are unconditional because they cost an ordinary task nothing:
// a task process does not escalate privileges, needs no Linux capability, and
// runs fine under the runtime's default seccomp filter. None of them depend on
// the UID, so they apply whatever the image runs as.
//
// The fourth, runAsNonRoot, follows req.PodSecurity: on by default now that the
// shipped task images carry numeric non-root UIDs, and paired at the pod level
// with an fsGroup (buildPodSecurityContext) so the non-root user can write its
// mounted volumes. An operator can still turn it off for a fleet whose images
// legitimately run as root.
//
// readOnlyRootFilesystem stays opt-in: `restricted` never asks for it, and
// turning it on by default breaks any task that writes to /tmp or its home dir.
func buildSecurityContext(ps PodSecurity) *corev1.SecurityContext {
	sc := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	if ps.RunAsNonRoot {
		sc.RunAsNonRoot = ptr(true)
	}
	if ps.ReadOnlyRootFilesystem {
		sc.ReadOnlyRootFilesystem = ptr(true)
	}
	return sc
}

func buildResources(r domain.Resources) corev1.ResourceRequirements {
	out := corev1.ResourceRequirements{}
	if r.Requests != nil {
		out.Requests = quantities(*r.Requests)
	}
	if r.Limits != nil {
		out.Limits = quantities(*r.Limits)
	}
	// Container-side Dynamic Resource Allocation: the claims (declared pod-level in
	// Execution.ResourceClaims) this container consumes (ADR 0054).
	out.Claims = decodeStructuredSlice[corev1.ResourceClaim](r.Claims)
	return out
}

func quantities(q domain.ResourceQuantity) corev1.ResourceList {
	list := corev1.ResourceList{}
	for name, value := range map[corev1.ResourceName]string{
		corev1.ResourceCPU:              q.CPU,
		corev1.ResourceMemory:           q.Memory,
		corev1.ResourceEphemeralStorage: q.EphemeralStorage,
	} {
		if value == "" {
			continue
		}
		if parsed, err := resource.ParseQuantity(value); err == nil {
			list[name] = parsed
		}
	}
	if len(list) == 0 {
		return nil
	}
	return list
}

func podName(req Request) string {
	suffix := randSuffix()
	base := fmt.Sprintf("leoflow-%s-%s-%d", SanitizeLabel(req.DagID), SanitizeLabel(req.TaskID), req.TryNumber)
	maxBase := 63 - len(suffix) - 1
	if len(base) > maxBase {
		base = strings.TrimRight(base[:maxBase], "-")
	}
	return base + "-" + suffix
}

// maxLabelValueLen is the Kubernetes limit on a label value; a longer value is
// rejected at CREATE. labelHashLen hex characters of the id's SHA-256 replace
// the overflow, so two long ids sharing a prefix still get distinct values.
const (
	maxLabelValueLen = 63
	labelHashLen     = 12
)

// labelValue renders an id as a valid label value for the task-pod and staging
// labels the reapers and GC select on. An id that fits is sanitized exactly as
// before, so existing pods keep matching across an upgrade; a longer one is cut
// to a prefix plus a hash of the raw id. Only selection labels use it: identity
// is never read back from these values (task pods carry it in an annotation).
func labelValue(id string) string {
	v := SanitizeLabel(id)
	if len(v) <= maxLabelValueLen {
		return v
	}
	sum := sha256.Sum256([]byte(id))
	prefix := strings.TrimRight(v[:maxLabelValueLen-labelHashLen-1], "-")
	return prefix + "-" + hex.EncodeToString(sum[:])[:labelHashLen]
}

func randSuffix() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return "00000000"
	}
	return hex.EncodeToString(b)
}
