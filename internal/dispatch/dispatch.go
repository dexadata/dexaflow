// Package dispatch launches pod-path task instances: it resolves a task's
// execution context, mints the agent's identity token, and routes the request
// to the executor. It implements scheduler.Dispatcher.
package dispatch

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/execution"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"github.com/google/uuid"
)

// reservedEnvPrefix marks env vars owned by leoflow's control plane / agent. An
// author's task env (dexaflow.yaml `env:`) must never set these: they configure
// the in-pod agent's control-plane address, token transport, and (ADR 0060) the
// external-secrets backend. An author override reaches the agent's own container
// (task env is appended last in the pod spec), so it could redirect the agent's
// credential exchange or downgrade its transport (#828).
const reservedEnvPrefix = "LEOFLOW_"

// reservedEnvPrefixNew is the same reservation under the name since the rename;
// the agent mirrors it onto reservedEnvPrefix at startup, so it is just as
// reserved.
const reservedEnvPrefixNew = "DEXAFLOW_"

// stripReservedEnv returns a copy of env without any leoflow-reserved key, so an
// author's dexaflow.yaml env: cannot override the agent's own configuration. The
// prefix match is case-insensitive (env keys are case-sensitive on Linux, but the
// agent only ever reads the canonical uppercase form; drop any case an author
// tries). A nil map stays nil.
func stripReservedEnv(env map[string]string) map[string]string {
	if env == nil {
		return nil
	}
	out := make(map[string]string, len(env))
	for k, v := range env {
		upper := strings.ToUpper(k)
		if strings.HasPrefix(upper, reservedEnvPrefix) || strings.HasPrefix(upper, reservedEnvPrefixNew) {
			continue
		}
		out[k] = v
	}
	return out
}

// warmLeaseSeconds is the ack deadline placed on a warm-worker assignment: the
// worker must ack it as started within this window or the registry reclaims the
// attempt (ADR 0058 N1b, H1). It is a fixed, sensible constant here: the pool
// does not yet tune it per DAG.
const warmLeaseSeconds = 30

// WarmPlacer hands a per-attempt WorkAssignment to a free warm worker of a
// dag_version, returning false when none is free (ADR 0058 N1b1-place). It is a
// narrow structural view of the agentrpc worker registry: the executor package
// must not import agentrpc, so the seam lives here and main.go passes the
// registry, which satisfies it. A nil WarmPlacer on the Dispatcher means warm
// pools are off: every task takes the dedicated pod path, today's behavior.
type WarmPlacer interface {
	Assign(dagVersionID string, a *agentv1.WorkAssignment) bool
}

// Resolved is the execution context the dispatcher needs to launch a task.
type Resolved struct {
	TaskInstanceID string
	TenantID       string
	// TenantName is the tenant's name, which the per-tenant execution
	// allowlist is keyed by (issue #2686).
	TenantName      string
	Image           string
	ImagePullPolicy string
	TryNumber       int
	// AttemptEpoch identifies this execution attempt of the row (ADR 0051
	// amendment). The resolver claims a fresh value on every dispatch, so two
	// dispatches of one try never share it, even with no reset rail between
	// them. The agent token (A2) and the pod's attempt-epoch label (A4) are
	// minted from it.
	AttemptEpoch int
	// Staging carries the DAG's opt-in staging-volume config (ADR 0022); nil or
	// disabled means no per-run volume.
	Staging *domain.StagingConfig
	// Source is the dag.py text captured at compile time, threaded to the
	// SubprocessExecutor so Lite tasks can importlib their DAG without relying
	// on a globally-correct workdir. Empty for Pro (the container image carries
	// the source) and ignored by the KubernetesExecutor.
	Source string
	// SourcePackage is the version's source package (ADR 0125), shipped to
	// a dedicated pod with the source in source mode; nil for none.
	SourcePackage *domain.SourcePackage
}

// Resolver loads a task instance's execution context from storage.
type Resolver interface {
	ResolveTask(ctx context.Context, runID, taskID string) (Resolved, error)
}

// TokenIssuer mints a per-task-instance agent token.
type TokenIssuer interface {
	IssueAgentToken(id auth.AgentIdentity, ttl time.Duration) (string, error)
}

// PlatformDefaults are per-cluster task defaults applied at dispatch to fill
// gaps the DAG artifact left empty (ADR 0023, layer L0). They are the lowest
// precedence (task override > DAG default > platform default) and never replace
// a value baked into dag.json, so the artifact stays portable across clusters.
type PlatformDefaults struct {
	// StagingSize/StagingStorageClass default the per-run staging volume when the
	// DAG enabled staging but did not pin them (e.g. the cluster's RWX class).
	StagingSize         string
	StagingStorageClass string
	// StagingAccessMode is the PVC access mode for the staging volume (default
	// ReadWriteMany; single-node dev uses ReadWriteOnce).
	StagingAccessMode string
	// Resources defaults a task's requests/limits when neither the task override
	// nor the DAG set any.
	Resources *domain.Resources
	// Unit is the operator resource unit (executor.unit, ADR 0066). When set it
	// replaces Resources: every task is sized from its pool_slots, and a task
	// that declares more than pool_slots x unit is refused (or, under
	// enforce: warn, run and counted). Nil: no unit.
	Unit *domain.ResourceUnit
	// Limits fills an empty CPU or memory limit on every task pod, after the task
	// and L0 resources above are chosen (executor.defaults.limits_*, #537). Nil:
	// no default limit. Not applied with a unit, which always sets both limits.
	// Without a unit the warm pods are sized by WarmLimits instead (see
	// WarmPolicy).
	Limits *domain.DefaultLimits
	// WarmLimits sizes the warm pods when there is no unit, and decides which
	// tasks fit one (#3124): the limits a task that declares nothing gets on a
	// dedicated pod, that is the L0 Resources limits with Limits filling the
	// dimensions they leave empty. Nil falls back to Limits.
	WarmLimits *domain.DefaultLimits
	// PodSecurity carries the task-pod hardening choices. It lives here, not in
	// the DAG spec, on purpose: whether untrusted task code may run as root is a
	// cluster-operator decision. Exposing it per-DAG would let an author elevate
	// their own task, which is the same self-service escalation as picking an
	// arbitrary service_account. It is populated from the cluster's configured
	// defaults (runAsNonRoot on), which an operator can override.
	PodSecurity execution.PodSecurity
	// ExecutionPolicy is the operator's allowlist of task execution fields
	// (executor.defaults.execution_allowlist, issue #629). Registration refuses a
	// DAG that breaks it; dispatch refuses a task of a DAG registered before the
	// list changed. Like PodSecurity it is cluster policy, never a DAG field.
	// Nil allows everything.
	ExecutionPolicy *domain.ExecutionPolicy
}

// Dispatcher builds executor requests for queued pod-path tasks and runs them.
type Dispatcher struct {
	leaderTerm     func() int64
	exec           execution.Executor
	resolver       Resolver
	issuer         TokenIssuer
	controlAddr    string
	tokenTTL       time.Duration
	tlsCAConfigMap string
	taskSecret     string
	taskSecretPath string
	// taskSecretAlias is a second mount path for the task Secret (#2155).
	taskSecretAlias string
	defaults        PlatformDefaults
	// Agent-token transport (ADR 0055 Fix #3). Empty tokenTransport = the env-var
	// default (plaintext token env var), so a deployment that does not opt in is
	// byte-identical to today. "exchange" threads the projected-token config onto
	// the request; the audience/expiration are read only under exchange.
	tokenTransport         string
	tokenAudience          string
	tokenExpirationSeconds int64
	// placer, when non-nil, is the warm-worker placement seam (ADR 0058
	// N1b1-place). Dispatch tries to place an admitted attempt on a free warm
	// worker of its dag_version before falling back to a dedicated pod. nil means
	// warm pools are off: the dedicated pod path is byte-for-byte today's behavior.
	placer WarmPlacer
	// secretsBackend / secretsBackendKwargs are the operator's external secrets
	// backend (ADR 0060): the provider class + raw kwargs JSON, injected as
	// LEOFLOW_SECRETS_* pod env. Empty = no external backend (chain vault-only).
	secretsBackend       string
	secretsBackendKwargs string
	// defaultTaskServiceAccount is the operator-configured ServiceAccount task pods
	// run as when a DAG's task does not set execution.service_account. Empty keeps
	// today's behavior (pods run as the namespace default SA). Wiring the chart's
	// taskServiceAccount here makes keyless work without every DAG having to opt in
	// (the execution.service_account trap).
	defaultTaskServiceAccount string
	// attemptLifetimeCeiling is the operator's auth.max_attempt_credential_lifetime,
	// handed to the executor so a task pod that declares no timeout still gets a
	// deadline floor. Zero (unset / disabled) applies no floor.
	attemptLifetimeCeiling time.Duration
	// misfits counts tasks run under executor.unit.enforce=warn although they
	// do not fit their size (ADR 0066 §3). Nil: not counted.
	misfits UnitMisfitRecorder
	// sourceModeImage is the operator's runtime image when source mode is on
	// (ADR 0067 §3), "" when it is off. A version on that image that carries a
	// source dispatches in source mode, on a cold pod unless sourceModeWarm.
	sourceModeImage string
	// sourceModePrevious lists runtime images that versions registered before
	// sourceModeImage changed still run on in source mode
	// (execution.source_mode.previous_images).
	sourceModePrevious []string
	// sourceModeWarm is execution.source_mode.warm_pools: a source-mode
	// attempt may go to a warm worker, which receives the dag.py with the
	// assignment (ADR 0095).
	sourceModeWarm bool
	// sourcePackages is execution.source_mode.packages: a source-mode
	// version may carry a source package, which its dedicated pod's agent
	// extracts (ADR 0125). Off, a version with one is refused at dispatch.
	sourcePackages bool
	// admission is the operator's chain of admission hooks (ADR 0100), run
	// after refuseBeforeToken and before the token is minted. Nil: none.
	admission *admissionChain
	// force is the operator's executor policy (ADR 0063), applied after the
	// admission hooks so neither a DAG nor a hook can undo it. Nil: none.
	force *ForcePolicy
}

// SetForcePolicy installs the operator's executor policy (ADR 0063): the pod
// fields it forces are set on every attempt after the admission hooks ran. A
// nil policy, the default, changes nothing.
func (d *Dispatcher) SetForcePolicy(p *ForcePolicy) { d.force = p }

// SetLeaderTerm gives the dispatcher the scheduler lease term to stamp on
// each task pod it creates (ADR 0106, point 5).
func (d *Dispatcher) SetLeaderTerm(term func() int64) { d.leaderTerm = term }

// currentLeaderTerm is the term to stamp, 0 without a source.
func (d *Dispatcher) currentLeaderTerm() int64 {
	if d.leaderTerm == nil {
		return 0
	}
	return d.leaderTerm()
}

// UnitMisfitRecorder counts a task that does not fit the resource unit but is
// let through under executor.unit.enforce=warn, by stage ("register" or
// "dispatch"). observability.Metrics satisfies it.
type UnitMisfitRecorder interface {
	RecordUnitMisfit(stage string)
}

// SetUnitMisfitRecorder wires the counter for tolerated unit misfits.
func (d *Dispatcher) SetUnitMisfitRecorder(r UnitMisfitRecorder) { d.misfits = r }

// SetAttemptLifetimeCeiling wires the operator's attempt credential ceiling
// (auth.max_attempt_credential_lifetime) into every dispatched request, where the
// Kubernetes executor floors the pod's ActiveDeadlineSeconds with it when the
// task declares no execution timeout. A non-positive value is "no ceiling" and
// applies no floor; the subprocess executor ignores it.
func (d *Dispatcher) SetAttemptLifetimeCeiling(ceiling time.Duration) {
	d.attemptLifetimeCeiling = ceiling
}

// wholeSeconds converts a positive duration to whole seconds for the executor
// request; a non-positive duration ("disabled") maps to 0 so the executor applies
// no floor.
func wholeSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64(d.Seconds())
}

// SetSecretsBackend configures the operator's external secrets backend (ADR 0060):
// the provider class the in-pod resolver drives and its raw kwargs JSON, delivered
// to the pod as operator-owned LEOFLOW_SECRETS_* env. Empty leaves external secrets
// off (the chain stays vault-only).
func (d *Dispatcher) SetSecretsBackend(class, kwargs string) {
	d.secretsBackend, d.secretsBackendKwargs = class, kwargs
}

// SecretsBackend returns the external secrets backend SetSecretsBackend
// configured: the provider class and its kwargs JSON, both empty when off.
func (d *Dispatcher) SecretsBackend() (class, kwargs string) {
	return d.secretsBackend, d.secretsBackendKwargs
}

// SetDefaultTaskServiceAccount sets the ServiceAccount task pods run as when a
// DAG's task does not specify execution.service_account. Empty leaves pods on the
// namespace default SA (today's behavior). Wiring the chart's task ServiceAccount
// here closes the trap where creating the SA silently had no effect until every
// DAG also set execution.service_account.
func (d *Dispatcher) SetDefaultTaskServiceAccount(name string) { d.defaultTaskServiceAccount = name }

// NewDispatcher builds a Dispatcher that launches tasks via exec, resolves their
// context with resolver, mints tokens with issuer (valid for tokenTTL), and
// tells the agent to reach the control plane at controlAddr.
func NewDispatcher(exec execution.Executor, resolver Resolver, issuer TokenIssuer, controlAddr string, tokenTTL time.Duration) *Dispatcher {
	return &Dispatcher{exec: exec, resolver: resolver, issuer: issuer, controlAddr: controlAddr, tokenTTL: tokenTTL}
}

// SetWarmPlacer wires the warm-worker placement seam (ADR 0058 N1b1-place). With
// a placer set, Dispatch tries to place an admitted attempt on a free warm worker
// of its dag_version and only falls back to a dedicated pod on a warm miss. Leave
// it unset (nil) (the default) to keep dedicated pod-per-task, today's behavior.
func (d *Dispatcher) SetWarmPlacer(p WarmPlacer) { d.placer = p }

// SetSourceModeImage turns Pro source mode on for versions on image, or on one
// of previous (ADR 0067 §3); "" leaves it off, today's behavior. Lite does not
// set it: the subprocess executor always runs from the source.
func (d *Dispatcher) SetSourceModeImage(image string, previous ...string) {
	d.sourceModeImage = image
	d.sourceModePrevious = previous
}

// SetSourceModeWarm lets source-mode attempts run on warm workers, which
// receive the version's dag.py with each assignment (ADR 0095). Off, the
// default, keeps every source-mode attempt on a dedicated pod.
func (d *Dispatcher) SetSourceModeWarm(on bool) { d.sourceModeWarm = on }

// SetSourcePackages lets source-mode attempts carry their version's source
// package (ADR 0125). Off, the default, refuses an attempt of a version that
// carries one, since the runtime image may hold an agent that cannot extract
// it and would run the task without its files.
func (d *Dispatcher) SetSourcePackages(on bool) { d.sourcePackages = on }

// SetAgentTLSCAConfigMap configures the CA ConfigMap mounted into task pods so
// agents verify the control plane's gRPC TLS cert (issue #58). Empty = the agent
// stays on the insecure channel (dev).
func (d *Dispatcher) SetAgentTLSCAConfigMap(name string) { d.tlsCAConfigMap = name }

// SetTaskSecret configures a Kubernetes Secret mounted read-only into every task
// pod at mountPath, so tasks can read a credential (e.g. a GCP service-account
// key referenced by a connection's key_path) from the cluster's secret store
// rather than from Dexaflow (ADR 0035). Empty name = nothing mounted.
func (d *Dispatcher) SetTaskSecret(name, mountPath string) {
	d.taskSecret, d.taskSecretPath = name, mountPath
}

// SetTaskSecretAlias mounts the task Secret at a second path too (#2155): the
// server passes the path the leoflow default used while the mount path is the
// dexaflow default, so a DAG that reads the old path keeps working. Empty =
// one mount only.
func (d *Dispatcher) SetTaskSecretAlias(path string) { d.taskSecretAlias = path }

// SetPlatformDefaults configures the per-cluster task defaults applied at
// dispatch to fill gaps the DAG artifact left empty (ADR 0023, layer L0).
func (d *Dispatcher) SetPlatformDefaults(p PlatformDefaults) { d.defaults = p }

// SetAgentTokenTransport selects how the agent's bearer credential reaches the
// task pod (ADR 0055 Fix #3). transport is "" / "envvar" (the plaintext env-var
// default) or "exchange" (project a ServiceAccount token the agent exchanges for
// a task-scoped JWT). audience and expirationSeconds configure the projected
// token and are read only under the exchange transport. Ignored by the
// subprocess (Lite) executor, which has no pod.
func (d *Dispatcher) SetAgentTokenTransport(transport, audience string, expirationSeconds int64) {
	d.tokenTransport, d.tokenAudience, d.tokenExpirationSeconds = transport, audience, expirationSeconds
}

// Dispatch resolves the task, mints its agent token, and executes it. The
// executor classifies its own dispatch outcome and returns it as an
// execution.Disposition (ADR 0051 Phase 4). A dispatcher-INTERNAL failure that
// happens BEFORE Execute (task resolve, token mint) is permanent and so returns
// execution.Rejected: those bare errors classified as permanent before this
// change, so Rejected preserves the behavior exactly.
func (d *Dispatcher) Dispatch(ctx context.Context, runID, dagID, dagVersionID string, task domain.TaskSpec) (execution.Disposition, error) {
	r, err := d.resolver.ResolveTask(ctx, runID, task.TaskID)
	if err != nil {
		return execution.Rejected, fmt.Errorf("resolving task %s: %w", task.TaskID, err)
	}
	// Name the attempt this dispatch claimed, so a failure reported after it
	// returns cannot fail an attempt a clear started since (WithAttemptClaim).
	RecordClaimedAttemptEpoch(ctx, r.AttemptEpoch)
	sourceMode, refused := d.refuseBeforeToken(runID, dagID, task, r)
	if refused != nil {
		return execution.Refused, refused
	}
	// Admission hooks (ADR 0100) see the attempt once the built-in refusals
	// passed and before any credential exists. authored is the task's own
	// execution settings when a hook changed them, for the executor's
	// allowlist re-check.
	task, authored, disp, err := d.admit(ctx, runID, dagID, task, r, sourceMode)
	if err != nil {
		return disp, err
	}
	// The executor policy runs last (ADR 0100 §7). What it forces is not the
	// author's choice, so the allowlist re-check reads the task's own
	// settings, kept in authored, as it does for a hook's changes. Warm pods
	// are built with the same forced fields (ADR 0063 Amendment A), so warm
	// placement reads the task as it was before the policy: one with no
	// placement of its own runs on a warm worker exactly as forced.
	unforced := task
	task, authored = d.applyForcePolicy(task, authored)
	token, err := d.issuer.IssueAgentToken(auth.AgentIdentity{
		TaskInstanceID: r.TaskInstanceID,
		TenantID:       r.TenantID,
		DagID:          dagID,
		RunID:          runID,
		TaskID:         task.TaskID,
		TryNumber:      r.TryNumber,
		// The epoch the resolver just claimed for this execution (ADR 0051
		// amendment), so the token can never be mistaken for another execution
		// of the same try.
		AttemptEpoch:    r.AttemptEpoch,
		HasAttemptEpoch: true,
	}, d.tokenTTL)
	if err != nil {
		return execution.Rejected, fmt.Errorf("issuing agent token for %s: %w", task.TaskID, err)
	}

	// Warm placement (ADR 0058 N1b1-place). With warm pools on, offer the attempt
	// to a free warm worker of this dag_version, carrying the same identity
	// (run/dag/task/try) and per-attempt token the dedicated path would use. On a
	// hit the worker owns the attempt: return Dispatched. On a miss (no free
	// worker) fall through to the dedicated pod path: degrade, never strand.
	//
	// N1b1-place is assign-if-free-else-dedicated. The pool-size cap and
	// defer-at-max belong to N1b2/N1d, where real pool accounting (registered
	// workers + in-flight pods) exists; there is no admission cap here.
	//
	// Which attempts may go warm is domain.WarmPolicy.DedicatedReason, the
	// decision the register response reports per task: warm pools on; no
	// staging (a warm worker has no per-run /staging mount, ADR 0058 D5); no
	// source mode unless execution.source_mode.warm_pools is on, and then the
	// assignment carries the dag.py (ADR 0067 §3, ADR 0095);
	// the warm workers' ServiceAccount; none of the task's own placement or pod
	// metadata; and a size that fits a warm pod (one unit, ADR 0066 §3, or the
	// default limits, #537). Any other attempt takes the dedicated path below.
	version := domain.WarmVersion{Image: r.Image, HasSource: r.Source != "", HasPackage: r.SourcePackage != nil, Staging: r.Staging}
	if d.placer != nil && d.WarmPolicy().DedicatedReason(version, unforced) == "" {
		wa := &agentv1.WorkAssignment{
			AssignmentId: uuid.NewString(),
			AttemptToken: token,
			DagRunId:     runID,
			TaskId:       task.TaskID,
			TryNumber:    int32(r.TryNumber), //nolint:gosec // try number is a small bounded attempt counter, never near int32 max
			DagVersionId: dagVersionID,
			LeaseSeconds: warmLeaseSeconds,
			AttemptEpoch: int64(r.AttemptEpoch),
		}
		if sourceMode {
			setAssignmentSource(wa, r.Source)
		}
		if d.placer.Assign(dagVersionID, wa) {
			return execution.Dispatched, nil
		}
	}

	req := execution.Request{
		TaskInstanceID:       r.TaskInstanceID,
		TenantID:             r.TenantID,
		DagID:                dagID,
		RunID:                runID,
		TaskID:               task.TaskID,
		TryNumber:            r.TryNumber,
		AttemptEpoch:         r.AttemptEpoch,
		LeaderTerm:           d.currentLeaderTerm(),
		Branch:               task.Branch != nil,
		Image:                r.Image,
		ImagePullPolicy:      r.ImagePullPolicy,
		Source:               r.Source,
		SourceMode:           sourceMode,
		SourcePackage:        sourcePackageOf(sourceMode, r.SourcePackage),
		Operator:             string(task.Type),
		Entrypoint:           task.Entrypoint,
		Env:                  stripReservedEnv(task.Env),
		SecretsBackend:       d.secretsBackend,
		SecretsBackendKwargs: d.secretsBackendKwargs,
		ControlPlaneAddr:     d.controlAddr,
		AgentToken:           token,
		// Cluster-operator policy, not a per-task choice: see PlatformDefaults.
		PodSecurity:                   d.defaults.PodSecurity,
		ExecutionPolicy:               d.defaults.ExecutionPolicy.ForTenant(r.TenantName),
		AttemptLifetimeCeilingSeconds: wholeSeconds(d.attemptLifetimeCeiling),
	}
	if task.ExecutionTimeoutSeconds != nil {
		req.TimeoutSeconds = *task.ExecutionTimeoutSeconds
	}
	req.Resources = d.taskResources(task)
	if task.Execution != nil {
		req.Execution = *task.Execution
	}
	req.AuthoredExecution = authored
	// Default the task pod's ServiceAccount to the operator-configured one when the
	// DAG did not set execution.service_account, so keyless works without every DAG
	// opting in (the execution.service_account trap). An explicit per-task value
	// always wins.
	if req.Execution.ServiceAccount == "" {
		req.Execution.ServiceAccount = d.defaultTaskServiceAccount
	}
	// Name the default too, so the executor's allowlist re-check can tell it
	// from an account the task chose (issue #537 C2).
	req.DefaultServiceAccount = d.defaultTaskServiceAccount
	if r.Staging != nil && r.Staging.Enabled {
		// All of the run's tasks share one PVC, named deterministically so a
		// clear+re-run re-attaches it (ADR 0022). The executor provisions it.
		req.StagingClaim = execution.StagingClaimName(dagID, runID)
		// L0: the DAG opted into staging but may not have pinned size/class; fill
		// from the per-cluster default without overriding an explicit value.
		req.StagingSize = firstNonEmpty(r.Staging.Size, d.defaults.StagingSize)
		req.StagingStorageClass = firstNonEmpty(r.Staging.StorageClass, d.defaults.StagingStorageClass)
		req.StagingAccessMode = d.defaults.StagingAccessMode
	}
	req.AgentTLSCAConfigMap = d.tlsCAConfigMap
	req.TaskSecretName = d.taskSecret
	req.TaskSecretMountPath = d.taskSecretPath
	req.TaskSecretAliasPath = d.taskSecretAlias
	// Agent-token transport (ADR 0055 Fix #3). Under the exchange transport the
	// executor projects a ServiceAccount token instead of placing the plaintext
	// token on the pod; the token is still minted above (the env-var path needs it,
	// and it is harmless under exchange).
	req.AgentTokenTransport = d.tokenTransport
	req.AgentTokenAudience = d.tokenAudience
	req.AgentTokenExpirationSeconds = d.tokenExpirationSeconds
	return d.exec.Execute(ctx, req)
}

// applyForcePolicy sets what the executor policy forces on the attempt. It
// returns the task to dispatch and the task's own execution settings: the ones
// admit kept when a hook changed the task, the task's as they were otherwise.
func (d *Dispatcher) applyForcePolicy(task domain.TaskSpec, authored *domain.Execution) (domain.TaskSpec, *domain.Execution) {
	if d.force == nil {
		return task, authored
	}
	if authored == nil {
		authored = &domain.Execution{}
		if task.Execution != nil {
			// A shallow copy is enough: nothing below writes through it, and
			// Apply never writes through the task's maps.
			*authored = *task.Execution
		}
	}
	task, _ = d.force.Apply(task)
	return task, authored
}

// refuseBeforeToken runs the checks that refuse an attempt for good before its
// agent token is minted and before warm placement, so a refused task never
// runs. It also reports whether the attempt runs in source mode.
func (d *Dispatcher) refuseBeforeToken(runID, dagID string, task domain.TaskSpec, r Resolved) (bool, error) {
	// Registration refuses a task larger than its size once a unit is
	// configured; this catches a DAG registered before that (ADR 0066 §3), so no
	// task runs larger than the slots it is charged.
	if refused := d.checkUnit(runID, dagID, task); refused != nil {
		return false, refused
	}
	// The same for the execution allowlist (issue #629), for a DAG registered
	// before the list changed.
	// Both narrow to the run's tenant (issue #2686).
	policy := d.defaults.ExecutionPolicy.ForTenant(r.TenantName)
	if refused := policy.CheckTask(task); refused != nil {
		return false, refused
	}
	// The image allowlist (issue #537 C2) checks the image this run resolved,
	// the one the pod (or a warm worker of this version) would run.
	if refused := policy.CheckImage(r.Image); refused != nil {
		return false, fmt.Errorf("task %q: %w", task.TaskID, refused)
	}
	// Register caps a source-mode source only while the mode is on; a version
	// registered on the runtime image before it was turned on was never
	// checked. Refuse it here with register's message rather than let the
	// apiserver reject an oversize annotation on every try (ADR 0067 §3).
	sourceMode := domain.SourceModeApplies(d.sourceModeImage, r.Image, r.Source != "", d.sourceModePrevious...)
	if sourceMode {
		if refused := domain.CheckSourceModeSize(dagID, r.Source); refused != nil {
			return false, refused
		}
		if refused := d.checkSourcePackage(dagID, r.SourcePackage); refused != nil {
			return false, refused
		}
	}
	return sourceMode, nil
}

// checkSourcePackage refuses a source package dispatch may not ship (ADR
// 0125): packages turned off since the version was registered, or one whose
// encoded data no longer fits the annotation cap. The agent checks the rest
// before the task starts.
func (d *Dispatcher) checkSourcePackage(dagID string, p *domain.SourcePackage) error {
	if p == nil {
		return nil
	}
	if !d.sourcePackages {
		return fmt.Errorf("source package: DAG %q carries a source package, but execution.source_mode.packages is off; turn it on or deploy the DAG again with a build", dagID)
	}
	if n := len(p.Data); n > domain.MaxSourceModeBytes {
		return fmt.Errorf("source package: DAG %q package is %d bytes encoded, over the %d byte limit; build an image instead", dagID, n, domain.MaxSourceModeBytes)
	}
	return nil
}

// sourcePackageOf is the package a dedicated pod carries: the version's,
// in source mode only.
func sourcePackageOf(sourceMode bool, p *domain.SourcePackage) *domain.SourcePackage {
	if !sourceMode {
		return nil
	}
	return p
}

// checkUnit applies the resource unit to a task about to dispatch and returns
// the refusal, if any. A misfit tolerated under enforce: warn runs with the
// task's own resources, but is logged and counted.
func (d *Dispatcher) checkUnit(runID, dagID string, task domain.TaskSpec) error {
	warned, refused := d.defaults.Unit.Check(task)
	if warned != nil {
		slog.Warn("task does not fit its size; running it under executor.unit.enforce=warn",
			"run", runID, "dag", dagID, "task", task.TaskID, "error", warned)
		if d.misfits != nil {
			d.misfits.RecordUnitMisfit("dispatch")
		}
	}
	return refused
}

// WarmDefaultLimits is what sizes a warm pod without a unit, and what a task
// must fit to be placed on one: WarmLimits, or Limits when that is unset.
func (p PlatformDefaults) WarmDefaultLimits() *domain.DefaultLimits {
	if p.WarmLimits != nil {
		return p.WarmLimits
	}
	return p.Limits
}

// WarmPolicy is the warm placement decision this dispatcher applies (ADR
// 0058): warm pools are on when a placer is wired, and a warm pod has the
// default task ServiceAccount, the resource unit or default limits, and no
// source. The register response reports each task's execution mode from the
// same policy, built from the same configuration (#1707).
func (d *Dispatcher) WarmPolicy() domain.WarmPolicy {
	return domain.WarmPolicy{
		Enabled:            d.placer != nil,
		ServiceAccount:     d.defaultTaskServiceAccount,
		Unit:               d.defaults.Unit,
		Limits:             d.defaults.WarmDefaultLimits(),
		SourceModeImage:    d.sourceModeImage,
		SourceModePrevious: d.sourceModePrevious,
		SourceModeWarm:     d.sourceModeWarm,
	}
}

// setAssignmentSource puts a source-mode version's dag.py on a warm
// assignment, with its SHA-256 so the worker can detect a copy damaged on the
// way (ADR 0095). It is the same text a dedicated pod would get. The registry only hands such an assignment to a worker that
// registered with source_delivery.
func setAssignmentSource(wa *agentv1.WorkAssignment, source string) {
	sum := sha256.Sum256([]byte(source))
	wa.DagSource = []byte(source)
	wa.DagSourceSha256 = hex.EncodeToString(sum[:])
}

// taskResources picks the task pod's resources. With a resource unit the unit
// sizes every task: its own values where it set them, the rest filled so
// requests never exceed limits (see ResourceUnit.Apply, ADR 0066 §3). Without one, the task's
// own resources win per dimension, and the L0 platform default (ADR 0023)
// fills each dimension the task left empty (#802).
//
// The default limits then fill any CPU or memory limit still empty (#537).
func (d *Dispatcher) taskResources(task domain.TaskSpec) domain.Resources {
	if d.defaults.Unit != nil {
		return *d.defaults.Unit.Apply(task)
	}
	var own domain.Resources
	if task.Resources != nil {
		own = *task.Resources
	}
	return d.defaults.Limits.Apply(fillDimensions(own, d.defaults.Resources))
}

// fillDimensions copies into r, for each of cpu, memory and ephemeral storage,
// the request and limit of base when r sets neither for that dimension. A
// dimension r sets at all stays entirely r's: taking base's request beside r's
// own limit could ask for more than the limit, which the API server refuses.
// Without this, a task declaring only an ephemeral-storage limit (ADR 0054)
// dropped the platform cpu and memory default and ran BestEffort.
func fillDimensions(r domain.Resources, base *domain.Resources) domain.Resources {
	if base == nil {
		return r
	}
	var req, lim, baseReq, baseLim domain.ResourceQuantity
	if r.Requests != nil {
		req = *r.Requests
	}
	if r.Limits != nil {
		lim = *r.Limits
	}
	if base.Requests != nil {
		baseReq = *base.Requests
	}
	if base.Limits != nil {
		baseLim = *base.Limits
	}
	fill := func(req, lim *string, baseReq, baseLim string) {
		if *req == "" && *lim == "" {
			*req, *lim = baseReq, baseLim
		}
	}
	fill(&req.CPU, &lim.CPU, baseReq.CPU, baseLim.CPU)
	fill(&req.Memory, &lim.Memory, baseReq.Memory, baseLim.Memory)
	fill(&req.EphemeralStorage, &lim.EphemeralStorage, baseReq.EphemeralStorage, baseLim.EphemeralStorage)
	out := r
	out.Requests, out.Limits = nil, nil
	if req != (domain.ResourceQuantity{}) {
		out.Requests = &req
	}
	if lim != (domain.ResourceQuantity{}) {
		out.Limits = &lim
	}
	return out
}

// firstNonEmpty returns a if it is non-empty, otherwise b.
func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
