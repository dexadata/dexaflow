package agentrpc

import (
	"context"
	"log/slog"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/dexadata/dexaflow/internal/auth"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// SecretsStore returns a tenant's Variables and Connections for delivery to a
// task pod (ADR 0021). Connection URIs carry decrypted credentials, so this is
// only ever served over the authenticated agent channel: never to the UI/API.
//
// The unscoped methods return the whole tenant vault (permissive / off). The
// scoped methods return ONLY the named subset, filtered IN THE QUERY (ADR 0055
// D1: never post-filter the decrypted whole vault in the handler); they back
// secret_scoping: enforce, where a task receives only what it declared. An empty
// name set returns nothing: enforce's load-bearing [] case.
type SecretsStore interface {
	SecretVariables(ctx context.Context, tenant string) (map[string]string, error)
	SecretConnectionURIs(ctx context.Context, tenant string) (map[string]string, error)
	SecretVariablesScoped(ctx context.Context, tenant string, names []string) (map[string]string, error)
	SecretConnectionURIsScoped(ctx context.Context, tenant string, names []string) (map[string]string, error)
}

// Secret scoping policy (ADR 0055 D9), operator-set, NEVER author-settable.
const (
	// ScopingPermissive delivers the whole tenant vault, with a warning, when a
	// task declares nothing of a kind, and only the declared subset when it
	// declares some. It is the default.
	ScopingPermissive = "permissive"
	// ScopingEnforce delivers ONLY the declared subset (empty declaration →
	// nothing), resolved server-side and filtered in the query.
	ScopingEnforce = "enforce"
	// ScopingOff disables scoping entirely: the whole tenant vault, no warn.
	ScopingOff = "off"
)

// SecretScopeAuditor records a structured audit event when a task receives the
// full tenant secret set despite declaring only a subset of it: the visibility
// half of the warn-before-enforce arc (ADR 0045 §Settled #3, ADR 0055). It
// carries counts only, never secret names or values. It is optional and
// best-effort: a nil auditor or a write error only skips the audit row; it never
// changes what is delivered.
type SecretScopeAuditor interface {
	// tenantID is the tenant UUID the agent token carries (AgentIdentity.TenantID),
	// not the tenant name.
	RecordSecretScopeWarning(ctx context.Context, tenantID, dagID, runID, taskID, kind string, declared, total int) error
}

// Secret-path liveness gate modes (ADR 0055 E2). The gate consults the
// read-only task-instance liveness predicate before serving secrets so a token
// whose task instance is no longer live stops resolving them.
const (
	// LivenessObserve logs a structured warn and records a would-have-denied
	// audit event when the caller's TI is not live, but still delivers.
	LivenessObserve = "observe"
	// LivenessEnforce denies with codes.PermissionDenied when the caller's TI is
	// not live. The server configuration defaults to it
	// (auth.secret_liveness_mode).
	LivenessEnforce = "enforce"
)

// TaskLivenessChecker reports whether a task-instance attempt is still live:
// present and in an active (non-terminal) state for the given (run, task, try).
// It is the read-only revocation signal the secret path consults (ADR 0055 D3):
// a terminal, superseded, or reaped attempt is not live, so its token stops
// resolving secrets. The predicate derives ONLY from (run, task, try) + active
// state (never run recency) so a clear-and-rerun of an old run stays live.
//
// The attempt is the caller's whole identity: (run, task, try) and its attempt
// epoch (ADR 0051 amendment), so an infra-replaced attempt that shares its
// replacement's try is not live either.
type TaskLivenessChecker interface {
	IsTaskInstanceLive(ctx context.Context, id auth.AgentIdentity) (bool, error)
}

// SecretLivenessAuditor records a structured audit event when the secret-path
// liveness gate fires: a would-have-denied in observe mode, or a denial in
// enforce mode (ADR 0055). It carries identity + kind + mode only, never secret
// names or values. Optional and best-effort: a nil auditor or a write error only
// skips the row; it never changes the gate's decision.
type SecretLivenessAuditor interface {
	// tenantID is the tenant UUID the agent token carries (AgentIdentity.TenantID),
	// not the tenant name.
	RecordSecretLivenessDenial(ctx context.Context, tenantID, dagID, runID, taskID string, tryNumber int, kind, mode string) error
}

// SetSecrets attaches the secrets store. allowInsecure permits serving secrets
// over a non-TLS channel: for local/dev only; production must use TLS (the
// handlers fail closed otherwise). See ADR 0021 / issue #58.
func (s *Server) SetSecrets(store SecretsStore, allowInsecure bool) {
	s.secrets, s.allowInsecureSecrets = store, allowInsecure
}

// SetSecretScopeAuditor attaches the sink for secret-scope warning events
// (optional). Without it, the warning for a task that declared nothing is still
// logged but no audit row is written.
func (s *Server) SetSecretScopeAuditor(a SecretScopeAuditor) { s.secretAudit = a }

// SetLivenessGate attaches the read-only task-instance liveness predicate the
// secret path consults, in the given mode ("observe" | "enforce", ADR 0055 E2).
// An unrecognized mode falls back to observe, which never denies; the server
// configuration validates the mode at boot, so only a test passes another.
// A nil checker leaves the gate off (delivery unchanged), so the gate is opt-in.
func (s *Server) SetLivenessGate(checker TaskLivenessChecker, mode string) {
	s.liveness = checker
	if mode == LivenessEnforce {
		s.livenessMode = LivenessEnforce
	} else {
		s.livenessMode = LivenessObserve
	}
}

// SetSecretLivenessAuditor attaches the sink for secret-path liveness events
// (optional). Without it, a would-have-denied / denial still produces the WARN
// log but no audit row.
func (s *Server) SetSecretLivenessAuditor(a SecretLivenessAuditor) { s.livenessAudit = a }

// SetSecretScoping sets the operator scope-by-declaration policy (ADR 0055 D9):
// "enforce" | "permissive" | "off". An unrecognized value falls back to
// permissive (the safe, non-denying default) so a misconfiguration never
// silently denies. The policy is operator-scoped, never author-settable.
func (s *Server) SetSecretScoping(policy string) { s.scoping = policy }

// scopingPolicy normalises the configured policy to one of the three known
// values, defaulting (and failing safe on an unknown value) to permissive.
func (s *Server) scopingPolicy() string {
	switch s.scoping {
	case ScopingEnforce, ScopingOff:
		return s.scoping
	default:
		return ScopingPermissive
	}
}

// guardSecretChannel refuses to serve secrets when the store is unconfigured or
// the transport is not TLS (unless explicitly allowed for dev). This is the
// fail-closed gate: secrets never transit a plaintext channel by default.
func (s *Server) guardSecretChannel(ctx context.Context) error {
	if s.secrets == nil {
		return status.Error(codes.Unavailable, "secrets delivery is not configured")
	}
	if s.allowInsecureSecrets || channelIsSecure(ctx) {
		return nil
	}
	return status.Error(codes.PermissionDenied,
		"refusing to send secrets over an insecure channel; enable gRPC TLS (see issue #58)")
}

// channelIsSecure reports whether the incoming gRPC call arrived over a secure
// (TLS) transport: the peer carries AuthInfo only when the channel is
// encrypted. It is the shared secure-transport check used by both the secret and
// the token-exchange channel guards.
func channelIsSecure(ctx context.Context) bool {
	p, ok := peer.FromContext(ctx)
	return ok && p.AuthInfo != nil
}

// checkLiveness consults the read-only task-instance liveness predicate on the
// secret path (ADR 0055 D2/D3, E2) and on XCom pushes (#2690). It is called
// ONLY by GetVariables, GetConnections and PushXCom, never by the shared
// identify(), because Heartbeat/ReportState are designed to run for a
// superseded TI so they can return the terminate signal, and gating them on
// liveness would break it. The log stream is left ungated too: it may reopen
// after the terminal report to flush the last lines.
//
// It returns a PermissionDenied error ONLY in enforce mode on a POSITIVE
// not-live result. In observe mode a not-live result logs + audits a
// would-have-denied and returns nil (delivery proceeds: no behavior change).
//
// Transient-error rule (both modes): an inconclusive liveness read (a nil
// checker, or a DB error) NEVER denies and NEVER warns-as-not-live: an errored
// check cannot conclude the TI is dead, and the short token TTL bounds a real
// blip. Failing closed on a transient read would break a live pipeline.
func (s *Server) checkLiveness(ctx context.Context, id *auth.AgentIdentity, kind string) error {
	if s.liveness == nil {
		return nil // gate not configured: delivery unchanged
	}
	live, err := s.liveness.IsTaskInstanceLive(ctx, *id)
	if err != nil {
		// Inconclusive: cannot conclude not-live. Never deny, never warn-as-not-live.
		slog.Warn("liveness check inconclusive; serving the call (transient error, token TTL bounds exposure)",
			"ti", id.TaskInstanceID, "run", id.RunID, "task", id.TaskID, "try", id.TryNumber, "kind", kind, "error", err)
		return nil
	}
	if live {
		return nil
	}
	// Positive not-live result: the TI is terminal, superseded, or reaped.
	if s.livenessMode == LivenessEnforce {
		slog.Warn("denying the call: task instance is not live (secret_liveness_mode: enforce)",
			"ti", id.TaskInstanceID, "tenant", id.TenantID, "dag", id.DagID, "run", id.RunID,
			"task", id.TaskID, "try", id.TryNumber, "kind", kind)
		s.recordLiveness(ctx, id, kind, LivenessEnforce)
		return status.Error(codes.PermissionDenied, "task instance is no longer live")
	}
	// Observe mode: would-have-denied, but deliver.
	slog.Warn("would have denied the call: task instance is not live (secret_liveness_mode: observe; serving it)",
		"ti", id.TaskInstanceID, "tenant", id.TenantID, "dag", id.DagID, "run", id.RunID,
		"task", id.TaskID, "try", id.TryNumber, "kind", kind)
	s.recordLiveness(ctx, id, kind, LivenessObserve)
	return nil
}

// recordLiveness writes the best-effort secret-path liveness audit event. A nil
// auditor or a write error only skips the row; it never changes the gate's
// decision.
func (s *Server) recordLiveness(ctx context.Context, id *auth.AgentIdentity, kind, mode string) {
	if s.livenessAudit == nil {
		return
	}
	if aerr := s.livenessAudit.RecordSecretLivenessDenial(ctx, id.TenantID, id.DagID, id.RunID, id.TaskID, id.TryNumber, kind, mode); aerr != nil {
		slog.Warn("recording secret-path liveness audit event",
			"ti", id.TaskInstanceID, "kind", kind, "mode", mode, "error", aerr)
	}
}

// GetVariables returns the calling task's tenant Variables for the agent to
// export as AIRFLOW_VAR_<KEY>.
func (s *Server) GetVariables(ctx context.Context, _ *agentv1.GetVariablesRequest) (*agentv1.GetVariablesResponse, error) {
	id, err := s.secretCaller(ctx, "variables")
	if err != nil {
		return nil, err
	}
	vars, err := s.deliverSecrets(ctx, id, "variables", s.secrets.SecretVariablesScoped, s.secrets.SecretVariables)
	if err != nil {
		return nil, err
	}
	return &agentv1.GetVariablesResponse{Variables: vars}, nil
}

// GetConnections returns the calling task's tenant Connections as Airflow URIs
// for the agent to export as AIRFLOW_CONN_<CONN_ID>.
func (s *Server) GetConnections(ctx context.Context, _ *agentv1.GetConnectionsRequest) (*agentv1.GetConnectionsResponse, error) {
	id, err := s.secretCaller(ctx, "connections")
	if err != nil {
		return nil, err
	}
	uris, err := s.deliverSecrets(ctx, id, "connections", s.secrets.SecretConnectionURIsScoped, s.secrets.SecretConnectionURIs)
	if err != nil {
		return nil, err
	}
	return &agentv1.GetConnectionsResponse{ConnectionUris: uris}, nil
}

// secretCaller runs, in order, the gates every secret RPC passes before it may
// read the vault: the caller's identity, an attempt token (a warm worker's is
// refused), the secret channel (TLS unless dev mode allows plaintext) and,
// under secret_liveness_mode enforce, a live attempt. kind ("variables" or
// "connections") names the secret kind in the liveness audit. A new secret RPC
// calls it first, so it cannot skip a gate.
func (s *Server) secretCaller(ctx context.Context, kind string) (*auth.AgentIdentity, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	if gerr := s.guardSecretChannel(ctx); gerr != nil {
		return nil, gerr
	}
	if lerr := s.checkLiveness(ctx, id, kind); lerr != nil {
		return nil, lerr
	}
	return id, nil
}

// deliverSecrets reads the caller's secrets of one kind under the scoping
// policy: only the declared names under enforce, and under permissive when the
// task declared some of that kind or its version is declared-only for it
// (domain.SecretUseGate); otherwise the whole tenant set, with the permissive
// empty-declaration warning. Only a task that declared nothing of a kind gets
// the whole tenant vault of that kind under permissive, so code that runs in a
// declaring task (a library it imports, a compromised dependency) cannot read
// the tenant's other secrets of that kind. The kinds are scoped apart: a task
// that declares only connections still receives every variable. scoped and
// all are the store's reads of that kind.
//
// The declaration comes from the attempt's cached view (xcomSpec), loaded at
// most once per attempt (#3099). A load failure fails closed: Unavailable
// under permissive, which the agent retries, rather than hand a declaring task
// the whole vault, and Internal under enforce, which must never fall back to
// the whole vault when the declared set cannot be determined. The scoping is
// resolved server-side from the token identity, never from anything the agent
// claims.
func (s *Server) deliverSecrets(ctx context.Context, id *auth.AgentIdentity, kind string,
	scoped func(context.Context, string, []string) (map[string]string, error),
	all func(context.Context, string) (map[string]string, error),
) (map[string]string, error) {
	policy := s.scopingPolicy()
	if policy == ScopingOff {
		out, err := all(ctx, id.TenantID)
		if err != nil {
			return nil, internalStatus("fetching "+kind, err, attemptAttrs(id)...)
		}
		return out, nil
	}
	view, err := s.xcomSpec(ctx, id)
	if err != nil {
		if policy == ScopingEnforce {
			return nil, internalStatus("loading task spec for scope enforcement", err, attemptAttrs(id)...)
		}
		slog.Warn("loading task spec for secret scoping; refusing delivery until it loads",
			append(attemptAttrs(id), "kind", kind, "error", err)...)
		return nil, status.Error(codes.Unavailable, "loading task spec for secret scoping")
	}
	declared, declaredOnly := view.declared(kind)
	if policy == ScopingEnforce || declaredOnly {
		out, serr := scoped(ctx, id.TenantID, declared)
		if serr != nil {
			return nil, internalStatus("fetching "+kind, serr, attemptAttrs(id)...)
		}
		return out, nil
	}
	out, err := all(ctx, id.TenantID)
	if err != nil {
		return nil, internalStatus("fetching "+kind, err, attemptAttrs(id)...)
	}
	s.warnEmptyScope(ctx, id, kind, out)
	return out, nil
}

// warnEmptyScope emits a structured WARN log and a best-effort audit event
// when a task that declared no secrets of this kind receives the whole tenant
// vault of that kind under permissive (ADR 0045 §Settled #3, ADR 0055, #800):
// under enforce it would receive nothing. deliverSecrets calls it only for a
// task with no declaration of the kind, so it needs no spec. It never changes
// what is delivered and records counts only, never secret names or values.
// kind is "variables" or "connections". It warns once per DAG version and kind
// in this process: that is every DAG that never declared, and a warning per
// attempt would write an audit row on every delivery under the default.
func (s *Server) warnEmptyScope(ctx context.Context, id *auth.AgentIdentity, kind string, delivered map[string]string) {
	if len(delivered) == 0 || !s.emptyScopeWarned.first(id.TenantID, id.DagID, id.DagVersionID, kind) {
		return
	}
	slog.Warn("task received the full secret vault but declared no secrets of this kind; under secret_scoping: enforce it would receive zero secrets",
		"ti", id.TaskInstanceID, "tenant", id.TenantID, "dag", id.DagID, "run", id.RunID,
		"task", id.TaskID, "kind", kind, "declared", 0, "delivered", len(delivered))
	if s.secretAudit == nil {
		return
	}
	if aerr := s.secretAudit.RecordSecretScopeWarning(ctx, id.TenantID, id.DagID, id.RunID, id.TaskID, kind, 0, len(delivered)); aerr != nil {
		slog.Warn("recording secret-scope warning audit event",
			"ti", id.TaskInstanceID, "kind", kind, "error", aerr)
	}
}

// emptyScopeWarnCap bounds emptyScopeWarnings. Past it the set starts over, so a
// long-lived server with many DAG versions warns again instead of growing.
const emptyScopeWarnCap = 4096

// emptyScopeWarnings remembers the DAG versions already warned about for an
// empty secret declaration, per kind, so the warning is not repeated on every
// attempt. The zero value is ready to use.
type emptyScopeWarnings struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

// first reports whether this is the first empty-declaration warning for the
// tenant, DAG, version and kind, and records it.
func (w *emptyScopeWarnings) first(tenant, dagID, dagVersionID, kind string) bool {
	key := tenant + "\x00" + dagID + "\x00" + dagVersionID + "\x00" + kind
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.seen[key]; ok {
		return false
	}
	if w.seen == nil || len(w.seen) >= emptyScopeWarnCap {
		w.seen = make(map[string]struct{})
	}
	w.seen[key] = struct{}{}
	return true
}
