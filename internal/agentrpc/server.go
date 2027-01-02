// Package agentrpc implements the control-plane side of the agent gRPC protocol:
// it authenticates each in-pod agent by its per-task-instance token, serves the
// task specification, and records the state transitions the agent reports.
package agentrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dexadata/dexaflow/pkg/logsink"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/logs"
	"github.com/dexadata/dexaflow/internal/xcom"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TaskSpec is the execution specification the agent needs to run a task.
type TaskSpec struct {
	Operator         string
	Entrypoint       string
	DagVersion       string
	Environment      map[string]string
	XComInputMapping map[string][]string
	XComSchema       map[string]any
	TimeoutSeconds   int
	// CallArgsJSON carries TaskFlow literal call args captured by the parser
	// (#115). The agent injects this verbatim as LEOFLOW_CALL_ARGS_JSON; the
	// runtime decodes it. Empty when the task has no literals. The name
	// keeps Airflow's DAG-run `params` term free for a future feature (#148).
	CallArgsJSON string
	// OperatorClass is the dotted Airflow operator/sensor class for an
	// airflow_operator task (ADR 0040); empty for native operators. The agent
	// passes it to BuildCommand to dispatch the runtime's --operator mode.
	OperatorClass string
	// OperatorArgsJSON carries the operator's constructor kwargs (JSON). The agent
	// injects it as LEOFLOW_OPERATOR_ARGS; the runtime decodes it. Empty when the
	// operator takes no args.
	OperatorArgsJSON string
	// LogicalDate is the DagRun's logical date in RFC3339; the agent derives the
	// runtime's LEOFLOW_TS/LEOFLOW_DS from it (ADR 0040). Empty leaves them unset.
	LogicalDate string
	// DependsOn lists the task's upstream task_ids. The agent fetches each one's
	// return_value so a captured operator's ti.xcom_pull(<id>) resolves it (ADR 0040).
	DependsOn []string
	// XComAncestors lists the task's other ancestors, every task it depends on
	// through another one, in the DAG's task order (#2566). The agent delivers
	// their return values too, and FetchXCom lets the task read them.
	XComAncestors []string
	// DataIntervalStart/End are the DagRun's data interval in RFC3339; the agent
	// stamps the runtime's data_interval_start/end context from them (ADR 0040).
	DataIntervalStart string
	DataIntervalEnd   string
	// ParamsJSON is the task's params, JSON-encoded (#148): the DAG's param
	// defaults, then the task's own params, then the run conf (#1841, #1844). The
	// agent stamps LEOFLOW_PARAMS so the runtime exposes context['params'] /
	// {{ params.X }}.
	ParamsJSON string
	// RunConfJSON is the DagRun's conf alone, JSON-encoded, "{}" for a run
	// without one (#1843). Unlike ParamsJSON it carries no param defaults. The
	// agent stamps LEOFLOW_RUN_CONF so the runtime exposes dag_run.conf.
	RunConfJSON string
	// RunType is the DagRun's type in the Task SDK's DagRunType vocabulary
	// (#1843). The agent stamps LEOFLOW_RUN_TYPE for dag_run.run_type.
	RunType string
	// RunStartDate is when the DagRun started running, RFC3339 (#2474). The
	// agent stamps LEOFLOW_RUN_START_DATE for dag_run.start_date.
	RunStartDate string
	// RunAfter is when the DagRun became due, RFC3339, in the Task SDK's sense:
	// the end of its data interval (#2474). The agent stamps LEOFLOW_RUN_AFTER
	// for dag_run.run_after.
	RunAfter string
	// RunState is the DagRun's state when the spec was read (#2474). The agent
	// stamps LEOFLOW_RUN_STATE for dag_run.state.
	RunState string
	// AirflowRunID is the DagRun's Airflow run_id, the value /api/v2/ returns
	// as dag_run_id (#2839). The agent stamps it as LEOFLOW_RUN_ID for the
	// task context's run_id; the attempt identity keeps the internal id.
	AirflowRunID string
	// Owner is the DAG's owner (#2905). The agent stamps it as
	// AIRFLOW_CTX_DAG_OWNER; empty means Airflow's default owner.
	Owner string
	// FirstRescheduleAt is when a reschedule-mode sensor first entered reschedule,
	// RFC3339 (#380). The agent stamps LEOFLOW_FIRST_RESCHEDULE_AT so the sensor's
	// get_first_reschedule_date returns it and cumulative timeout works. Empty on
	// the first attempt (not yet rescheduled).
	FirstRescheduleAt string
	// MaxTries is the task's total attempt budget (retries + 1). The agent stamps
	// LEOFLOW_MAX_TRIES so the runtime fires on_failure_callback only on the
	// terminal attempt (#424). Zero is treated as 1 (no retries).
	MaxTries int
	// OnFailureCallback marks that the task declares an Airflow on_failure_callback
	// (#424). The agent stamps LEOFLOW_ON_FAILURE_CALLBACK=1 so the runtime runs it
	// in-process on the task's final failure.
	OnFailureCallback bool
	// DeclaredVariables and DeclaredConnections are the secret names this task
	// declared (ADR 0045, ADR 0055): the task's own set when it narrows, otherwise
	// the DAG's. The secret RPCs scope delivery to them server-side: always
	// under enforce, and per kind under permissive when the task declares any
	// name of that kind.
	DeclaredVariables   []string
	DeclaredConnections []string
	// VariablesDeclaredOnly and ConnectionsDeclaredOnly hold delivery of that
	// kind to the declared names under permissive too: the register set them
	// on a version a principal without the use permission pushed
	// (domain.SecretUseGate). Server-side only, never sent to the agent.
	VariablesDeclaredOnly   bool
	ConnectionsDeclaredOnly bool
	// Branch is the task's BranchSpec when it is a branch or short-circuit
	// task (ADR 0064), nil otherwise. DagTaskIDs and DownstreamTaskIDs are
	// filled for such a task only: the runtime checks a decision against the
	// first and builds the skipmixin_key XCom from the second, and the server
	// checks the reported decision against the first.
	Branch            *domain.BranchSpec
	DagTaskIDs        []string
	DownstreamTaskIDs []string
	// BranchGroups maps each task group of the DAG to its root tasks, for a
	// branch task only (#2349): the runtime follows a group's roots when the
	// callable returns its id.
	BranchGroups map[string][]string
	// DagCallback, DagCallbackTIJSON and RunEndDate are set for a run's
	// callback attempt only (ADR 0113): the callback kind, the relevant task
	// instance as JSON (empty when the run has none) and when the run ended.
	DagCallback       string
	DagCallbackTIJSON string
	RunEndDate        string
	// NoXComPush is set when the task set do_xcom_push=False (#2996): the
	// agent does not store its return value.
	NoXComPush bool
	// Bash is what a BashOperator or a @task.bash task does around its
	// command (#2996); nil for every other task.
	Bash *domain.BashSpec
}

// Authenticator verifies an agent bearer token into a task instance identity.
type Authenticator interface {
	AuthenticateAgent(token string) (*auth.AgentIdentity, error)
}

// AgentTokenRenewer re-mints a live attempt's agent token with a fresh short
// TTL, preserving the identity and the attempt's first-dispatch origin. It is
// consulted only on a liveness-proven heartbeat (ADR 0055 Fix #4). ok is false
// when the attempt has outlived its max-lifetime ceiling: the signal to let the
// credential lapse rather than refresh it. Implemented by *auth.JWTAuthenticator.
type AgentTokenRenewer interface {
	RenewAgentToken(token string, ttl, maxLifetime time.Duration) (string, bool, error)
}

// ErrStaleReport is returned by Store.ReportState when the report did not apply
// because the task instance had already moved on: a reaper settled it, or a
// retry advanced past the attempt the reporting agent was dispatched for. It is
// not a failure of the RPC: the agent did nothing wrong and must not retry, so
// the handler acknowledges and logs. Declared here rather than in the storage
// package because storage implements this interface, not the reverse.
var ErrStaleReport = errors.New("task state report did not apply: the task instance already moved on")

// BranchReporter records a branch task's success together with its decision
// (ADR 0064 D1), in the same attempt-guarded write as any success report, so
// the decision is true exactly when the success is. A stale report returns
// ErrStaleReport, as Store.ReportState does.
type BranchReporter interface {
	ReportBranchSuccess(ctx context.Context, id auth.AgentIdentity, decision domain.BranchDecision) error
}

// FinalFailureReporter records a FAILED report whose task asked to fail
// without a retry (AirflowFailException, or a sensor's AirflowSensorTimeout),
// in the same attempt-guarded write as Store.ReportState, spending the retry
// budget as on Airflow. A stale report returns ErrStaleReport. A store that is
// not one records the failure as an ordinary one, which keeps its retries.
type FinalFailureReporter interface {
	ReportFinalFailure(ctx context.Context, id auth.AgentIdentity, exitCode int, errMsg string) error
}

// Store is the server's view of persistent task state.
type Store interface {
	// TaskSpec returns the execution spec for the identified task instance.
	TaskSpec(ctx context.Context, id auth.AgentIdentity) (TaskSpec, error)
	// ReportState records a state transition reported by the agent.
	ReportState(ctx context.Context, id auth.AgentIdentity, state domain.TaskState, exitCode int, errMsg string) error
	// Reschedule parks an active TI in up_for_reschedule with its next-poke time so
	// the scheduler re-dispatches it later without consuming retry budget (#380).
	Reschedule(ctx context.Context, id auth.AgentIdentity, at time.Time) error
	// RecordHeartbeat stamps last_heartbeat_at on the identified TI so the
	// scheduler's heartbeat reaper (#128) can tell live tasks from agent-lost
	// ones. The state guard inside the SQL skips already-terminal rows.
	RecordHeartbeat(ctx context.Context, id auth.AgentIdentity) error
	// BindWarmAttempt records the durable warm-attempt binding (ADR 0058 N1d-a1):
	// the warm worker pod (workerPod) that acked this attempt (runID, taskID,
	// tryNumber) as started. The write is guarded on active state, so a settled
	// attempt is never bound (a benign no-op, not an error). Called only on a warm
	// ack: with warm pools off no assignment is ever acked, so it is never called
	// and warm_worker_id stays NULL. workerIdentity is the binding stream's
	// authenticated identity (the token's WorkerID), recorded with the pod name
	// so an outcome re-sent on the stream is applied only under it (ADR 0116).
	BindWarmAttempt(ctx context.Context, runID, taskID string, tryNumber, attemptEpoch int, workerPod, workerIdentity string) error
}

// XComService stores and retrieves XCom values for the agent.
type XComService interface {
	Push(ctx context.Context, key xcom.Key, value []byte, contentType string, schema map[string]any) error
	Fetch(ctx context.Context, key xcom.Key) (xcom.Entry, error)
}

// LogSink opens a writer for a task attempt's streamed logs.
type LogSink interface {
	Open(ref logs.Ref) (logs.LogWriter, error)
}

// LogPublisher fans a log line out for live tailing (optional).
type LogPublisher interface {
	Publish(ctx context.Context, ref logs.Ref, line string) error
}

// Server implements agentv1.AgentServiceServer over a Store and Authenticator.
type Server struct {
	agentv1.UnimplementedAgentServiceServer
	auth         Authenticator
	store        Store
	xcom         XComService
	logs         LogSink
	tail         LogPublisher
	tailOnDemand bool
	// publicURL is server.public_url, the UI's address as a browser reaches it,
	// without a trailing slash; GetTaskSpec builds each try's log_url from it
	// (#2565). Empty sends no log_url. Set once after the listener starts, so
	// it is read atomically.
	publicURL        atomic.Pointer[string]
	tailBudget       *tailBudget
	logLimits        LogLimits
	secrets          SecretsStore
	secretAudit      SecretScopeAuditor
	emptyScopeWarned emptyScopeWarnings
	liveness         TaskLivenessChecker
	// taskState serves the task state store (ADR 0124); nil answers
	// Unimplemented. Set after the listener starts, so it is read atomically.
	taskState            atomic.Pointer[taskStateConfig]
	livenessMode         string
	livenessAudit        SecretLivenessAuditor
	exchangeAudit        TokenExchangeAuditor
	scoping              string
	allowInsecureSecrets bool
	renewer              AgentTokenRenewer
	renewalTTL           time.Duration
	maxAttemptLifetime   time.Duration
	// Projected-SA-token exchange (ADR 0055 Fix #3). All nil/zero by default, so a
	// deployment that does not opt into the exchange transport is byte-identical to
	// today (env-var token); ExchangeToken then reports Unimplemented.
	reviewer              TokenReviewer
	podResolver           PodTaskResolver
	tokenMinter           AgentTokenMinter
	exchangeTTL           time.Duration
	allowInsecureExchange bool
	now                   func() time.Time
	// Warm worker assignment transport (ADR 0058 N1b). nil by default, so
	// AwaitAssignment is inert (returns FailedPrecondition) unless the operator
	// enabled warm pools and the server wired a registry via SetWarmPools.
	warmPools *WorkerRegistry
	// leaderCheck gates AwaitAssignment to the scheduler LEADER (warm-pool Hole B).
	// The warm-pool placer + reconciler run leader-only, but startAgentGRPC (and its
	// in-memory WorkerRegistry) runs on every scheduler replica; behind one Service,
	// a warm worker's stream can load-balance onto a FOLLOWER whose registry the
	// leader's placer never consults: orphaning that worker. A follower therefore
	// refuses the stream so the worker reconnects toward the leader. nil means
	// "unchecked" (single-node / tests serve as before); production wires it to the
	// scheduler's own leadership so exactly one replica (the leader) serves.
	leaderCheck func() bool
	// bindRetryDelays is the backoff between retries of a failed warm binding
	// write (bindWarmAttempt). Injectable so tests retry without waiting.
	bindRetryDelays []time.Duration
	// leaderPoll is how often an open AwaitAssignment stream re-checks
	// leaderCheck, so a replica that steps down without a restart sends its
	// workers away (#1602). Zero means defaultLeaderPoll; tests shorten it.
	leaderPoll time.Duration
	// shutdown, when non-nil, is closed as the control plane begins shutting down.
	// StreamLogs is a bidi stream held open for the whole task; without this signal
	// its receive loop blocked on Recv until the agent finished, so a graceful stop
	// waited on every running task and the pod was SIGKILLed with its log writers
	// never Closed. AwaitAssignment is the same bug class from the other side: an
	// idle warm worker holds one open with nothing arriving on it at all, so with
	// warm pools on the graceful stop exhausted its bound on EVERY shutdown and the
	// forced fallback became the normal path. Every handler that can block
	// indefinitely on a peer must select on this. nil (the default) keeps streams
	// open until the peer ends them.
	shutdown <-chan struct{}
	// legacyTokens meters task tokens without an attempt_epoch claim (unset or
	// nil recorder: off). Atomic because it is attached after Serve starts.
	legacyTokens atomic.Pointer[legacyRecorderBox]
	// rejectionMeter counts refused bearers by reason (unset or nil recorder:
	// off). Atomic because it is attached after Serve starts.
	rejectionMeter atomic.Pointer[rejectionRecorderBox]
	// rejections rate limits the refused-bearer log line per reason.
	rejections rejectionLimiter
	// attemptSpecs caches each live attempt's XCom spec fields (attemptSpec) so
	// PushXCom and FetchXCom do not reload the full task spec on every call.
	attemptSpecs *attemptSpecCache
	// settled, when set, is called after a terminal state report is recorded, so
	// the scheduler can tick early instead of waiting out its interval
	// (scheduler.eager_promotion). It must not block. Unset (the default) changes
	// nothing. Atomic because it is wired after the gRPC server starts serving.
	settled atomic.Pointer[func()]
}

// SetSettledHook registers fn to run after an agent's terminal state report is
// recorded. The scheduler wires its coalescing Wake here when
// scheduler.eager_promotion is on; fn must return without blocking.
func (s *Server) SetSettledHook(fn func()) { s.settled.Store(&fn) }

// NewServer builds an AgentService server backed by the given authenticator,
// store, and XCom service.
func NewServer(authn Authenticator, store Store, xcomSvc XComService) *Server {
	s := &Server{auth: authn, store: store, xcom: xcomSvc, now: time.Now, bindRetryDelays: defaultBindRetryDelays}
	s.attemptSpecs = newAttemptSpecCache(attemptSpecCacheSize, attemptSpecCacheTTL, func() time.Time { return s.now() })
	return s
}

// SetTokenRenewal wires per-attempt token renewal (ADR 0055 Fix #4): on a
// liveness-proven heartbeat the server re-mints the caller's bearer with a fresh
// renewalTTL and returns it on HeartbeatResponse.renewed_token, so a long task
// keeps a working credential while the short TTL bounds a stolen/finished one.
// maxAttemptLifetime is the hard ceiling on an attempt's total credential age
// since dispatch (0 disables it). A nil renewer or non-positive renewalTTL
// leaves renewal off: the heartbeat returns no token (unchanged behavior).
func (s *Server) SetTokenRenewal(renewer AgentTokenRenewer, renewalTTL, maxAttemptLifetime time.Duration) {
	s.renewer, s.renewalTTL, s.maxAttemptLifetime = renewer, renewalTTL, maxAttemptLifetime
}

// SetShutdown wires the control plane's shutdown context: once ctx ends, every
// long-lived stream returns Unavailable, so the gRPC graceful stop that follows
// completes instead of waiting for the tasks themselves to finish. An open
// StreamLogs first closes (flushes) its log writer; the agent treats the closed
// stream as best-effort log delivery and keeps running its task. A StreamLogs
// that arrives AFTER the signal is refused before its writer is opened: the
// listener keeps accepting for the rest of the shutdown, and an opened-then-
// abandoned writer Puts an empty object over an attempt that is logging
// elsewhere. An open
// AwaitAssignment ends too: an idle warm worker holds one open indefinitely, so
// leaving it out would make the forced stop the normal shutdown path.
func (s *Server) SetShutdown(ctx context.Context) { s.shutdown = ctx.Done() }

// SetPublicURL sets the UI's public address (server.public_url) the task log
// links of GetTaskSpec start with (#2565). Empty leaves them unset.
func (s *Server) SetPublicURL(u string) {
	u = strings.TrimRight(u, "/")
	s.publicURL.Store(&u)
}

// logURL is the UI page of one try's log, in the shape of Airflow 3's
// TaskInstance.log_url: <public url>/dags/<dag>/runs/<run>/tasks/<task>?try_number=N.
// Empty without a public URL.
func (s *Server) logURL(id *auth.AgentIdentity) string {
	base := s.publicURL.Load()
	if base == nil || *base == "" {
		return ""
	}
	return fmt.Sprintf("%s/dags/%s/runs/%s/tasks/%s?try_number=%d", *base,
		url.PathEscape(id.DagID), url.PathEscape(id.RunID), url.PathEscape(id.TaskID), id.TryNumber)
}

// SetLogSink attaches the log sink that StreamLogs writes to. Without it,
// StreamLogs reports Unimplemented.
func (s *Server) SetLogSink(sink LogSink) { s.logs = sink }

// SetLogPublisher attaches the live-tail publisher (optional). When set,
// StreamLogs publishes each line for the UI's live tail.
func (s *Server) SetLogPublisher(p LogPublisher) { s.tail = p }

// SetTailPublishOnDemand selects logs.tail.publish: false ("always", and what
// a Server never told otherwise does) publishes every line as it arrives; true
// ("on_demand", the server's configured default) publishes
// only while a probe finds a follower, replaying the lines held since the last
// probe that found none (see tailGate).
func (s *Server) SetTailPublishOnDemand(on bool) { s.tailOnDemand = on }

// SetLogLimits bounds what each log stream stores: its bytes per attempt and
// its rate (logs.max_bytes_per_attempt, logs.max_bytes_per_second, #3076).
// The zero value, the default for an embedder that never calls it, bounds
// nothing. Set before the server serves.
func (s *Server) SetLogLimits(limits LogLimits) { s.logLimits = limits }

// SetTailReplayBudget bounds what the on_demand gates of all streams hold for
// replay together (logs.tail.replay_budget_bytes, see tailBudget); 0 bounds
// nothing. meter, when set, receives the bytes held and the rings dropped.
func (s *Server) SetTailReplayBudget(maxBytes int64, meter TailReplayMeter) {
	s.tailBudget = newTailBudget(maxBytes, meter)
}

// tailGateFor builds the live-tail gate for one attempt's log stream.
func (s *Server) tailGateFor(ref logs.Ref) *tailGate {
	return newTailGate(s.tail, ref, time.Now, s.tailOnDemand, s.tailBudget).queued()
}

// Register acknowledges an agent's startup and returns the server clock.
func (s *Server) Register(ctx context.Context, _ *agentv1.RegisterRequest) (*agentv1.RegisterResponse, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	return &agentv1.RegisterResponse{
		SessionId:  id.TaskInstanceID,
		ServerTime: timestamppb.New(s.now()),
	}, nil
}

// GetTaskSpec returns the execution spec for the calling task instance.
func (s *Server) GetTaskSpec(ctx context.Context, _ *agentv1.GetTaskSpecRequest) (*agentv1.TaskSpec, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	spec, err := s.attemptSpecs.load(*id, func() (TaskSpec, error) { return s.store.TaskSpec(ctx, *id) })
	if err != nil {
		return nil, internalStatus("loading task spec", err, attemptAttrs(id)...)
	}
	return &agentv1.TaskSpec{
		TenantId:                id.TenantID,
		DagId:                   id.DagID,
		DagVersion:              spec.DagVersion,
		RunId:                   id.RunID,
		AirflowRunId:            spec.AirflowRunID,
		Owner:                   spec.Owner,
		TaskId:                  id.TaskID,
		TryNumber:               clampInt32(id.TryNumber),
		AttemptEpoch:            int64(id.AttemptEpoch),
		Operator:                spec.Operator,
		Entrypoint:              spec.Entrypoint,
		Environment:             spec.Environment,
		XcomInputMapping:        toXComUpstreamsMap(spec.XComInputMapping),
		ExecutionTimeoutSeconds: clampInt32(spec.TimeoutSeconds),
		CallArgsJson:            spec.CallArgsJSON,
		OperatorClass:           spec.OperatorClass,
		OperatorArgsJson:        spec.OperatorArgsJSON,
		LogicalDate:             spec.LogicalDate,
		DependsOn:               spec.DependsOn,
		LogUrl:                  s.logURL(id),
		XcomAncestors:           spec.XComAncestors,
		DataIntervalStart:       spec.DataIntervalStart,
		DataIntervalEnd:         spec.DataIntervalEnd,
		ParamsJson:              spec.ParamsJSON,
		RunConfJson:             spec.RunConfJSON,
		RunType:                 spec.RunType,
		RunStartDate:            spec.RunStartDate,
		RunAfter:                spec.RunAfter,
		RunState:                spec.RunState,
		FirstRescheduleAt:       spec.FirstRescheduleAt,
		MaxTries:                clampInt32(spec.MaxTries),
		OnFailureCallback:       spec.OnFailureCallback,
		DeclaredVariables:       spec.DeclaredVariables,
		DeclaredConnections:     spec.DeclaredConnections,
		Branch:                  branchSpecProto(spec.Branch),
		DagTaskIds:              spec.DagTaskIDs,
		DownstreamTaskIds:       spec.DownstreamTaskIDs,
		BranchGroups:            branchGroupsProto(spec.BranchGroups),
		DagCallback:             spec.DagCallback,
		DagCallbackTiJson:       spec.DagCallbackTIJSON,
		RunEndDate:              spec.RunEndDate,
		NoXcomPush:              spec.NoXComPush,
		Bash:                    bashSpecProto(spec.Bash),
	}, nil
}

// bashSpecProto turns a task's bash spec into the wire form (#2996); nil
// stays nil, so a task without one keeps the plain bash behavior.
func bashSpecProto(b *domain.BashSpec) *agentv1.BashSpec {
	if b == nil {
		return nil
	}
	skip := make([]int32, 0, len(b.SkipOnExitCode))
	for _, c := range b.SkipOnExitCode {
		skip = append(skip, clampInt32(c))
	}
	out := &agentv1.BashSpec{
		SkipOnExitCode:        skip,
		AppendEnv:             b.AppendEnv,
		Cwd:                   b.Cwd,
		OutputProcessorModule: b.OutputProcessor,
	}
	if b.Env != nil {
		out.HasEnv = true
		out.Env = *b.Env
	}
	return out
}

// ReportState records a state transition the agent observed for its task.
func (s *Server) ReportState(ctx context.Context, req *agentv1.ReportStateRequest) (*agentv1.ReportStateResponse, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	// A success is checked against the task's branch spec first (ADR 0064 D1),
	// read from the attempt's cached view before the drop below.
	var verdict branchVerdict
	if req.GetState() == agentv1.TaskState_TASK_STATE_SUCCESS {
		spec, serr := s.xcomSpec(ctx, id)
		if serr != nil {
			return nil, internalStatus("loading task spec", serr, attemptAttrs(id)...)
		}
		verdict = judgeBranch(spec, req.GetBranch(), id)
	}
	// Any report but running ends this attempt, so its cached XCom spec goes. A
	// later RPC of the same attempt (a retried report) just reloads it.
	if req.GetState() != agentv1.TaskState_TASK_STATE_RUNNING {
		s.attemptSpecs.drop(*id)
	}
	// A reschedule-mode sensor reports up_for_reschedule + its next-poke time; route
	// it to the dedicated store path that persists reschedule_at, instead of the
	// generic state write (#380).
	if req.GetState() == agentv1.TaskState_TASK_STATE_UP_FOR_RESCHEDULE {
		if rerr := s.store.Reschedule(ctx, *id, req.GetRescheduleAt().AsTime()); rerr != nil {
			// The poke came from a superseded attempt (or onto a settled row): the
			// same "moved on" answer a stale state report gets (ADR 0051 amendment).
			if errors.Is(rerr, ErrStaleReport) {
				slog.Warn("ignoring stale reschedule report; signaling terminate", attemptAttrs(id)...)
				return &agentv1.ReportStateResponse{Acknowledged: true, ShouldTerminate: true}, nil
			}
			return nil, internalStatus("recording reschedule", rerr, attemptAttrs(id)...)
		}
		return &agentv1.ReportStateResponse{Acknowledged: true}, nil
	}
	state, err := mapState(req.GetState())
	if err != nil {
		return nil, err
	}
	if rerr := s.recordReport(ctx, id, state, req, verdict); rerr != nil {
		// A stale report is the guard working, not a fault: the row was already
		// settled or already on a later attempt. Acknowledge so the agent stops
		// (retrying would never apply either), but log it: a late report is
		// evidence of a partition or a slow pod, and dropping it silently is the
		// failure mode the guard exists to end.
		if errors.Is(rerr, ErrStaleReport) {
			slog.Warn("ignoring stale task state report; signaling terminate",
				"ti", id.TaskInstanceID, "run", id.RunID, "task", id.TaskID,
				"try", id.TryNumber, "reported_state", state)
			// The row already moved on (a reaper settled it, or a later attempt
			// bumped try_number). Acknowledge so the agent stops retrying, and set
			// should_terminate so a reaped-but-still-running pod cancels its work:
			// the at-most-once kill switch (#474). Safe by construction: the report
			// applies (rows>0, not stale) for the live, matching attempt, so a live
			// execution is never told to terminate.
			return &agentv1.ReportStateResponse{Acknowledged: true, ShouldTerminate: true}, nil
		}
		return nil, internalStatus("recording state", rerr, attemptAttrs(id)...)
	}
	if fn := s.settled.Load(); fn != nil && state.IsTerminal() {
		(*fn)()
	}
	return &agentv1.ReportStateResponse{Acknowledged: true}, nil
}

// Heartbeat stamps the per-TI liveness signal (#128) and returns the server
// clock so the agent can detect skew. A storage error stamping the heartbeat
// is logged but does not fail the RPC: failing the call would risk the
// agent terminating itself unnecessarily on a transient DB blip. The
// scheduler reaper would, in the worst case, fail the TI as agent_lost on
// the next tick; correct under "do no harm" (ADR 0031).
func (s *Server) Heartbeat(ctx context.Context, _ *agentv1.HeartbeatRequest) (*agentv1.HeartbeatResponse, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	if hbErr := s.store.RecordHeartbeat(ctx, *id); hbErr != nil {
		// A stale heartbeat is the guard working, not a fault: the row moved on,
		// a reaper settled it, or a later attempt bumped try_number past this one
		// (the same "moved on" predicate the state report is guarded by, #467).
		// Signal terminate so a reaped-but-alive pod stops itself (#474). The live,
		// matching attempt stamps a row (no error), so it never gets the signal.
		// Deliberately NO renewed token here: a superseded attempt's credential must
		// lapse, never be refreshed: renewal happens ONLY on the liveness-proven
		// (nil) branch below.
		if errors.Is(hbErr, ErrStaleReport) {
			slog.Warn("stale heartbeat from a superseded attempt; signaling terminate",
				"ti", id.TaskInstanceID, "run", id.RunID, "task", id.TaskID, "try", id.TryNumber)
			return &agentv1.HeartbeatResponse{ServerTime: timestamppb.New(s.now()), ShouldTerminate: true}, nil
		}
		// A genuine (non-stale) store error is logged but does not fail the RPC or
		// signal terminate: failing would risk the agent killing a live task on a
		// transient DB blip. The scheduler's heartbeat reaper is the backstop. It
		// also does NOT renew: liveness is not proven, so the credential is not
		// refreshed on a blip.
		slog.Warn("recording heartbeat",
			"ti", id.TaskInstanceID, "run", id.RunID, "task", id.TaskID, "error", hbErr)
		return &agentv1.HeartbeatResponse{ServerTime: timestamppb.New(s.now())}, nil
	}
	// Liveness proven (RecordHeartbeat applied for this exact attempt): refresh the
	// bearer so a long-running task keeps a working credential while the short
	// per-attempt TTL bounds a stolen or finished one (ADR 0055 Fix #4).
	resp := &agentv1.HeartbeatResponse{ServerTime: timestamppb.New(s.now())}
	s.renewToken(ctx, id, resp)
	return resp, nil
}

// renewToken re-mints the caller's agent token onto resp.RenewedToken when a
// renewer is configured and the attempt has not outlived its lifetime ceiling.
// It runs ONLY on the liveness-proven heartbeat branch. Best-effort: a renewer
// error or a past-ceiling result leaves the response without a renewed token
// (the agent keeps its current bearer) and never fails the heartbeat. The token
// is never logged.
func (s *Server) renewToken(ctx context.Context, id *auth.AgentIdentity, resp *agentv1.HeartbeatResponse) {
	if s.renewer == nil || s.renewalTTL <= 0 {
		return
	}
	token, ok := bearerFromContext(ctx)
	if !ok || token == "" {
		return
	}
	renewed, ok, err := s.renewer.RenewAgentToken(token, s.renewalTTL, s.maxAttemptLifetime)
	if err != nil {
		slog.Warn("renewing agent token on heartbeat; agent keeps its current bearer",
			"ti", id.TaskInstanceID, "run", id.RunID, "task", id.TaskID, "try", id.TryNumber, "error", err)
		return
	}
	if !ok {
		// Past max_attempt_credential_lifetime: let the credential lapse rather than
		// keep a runaway attempt alive.
		slog.Warn("not renewing agent token: attempt past max_attempt_credential_lifetime",
			"ti", id.TaskInstanceID, "run", id.RunID, "task", id.TaskID, "try", id.TryNumber)
		return
	}
	resp.RenewedToken = renewed
}

// PushXCom stores a value the task produced, keyed by the caller's identity.
// Size/schema violations are returned as a rejection, not a transport error, so
// the agent can fail the task with a clear reason.
func (s *Server) PushXCom(ctx context.Context, req *agentv1.PushXComRequest) (*agentv1.PushXComResponse, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	// A DAG-level callback reads its run's XCom but leaves none behind (ADR
	// 0113, section 2): no task of the DAG could read it.
	if id.TaskID == domain.DagCallbackTaskID {
		return nil, status.Error(codes.PermissionDenied, "the DAG callback does not push XCom")
	}
	// An attempt that is no longer live (failed by a reaper, superseded by a
	// retry) must not leave XCom for the next try or a downstream task to read
	// (#2690). Pushes come before the terminal report, so a live attempt is
	// still queued or running here.
	if lerr := s.checkLiveness(ctx, id, "xcom"); lerr != nil {
		return nil, lerr
	}
	spec, err := s.xcomSpec(ctx, id)
	if err != nil {
		return nil, internalStatus("loading task spec", err, attemptAttrs(id)...)
	}
	key := xcomKey(*id, id.TaskID, req.GetKey())
	perr := s.xcom.Push(ctx, key, req.GetValue(), req.GetContentType(), spec.XComSchema)
	switch {
	case errors.Is(perr, xcom.ErrTooLarge):
		return &agentv1.PushXComResponse{Accepted: false, RejectionReason: "payload_too_large"}, nil
	case errors.Is(perr, xcom.ErrSchemaMismatch):
		return &agentv1.PushXComResponse{Accepted: false, RejectionReason: "schema_mismatch"}, nil
	case perr != nil:
		return nil, internalStatus("storing xcom", perr, attemptAttrs(id)...)
	}
	return &agentv1.PushXComResponse{Accepted: true}, nil
}

// FetchXCom returns an upstream task's value, but only from a task the caller
// declared as an XCom input within the same run (and, by construction, the same
// tenant), enforcing cross-tenant and cross-run isolation.
func (s *Server) FetchXCom(ctx context.Context, req *agentv1.FetchXComRequest) (*agentv1.FetchXComResponse, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	spec, err := s.xcomSpec(ctx, id)
	if err != nil {
		return nil, internalStatus("loading task spec", err, attemptAttrs(id)...)
	}
	// A task may fetch XCom from an upstream it declared as an xcom input OR from any
	// of its ancestors (depends_on, then xcom_ancestors, #2566): the latter powers
	// ti.xcom_pull(<task>) chaining (ADR 0040), like Airflow. Anything else is
	// denied to keep tasks from reading unrelated tasks' XCom, and a task that is
	// not an ancestor may still be running, so its value is not well defined.
	if !mayReadXCom(spec.XComInputMapping, spec.DependsOn, spec.XComAncestors, req.GetUpstreamTaskId()) {
		return nil, status.Errorf(codes.PermissionDenied, "task %q may not read xcom from %q (not a declared input or an ancestor)", id.TaskID, req.GetUpstreamTaskId())
	}
	entry, err := s.xcom.Fetch(ctx, xcomKey(*id, req.GetUpstreamTaskId(), req.GetKey()))
	if errors.Is(err, xcom.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "no xcom for task %q", req.GetUpstreamTaskId())
	}
	if err != nil {
		return nil, internalStatus("reading xcom", err, attemptAttrs(id)...)
	}
	return &agentv1.FetchXComResponse{
		Value:       entry.Value,
		ContentType: entry.ContentType,
		SizeBytes:   clampInt32(entry.SizeBytes),
		CreatedAt:   timestamppb.New(entry.CreatedAt),
	}, nil
}

// StreamLogs receives the task's log lines and writes them through the sink,
// flushing on stream end so the logs survive the pod. The stream also ends when
// the control plane shuts down (SetShutdown), so the flush runs before exit:
// and a stream that ARRIVES after that signal is refused before any writer is
// opened, so it leaves no empty object behind.
func (s *Server) StreamLogs(stream agentv1.AgentService_StreamLogsServer) error {
	return s.streamLogs(stream, false, func(shutdown <-chan struct{}, w logs.LogWriter, publish func(string), attrs []any) error {
		return writeLines(shutdown, w, stream.Recv, publish, attrs)
	})
}

// logBatchesHeaderKey is the response header with which the control plane
// tells the agent it serves StreamLogBatches (#2328). It is sent before the
// writer opens, so the agent learns it at once; on a resumed stream it rides
// on the same header as logResumedHeaderKey.
const logBatchesHeaderKey = "dexaflow-log-batches"

// StreamLogBatches is StreamLogs with several lines per message (#2328).
func (s *Server) StreamLogBatches(stream agentv1.AgentService_StreamLogBatchesServer) error {
	return s.streamLogs(stream, true, func(shutdown <-chan struct{}, w logs.LogWriter, publish func(string), attrs []any) error {
		return writeBatches(shutdown, w, stream.Recv, publish, attrs)
	})
}

// acceptLogStream authorizes a log stream and refuses it while shipping is
// unconfigured or the control plane is shutting down.
func (s *Server) acceptLogStream(ctx context.Context) (*auth.AgentIdentity, error) {
	id, ierr := s.identify(ctx)
	if ierr != nil {
		return nil, ierr
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	if s.logs == nil {
		return nil, status.Error(codes.Unimplemented, "log shipping is not configured")
	}
	// Refuse BEFORE a writer exists. The gRPC listener is the last thing the
	// process stops, so it keeps ACCEPTING new log streams for the whole of the
	// HTTP shutdown plus the dispatch drain after SIGTERM. Opening a writer for
	// one of those and only then noticing the shutdown left a deferred Close that
	// Put an EMPTY object, and an empty object means "the attempt ran and was
	// silent" to every reader of this sink, which is a lie about an attempt whose
	// lines are going to a live replica instead. A nil channel never fires, so an
	// unwired server (tests, embedders) is unaffected (#918).
	select {
	case <-s.shutdown:
		return nil, status.Error(codes.Unavailable, "control plane shutting down; log stream not accepted")
	default:
	}
	return id, nil
}

// streamLogs is the body StreamLogs and StreamLogBatches share: authorize the
// attempt, open (or resume) its writer, and run drain over the stream. batches
// says the stream is StreamLogBatches, which answers with logBatchesHeaderKey.
func (s *Server) streamLogs(stream grpc.ServerStream, batches bool, drain func(shutdown <-chan struct{}, w logs.LogWriter, publish func(string), attrs []any) error) (err error) {
	id, aerr := s.acceptLogStream(stream.Context())
	if aerr != nil {
		return aerr
	}
	// The stream is stored under this execution's attempt epoch, so a second
	// execution of the same try no longer overwrites it (ADR 0051 amendment,
	// #863). A token without the claim writes the epoch-0 key, where every
	// pre-upgrade log already lives.
	open, resumed, rerr := s.logOpener(stream.Context())
	if rerr != nil {
		return rerr
	}
	if batches && !resumed {
		// A first stream confirms batches before the writer opens, so the
		// agent starts shipping without waiting for the sink.
		if herr := stream.SendHeader(metadata.Pairs(logBatchesHeaderKey, "1")); herr != nil {
			return peerStatus("confirming the log batch stream", herr, attemptAttrs(id)...)
		}
	}
	w, oerr := open(logs.Ref{
		TenantID: id.TenantID, DagID: id.DagID, RunID: id.RunID, TaskID: id.TaskID, TryNumber: id.TryNumber,
		AttemptEpoch: id.AttemptEpoch,
	})
	if oerr == nil && resumed {
		// The agent waits for this header before it sends the lines it kept
		// while the stream was down: without it, it cannot tell a resumed writer
		// from a refused stream or a control plane that would overwrite (#912).
		header := metadata.Pairs(logResumedHeaderKey, "1")
		if batches {
			header.Set(logBatchesHeaderKey, "1")
		}
		if herr := stream.SendHeader(header); herr != nil {
			_ = w.Close() //nolint:errcheck // nothing was written; the stream is already gone
			return peerStatus("confirming the resumed log stream", herr, attemptAttrs(id)...)
		}
	}
	if oerr != nil {
		// The agent is told WHICH step failed: without that it sees only a bare
		// stream EOF, with no server-side explanation (#36), but not the sink's
		// own text, which carries host paths, bucket names and credential-adjacent
		// detail into the tenant's pod. internalStatus records the cause on the
		// control-plane log, keyed by the attempt (#1068).
		return internalStatus("opening log sink for task; logs will not be shipped", oerr, attemptAttrs(id)...)
	}
	defer func() {
		cerr := w.Close()
		if cerr == nil {
			return
		}
		if err == nil {
			err = internalStatus("flushing logs", cerr, attemptAttrs(id)...)
			return
		}
		// The stream already ended with its own error (the shutdown path returns
		// Unavailable), so the failed final flush cannot ride on the return
		// value; it is the signal that this attempt's tail did not reach the
		// store, and it must not be silent.
		slog.Warn("flushing logs on stream end failed; the attempt's tail may not have reached the store",
			"dag", id.DagID, "run", id.RunID, "task", id.TaskID, "try", id.TryNumber, "error", cerr)
	}()

	ref := logs.Ref{TenantID: id.TenantID, DagID: id.DagID, RunID: id.RunID, TaskID: id.TaskID, TryNumber: id.TryNumber}
	publish := func(string) {}
	if s.tail != nil {
		gate := s.tailGateFor(ref)
		defer gate.close()
		publish = func(line string) { gate.publish(stream.Context(), line) }
	}
	// The limits wrap the writer the deferred Close above reads, so that Close
	// also counts what they cut.
	w, publish = newLogLimiter(s.logLimits, time.Now).wrap(w, publish)
	return drain(s.shutdown, w, publish, attemptAttrs(id))
}

// Log stream resume keys, mirrored from internal/agent
// (agent.LogResumeMetadataKey, agent.LogResumedHeaderKey): the agent sets the
// first on a StreamLogs stream it re-opens after the previous one ended
// mid-task, and the control plane answers a resumed stream it accepted with
// the second (#912).
const (
	logResumeMetadataKey = "dexaflow-log-resume"
	logResumedHeaderKey  = "dexaflow-log-resumed"
)

// LogResumer is implemented by log sinks that can continue an attempt's stored
// log (logs.DiskSink, logs.ObjectSink): Resume opens a writer that keeps what
// is already stored, where Open may start the attempt over.
type LogResumer = logsink.Resumer

// logOpener picks how StreamLogs opens the attempt's writer: Open for a first
// stream, the sink's Resume for a stream the agent re-opened. A resume asked of
// a sink that cannot resume is refused (Unimplemented) rather than served with
// Open, which would overwrite the stored log; the agent then stops re-opening.
func (s *Server) logOpener(ctx context.Context) (open func(logs.Ref) (logs.LogWriter, error), resumed bool, err error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get(logResumeMetadataKey)) == 0 {
		return s.logs.Open, false, nil
	}
	r, ok := s.logs.(LogResumer)
	if !ok {
		return nil, false, status.Error(codes.Unimplemented, "log stream resume is not supported by the configured log sink")
	}
	return r.Resume, true, nil
}

// logLevelString maps the protobuf log level onto the lowercase level name the
// UI's log viewer colors by. Unspecified defaults to info.
func logLevelString(level agentv1.LogLevel) string {
	switch level {
	case agentv1.LogLevel_LOG_LEVEL_DEBUG:
		return "debug"
	case agentv1.LogLevel_LOG_LEVEL_WARN:
		return "warning"
	case agentv1.LogLevel_LOG_LEVEL_ERROR:
		return "error"
	default:
		return "info"
	}
}

// received is one Recv result handed from the receiver goroutine to the
// writer loop: a line, or a batch of them.
type received[M any] struct {
	msg M
	err error
}

// writeLines drains log lines from recv into the writer until the stream ends
// or shutdown fires, also publishing each line for live tailing. recv blocks for
// as long as the agent keeps the stream open (the whole task), so it runs on its
// own goroutine and the loop selects between the next line and the shutdown
// signal; on shutdown it returns Unavailable so the caller's deferred writer
// Close (the final flush) runs while the process is still alive. A nil shutdown
// channel never fires. The receiver goroutine exits once recv returns, which
// gRPC guarantees after the handler returns and the stream context is canceled.
// attrs carries the attempt identity onto the cause log line of a redacted
// failure (#1068); nil is fine for callers that have none.
func writeLines(shutdown <-chan struct{}, w logs.LogWriter, recv func() (*agentv1.LogLine, error), publish func(string), attrs []any) error {
	return drainLogs(shutdown, recv, func(line *agentv1.LogLine) error {
		return writeLine(w, line, publish, attrs)
	}, attrs)
}

// writeBatches is writeLines for StreamLogBatches: each message carries
// several lines, written in order, so the receive handoff and the message
// decode are paid once per batch rather than once per line (#2328).
func writeBatches(shutdown <-chan struct{}, w logs.LogWriter, recv func() (*agentv1.LogBatch, error), publish func(string), attrs []any) error {
	return drainLogs(shutdown, recv, func(batch *agentv1.LogBatch) error {
		for _, line := range batch.GetLines() {
			if err := writeLine(w, line, publish, attrs); err != nil {
				return err
			}
		}
		return nil
	}, attrs)
}

// drainLogs is the receive loop of writeLines and writeBatches: it hands each
// message recv returns to write, until the stream ends or shutdown fires.
func drainLogs[M any](shutdown <-chan struct{}, recv func() (M, error), write func(M) error, attrs []any) error {
	msgs := make(chan received[M])
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			msg, err := recv()
			select {
			case msgs <- received[M]{msg: msg, err: err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		var r received[M]
		select {
		case r = <-msgs:
		case <-shutdown:
			// A message the receiver already holds is stored before the
			// stream closes: with batches it is up to a whole batch, which
			// the agent does not keep once it was sent.
			select {
			case r = <-msgs:
				if r.err == nil {
					if werr := write(r.msg); werr != nil {
						return werr
					}
				}
			default:
			}
			return status.Error(codes.Unavailable, "control plane shutting down; log stream closed")
		}
		if errors.Is(r.err, io.EOF) {
			return nil
		}
		if r.err != nil {
			return peerStatus("receiving log line", r.err, attrs...)
		}
		if werr := write(r.msg); werr != nil {
			return werr
		}
	}
}

// writeLine stores one received line and publishes it for live tailing. attrs
// carries the attempt identity onto the cause log line of a redacted failure.
func writeLine(w logs.LogWriter, line *agentv1.LogLine, publish func(string), attrs []any) error {
	// The agent stamps every line with the time it read it. A stamp the
	// Timestamp type itself calls invalid (outside years 1 to 9999, a range
	// inside what time.MarshalJSON accepts, so a valid stamp always encodes) is
	// refused as the peer's error, as the sink refused it before it took
	// pre-encoded lines: EncodeLine would store the line under the current time
	// rather than raw, but nothing of ours sends such a stamp, and the attempt
	// token the sender holds is no reason to store what it composed. A line
	// with no stamp at all keeps the Unix epoch it always had.
	if ts := line.GetTime(); ts != nil {
		if cause := ts.CheckValid(); cause != nil {
			slog.Warn("refusing a log line whose timestamp is invalid", causeArgs(cause, attrs)...)
			return status.Error(codes.InvalidArgument, "log line time is outside the range a timestamp can hold")
		}
	}
	// The agent derives the wire level from the source stream (stdout=info,
	// stderr=error), which mis-colors an error printed to stdout or an info
	// line written to stderr. A runtime event (a Python logging record or the
	// task's error, #2754) carries its own level, logger, source location and
	// error detail; any other line has its level refined from its own text
	// when that carries a clear level token, else the stream-derived level
	// stands.
	ev := logs.TaskLine(line.GetMessage(), line.GetStream(), logLevelString(line.GetLevel()))
	ev.Time = line.GetTime().AsTime()
	// Encode once: the same JSON line is stored and published. The full event
	// (level/stream/ts), not just the text, so a live NDJSON follower can color
	// lines exactly like the stored drill-down.
	encoded := logs.EncodeLine(ev)
	var werr error
	if lw, ok := w.(logs.LineWriter); ok {
		werr = lw.WriteLine(encoded)
	} else {
		werr = w.WriteEvent(ev)
	}
	if werr != nil {
		return internalStatus("writing log line", werr, attrs...)
	}
	publish(encoded)
	return nil
}

// xcomKey builds the XCom key for a task within the caller's tenant/dag/run.
func xcomKey(id auth.AgentIdentity, taskID, name string) xcom.Key {
	if name == "" {
		name = "return_value"
	}
	return xcom.Key{TenantID: id.TenantID, DagID: id.DagID, RunID: id.RunID, TaskID: taskID, Name: name}
}

// mayReadXCom reports whether a task may read upstream's XCom: a
// declared xcom input, a direct dependency or another ancestor (#2566).
func mayReadXCom(inputs map[string][]string, dependsOn, ancestors []string, upstream string) bool {
	return declaresUpstream(inputs, upstream) ||
		slices.Contains(dependsOn, upstream) ||
		slices.Contains(ancestors, upstream)
}

// declaresUpstream reports whether the task declared upstreamTaskID as an input
// to any parameter. A fan-in parameter (`combine([a(), b(), c()])`) declares
// each upstream in the list, so a FetchXCom from any of them is authorized.
func declaresUpstream(mapping map[string][]string, upstreamTaskID string) bool {
	for _, upstreams := range mapping {
		for _, declared := range upstreams {
			if declared == upstreamTaskID {
				return true
			}
		}
	}
	return false
}

// toXComUpstreamsMap converts the domain map[string][]string into the proto
// shape map[string]*XComUpstreams the agent receives over the wire.
func toXComUpstreamsMap(in map[string][]string) map[string]*agentv1.XComUpstreams {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*agentv1.XComUpstreams, len(in))
	for param, upstreams := range in {
		out[param] = &agentv1.XComUpstreams{TaskIds: append([]string(nil), upstreams...)}
	}
	return out
}

// identify returns the caller's identity: the one AuthUnaryInterceptor or
// AuthStreamInterceptor already authenticated, or, on a server wired without
// them, the agent token from the request metadata verified here. A refusal is
// metered and logged with its reason (#1125); the agent is told only that its
// token was missing or invalid.
func (s *Server) identify(ctx context.Context) (*auth.AgentIdentity, error) {
	if id, ok := identityFrom(ctx); ok {
		return id, nil
	}
	return s.authenticate(ctx)
}

// authenticate verifies the bearer token on ctx and returns its identity. A
// missing or invalid token is metered and refused as Unauthenticated.
func (s *Server) authenticate(ctx context.Context) (*auth.AgentIdentity, error) {
	token, ok := bearerFromContext(ctx)
	if !ok {
		s.rejectToken(ctx, &auth.AgentTokenRejection{Reason: tokenMissing})
		return nil, status.Error(codes.Unauthenticated, "missing authorization token")
	}
	id, err := s.auth.AuthenticateAgent(token)
	if err != nil {
		var rej *auth.AgentTokenRejection
		if !errors.As(err, &rej) {
			rej = &auth.AgentTokenRejection{Reason: auth.AgentTokenInvalid}
		}
		s.rejectToken(ctx, rej)
		return nil, status.Error(codes.Unauthenticated, "invalid agent token")
	}
	return id, nil
}

// bearerFromContext pulls the raw bearer token (Bearer prefix stripped) from the
// incoming gRPC metadata. ok is false when no metadata or no authorization
// header is present. It is the shared extraction used by both identify (to
// authenticate) and renewToken (to re-mint the same token).
func bearerFromContext(ctx context.Context) (string, bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false
	}
	values := md.Get("authorization")
	if len(values) == 0 {
		return "", false
	}
	return strings.TrimPrefix(values[0], "Bearer "), true
}

// mapState translates a protobuf task state into the domain vocabulary.
func mapState(state agentv1.TaskState) (domain.TaskState, error) {
	switch state {
	case agentv1.TaskState_TASK_STATE_RUNNING:
		return domain.TaskStateRunning, nil
	case agentv1.TaskState_TASK_STATE_SUCCESS:
		return domain.TaskStateSuccess, nil
	case agentv1.TaskState_TASK_STATE_FAILED:
		return domain.TaskStateFailed, nil
	case agentv1.TaskState_TASK_STATE_SKIPPED:
		return domain.TaskStateSkipped, nil
	case agentv1.TaskState_TASK_STATE_UP_FOR_RESCHEDULE:
		return domain.TaskStateUpForReschedule, nil
	default:
		return "", status.Errorf(codes.InvalidArgument, "unsupported task state %v", state)
	}
}

// clampInt32 narrows a non-negative count to int32 for the wire protocol.
func clampInt32(n int) int32 {
	if n < 0 {
		return 0
	}
	if n > 1<<31-1 {
		return 1<<31 - 1
	}
	return int32(n)
}
