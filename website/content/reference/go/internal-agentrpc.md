---
title: "internal/agentrpc"
linkTitle: "internal/agentrpc"
weight: 7
---

```go
import "github.com/dexadata/dexaflow/internal/agentrpc"
```

Package agentrpc implements the control\-plane side of the agent gRPC protocol: it authenticates each in\-pod agent by its per\-task\-instance token, serves the task specification, and records the state transitions the agent reports.

## Index

- [Constants](<#constants>)
- [Variables](<#variables>)
- [func BootstrapWarmWorkerID\(dagVersionID string\) string](<#BootstrapWarmWorkerID>)
- [func IsBootstrapWarmWorkerID\(identity, dagVersionID string\) bool](<#IsBootstrapWarmWorkerID>)
- [func KeepaliveEnforcementPolicy\(\) keepalive.EnforcementPolicy](<#KeepaliveEnforcementPolicy>)
- [func RecoveryStreamInterceptor\(logger \*slog.Logger\) grpc.StreamServerInterceptor](<#RecoveryStreamInterceptor>)
- [func RecoveryUnaryInterceptor\(logger \*slog.Logger\) grpc.UnaryServerInterceptor](<#RecoveryUnaryInterceptor>)
- [type AgentTokenMinter](<#AgentTokenMinter>)
- [type AgentTokenRenewer](<#AgentTokenRenewer>)
- [type AttemptKey](<#AttemptKey>)
- [type AttemptOriginMinter](<#AttemptOriginMinter>)
- [type AttemptOriginResolver](<#AttemptOriginResolver>)
- [type Authenticator](<#Authenticator>)
- [type BranchReporter](<#BranchReporter>)
- [type DecisionRecorder](<#DecisionRecorder>)
- [type FinalFailureReporter](<#FinalFailureReporter>)
- [type InflightHandlers](<#InflightHandlers>)
  - [func NewInflightHandlers\(\) \*InflightHandlers](<#NewInflightHandlers>)
  - [func \(c \*InflightHandlers\) Count\(\) int](<#InflightHandlers.Count>)
  - [func \(c \*InflightHandlers\) StreamInterceptor\(\) grpc.StreamServerInterceptor](<#InflightHandlers.StreamInterceptor>)
  - [func \(c \*InflightHandlers\) UnaryInterceptor\(\) grpc.UnaryServerInterceptor](<#InflightHandlers.UnaryInterceptor>)
- [type LegacyTokenRecorder](<#LegacyTokenRecorder>)
- [type LogBatchPublisher](<#LogBatchPublisher>)
- [type LogLimitMeter](<#LogLimitMeter>)
- [type LogLimits](<#LogLimits>)
- [type LogPublisher](<#LogPublisher>)
- [type LogResumer](<#LogResumer>)
- [type LogSink](<#LogSink>)
- [type LogSubscriberProbe](<#LogSubscriberProbe>)
- [type PodTaskResolver](<#PodTaskResolver>)
- [type ProbeKeepsLastAnswer](<#ProbeKeepsLastAnswer>)
- [type ReclaimEvent](<#ReclaimEvent>)
- [type ReclaimReason](<#ReclaimReason>)
- [type ReviewedPod](<#ReviewedPod>)
- [type SecretLivenessAuditor](<#SecretLivenessAuditor>)
- [type SecretScopeAuditor](<#SecretScopeAuditor>)
- [type SecretsStore](<#SecretsStore>)
- [type Server](<#Server>)
  - [func NewServer\(authn Authenticator, store Store, xcomSvc XComService\) \*Server](<#NewServer>)
  - [func \(s \*Server\) AuthStreamInterceptor\(\) grpc.StreamServerInterceptor](<#Server.AuthStreamInterceptor>)
  - [func \(s \*Server\) AuthUnaryInterceptor\(\) grpc.UnaryServerInterceptor](<#Server.AuthUnaryInterceptor>)
  - [func \(s \*Server\) AwaitAssignment\(stream agentv1.AgentService\_AwaitAssignmentServer\) error](<#Server.AwaitAssignment>)
  - [func \(s \*Server\) ClearTaskState\(ctx context.Context, \_ \*agentv1.ClearTaskStateRequest\) \(\*agentv1.ClearTaskStateResponse, error\)](<#Server.ClearTaskState>)
  - [func \(s \*Server\) DeleteTaskState\(ctx context.Context, req \*agentv1.DeleteTaskStateRequest\) \(\*agentv1.DeleteTaskStateResponse, error\)](<#Server.DeleteTaskState>)
  - [func \(s \*Server\) EnableWarmPools\(onReclaim func\(ReclaimEvent\)\)](<#Server.EnableWarmPools>)
  - [func \(s \*Server\) ExchangeToken\(ctx context.Context, \_ \*agentv1.ExchangeTokenRequest\) \(\*agentv1.ExchangeTokenResponse, error\)](<#Server.ExchangeToken>)
  - [func \(s \*Server\) FetchXCom\(ctx context.Context, req \*agentv1.FetchXComRequest\) \(\*agentv1.FetchXComResponse, error\)](<#Server.FetchXCom>)
  - [func \(s \*Server\) FetchXComBatch\(ctx context.Context, req \*agentv1.FetchXComBatchRequest\) \(\*agentv1.FetchXComBatchResponse, error\)](<#Server.FetchXComBatch>)
  - [func \(s \*Server\) GetConnections\(ctx context.Context, \_ \*agentv1.GetConnectionsRequest\) \(\*agentv1.GetConnectionsResponse, error\)](<#Server.GetConnections>)
  - [func \(s \*Server\) GetTaskSpec\(ctx context.Context, \_ \*agentv1.GetTaskSpecRequest\) \(\*agentv1.TaskSpec, error\)](<#Server.GetTaskSpec>)
  - [func \(s \*Server\) GetTaskState\(ctx context.Context, req \*agentv1.GetTaskStateRequest\) \(\*agentv1.GetTaskStateResponse, error\)](<#Server.GetTaskState>)
  - [func \(s \*Server\) GetVariables\(ctx context.Context, \_ \*agentv1.GetVariablesRequest\) \(\*agentv1.GetVariablesResponse, error\)](<#Server.GetVariables>)
  - [func \(s \*Server\) Heartbeat\(ctx context.Context, \_ \*agentv1.HeartbeatRequest\) \(\*agentv1.HeartbeatResponse, error\)](<#Server.Heartbeat>)
  - [func \(s \*Server\) PushXCom\(ctx context.Context, req \*agentv1.PushXComRequest\) \(\*agentv1.PushXComResponse, error\)](<#Server.PushXCom>)
  - [func \(s \*Server\) Register\(ctx context.Context, \_ \*agentv1.RegisterRequest\) \(\*agentv1.RegisterResponse, error\)](<#Server.Register>)
  - [func \(s \*Server\) ReportState\(ctx context.Context, req \*agentv1.ReportStateRequest\) \(\*agentv1.ReportStateResponse, error\)](<#Server.ReportState>)
  - [func \(s \*Server\) SetLeaderCheck\(fn func\(\) bool\)](<#Server.SetLeaderCheck>)
  - [func \(s \*Server\) SetLegacyTokenRecorder\(r LegacyTokenRecorder\)](<#Server.SetLegacyTokenRecorder>)
  - [func \(s \*Server\) SetLivenessGate\(checker TaskLivenessChecker, mode string\)](<#Server.SetLivenessGate>)
  - [func \(s \*Server\) SetLogLimits\(limits LogLimits\)](<#Server.SetLogLimits>)
  - [func \(s \*Server\) SetLogPublisher\(p LogPublisher\)](<#Server.SetLogPublisher>)
  - [func \(s \*Server\) SetLogSink\(sink LogSink\)](<#Server.SetLogSink>)
  - [func \(s \*Server\) SetPublicURL\(u string\)](<#Server.SetPublicURL>)
  - [func \(s \*Server\) SetSecretLivenessAuditor\(a SecretLivenessAuditor\)](<#Server.SetSecretLivenessAuditor>)
  - [func \(s \*Server\) SetSecretScopeAuditor\(a SecretScopeAuditor\)](<#Server.SetSecretScopeAuditor>)
  - [func \(s \*Server\) SetSecretScoping\(policy string\)](<#Server.SetSecretScoping>)
  - [func \(s \*Server\) SetSecrets\(store SecretsStore, allowInsecure bool\)](<#Server.SetSecrets>)
  - [func \(s \*Server\) SetSettledHook\(fn func\(\)\)](<#Server.SetSettledHook>)
  - [func \(s \*Server\) SetShutdown\(ctx context.Context\)](<#Server.SetShutdown>)
  - [func \(s \*Server\) SetTailPublishOnDemand\(on bool\)](<#Server.SetTailPublishOnDemand>)
  - [func \(s \*Server\) SetTailReplayBudget\(maxBytes int64, meter TailReplayMeter\)](<#Server.SetTailReplayBudget>)
  - [func \(s \*Server\) SetTaskState\(ctx context.Context, req \*agentv1.SetTaskStateRequest\) \(\*agentv1.SetTaskStateResponse, error\)](<#Server.SetTaskState>)
  - [func \(s \*Server\) SetTaskStateStore\(store TaskStateStore, retention time.Duration\)](<#Server.SetTaskStateStore>)
  - [func \(s \*Server\) SetTokenExchange\(reviewer TokenReviewer, resolver PodTaskResolver, minter AgentTokenMinter, ttl time.Duration, allowInsecure bool\)](<#Server.SetTokenExchange>)
  - [func \(s \*Server\) SetTokenExchangeAuditor\(a TokenExchangeAuditor\)](<#Server.SetTokenExchangeAuditor>)
  - [func \(s \*Server\) SetTokenRejectionRecorder\(r TokenRejectionRecorder\)](<#Server.SetTokenRejectionRecorder>)
  - [func \(s \*Server\) SetTokenRenewal\(renewer AgentTokenRenewer, renewalTTL, maxAttemptLifetime time.Duration\)](<#Server.SetTokenRenewal>)
  - [func \(s \*Server\) SetWarmPools\(reg \*WorkerRegistry\)](<#Server.SetWarmPools>)
  - [func \(s \*Server\) StreamLogBatches\(stream agentv1.AgentService\_StreamLogBatchesServer\) error](<#Server.StreamLogBatches>)
  - [func \(s \*Server\) StreamLogs\(stream agentv1.AgentService\_StreamLogsServer\) error](<#Server.StreamLogs>)
- [type Store](<#Store>)
- [type SweepPolicy](<#SweepPolicy>)
- [type TailReplayMeter](<#TailReplayMeter>)
- [type TaskLivenessChecker](<#TaskLivenessChecker>)
- [type TaskSpec](<#TaskSpec>)
- [type TaskStateStore](<#TaskStateStore>)
- [type TokenExchangeAuditor](<#TokenExchangeAuditor>)
- [type TokenRejectionRecorder](<#TokenRejectionRecorder>)
- [type TokenReviewer](<#TokenReviewer>)
- [type WarmBinding](<#WarmBinding>)
- [type WarmOutcome](<#WarmOutcome>)
- [type WarmOutcomeResult](<#WarmOutcomeResult>)
- [type WarmOutcomeStore](<#WarmOutcomeStore>)
- [type WorkerHeartbeat](<#WorkerHeartbeat>)
  - [func \(h WorkerHeartbeat\) Names\(k AttemptKey\) bool](<#WorkerHeartbeat.Names>)
- [type WorkerInfo](<#WorkerInfo>)
- [type WorkerRegistry](<#WorkerRegistry>)
  - [func NewWorkerRegistry\(onReclaim func\(ReclaimEvent\)\) \*WorkerRegistry](<#NewWorkerRegistry>)
  - [func \(r \*WorkerRegistry\) Ack\(assignmentID string, started bool\) \(\*WarmBinding, bool\)](<#WorkerRegistry.Ack>)
  - [func \(r \*WorkerRegistry\) Assign\(dagVersion string, a \*agentv1.WorkAssignment\) bool](<#WorkerRegistry.Assign>)
  - [func \(r \*WorkerRegistry\) Deregister\(w \*registeredWorker\)](<#WorkerRegistry.Deregister>)
  - [func \(r \*WorkerRegistry\) HeartbeatsReceived\(\) uint64](<#WorkerRegistry.HeartbeatsReceived>)
  - [func \(r \*WorkerRegistry\) LastHeartbeat\(identity, podName string\) \(WorkerHeartbeat, bool\)](<#WorkerRegistry.LastHeartbeat>)
  - [func \(r \*WorkerRegistry\) MarkFree\(identity string\)](<#WorkerRegistry.MarkFree>)
  - [func \(r \*WorkerRegistry\) RecordHeartbeat\(identity, podName string, reg \*agentv1.WorkerRegister\)](<#WorkerRegistry.RecordHeartbeat>)
  - [func \(r \*WorkerRegistry\) Register\(identity, dagVersion, podName string, send chan \*agentv1.WorkAssignment, streamDone \<\-chan struct\{\}\) \(\*registeredWorker, error\)](<#WorkerRegistry.Register>)
  - [func \(r \*WorkerRegistry\) RegisterWorker\(identity, dagVersion string, info WorkerInfo, send chan \*agentv1.WorkAssignment, streamDone \<\-chan struct\{\}\) \(\*registeredWorker, error\)](<#WorkerRegistry.RegisterWorker>)
  - [func \(r \*WorkerRegistry\) SetLeaderTerm\(term func\(\) time.Time\)](<#WorkerRegistry.SetLeaderTerm>)
  - [func \(r \*WorkerRegistry\) SetOnClaim\(fn func\(\)\)](<#WorkerRegistry.SetOnClaim>)
  - [func \(r \*WorkerRegistry\) SetSweepPolicy\(p SweepPolicy, rec DecisionRecorder\)](<#WorkerRegistry.SetSweepPolicy>)
  - [func \(r \*WorkerRegistry\) SweepPolicy\(\) SweepPolicy](<#WorkerRegistry.SweepPolicy>)
  - [func \(r \*WorkerRegistry\) Touch\(w \*registeredWorker\)](<#WorkerRegistry.Touch>)
- [type XComService](<#XComService>)


## Constants

<a name="ReasonBranchDecisionMissing"></a>The classified reasons a branch task's success is settled failed with \(ADR 0064 D1\). They lead the task's error message.

```go
const (
    // ReasonBranchDecisionMissing: a branch task reported success without a
    // decision, which would otherwise run every branch.
    ReasonBranchDecisionMissing = "branch_decision_missing"
    // ReasonInvalidBranchDecision: the decision names a task the DAG does not
    // declare, or is of the other kind than the task.
    ReasonInvalidBranchDecision = "invalid_branch_decision"
)
```

<a name="LogLimitSize"></a>Reasons a LogLimitMeter is told about.

```go
const (
    // LogLimitSize is an attempt cut at logs.max_bytes_per_attempt.
    LogLimitSize = "size"
    // LogLimitRate is a run of lines dropped over logs.max_bytes_per_second.
    LogLimitRate = "rate"
)
```

<a name="ScopingPermissive"></a>Secret scoping policy \(ADR 0055 D9\), operator\-set, NEVER author\-settable.

```go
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
```

<a name="LivenessObserve"></a>Secret\-path liveness gate modes \(ADR 0055 E2\). The gate consults the read\-only task\-instance liveness predicate before serving secrets so a token whose task instance is no longer live stops resolving them.

```go
const (
    // LivenessObserve logs a structured warn and records a would-have-denied
    // audit event when the caller's TI is not live, but still delivers.
    LivenessObserve = "observe"
    // LivenessEnforce denies with codes.PermissionDenied when the caller's TI is
    // not live. The server configuration defaults to it
    // (auth.secret_liveness_mode).
    LivenessEnforce = "enforce"
)
```

<a name="DecisionWarmWorkerNoSourceDelivery"></a>DecisionWarmWorkerNoSourceDelivery is the decision type metered, once per worker, when a source\-mode attempt passes over a free warm worker that did not register with source\_delivery \(ADR 0095\): its agent predates it, and the attempt takes a dedicated pod unless another worker can run it.

```go
const DecisionWarmWorkerNoSourceDelivery = "warm_worker_no_source_delivery"
```

<a name="DecisionWarmWorkerRefusedNoSweep"></a>DecisionWarmWorkerRefusedNoSweep is the decision type metered when a warm worker is refused because it does not confirm the attempt home sweep \(SweepRefuse\).

```go
const DecisionWarmWorkerRefusedNoSweep = "warm_worker_refused_no_sweep"
```

<a name="DecisionWarmWorkerSweepUnconfirmed"></a>DecisionWarmWorkerSweepUnconfirmed is the decision type metered when a warm worker that does not confirm the attempt home sweep is accepted \(SweepWarn\).

```go
const DecisionWarmWorkerSweepUnconfirmed = "warm_worker_sweep_unconfirmed"
```

<a name="DefaultTaskStateRetention"></a>DefaultTaskStateRetention is Airflow's \[state\_store\] default\_retention\_days.

```go
const DefaultTaskStateRetention = 30 * 24 * time.Hour
```

<a name="MaxTaskStateRetention"></a>MaxTaskStateRetention is the longest retention kept as such, about 100 years; a longer one never expires.

```go
const MaxTaskStateRetention = 100 * 365 * 24 * time.Hour
```

<a name="ReasonAttemptHomeSweepUnconfirmed"></a>ReasonAttemptHomeSweepUnconfirmed is the stable reason logged for a warm worker that does not confirm the sweep, and carried by its refusal.

```go
const ReasonAttemptHomeSweepUnconfirmed = "attempt_home_sweep_unconfirmed"
```

<a name="TaskStateMaxKeyLength"></a>TaskStateMaxKeyLength caps a key, as the table's check does.

```go
const TaskStateMaxKeyLength = 512
```

<a name="TaskStateMaxValueBytes"></a>TaskStateMaxValueBytes caps one value, Airflow's default \[state\_store\] max\_value\_storage\_bytes. Airflow only warns past it; here a larger value is refused, since there is no external backend to offload it.

```go
const TaskStateMaxValueBytes = 65535
```

## Variables

<a name="ErrStaleReport"></a>ErrStaleReport is returned by Store.ReportState when the report did not apply because the task instance had already moved on: a reaper settled it, or a retry advanced past the attempt the reporting agent was dispatched for. It is not a failure of the RPC: the agent did nothing wrong and must not retry, so the handler acknowledges and logs. Declared here rather than in the storage package because storage implements this interface, not the reverse.

```go
var ErrStaleReport = errors.New("task state report did not apply: the task instance already moved on")
```

<a name="ErrWarmOutcomeGone"></a>ErrWarmOutcomeGone is what a WarmOutcome's Judge answers when the task the outcome names is no longer in its run's spec: the outcome can never be applied, so it is dropped rather than left not settled.

```go
var ErrWarmOutcomeGone = errors.New("the held outcome's task is no longer in its run's spec")
```

<a name="ErrWorkerAlreadyRegistered"></a>ErrWorkerAlreadyRegistered is returned by Register when the identity already has a live registration: its stream is still connected and has heartbeated within workerLivenessGrace.

```go
var ErrWorkerAlreadyRegistered = errors.New("warm worker identity already has a live registration")
```

<a name="BootstrapWarmWorkerID"></a>
## func [BootstrapWarmWorkerID](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/await_assignment.go#L352>)

```go
func BootstrapWarmWorkerID(dagVersionID string) string
```

BootstrapWarmWorkerID is a new identity for a warm worker of pool dagVersionID whose bootstrap token rides in as an env var: it names no pod, so the worker's pod name is checked against nothing.

<a name="IsBootstrapWarmWorkerID"></a>
## func [IsBootstrapWarmWorkerID](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/await_assignment.go#L358>)

```go
func IsBootstrapWarmWorkerID(identity, dagVersionID string) bool
```

IsBootstrapWarmWorkerID reports whether identity is a BootstrapWarmWorkerID of pool dagVersionID.

<a name="KeepaliveEnforcementPolicy"></a>
## func [KeepaliveEnforcementPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/keepalive.go#L17>)

```go
func KeepaliveEnforcementPolicy() keepalive.EnforcementPolicy
```

KeepaliveEnforcementPolicy is the client\-ping policy the agent gRPC server enforces. It permits a ping every 10 seconds, with or without an active stream, so neither a warm worker's idle assignment stream nor an agent's client keepalive \(\#946\) is closed as abusive \("too\_many\_pings"\). It only relaxes the gRPC default \(5 minutes, streams only\).

The agent's own keepalive interval must stay at or above MinTime; the agent's tests pin that.

<a name="RecoveryStreamInterceptor"></a>
## func [RecoveryStreamInterceptor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/recovery.go#L34>)

```go
func RecoveryStreamInterceptor(logger *slog.Logger) grpc.StreamServerInterceptor
```

RecoveryStreamInterceptor is RecoveryUnaryInterceptor for streaming handlers \(e.g. log streaming\), so a panic mid\-stream returns Internal instead of crashing the control plane.

<a name="RecoveryUnaryInterceptor"></a>
## func [RecoveryUnaryInterceptor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/recovery.go#L18>)

```go
func RecoveryUnaryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor
```

RecoveryUnaryInterceptor recovers panics in unary RPC handlers so a single malformed or unexpected request from an agent cannot crash the control plane. The panic is logged with its stack and translated to a gRPC Internal error; the server keeps serving. It should be the outermost interceptor so it also covers any later interceptor.

<a name="AgentTokenMinter"></a>
## type [AgentTokenMinter](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L59-L61>)

AgentTokenMinter issues a task\-scoped agent JWT for a resolved identity. It is satisfied by \*auth.JWTAuthenticator \(IssueAgentToken\): the same minter used at dispatch and heartbeat renewal, so the exchanged token is indistinguishable from a dispatched one on every downstream path.

```go
type AgentTokenMinter interface {
    IssueAgentToken(id auth.AgentIdentity, ttl time.Duration) (string, error)
}
```

<a name="AgentTokenRenewer"></a>
## type [AgentTokenRenewer](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L159-L161>)

AgentTokenRenewer re\-mints a live attempt's agent token with a fresh short TTL, preserving the identity and the attempt's first\-dispatch origin. It is consulted only on a liveness\-proven heartbeat \(ADR 0055 Fix \#4\). ok is false when the attempt has outlived its max\-lifetime ceiling: the signal to let the credential lapse rather than refresh it. Implemented by \*auth.JWTAuthenticator.

```go
type AgentTokenRenewer interface {
    RenewAgentToken(token string, ttl, maxLifetime time.Duration) (string, bool, error)
}
```

<a name="AttemptKey"></a>
## type [AttemptKey](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/warm_outcome.go#L18-L23>)

AttemptKey names one execution of a task: its run, task, try and the attempt epoch of that try \(ADR 0051 amendment\). A held outcome and its acknowledgement are keyed by it \(ADR 0116\).

```go
type AttemptKey struct {
    RunID        string
    TaskID       string
    TryNumber    int
    AttemptEpoch int
}
```

<a name="AttemptOriginMinter"></a>
## type [AttemptOriginMinter](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L74-L76>)

AttemptOriginMinter is an AgentTokenMinter that mints with a given attempt origin. \*auth.JWTAuthenticator satisfies it.

```go
type AttemptOriginMinter interface {
    IssueAgentTokenSince(id auth.AgentIdentity, ttl time.Duration, since time.Time) (string, error)
}
```

<a name="AttemptOriginResolver"></a>
## type [AttemptOriginResolver](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L68-L70>)

AttemptOriginResolver is a PodTaskResolver that also says when the reviewed pod's attempt began \(the pod's creation time for a task pod, zero when it does not apply\). The exchange mints the token with that origin, so a pod that exchanges again does not restart its credential lifetime ceiling \(\#2688\). A resolver without it keeps the mint time as the origin.

```go
type AttemptOriginResolver interface {
    ResolveAgentSince(ctx context.Context, pod ReviewedPod) (auth.AgentIdentity, time.Time, error)
}
```

<a name="Authenticator"></a>
## type [Authenticator](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L150-L152>)

Authenticator verifies an agent bearer token into a task instance identity.

```go
type Authenticator interface {
    AuthenticateAgent(token string) (*auth.AgentIdentity, error)
}
```

<a name="BranchReporter"></a>
## type [BranchReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L175-L177>)

BranchReporter records a branch task's success together with its decision \(ADR 0064 D1\), in the same attempt\-guarded write as any success report, so the decision is true exactly when the success is. A stale report returns ErrStaleReport, as Store.ReportState does.

```go
type BranchReporter interface {
    ReportBranchSuccess(ctx context.Context, id auth.AgentIdentity, decision domain.BranchDecision) error
}
```

<a name="DecisionRecorder"></a>
## type [DecisionRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L198-L200>)

DecisionRecorder meters a control\-plane decision by type. The production implementation is observability.Metrics \(dexaflow\_scheduler\_decisions\_total\).

```go
type DecisionRecorder interface {
    RecordSchedulerDecision(decisionType string)
}
```

<a name="FinalFailureReporter"></a>
## type [FinalFailureReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L184-L186>)

FinalFailureReporter records a FAILED report whose task asked to fail without a retry \(AirflowFailException, or a sensor's AirflowSensorTimeout\), in the same attempt\-guarded write as Store.ReportState, spending the retry budget as on Airflow. A stale report returns ErrStaleReport. A store that is not one records the failure as an ordinary one, which keeps its retries.

```go
type FinalFailureReporter interface {
    ReportFinalFailure(ctx context.Context, id auth.AgentIdentity, exitCode int, errMsg string) error
}
```

<a name="InflightHandlers"></a>
## type [InflightHandlers](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/inflight.go#L21-L23>)

InflightHandlers counts the agent RPC handlers currently executing. gRPC exposes no such number, and the bounded graceful stop needs it: past its bound the process force\-closes the transports and waits only briefly for the handlers to return, while a log writer's final Put is bounded far longer, so the process can legitimately exit with handlers still running. Abandoning one is safe: a log object is written by a single atomic Put, so the stored object stays at its previous flush rather than being truncated, but silent, and this count is what makes it visible.

The zero value is not usable; build one with NewInflightHandlers. It is safe for concurrent use.

```go
type InflightHandlers struct {
    // contains filtered or unexported fields
}
```

<a name="NewInflightHandlers"></a>
### func [NewInflightHandlers](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/inflight.go#L27>)

```go
func NewInflightHandlers() *InflightHandlers
```

NewInflightHandlers returns a zeroed counter to install on a gRPC server via UnaryInterceptor and StreamInterceptor and to read with Count.

<a name="InflightHandlers.Count"></a>
### func \(\*InflightHandlers\) [Count](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/inflight.go#L30>)

```go
func (c *InflightHandlers) Count() int
```

Count reports how many handlers are executing right now.

<a name="InflightHandlers.StreamInterceptor"></a>
### func \(\*InflightHandlers\) [StreamInterceptor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/inflight.go#L49>)

```go
func (c *InflightHandlers) StreamInterceptor() grpc.StreamServerInterceptor
```

StreamInterceptor counts a streaming handler for the duration of its stream. These are the handlers the shutdown log is about: StreamLogs lives as long as its task and an idle warm worker's AwaitAssignment lives indefinitely, so they are what is still open when the bounded stop gives up.

<a name="InflightHandlers.UnaryInterceptor"></a>
### func \(\*InflightHandlers\) [UnaryInterceptor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/inflight.go#L33>)

```go
func (c *InflightHandlers) UnaryInterceptor() grpc.UnaryServerInterceptor
```

UnaryInterceptor counts a unary handler for the duration of its call.

<a name="LegacyTokenRecorder"></a>
## type [LegacyTokenRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/authz.go#L58-L60>)

LegacyTokenRecorder counts agent RPCs authenticated by a task token that carries no attempt\_epoch claim \(ADR 0051 amendment\). \*observability.Metrics satisfies it.

```go
type LegacyTokenRecorder interface {
    RecordLegacyAttemptToken()
}
```

<a name="LogBatchPublisher"></a>
## type [LogBatchPublisher](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/publish_queue.go#L14-L16>)

LogBatchPublisher is implemented by a LogPublisher that can publish several lines of one attempt in one round trip \(logs.RedisTailer pipelines them\). Without it the queue publishes one line at a time.

```go
type LogBatchPublisher interface {
    PublishBatch(ctx context.Context, ref logs.Ref, lines []string) error
}
```

<a name="LogLimitMeter"></a>
## type [LogLimitMeter](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/log_limit.go#L21-L26>)

LogLimitMeter records what the log limits cut \(observability.Metrics implements it\). Optional.

```go
type LogLimitMeter interface {
    // RecordTaskLogLimited counts one cut of reason (LogLimitSize, once per
    // attempt, or LogLimitRate, once per run of dropped lines) and the bytes
    // it dropped.
    RecordTaskLogLimited(reason string, droppedBytes int64)
}
```

<a name="LogLimits"></a>
## type [LogLimits](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/log_limit.go#L32-L45>)

LogLimits bounds what one log stream stores \(\#3076\). The log of every attempt goes through the control plane, so without a bound a task that prints in a loop fills the gRPC stream, the control plane's disk and the bucket for every tenant. Zero turns a limit off.

```go
type LogLimits struct {
    // MaxBytesPerAttempt is the most encoded bytes one stream stores. The line
    // that would cross it is replaced by a marker, and nothing after it is
    // stored or published. A stream the agent resumes after the control plane
    // restarted counts again from zero.
    MaxBytesPerAttempt int64
    // BytesPerSecond is the rate a stream may store at, as a token bucket that
    // holds two seconds of it. A line over the rate is dropped, never queued,
    // so the task and the other streams never wait on it; the next line stored
    // is preceded by a marker that counts what was dropped.
    BytesPerSecond int64
    // Meter, when set, counts every cut.
    Meter LogLimitMeter
}
```

<a name="LogPublisher"></a>
## type [LogPublisher](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L224-L226>)

LogPublisher fans a log line out for live tailing \(optional\).

```go
type LogPublisher interface {
    Publish(ctx context.Context, ref logs.Ref, line string) error
}
```

<a name="LogResumer"></a>
## type [LogResumer](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L867>)

LogResumer is implemented by log sinks that can continue an attempt's stored log \(logs.DiskSink, logs.ObjectSink\): Resume opens a writer that keeps what is already stored, where Open may start the attempt over.

```go
type LogResumer = logsink.Resumer
```

<a name="LogSink"></a>
## type [LogSink](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L219-L221>)

LogSink opens a writer for a task attempt's streamed logs.

```go
type LogSink interface {
    Open(ref logs.Ref) (logs.LogWriter, error)
}
```

<a name="LogSubscriberProbe"></a>
## type [LogSubscriberProbe](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/tail_gate.go#L19-L21>)

LogSubscriberProbe is implemented by a LogPublisher that can tell whether anyone is tailing an attempt \(logs.RedisTailer reads its watch sets, logs.MemoryTailer its own subscribers\). With logs.tail.publish set to on\_demand \(the server's default\), StreamLogs then publishes only while someone listens; with always, or with a publisher without it, every line is published.

```go
type LogSubscriberProbe interface {
    HasSubscribers(ctx context.Context, ref logs.Ref) (bool, error)
}
```

<a name="PodTaskResolver"></a>
## type [PodTaskResolver](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L50-L53>)

PodTaskResolver maps a reviewed pod to the agent identity it runs, so the minted JWT is scoped correctly. It is an interface so it is mocked in unit tests; the concrete resolver reads the pod the apiserver validated.

ResolveAgent is the branch point the exchange uses \(ADR 0058 D1\): a pod carrying the warm\-worker LABEL resolves to a warm\-worker identity \(Scope == ScopeWarmWorker, naming its dag\_version pool \+ worker id, no task claims\); any other pod resolves to the task\-instance identity the control plane stamped on it at dispatch: exactly what ResolveTaskInstance returns. ResolveTaskInstance is kept for the pure task path and callers that only ever expect a task instance.

```go
type PodTaskResolver interface {
    ResolveTaskInstance(ctx context.Context, pod ReviewedPod) (auth.AgentIdentity, error)
    ResolveAgent(ctx context.Context, pod ReviewedPod) (auth.AgentIdentity, error)
}
```

<a name="ProbeKeepsLastAnswer"></a>
## type [ProbeKeepsLastAnswer](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/tail_gate.go#L30-L32>)

ProbeKeepsLastAnswer is implemented by a LogSubscriberProbe whose failure must not turn into publishing every line: logs.PostgresTailer, where each publish is a NOTIFY that takes the database's commit lock and the probe fails exactly when the database is under strain \(\#3010\). For such a probe a failed probe keeps the gate's last answer instead of counting as a subscriber: a stream that was publishing to a follower keeps publishing, and one that was not drops what it holds, as after a probe that found nobody.

```go
type ProbeKeepsLastAnswer interface {
    ProbeKeepsLastAnswer() bool
}
```

<a name="ReclaimEvent"></a>
## type [ReclaimEvent](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L33-L43>)

ReclaimEvent is emitted when a handed\-out assignment must be re\-placed. The placement layer consumes it to re\-dispatch the attempt on the infra budget. It carries the attempt identity \(RunID, TaskID, TryNumber\): populated from the leaseState at every emit site, so the observer can re\-place the exact attempt \(ADR 0058 N1d\-c, H2\) without re\-deriving it. It deliberately carries no attempt\_token.

```go
type ReclaimEvent struct {
    AssignmentID string
    DagVersionID string
    Reason       ReclaimReason
    RunID        string
    TaskID       string
    TryNumber    int
    // AttemptEpoch is the execution of TryNumber the assignment was dispatched as
    // (ADR 0051 amendment), so the re-place is fenced to exactly that attempt.
    AttemptEpoch int
}
```

<a name="ReclaimReason"></a>
## type [ReclaimReason](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L13>)

ReclaimReason names why an assignment was reclaimed \(ADR 0058 N1b, H1\).

```go
type ReclaimReason int
```

<a name="ReclaimLeaseExpired"></a>

```go
const (
    // ReclaimLeaseExpired means the worker did not ack the assignment as started
    // before its lease elapsed.
    ReclaimLeaseExpired ReclaimReason = iota
    // ReclaimRefused means the worker acked with started=false (it cannot or will
    // not run it).
    ReclaimRefused
    // ReclaimWorkerGone means the worker's stream ended while it held an unacked
    // assignment (a disconnected worker can never ack it).
    ReclaimWorkerGone
)
```

<a name="ReviewedPod"></a>
## type [ReviewedPod](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L22-L27>)

ReviewedPod is the pod a validated projected ServiceAccount token identifies. The concrete TokenReviewer fills it from the Kubernetes TokenReview response: the bound\-token status carries the pod name/uid the token was issued for. The field names the control plane resolves a task instance from are apiserver\-version\-dependent \(ADR 0055 D7\): the primary key is PodName in the task namespace; PodUID guards against a name\-reused stale pod.

```go
type ReviewedPod struct {
    Namespace      string
    PodName        string
    PodUID         string
    ServiceAccount string
}
```

<a name="SecretLivenessAuditor"></a>
## type [SecretLivenessAuditor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L89-L93>)

SecretLivenessAuditor records a structured audit event when the secret\-path liveness gate fires: a would\-have\-denied in observe mode, or a denial in enforce mode \(ADR 0055\). It carries identity \+ kind \+ mode only, never secret names or values. Optional and best\-effort: a nil auditor or a write error only skips the row; it never changes the gate's decision.

```go
type SecretLivenessAuditor interface {
    // tenantID is the tenant UUID the agent token carries (AgentIdentity.TenantID),
    // not the tenant name.
    RecordSecretLivenessDenial(ctx context.Context, tenantID, dagID, runID, taskID string, tryNumber int, kind, mode string) error
}
```

<a name="SecretScopeAuditor"></a>
## type [SecretScopeAuditor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L51-L55>)

SecretScopeAuditor records a structured audit event when a task receives the full tenant secret set despite declaring only a subset of it: the visibility half of the warn\-before\-enforce arc \(ADR 0045 §Settled \#3, ADR 0055\). It carries counts only, never secret names or values. It is optional and best\-effort: a nil auditor or a write error only skips the audit row; it never changes what is delivered.

```go
type SecretScopeAuditor interface {
    // tenantID is the tenant UUID the agent token carries (AgentIdentity.TenantID),
    // not the tenant name.
    RecordSecretScopeWarning(ctx context.Context, tenantID, dagID, runID, taskID, kind string, declared, total int) error
}
```

<a name="SecretsStore"></a>
## type [SecretsStore](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L25-L30>)

SecretsStore returns a tenant's Variables and Connections for delivery to a task pod \(ADR 0021\). Connection URIs carry decrypted credentials, so this is only ever served over the authenticated agent channel: never to the UI/API.

The unscoped methods return the whole tenant vault \(permissive / off\). The scoped methods return ONLY the named subset, filtered IN THE QUERY \(ADR 0055 D1: never post\-filter the decrypted whole vault in the handler\); they back secret\_scoping: enforce, where a task receives only what it declared. An empty name set returns nothing: enforce's load\-bearing \[\] case.

```go
type SecretsStore interface {
    SecretVariables(ctx context.Context, tenant string) (map[string]string, error)
    SecretConnectionURIs(ctx context.Context, tenant string) (map[string]string, error)
    SecretVariablesScoped(ctx context.Context, tenant string, names []string) (map[string]string, error)
    SecretConnectionURIsScoped(ctx context.Context, tenant string, names []string) (map[string]string, error)
}
```

<a name="Server"></a>
## type [Server](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L229-L315>)

Server implements agentv1.AgentServiceServer over a Store and Authenticator.

```go
type Server struct {
    agentv1.UnimplementedAgentServiceServer
    // contains filtered or unexported fields
}
```

<a name="NewServer"></a>
### func [NewServer](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L324>)

```go
func NewServer(authn Authenticator, store Store, xcomSvc XComService) *Server
```

NewServer builds an AgentService server backed by the given authenticator, store, and XCom service.

<a name="Server.AuthStreamInterceptor"></a>
### func \(\*Server\) [AuthStreamInterceptor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/authz_interceptor.go#L104>)

```go
func (s *Server) AuthStreamInterceptor() grpc.StreamServerInterceptor
```

AuthStreamInterceptor is AuthUnaryInterceptor for the streaming RPCs. It authenticates once, when the stream opens.

<a name="Server.AuthUnaryInterceptor"></a>
### func \(\*Server\) [AuthUnaryInterceptor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/authz_interceptor.go#L92>)

```go
func (s *Server) AuthUnaryInterceptor() grpc.UnaryServerInterceptor
```

AuthUnaryInterceptor authenticates and authorizes every unary agent RPC by its entry in the policy table, and refuses a method with none \(PermissionDenied\) before its handler runs \(\#2515\). It sits inside the recovery interceptor.

<a name="Server.AwaitAssignment"></a>
### func \(\*Server\) [AwaitAssignment](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/await_assignment.go#L70>)

```go
func (s *Server) AwaitAssignment(stream agentv1.AgentService_AwaitAssignmentServer) error
```

AwaitAssignment is the warm\-worker assignment transport \(ADR 0058 N1b\): a long\-lived bidi stream over which the control plane pushes per\-attempt WorkAssignments down and the worker sends its registration, acks, and slot\-free signals up.

Inert\-when\-off: if warm pools are not wired the handler refuses immediately with FailedPrecondition, the flag\-gated dormant state.

Identity: the registry key is the worker's AUTHENTICATED identity from the stream's bearer token \(via identify\), NOT the dag\_version\_id in the register payload: a worker cannot claim an arbitrary identity through the message. The payload's dag\_version\_id only names which pool the worker serves and must be non\-empty.

After registration two flows run concurrently: the receive loop drains WorkerMessages \(acks feed the H1 lease machine, slot\-free frees the worker\) while the main select pumps assignments from the worker's outbound channel down the stream. The handler exits, deregistering the worker \(defer\), on context cancellation, the control plane's shutdown signal \(SetShutdown\), a stream Send error, the receive loop ending \(clean EOF or a transport error\), a newer registration superseding this stream after it went silent past the liveness grace, or this replica losing scheduler leadership while the worker is idle \(FailedPrecondition, so the worker re\-dials toward the new leader\). A second stream for an identity whose first stream is still live is refused with AlreadyExists \(one live registration per identity\).

<a name="Server.ClearTaskState"></a>
### func \(\*Server\) [ClearTaskState](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/task_state.go#L171>)

```go
func (s *Server) ClearTaskState(ctx context.Context, _ *agentv1.ClearTaskStateRequest) (*agentv1.ClearTaskStateResponse, error)
```

ClearTaskState deletes every key of the caller's task instance.

<a name="Server.DeleteTaskState"></a>
### func \(\*Server\) [DeleteTaskState](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/task_state.go#L156>)

```go
func (s *Server) DeleteTaskState(ctx context.Context, req *agentv1.DeleteTaskStateRequest) (*agentv1.DeleteTaskStateResponse, error)
```

DeleteTaskState deletes one key of the caller's task instance.

<a name="Server.EnableWarmPools"></a>
### func \(\*Server\) [EnableWarmPools](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/await_assignment.go#L41>)

```go
func (s *Server) EnableWarmPools(onReclaim func(ReclaimEvent))
```

EnableWarmPools turns on the warm\-worker assignment transport with a production registry \(ADR 0058 N1b\). onReclaim \(may be nil\) observes reclaim events for the future placement layer to consume. Call only when execution.warm\_pools\_enabled is set: the default leaves the handler inert.

<a name="Server.ExchangeToken"></a>
### func \(\*Server\) [ExchangeToken](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L153>)

```go
func (s *Server) ExchangeToken(ctx context.Context, _ *agentv1.ExchangeTokenRequest) (*agentv1.ExchangeTokenResponse, error)
```

ExchangeToken validates the agent's projected ServiceAccount token \(bootstrap bearer\), resolves the pod to its task instance, and returns a freshly minted task\-scoped agent JWT \(ADR 0055 Fix \#3\). It is called ONCE at agent startup under the exchange transport; the default env\-var transport never calls it.

It fails closed at every step: Unimplemented when the exchange is not wired, PermissionDenied on an insecure channel, Unauthenticated on a missing or rejected projected token, and Internal when the reviewed pod cannot be resolved to an attempt \(never mint an unscoped or misattributed token\). The minted token and the presented projected token are never logged.

<a name="Server.FetchXCom"></a>
### func \(\*Server\) [FetchXCom](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L688>)

```go
func (s *Server) FetchXCom(ctx context.Context, req *agentv1.FetchXComRequest) (*agentv1.FetchXComResponse, error)
```

FetchXCom returns an upstream task's value, but only from a task the caller declared as an XCom input within the same run \(and, by construction, the same tenant\), enforcing cross\-tenant and cross\-run isolation.

<a name="Server.FetchXComBatch"></a>
### func \(\*Server\) [FetchXComBatch](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/xcom_batch.go#L39>)

```go
func (s *Server) FetchXComBatch(ctx context.Context, req *agentv1.FetchXComBatchRequest) (*agentv1.FetchXComBatchResponse, error)
```

FetchXComBatch returns several upstream values in one call. Every item is authorized like FetchXCom before anything is read: an upstream the task did not declare as an input or dependency denies the whole batch. Keys are built from the caller's token identity, so the batch is scoped to its own tenant, DAG and run exactly like FetchXCom.

<a name="Server.GetConnections"></a>
### func \(\*Server\) [GetConnections](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L241>)

```go
func (s *Server) GetConnections(ctx context.Context, _ *agentv1.GetConnectionsRequest) (*agentv1.GetConnectionsResponse, error)
```

GetConnections returns the calling task's tenant Connections as Airflow URIs for the agent to export as AIRFLOW\_CONN\_\<CONN\_ID\>.

<a name="Server.GetTaskSpec"></a>
### func \(\*Server\) [GetTaskSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L419>)

```go
func (s *Server) GetTaskSpec(ctx context.Context, _ *agentv1.GetTaskSpecRequest) (*agentv1.TaskSpec, error)
```

GetTaskSpec returns the execution spec for the calling task instance.

<a name="Server.GetTaskState"></a>
### func \(\*Server\) [GetTaskState](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/task_state.go#L84>)

```go
func (s *Server) GetTaskState(ctx context.Context, req *agentv1.GetTaskStateRequest) (*agentv1.GetTaskStateResponse, error)
```

GetTaskState reads one key of the caller's task instance.

<a name="Server.GetVariables"></a>
### func \(\*Server\) [GetVariables](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L227>)

```go
func (s *Server) GetVariables(ctx context.Context, _ *agentv1.GetVariablesRequest) (*agentv1.GetVariablesResponse, error)
```

GetVariables returns the calling task's tenant Variables for the agent to export as AIRFLOW\_VAR\_\<KEY\>.

<a name="Server.Heartbeat"></a>
### func \(\*Server\) [Heartbeat](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L576>)

```go
func (s *Server) Heartbeat(ctx context.Context, _ *agentv1.HeartbeatRequest) (*agentv1.HeartbeatResponse, error)
```

Heartbeat stamps the per\-TI liveness signal \(\#128\) and returns the server clock so the agent can detect skew. A storage error stamping the heartbeat is logged but does not fail the RPC: failing the call would risk the agent terminating itself unnecessarily on a transient DB blip. The scheduler reaper would, in the worst case, fail the TI as agent\_lost on the next tick; correct under "do no harm" \(ADR 0031\).

<a name="Server.PushXCom"></a>
### func \(\*Server\) [PushXCom](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L648>)

```go
func (s *Server) PushXCom(ctx context.Context, req *agentv1.PushXComRequest) (*agentv1.PushXComResponse, error)
```

PushXCom stores a value the task produced, keyed by the caller's identity. Size/schema violations are returned as a rejection, not a transport error, so the agent can fail the task with a clear reason.

<a name="Server.Register"></a>
### func \(\*Server\) [Register](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L407>)

```go
func (s *Server) Register(ctx context.Context, _ *agentv1.RegisterRequest) (*agentv1.RegisterResponse, error)
```

Register acknowledges an agent's startup and returns the server clock.

<a name="Server.ReportState"></a>
### func \(\*Server\) [ReportState](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L502>)

```go
func (s *Server) ReportState(ctx context.Context, req *agentv1.ReportStateRequest) (*agentv1.ReportStateResponse, error)
```

ReportState records a state transition the agent observed for its task.

<a name="Server.SetLeaderCheck"></a>
### func \(\*Server\) [SetLeaderCheck](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/await_assignment.go#L35>)

```go
func (s *Server) SetLeaderCheck(fn func() bool)
```

SetLeaderCheck gates AwaitAssignment to the scheduler leader \(warm\-pool Hole B\). Each scheduler replica wires its OWN leadership predicate, so a follower refuses the stream \(FailedPrecondition\) and only the leader \(whose leader\-only placer consults the same in\-memory registry the worker registers into\) serves it. An open stream re\-checks the predicate, so a leader that steps down sends its idle workers away with the same code \(\#1602\). A nil predicate \(the default\) leaves the handler unchecked, so a single\-node or unwired deployment serves exactly as before.

<a name="Server.SetLegacyTokenRecorder"></a>
### func \(\*Server\) [SetLegacyTokenRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/authz.go#L69>)

```go
func (s *Server) SetLegacyTokenRecorder(r LegacyTokenRecorder)
```

SetLegacyTokenRecorder attaches the legacy\-token meter. A nil recorder \(the default\) counts nothing; acceptance is unchanged either way. It is safe to call while the server is already serving: the boot wiring attaches it after the gRPC listener has started.

<a name="Server.SetLivenessGate"></a>
### func \(\*Server\) [SetLivenessGate](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L112>)

```go
func (s *Server) SetLivenessGate(checker TaskLivenessChecker, mode string)
```

SetLivenessGate attaches the read\-only task\-instance liveness predicate the secret path consults, in the given mode \("observe" | "enforce", ADR 0055 E2\). An unrecognized mode falls back to observe, which never denies; the server configuration validates the mode at boot, so only a test passes another. A nil checker leaves the gate off \(delivery unchanged\), so the gate is opt\-in.

<a name="Server.SetLogLimits"></a>
### func \(\*Server\) [SetLogLimits](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L392>)

```go
func (s *Server) SetLogLimits(limits LogLimits)
```

SetLogLimits bounds what each log stream stores: its bytes per attempt and its rate \(logs.max\_bytes\_per\_attempt, logs.max\_bytes\_per\_second, \#3076\). The zero value, the default for an embedder that never calls it, bounds nothing. Set before the server serves.

<a name="Server.SetLogPublisher"></a>
### func \(\*Server\) [SetLogPublisher](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L379>)

```go
func (s *Server) SetLogPublisher(p LogPublisher)
```

SetLogPublisher attaches the live\-tail publisher \(optional\). When set, StreamLogs publishes each line for the UI's live tail.

<a name="Server.SetLogSink"></a>
### func \(\*Server\) [SetLogSink](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L375>)

```go
func (s *Server) SetLogSink(sink LogSink)
```

SetLogSink attaches the log sink that StreamLogs writes to. Without it, StreamLogs reports Unimplemented.

<a name="Server.SetPublicURL"></a>
### func \(\*Server\) [SetPublicURL](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L356>)

```go
func (s *Server) SetPublicURL(u string)
```

SetPublicURL sets the UI's public address \(server.public\_url\) the task log links of GetTaskSpec start with \(\#2565\). Empty leaves them unset.

<a name="Server.SetSecretLivenessAuditor"></a>
### func \(\*Server\) [SetSecretLivenessAuditor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L124>)

```go
func (s *Server) SetSecretLivenessAuditor(a SecretLivenessAuditor)
```

SetSecretLivenessAuditor attaches the sink for secret\-path liveness events \(optional\). Without it, a would\-have\-denied / denial still produces the WARN log but no audit row.

<a name="Server.SetSecretScopeAuditor"></a>
### func \(\*Server\) [SetSecretScopeAuditor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L105>)

```go
func (s *Server) SetSecretScopeAuditor(a SecretScopeAuditor)
```

SetSecretScopeAuditor attaches the sink for secret\-scope warning events \(optional\). Without it, the warning for a task that declared nothing is still logged but no audit row is written.

<a name="Server.SetSecretScoping"></a>
### func \(\*Server\) [SetSecretScoping](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L130>)

```go
func (s *Server) SetSecretScoping(policy string)
```

SetSecretScoping sets the operator scope\-by\-declaration policy \(ADR 0055 D9\): "enforce" | "permissive" | "off". An unrecognized value falls back to permissive \(the safe, non\-denying default\) so a misconfiguration never silently denies. The policy is operator\-scoped, never author\-settable.

<a name="Server.SetSecrets"></a>
### func \(\*Server\) [SetSecrets](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L98>)

```go
func (s *Server) SetSecrets(store SecretsStore, allowInsecure bool)
```

SetSecrets attaches the secrets store. allowInsecure permits serving secrets over a non\-TLS channel: for local/dev only; production must use TLS \(the handlers fail closed otherwise\). See ADR 0021 / issue \#58.

<a name="Server.SetSettledHook"></a>
### func \(\*Server\) [SetSettledHook](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L320>)

```go
func (s *Server) SetSettledHook(fn func())
```

SetSettledHook registers fn to run after an agent's terminal state report is recorded. The scheduler wires its coalescing Wake here when scheduler.eager\_promotion is on; fn must return without blocking.

<a name="Server.SetShutdown"></a>
### func \(\*Server\) [SetShutdown](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L352>)

```go
func (s *Server) SetShutdown(ctx context.Context)
```

SetShutdown wires the control plane's shutdown context: once ctx ends, every long\-lived stream returns Unavailable, so the gRPC graceful stop that follows completes instead of waiting for the tasks themselves to finish. An open StreamLogs first closes \(flushes\) its log writer; the agent treats the closed stream as best\-effort log delivery and keeps running its task. A StreamLogs that arrives AFTER the signal is refused before its writer is opened: the listener keeps accepting for the rest of the shutdown, and an opened\-then\- abandoned writer Puts an empty object over an attempt that is logging elsewhere. An open AwaitAssignment ends too: an idle warm worker holds one open indefinitely, so leaving it out would make the forced stop the normal shutdown path.

<a name="Server.SetTailPublishOnDemand"></a>
### func \(\*Server\) [SetTailPublishOnDemand](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L386>)

```go
func (s *Server) SetTailPublishOnDemand(on bool)
```

SetTailPublishOnDemand selects logs.tail.publish: false \("always", and what a Server never told otherwise does\) publishes every line as it arrives; true \("on\_demand", the server's configured default\) publishes only while a probe finds a follower, replaying the lines held since the last probe that found none \(see tailGate\).

<a name="Server.SetTailReplayBudget"></a>
### func \(\*Server\) [SetTailReplayBudget](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L397>)

```go
func (s *Server) SetTailReplayBudget(maxBytes int64, meter TailReplayMeter)
```

SetTailReplayBudget bounds what the on\_demand gates of all streams hold for replay together \(logs.tail.replay\_budget\_bytes, see tailBudget\); 0 bounds nothing. meter, when set, receives the bytes held and the rings dropped.

<a name="Server.SetTaskState"></a>
### func \(\*Server\) [SetTaskState](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/task_state.go#L101>)

```go
func (s *Server) SetTaskState(ctx context.Context, req *agentv1.SetTaskStateRequest) (*agentv1.SetTaskStateResponse, error)
```

SetTaskState writes one key of the caller's task instance, from its live attempt only.

<a name="Server.SetTaskStateStore"></a>
### func \(\*Server\) [SetTaskStateStore](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/task_state.go#L49>)

```go
func (s *Server) SetTaskStateStore(store TaskStateStore, retention time.Duration)
```

SetTaskStateStore wires the task state store \(ADR 0124\). retention is the default expiry of a key set without one; zero never expires. Without it the RPCs answer Unimplemented and the task sees no state store.

<a name="Server.SetTokenExchange"></a>
### func \(\*Server\) [SetTokenExchange](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L135>)

```go
func (s *Server) SetTokenExchange(reviewer TokenReviewer, resolver PodTaskResolver, minter AgentTokenMinter, ttl time.Duration, allowInsecure bool)
```

SetTokenExchange wires the projected\-SA\-token exchange \(ADR 0055 Fix \#3\): the TokenReview client, the pod→task\-instance resolver, the JWT minter, and the TTL of the minted task\-scoped token. allowInsecure permits running the exchange over a non\-TLS channel \(dev only\); production must use TLS \(ExchangeToken fails closed otherwise, like the secret path\). A nil reviewer leaves the exchange OFF ExchangeToken then reports Unimplemented, which is the default \(env\-var\) transport, so a deployment that does not opt in is byte\-identical to today.

<a name="Server.SetTokenExchangeAuditor"></a>
### func \(\*Server\) [SetTokenExchangeAuditor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L104>)

```go
func (s *Server) SetTokenExchangeAuditor(a TokenExchangeAuditor)
```

SetTokenExchangeAuditor attaches the sink for token exchange audit events \(optional\). Without it the exchange is still logged.

<a name="Server.SetTokenRejectionRecorder"></a>
### func \(\*Server\) [SetTokenRejectionRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/token_rejection.go#L46>)

```go
func (s *Server) SetTokenRejectionRecorder(r TokenRejectionRecorder)
```

SetTokenRejectionRecorder attaches the rejection meter. A nil recorder \(the default\) counts nothing; the log line is written either way. It is safe to call while the server is already serving.

<a name="Server.SetTokenRenewal"></a>
### func \(\*Server\) [SetTokenRenewal](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L337>)

```go
func (s *Server) SetTokenRenewal(renewer AgentTokenRenewer, renewalTTL, maxAttemptLifetime time.Duration)
```

SetTokenRenewal wires per\-attempt token renewal \(ADR 0055 Fix \#4\): on a liveness\-proven heartbeat the server re\-mints the caller's bearer with a fresh renewalTTL and returns it on HeartbeatResponse.renewed\_token, so a long task keeps a working credential while the short TTL bounds a stolen/finished one. maxAttemptLifetime is the hard ceiling on an attempt's total credential age since dispatch \(0 disables it\). A nil renewer or non\-positive renewalTTL leaves renewal off: the heartbeat returns no token \(unchanged behavior\).

<a name="Server.SetWarmPools"></a>
### func \(\*Server\) [SetWarmPools](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/await_assignment.go#L25>)

```go
func (s *Server) SetWarmPools(reg *WorkerRegistry)
```

SetWarmPools wires a prebuilt warm\-worker assignment registry \(ADR 0058 N1b\). A nil registry \(the default\) leaves AwaitAssignment inert: it returns FailedPrecondition, so with execution.warm\_pools\_enabled off the transport is completely dormant and no running path changes. Used by tests to inject a registry with a deterministic lease; callers wire it via EnableWarmPools.

<a name="Server.StreamLogBatches"></a>
### func \(\*Server\) [StreamLogBatches](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L741>)

```go
func (s *Server) StreamLogBatches(stream agentv1.AgentService_StreamLogBatchesServer) error
```

StreamLogBatches is StreamLogs with several lines per message \(\#2328\).

<a name="Server.StreamLogs"></a>
### func \(\*Server\) [StreamLogs](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L728>)

```go
func (s *Server) StreamLogs(stream agentv1.AgentService_StreamLogsServer) error
```

StreamLogs receives the task's log lines and writes them through the sink, flushing on stream end so the logs survive the pod. The stream also ends when the control plane shuts down \(SetShutdown\), so the flush runs before exit: and a stream that ARRIVES after that signal is refused before any writer is opened, so it leaves no empty object behind.

<a name="Store"></a>
## type [Store](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L189-L210>)

Store is the server's view of persistent task state.

```go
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
```

<a name="SweepPolicy"></a>
## type [SweepPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L204>)

SweepPolicy is how the registry treats a warm worker whose register does not confirm attempt\_home\_sweep \(\#1678\).

```go
type SweepPolicy int
```

<a name="SweepIgnore"></a>

```go
const (
    // SweepIgnore accepts every worker without looking (the read-only root is
    // off, so no sweep is expected).
    SweepIgnore SweepPolicy = iota
    // SweepWarn accepts the worker, logs a warning and meters it.
    SweepWarn
    // SweepRefuse refuses the registration, logs and meters it, so the worker
    // never joins the pool and its DAG version's attempts run on dedicated pods.
    SweepRefuse
)
```

<a name="TailReplayMeter"></a>
## type [TailReplayMeter](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/tail_budget.go#L10-L15>)

TailReplayMeter records what the on\_demand live\-tail gates hold for replay \(observability.Metrics implements it\). Optional.

```go
type TailReplayMeter interface {
    // SetLogTailReplayBytes reports the bytes every gate holds together.
    SetLogTailReplayBytes(n int64)
    // RecordLogTailReplayEviction counts a ring emptied by the budget.
    RecordLogTailReplayEviction()
}
```

<a name="TaskLivenessChecker"></a>
## type [TaskLivenessChecker](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/secrets.go#L80-L82>)

TaskLivenessChecker reports whether a task\-instance attempt is still live: present and in an active \(non\-terminal\) state for the given \(run, task, try\). It is the read\-only revocation signal the secret path consults \(ADR 0055 D3\): a terminal, superseded, or reaped attempt is not live, so its token stops resolving secrets. The predicate derives ONLY from \(run, task, try\) \+ active state \(never run recency\) so a clear\-and\-rerun of an old run stays live.

The attempt is the caller's whole identity: \(run, task, try\) and its attempt epoch \(ADR 0051 amendment\), so an infra\-replaced attempt that shares its replacement's try is not live either.

```go
type TaskLivenessChecker interface {
    IsTaskInstanceLive(ctx context.Context, id auth.AgentIdentity) (bool, error)
}
```

<a name="TaskSpec"></a>
## type [TaskSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L33-L147>)

TaskSpec is the execution specification the agent needs to run a task.

```go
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
```

<a name="TaskStateStore"></a>
## type [TaskStateStore](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/task_state.go#L39-L44>)

TaskStateStore is the storage the task state RPCs use. storage.ExecutionStore implements it.

```go
type TaskStateStore interface {
    GetTaskState(ctx context.Context, id auth.AgentIdentity, key string) ([]byte, bool, error)
    SetTaskState(ctx context.Context, id auth.AgentIdentity, key string, value []byte, expiresAt *time.Time) error
    DeleteTaskState(ctx context.Context, id auth.AgentIdentity, key string) error
    ClearTaskState(ctx context.Context, id auth.AgentIdentity) error
}
```

<a name="TokenExchangeAuditor"></a>
## type [TokenExchangeAuditor](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L86-L88>)

TokenExchangeAuditor records in the audit log each token exchange whose pod resolved to an attempt or a warm worker \(\#2690\): its outcome, the reviewed pod and the identity it is for. tenantID is the tenant UUID the identity carries. It never carries a token. An exchange refused before that \(a projected token TokenReview rejects, a pod that is no attempt\) is only logged: anything that reaches the gRPC port can cause one, so a row each would let it grow the audit log without bound. Optional and best\-effort: a nil auditor or a write error only skips the row.

```go
type TokenExchangeAuditor interface {
    RecordTokenExchange(ctx context.Context, tenantID, outcome string, fields map[string]string) error
}
```

<a name="TokenRejectionRecorder"></a>
## type [TokenRejectionRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/token_rejection.go#L36-L38>)

TokenRejectionRecorder counts agent RPCs refused for their bearer token, by reason \(one of the auth.AgentToken\* constants, or "missing"\). \*observability.Metrics satisfies it.

```go
type TokenRejectionRecorder interface {
    RecordAgentTokenRejection(reason string)
}
```

<a name="TokenReviewer"></a>
## type [TokenReviewer](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/exchange.go#L36-L38>)

TokenReviewer validates a projected ServiceAccount token against the control plane's audience via the Kubernetes TokenReview API and returns the pod it was issued for. It is the ONE apiserver call in the exchange, made once per pod at bootstrap \(never on the secret hot path\). It is an interface so it is MOCKED in unit tests: the concrete client needs a real apiserver and is exercised only by the owed real\-cluster e2e. An error \(bad signature, expired, wrong audience, or authenticated=false\) means the token is not a valid bootstrap credential.

```go
type TokenReviewer interface {
    ReviewProjectedToken(ctx context.Context, token string) (ReviewedPod, error)
}
```

<a name="WarmBinding"></a>
## type [WarmBinding](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L51-L62>)

WarmBinding is the durable binding an ack \(started=true\) establishes: the warm worker pod \(PodName\) now serving a specific attempt \(RunID, TaskID, TryNumber\). The handler persists it \(BindWarmAttempt\) so a later failover reaper can match bound attempts against the live warm\-pod set \(ADR 0058 N1d\-a1\). PodName is the worker's own downward\-API pod name it sent in WorkerRegister: the reaper's join key against ListWarmPods: NOT the registry's authenticated identity.

```go
type WarmBinding struct {
    RunID     string
    TaskID    string
    TryNumber int
    // AttemptEpoch is the execution of TryNumber this binding is for (ADR 0051
    // amendment), so an ack never binds a worker onto a later attempt.
    AttemptEpoch int
    PodName      string
    // WorkerID is the registry's authenticated identity of the worker (the
    // stream token's WorkerID), recorded with the pod name (ADR 0116).
    WorkerID string
}
```

<a name="WarmOutcome"></a>
## type [WarmOutcome](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/warm_outcome.go#L48-L69>)

WarmOutcome is a terminal outcome a warm worker held because its report did not land, with the identity of the stream it arrived on \(ADR 0116, section 5\): the token's tenant, WorkerID and pool, and the pod name the stream registered with. The store applies it only when all of them match the attempt's binding.

```go
type WarmOutcome struct {
    Attempt      AttemptKey
    TenantID     string
    WorkerID     string
    PodName      string
    DagVersionID string
    // State is domain.TaskStateSuccess or domain.TaskStateFailed.
    State        domain.TaskState
    ExitCode     int
    ErrorMessage string
    // Branch is the decision of a branch task's SUCCESS, nil otherwise.
    Branch *domain.BranchDecision
    // Final marks a FAILED whose task asked to fail without a retry, so the
    // write spends the retry budget (FinalFailureReporter).
    Final bool
    // Judge, when set, is what the store runs on the outcome once the row
    // passed every guard and before it writes: it judges a branch task's
    // decision against the task's spec, as ReportState does. An error
    // wrapping ErrWarmOutcomeGone drops the outcome; any other is a store
    // error.
    Judge func(context.Context, WarmOutcome) (WarmOutcome, error)
}
```

<a name="WarmOutcomeResult"></a>
## type [WarmOutcomeResult](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/warm_outcome.go#L78>)

WarmOutcomeResult is what applying a held outcome did, when the store answered.

```go
type WarmOutcomeResult int
```

<a name="WarmOutcomeApplied"></a>

```go
const (
    // WarmOutcomeApplied means the attempt is settled with the outcome: this
    // write, or an earlier copy or the report itself, landed.
    WarmOutcomeApplied WarmOutcomeResult = iota + 1
    // WarmOutcomeDropped means a guard refused it or the attempt moved on (a
    // user's mark, a confirmed re-place, a later epoch).
    WarmOutcomeDropped
)
```

<a name="WarmOutcomeStore"></a>
## type [WarmOutcomeStore](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/warm_outcome.go#L93-L95>)

WarmOutcomeStore applies a held warm outcome with the attempt's guards \(ADR 0116, section 5\). Every production store implements it; with a store that does not, held outcomes are left alone and their infra marks are confirmed as before.

```go
type WarmOutcomeStore interface {
    ApplyWarmOutcome(ctx context.Context, o WarmOutcome) (WarmOutcomeResult, error)
}
```

<a name="WorkerHeartbeat"></a>
## type [WorkerHeartbeat](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_heartbeat.go#L13-L27>)

WorkerHeartbeat is the last WorkerRegister a warm worker's pod sent this leader \(ADR 0116, section 6\): what the confirmation pass reads to tell a warm\-bound infra mark whose worker may still hold the attempt's outcome from one whose worker says it holds nothing for it.

```go
type WorkerHeartbeat struct {
    // Sequence is the worker's own heartbeat number; it only grows within
    // one pod.
    Sequence uint64
    // OutcomeHold is the worker's capability flag. A worker that does not
    // set it sends neither a sequence nor the two lists.
    OutcomeHold bool
    // Running are the attempts the worker is still running or still
    // retrying the report of; Pending are the outcomes it holds.
    Running []AttemptKey
    Pending []AttemptKey
    // Received numbers the heartbeats this registry received, across every
    // pod, from 1: a heartbeat with a higher number arrived later.
    Received uint64
}
```

<a name="WorkerHeartbeat.Names"></a>
### func \(WorkerHeartbeat\) [Names](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_heartbeat.go#L30>)

```go
func (h WorkerHeartbeat) Names(k AttemptKey) bool
```

Names reports whether the heartbeat names k in either list.

<a name="WorkerInfo"></a>
## type [WorkerInfo](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L318-L326>)

WorkerInfo is what a warm worker's registration says about it besides its identity and pool: the locator a started attempt is bound to, and what it can run.

```go
type WorkerInfo struct {
    // PodName is WorkerRegister.pod_name.
    PodName string
    // SourceDelivery is WorkerRegister.source_delivery (ADR 0095).
    SourceDelivery bool
    // OutcomeHold is WorkerRegister.outcome_hold (ADR 0116): the entry then
    // gets its own acknowledgement queue.
    OutcomeHold bool
}
```

<a name="WorkerRegistry"></a>
## type [WorkerRegistry](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L159-L194>)

WorkerRegistry is the concurrency\-safe home of the warm\-worker fleet and the H1 ack/lease machine \(ADR 0058 N1b\).

Data structures and complexity:

- workers: identity \-\> entry. Register/Deregister/MarkFree are O\(1\).
- free: dag\_version \-\> \(identity \-\> entry\). Assign grabs one free worker of a dag\_version in O\(1\) \(a single map\-range that breaks on the first element\), then removes it in O\(1\).
- leases: assignment\_id \-\> in\-flight lease. Ack and lease\-expiry are O\(1\).

```go
type WorkerRegistry struct {
    // contains filtered or unexported fields
}
```

<a name="NewWorkerRegistry"></a>
### func [NewWorkerRegistry](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L238>)

```go
func NewWorkerRegistry(onReclaim func(ReclaimEvent)) *WorkerRegistry
```

NewWorkerRegistry builds a registry whose reclaim events are delivered to onReclaim \(may be nil\).

<a name="WorkerRegistry.Ack"></a>
### func \(\*WorkerRegistry\) [Ack](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L500>)

```go
func (r *WorkerRegistry) Ack(assignmentID string, started bool) (*WarmBinding, bool)
```

Ack settles the lease for assignmentID. started=true marks the worker busy, cancels the lease \(no reclaim\), and returns the WarmBinding to persist \(the acked attempt's \(run, task, try\) plus the worker's pod name\) with ok=true. started=false reclaims the assignment and returns ok=false. An ack for an unknown assignment \(already settled, or expired past its tombstone\) also returns ok=false. Only ok=true carries a non\-nil binding the handler should persist.

A late ack, one that arrives after the lease expired but while its tombstone is kept, is settled the same way: the worker runs the attempt whatever the server answers, so a started late ack still binds the attempt and marks the worker busy. A refused late ack returns the worker to the free set, which the expiry deliberately did not do.

<a name="WorkerRegistry.Assign"></a>
### func \(\*WorkerRegistry\) [Assign](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L454>)

```go
func (r *WorkerRegistry) Assign(dagVersion string, a *agentv1.WorkAssignment) bool
```

Assign hands a WorkAssignment to some free worker of dagVersion by pushing it onto that worker's outbound channel and starting its lease. It returns false when no free worker of that dag\_version exists \(nothing was handed out and no lease was started\).

<a name="WorkerRegistry.Deregister"></a>
### func \(\*WorkerRegistry\) [Deregister](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L394>)

```go
func (r *WorkerRegistry) Deregister(w *registeredWorker)
```

Deregister removes a worker's entry, but only if the registry still points at exactly this entry: a reconnect under the same identity installs a new entry, and the stale stream's later Deregister must not evict the live one. Any in\-flight leases the worker still held are reclaimed: a gone worker can never ack them.

<a name="WorkerRegistry.HeartbeatsReceived"></a>
### func \(\*WorkerRegistry\) [HeartbeatsReceived](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_heartbeat.go#L126>)

```go
func (r *WorkerRegistry) HeartbeatsReceived() uint64
```

HeartbeatsReceived is the Received number the next heartbeat will exceed: a heartbeat with a higher one arrived after this call.

<a name="WorkerRegistry.LastHeartbeat"></a>
### func \(\*WorkerRegistry\) [LastHeartbeat](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_heartbeat.go#L115>)

```go
func (r *WorkerRegistry) LastHeartbeat(identity, podName string) (WorkerHeartbeat, bool)
```

LastHeartbeat returns the last heartbeat podName sent this registry on a stream authenticated as identity, also after that stream ended. ok is false when there is none \(or none within heartbeatRetention\).

<a name="WorkerRegistry.MarkFree"></a>
### func \(\*WorkerRegistry\) [MarkFree](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L543>)

```go
func (r *WorkerRegistry) MarkFree(identity string)
```

MarkFree records a worker's SlotFree signal: it clears busy and returns the worker to the free set so it can take new work. Unknown identities are ignored.

<a name="WorkerRegistry.RecordHeartbeat"></a>
### func \(\*WorkerRegistry\) [RecordHeartbeat](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_heartbeat.go#L86>)

```go
func (r *WorkerRegistry) RecordHeartbeat(identity, podName string, reg *agentv1.WorkerRegister)
```

RecordHeartbeat stores reg as the last heartbeat of podName on a stream authenticated as identity. A worker with no pod name cannot be matched to an attempt's binding and is not recorded. Records older than heartbeatRetention are pruned on the way.

<a name="WorkerRegistry.Register"></a>
### func \(\*WorkerRegistry\) [Register](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L311>)

```go
func (r *WorkerRegistry) Register(identity, dagVersion, podName string, send chan *agentv1.WorkAssignment, streamDone <-chan struct{}) (*registeredWorker, error)
```

Register records a warm worker under its authenticated identity, ready to take work for dagVersion. podName is the worker's own pod name, carried so a started ack can bind the attempt to it. streamDone is closed when the registering stream ends \(nil when the caller has no such signal\). It returns the entry so the caller can Deregister exactly the entry it created.

One live registration per identity: while an earlier registration's stream is still connected and has heartbeated within workerLivenessGrace, a second Register is refused with ErrWorkerAlreadyRegistered and the live entry is left untouched. A reconnect is accepted once the earlier stream has ended \(its streamDone is closed, or it already deregistered\), or once it has been silent for longer than the grace; in the stale case the old entry's superseded channel is closed so its handler ends. The fresh entry starts free.

<a name="WorkerRegistry.RegisterWorker"></a>
### func \(\*WorkerRegistry\) [RegisterWorker](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L330>)

```go
func (r *WorkerRegistry) RegisterWorker(identity, dagVersion string, info WorkerInfo, send chan *agentv1.WorkAssignment, streamDone <-chan struct{}) (*registeredWorker, error)
```

RegisterWorker is Register with everything the registration states about the worker.

<a name="WorkerRegistry.SetLeaderTerm"></a>
### func \(\*WorkerRegistry\) [SetLeaderTerm](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_heartbeat.go#L139>)

```go
func (r *WorkerRegistry) SetLeaderTerm(term func() time.Time)
```

SetLeaderTerm makes the heartbeats belong to a leader term: term returns the start of this replica's current leadership, and a change of it drops every heartbeat and restarts their numbering, so a replica that lost leadership and won it back starts as empty as a new leader \(ADR 0116, section 6\). Unset, heartbeats are kept across terms.

<a name="WorkerRegistry.SetOnClaim"></a>
### func \(\*WorkerRegistry\) [SetOnClaim](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L255>)

```go
func (r *WorkerRegistry) SetOnClaim(fn func())
```

SetOnClaim sets the hook run each time a warm worker is claimed by a started attempt \(after the binding that makes it count as busy is persisted\). It must not block; nil disables it. Safe to call while the registry serves workers.

<a name="WorkerRegistry.SetSweepPolicy"></a>
### func \(\*WorkerRegistry\) [SetSweepPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L267>)

```go
func (r *WorkerRegistry) SetSweepPolicy(p SweepPolicy, rec DecisionRecorder)
```

SetSweepPolicy sets how the registry treats a warm worker whose register does not confirm attempt\_home\_sweep \(\#1678\). With execution.warm\_read\_only\_root\_filesystem on, isolation between attempts relies on the agent in the task image to empty /tmp and /dev/shm, and an agent built on an older runtime silently does not. rec \(may be nil\) meters each unconfirmed worker. Call it before the registry serves workers.

<a name="WorkerRegistry.SweepPolicy"></a>
### func \(\*WorkerRegistry\) [SweepPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L275>)

```go
func (r *WorkerRegistry) SweepPolicy() SweepPolicy
```

SweepPolicy reports the policy SetSweepPolicy set \(SweepIgnore by default\).

<a name="WorkerRegistry.Touch"></a>
### func \(\*WorkerRegistry\) [Touch](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/worker_registry.go#L365>)

```go
func (r *WorkerRegistry) Touch(w *registeredWorker)
```

Touch records that w's stream is alive \(any worker message, including the periodic heartbeat\). It is a no\-op unless the registry still points at exactly this entry, so a superseded stream cannot keep its replacement alive.

<a name="XComService"></a>
## type [XComService](<https://github.com/dexadata/dexaflow/blob/main/internal/agentrpc/server.go#L213-L216>)

XComService stores and retrieves XCom values for the agent.

```go
type XComService interface {
    Push(ctx context.Context, key xcom.Key, value []byte, contentType string, schema map[string]any) error
    Fetch(ctx context.Context, key xcom.Key) (xcom.Entry, error)
}
```

Generated by [gomarkdoc](<https://github.com/princjef/gomarkdoc>)
