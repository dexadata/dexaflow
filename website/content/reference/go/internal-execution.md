---
title: "internal/execution"
linkTitle: "internal/execution"
weight: 3
---

```go
import "github.com/dexadata/dexaflow/internal/execution"
```

Package execution is the contract between the orchestration layer \(the scheduler, the dispatcher, the stores\) and the execution backends: what a dispatch asks for, how its outcome is classified, and the rows the reapers and the warm pool read. It imports only internal/domain and the standard library, so a package that needs the contract does not link a backend's client libraries \(\#2516, ADR 0051\). The backends live in internal/executor, which keeps aliases of these names for one minor release.

## Index

- [Constants](<#constants>)
- [func SanitizeLabel\(s string\) string](<#SanitizeLabel>)
- [func StagingClaimName\(dagID, runID string\) string](<#StagingClaimName>)
- [type AgentLostCandidate](<#AgentLostCandidate>)
  - [func \(c AgentLostCandidate\) Attempt\(\) Attempt](<#AgentLostCandidate.Attempt>)
- [type Attempt](<#Attempt>)
- [type AttemptState](<#AttemptState>)
- [type BranchOutcomeReporter](<#BranchOutcomeReporter>)
- [type BusyWarmWorkerSource](<#BusyWarmWorkerSource>)
- [type Disposition](<#Disposition>)
  - [func \(d Disposition\) String\(\) string](<#Disposition.String>)
- [type Executor](<#Executor>)
- [type FinalFailureReporter](<#FinalFailureReporter>)
- [type HeartbeatFleet](<#HeartbeatFleet>)
- [type HeartbeatFleetCounter](<#HeartbeatFleetCounter>)
- [type InfraOverride](<#InfraOverride>)
- [type InfraOverrideReporter](<#InfraOverrideReporter>)
- [type OutcomeReporter](<#OutcomeReporter>)
- [type PendingOutcomeReporter](<#PendingOutcomeReporter>)
- [type PendingSettle](<#PendingSettle>)
- [type PodLostCandidate](<#PodLostCandidate>)
  - [func \(c PodLostCandidate\) Attempt\(\) Attempt](<#PodLostCandidate.Attempt>)
  - [func \(c PodLostCandidate\) Cursor\(\) ReapCursor](<#PodLostCandidate.Cursor>)
- [type PodSecurity](<#PodSecurity>)
- [type ProvisionalInfraFailure](<#ProvisionalInfraFailure>)
  - [func \(p ProvisionalInfraFailure\) Attempt\(\) Attempt](<#ProvisionalInfraFailure.Attempt>)
- [type ReapCandidate](<#ReapCandidate>)
- [type ReapCursor](<#ReapCursor>)
  - [func \(c ReapCursor\) After\(o ReapCursor\) bool](<#ReapCursor.After>)
  - [func \(c ReapCursor\) IsZero\(\) bool](<#ReapCursor.IsZero>)
- [type Request](<#Request>)
- [type RunRef](<#RunRef>)
- [type SkipOutcomeReporter](<#SkipOutcomeReporter>)
- [type StaleQueuedCandidate](<#StaleQueuedCandidate>)
  - [func \(c StaleQueuedCandidate\) Attempt\(\) Attempt](<#StaleQueuedCandidate.Attempt>)
  - [func \(c StaleQueuedCandidate\) Cursor\(\) ReapCursor](<#StaleQueuedCandidate.Cursor>)
- [type WarmBoundTI](<#WarmBoundTI>)
- [type WarmTarget](<#WarmTarget>)
- [type WarmTargetSource](<#WarmTargetSource>)


## Constants

<a name="DefaultDispatchLostThreshold"></a>DefaultDispatchLostThreshold is how long a task may stay queued without its attempt starting before the dispatch\-lost reaper presumes the dispatch lost. The buffered dispatcher bounds its own wait from it.

```go
const DefaultDispatchLostThreshold = 3 * time.Minute
```

<a name="ReapPageSize"></a>ReapPageSize is how many candidates a paged reaper list returns per sweep. It bounds one sweep's work after a long outage, as the old fixed LIMIT did.

```go
const ReapPageSize = 100
```

<a name="SanitizeLabel"></a>
## func [SanitizeLabel](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/labels.go#L17>)

```go
func SanitizeLabel(s string) string
```

SanitizeLabel lowercases s and replaces every character a Kubernetes label value or DNS name does not allow with a dash, trimming dashes at the ends.

<a name="StagingClaimName"></a>
## func [StagingClaimName](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/labels.go#L11>)

```go
func StagingClaimName(dagID, runID string) string
```

StagingClaimName is the deterministic PVC name for a run's staging volume. It must be stable across retries and clear\+re\-run so the same PVC is re\-attached \(ADR 0022\), and DNS\-safe.

<a name="AgentLostCandidate"></a>
## type [AgentLostCandidate](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L54-L78>)

AgentLostCandidate is one task instance in \`running\` whose agent may have gone silent, with the timestamp of its most recent heartbeat. The reaper compares the gap from this stamp to "now" against a stall threshold; a non\-zero gap larger than the threshold means the agent is presumed gone and the TI is failed with reason "agent\_lost".

```go
type AgentLostCandidate struct {
    TaskInstanceID string
    TenantID       string
    DagRunID       string
    DagID          string
    TaskID         string
    // TryNumber is the attempt the candidate row is on, so the reaper can
    // tear down EXACTLY that attempt's pod after failing it (#474). A retry
    // bumps try_number in place and dispatches a new pod with a new
    // try-number label, so pinning it here means a newer live attempt's pod
    // can never be deleted by mistake.
    TryNumber int
    // AttemptEpoch is the epoch the row's current execution was dispatched
    // with (ADR 0051 amendment). The mark and the pod teardown are pinned to it
    // as well as to TryNumber, so a row re-placed or re-dispatched between the
    // list and the write is a different attempt and is left alone.
    AttemptEpoch int
    // StartedAt is when the attempt entered running (zero when unknown). The
    // reaper measures LastHeartbeat from it against
    // auth.max_attempt_credential_lifetime: an attempt that went silent past the
    // ceiling stopped getting its credential renewed, so its silence is the
    // credential lapsing, not a lost agent (#1461).
    StartedAt     time.Time
    LastHeartbeat time.Time
}
```

<a name="AgentLostCandidate.Attempt"></a>
### func \(AgentLostCandidate\) [Attempt](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L81>)

```go
func (c AgentLostCandidate) Attempt() Attempt
```

Attempt is the execution this candidate names, for the pod teardown.

<a name="Attempt"></a>
## type [Attempt](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/attempt.go#L9-L14>)

Attempt names exactly one execution of a task instance: its run, its task, the try it is on and the attempt epoch the dispatcher claimed for it \(ADR 0051 amendment\). The try alone is not enough: an infra re\-place, a reschedule poke or a repeated dispatch starts a new execution on the same try, and only the epoch tells two pods of one try apart. A pod stamped before the epoch existed carries no epoch label and is epoch 0.

```go
type Attempt struct {
    RunID        string
    TaskID       string
    TryNumber    int
    AttemptEpoch int
}
```

<a name="AttemptState"></a>
## type [AttemptState](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L76-L80>)

AttemptState is what the database holds for one task instance: the attempt it is on and whether that attempt may still run \(state queued or running\).

```go
type AttemptState struct {
    TryNumber    int
    AttemptEpoch int
    Live         bool
}
```

<a name="BranchOutcomeReporter"></a>
## type [BranchOutcomeReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L55-L57>)

BranchOutcomeReporter settles a branch task's recovered success with its decision, guarded like SucceedTaskIfActive \(ADR 0064 D6\). A reporter that is not one leaves such a success to the reapers rather than settle it without its decision.

```go
type BranchOutcomeReporter interface {
    SucceedBranchTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, decision domain.BranchDecision) (bool, error)
}
```

<a name="BusyWarmWorkerSource"></a>
## type [BusyWarmWorkerSource](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/warm.go#L99-L101>)

BusyWarmWorkerSource yields the set of warm\-worker pod names currently serving a \`running\` attempt \(ADR 0058 N1d\-b\): a warm worker is BUSY iff some \`running\` task\_instance is durably bound to it \(warm\_worker\_id = the pod's own name; the binding landed in N1d\-a1/a2\). Returned as a set keyed by pod name so the reconciler classifies each live pod in O\(1\).

Implemented on the storage side and defined HERE so the reconciler depends on a narrow capability rather than importing storage. With warm pools off no TI is ever bound, so the set is always empty and every worker classifies as idle: byte\-for\-byte today's dedicated pod\-per\-task behavior.

```go
type BusyWarmWorkerSource interface {
    ListBusyWarmWorkerPods(ctx context.Context) (map[string]bool, error)
}
```

<a name="Disposition"></a>
## type [Disposition](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/disposition.go#L8>)

Disposition is the typed outcome of a dispatch attempt, returned by Executor.Execute so the scheduler can act on WHY a dispatch failed without reaching into Kubernetes error types itself. Classification lives on the execution layer \(the only layer that knows how a given runtime signals backpressure\) and travels up the seam as this enum \(ADR 0051 Phase 4\).

```go
type Disposition int
```

<a name="Dispatched"></a>

```go
const (
    // Dispatched means the task was handed to the runtime (a pod created, an agent
    // subprocess started). It is not a terminal outcome: the task's real result
    // arrives asynchronously over gRPC. It is the zero value, so a Request that
    // never touches classification reads as a clean hand-off.
    Dispatched Disposition = iota
    // Backpressure is transient cluster backpressure from the Kubernetes apiserver
    // (a ResourceQuota 403 or an API Priority & Fairness 429) that clears once
    // the cluster has headroom again. The scheduler backs the task off and
    // re-offers it indefinitely, never counting it against the dispatch-attempt
    // budget and never driving the task to dispatch_failed: the cluster asking
    // Dexaflow to slow down is not the user's task failing.
    Backpressure
    // Rejected is a permanent dispatch failure that will not clear on its own: an
    // invalid image, an RBAC denial, an admission-webhook rejection, a bad spec,
    // or any error the classifier does not recognize (including every error a Lite
    // subprocess executor can return). The scheduler keeps the historical
    // bounded-backoff → dispatch_failed behavior (ADR 0031 Amendment A).
    Rejected
    // Deferred means the dispatch was never attempted: the control plane's own
    // buffered dispatch queue was full (or shutting down), or the Kubernetes
    // client's own rate limiter refused the request before sending it. Nothing reached the
    // runtime, so the scheduler leaves the task scheduled for a later tick and
    // records nothing: no backoff, no dispatch-attempt increment, no
    // dispatch_failed. It is local backpressure, not a failed dispatch.
    Deferred
    // Refused is a permanent "this task may not run here" decided before the
    // runtime is called, such as a task larger than its size under an operator
    // resource unit (ADR 0066 §3). A retry cannot change the verdict, so the
    // scheduler fails the task on the first attempt, with the message as its
    // reason, and spends no dispatch retries on it. Unlike Rejected, which also
    // covers errors that clear on retry, Refused is never retried.
    Refused
    // Unavailable means the Kubernetes API could not take the request: a 503,
    // a 504, a 500 (such as a fail-closed admission webhook that is down), a
    // connection refused or reset, or the client deadline (#1606). That is a
    // control plane outage (an upgrade, an etcd leader change), not a verdict
    // on the task, so the scheduler re-offers it without spending the
    // dispatch-attempt budget. Unlike Backpressure it is bounded: the task
    // fails as dispatch_failed once the API has been unavailable to it for
    // longer than the scheduler's window (ADR 0093). The create may have
    // reached the apiserver before the response was lost; retrying is still
    // safe because the re-offer and every dispatch bump the attempt epoch,
    // which fences a pod the lost create left behind: its agent's RUNNING
    // report is refused before user code starts.
    Unavailable
)
```

<a name="Disposition.String"></a>
### func \(Disposition\) [String](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/disposition.go#L59>)

```go
func (d Disposition) String() string
```

String renders the disposition for logs and error notes.

<a name="Executor"></a>
## type [Executor](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/execution.go#L196-L198>)

Executor runs or dispatches a task. For asynchronous executors \(Kubernetes/Docker/subprocess\) the return reflects dispatch only, and the agent reports the final state over gRPC. The Disposition tells the scheduler WHY a dispatch failed \(transient cluster Backpressure, an Unavailable API, a permanent Rejected, among others\), so the orchestration layer never has to inspect runtime\-specific error types itself \(ADR 0051 Phase 4\). A successful dispatch returns \(Dispatched, nil\); a failure returns the classified disposition alongside the non\-nil cause \(its text feeds the scheduler's note/log\).

```go
type Executor interface {
    Execute(ctx context.Context, req Request) (Disposition, error)
}
```

<a name="FinalFailureReporter"></a>
## type [FinalFailureReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L70-L72>)

FinalFailureReporter settles a recovered failure whose record is final \(AirflowFailException, or a sensor's AirflowSensorTimeout\) and spends the retry budget, guarded like FailTask. A reporter that is not one settles it with FailTask, and the task keeps its retries.

```go
type FinalFailureReporter interface {
    FailTaskFinal(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error
}
```

<a name="HeartbeatFleet"></a>
## type [HeartbeatFleet](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L164-L167>)

HeartbeatFleet counts the running attempts that have heartbeated at least once \(Total\) and, of those, the ones whose last heartbeat is older than the cut\-off the reaper asked about \(Stale\).

```go
type HeartbeatFleet struct {
    Total int
    Stale int
}
```

<a name="HeartbeatFleetCounter"></a>
## type [HeartbeatFleetCounter](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L172-L176>)

HeartbeatFleetCounter is the optional store seam of the mass\-silence guard. A HeartbeatReapStore that also implements it gets the guard; one that does not keeps the reaper's behavior from before the guard.

```go
type HeartbeatFleetCounter interface {
    // CountHeartbeatFleet counts the running attempts with a heartbeat, and
    // those whose last heartbeat is before staleBefore.
    CountHeartbeatFleet(ctx context.Context, staleBefore time.Time) (HeartbeatFleet, error)
}
```

<a name="InfraOverride"></a>
## type [InfraOverride](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/infra.go#L32-L38>)

InfraOverride describes a durable SUCCESS settled over a reaper's infra mark: the mark it overrode \(agent\_lost, pod\_lost or dispatch\_lost\) and the attempt's log location, for the system line that records it.

```go
type InfraOverride struct {
    Mark     string
    TenantID string
    DagID    string
    DagRunID string
    TaskID   string
}
```

<a name="InfraOverrideReporter"></a>
## type [InfraOverrideReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/infra.go#L44-L47>)

InfraOverrideReporter is implemented by an OutcomeReporter that can tell a SUCCESS settle that changed no row apart, and settle a durable SUCCESS over a provisional infra mark of the same attempt \(ADR 0052 amendment, part 1\). The reconciler uses it when the reporter implements it.

```go
type InfraOverrideReporter interface {
    SucceedTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error)
    SucceedTaskOverInfraMark(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (InfraOverride, bool, error)
}
```

<a name="OutcomeReporter"></a>
## type [OutcomeReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L40-L49>)

OutcomeReporter records a terminal task\-instance outcome the reconciler recovered from a pod \(its durable outcome record, or its phase\). Every method is guarded by the attempt \(try\_number and attempt\_epoch, from the pod's labels\) so a stale reconciler acting on a previous attempt's pod never clobbers a live retry or re\-place \(\#1130\), and is idempotent: a settle on an already\-terminal or superseded instance is a no\-op, not an error.

```go
type OutcomeReporter interface {
    FailTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error
    SucceedTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) error
    RescheduleTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, at time.Time) error
    // FailTaskInfra records the attempt as failed for an infrastructure reason
    // (last_failure_kind 'infra', confirmed at once: the terminal pod is the
    // confirmation), so the planner re-places it on the infra budget instead of
    // spending a task retry (ADR 0051, #1595).
    FailTaskInfra(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string) error
}
```

<a name="PendingOutcomeReporter"></a>
## type [PendingOutcomeReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L30-L32>)

PendingOutcomeReporter fails an attempt only while it has not started \(scheduled or queued\), as infra when infra is set, and reports what it found. The reconciler uses it for the Pending bounds when its reporter implements it; storage.ExecutionStore does.

```go
type PendingOutcomeReporter interface {
    FailPendingTask(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int, reason string, infra bool) (PendingSettle, error)
}
```

<a name="PendingSettle"></a>
## type [PendingSettle](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L11>)

PendingSettle is what a Pending bound's settle found.

```go
type PendingSettle int
```

<a name="PendingSettled"></a>

```go
const (
    // PendingSettled means the attempt had not started and is now failed.
    PendingSettled PendingSettle = iota
    // PendingStarted means the same attempt is running, or may be starting
    // (a start committed while the settle ran), so its pod may be its live
    // execution (placed, or its pull succeeded, since the snapshot) and must
    // be left alone.
    PendingStarted
    // PendingGone means the attempt was superseded or settled already; its pod is
    // a leftover the bound may still collect.
    PendingGone
)
```

<a name="PodLostCandidate"></a>
## type [PodLostCandidate](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L91-L113>)

PodLostCandidate is one task instance in \`running\` whose backing pod may have vanished \(deleted, evicted, OOM\-killed, or lost with its node\) before any other reaper could catch it. RunningSince is when the TI entered \`running\`; the reaper only checks pod liveness once the TI has been running past a grace period, so a just\-dispatched TI whose pod is still materializing is never reaped on a transient "no pod yet".

```go
type PodLostCandidate struct {
    TaskInstanceID string
    DagRunID       string
    DagID          string
    TaskID         string
    // TryNumber pins the best-effort pod delete to exactly this attempt, so a
    // retry's newer pod is never touched (same invariant as the #474 teardown).
    TryNumber int
    // AttemptEpoch is the epoch the row's current execution was dispatched
    // with (ADR 0051 amendment). The mark and the pod teardown are pinned to it
    // as well as to TryNumber, so a row re-placed or re-dispatched between the
    // list and the write is a different attempt and is left alone.
    AttemptEpoch int
    RunningSince time.Time
    // Heartbeated reports whether the attempt has heartbeated at least once.
    // Pod-lost ignores it; Lite uses it to judge an agent that died before its
    // first heartbeat, which agent-lost never lists (#916).
    Heartbeated bool
    // TenantID locates the attempt's log stream for the killed marker: pod_lost
    // on Kubernetes, and the agent_lost one Lite writes when it fails a
    // never-heartbeated attempt.
    TenantID string
}
```

<a name="PodLostCandidate.Attempt"></a>
### func \(PodLostCandidate\) [Attempt](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L117>)

```go
func (c PodLostCandidate) Attempt() Attempt
```

Attempt is the execution this candidate names, for the presence reads and the pod teardown.

<a name="PodLostCandidate.Cursor"></a>
### func \(PodLostCandidate\) [Cursor](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L184>)

```go
func (c PodLostCandidate) Cursor() ReapCursor
```

Cursor is the candidate's keyset position in the running list.

<a name="PodSecurity"></a>
## type [PodSecurity](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/execution.go#L20-L38>)

PodSecurity holds the task\-pod hardening knobs whose defaults are behavioral rather than free. Both zero values are the safe choice, so a Request that never touches this struct gets a pod that Pod Security Admission's \`restricted\` profile admits.

```go
type PodSecurity struct {
    // RunAsNonRoot refuses to start a task container whose image resolves to
    // UID 0. It completes the `restricted` set and is on by default: the images
    // Dexaflow ships now satisfy it. runtime/Dockerfile runs as the numeric
    // non-root UID 65532 (`USER 65532:65532`, a name the kubelet cannot resolve
    // is what previously blocked this), and every examples/*/image inherits it.
    // When set, BuildPod also stamps a pod-level fsGroup (nonRootFSGroup) so the
    // per-run staging PVC (ADR 0022) stays writable by that non-root user.
    //
    // It stays a knob rather than a constant so an operator can turn it off for a
    // fleet whose task images legitimately run as root.
    RunAsNonRoot bool

    // ReadOnlyRootFilesystem mounts the container root read-only. Off by
    // default on purpose: `restricted` does not require it, and it breaks
    // ordinary Python tasks that write to /tmp, the pip cache or a matplotlib
    // config dir. Opt in for a task that is known not to write.
    ReadOnlyRootFilesystem bool
}
```

<a name="ProvisionalInfraFailure"></a>
## type [ProvisionalInfraFailure](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/infra.go#L8-L22>)

ProvisionalInfraFailure is one infra mark \(agent\_lost, pod\_lost, dispatch\_lost\) the reconciler has not confirmed yet \(ADR 0052 amendment, part 2\), with the attempt it names.

```go
type ProvisionalInfraFailure struct {
    TaskInstanceID string
    DagRunID       string
    TaskID         string
    TryNumber      int
    AttemptEpoch   int
    // WarmWorkerID is the pod name of the warm worker the attempt was bound
    // to, empty for a dedicated attempt. A warm-bound mark waits for that
    // worker's evidence before it is confirmed (ADR 0116).
    WarmWorkerID string
    // WarmWorkerIdentity is the authenticated identity of the stream that
    // bound the attempt, empty when it was bound without one. Only that
    // identity's heartbeats on that pod count as the worker's evidence.
    WarmWorkerIdentity string
}
```

<a name="ProvisionalInfraFailure.Attempt"></a>
### func \(ProvisionalInfraFailure\) [Attempt](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/infra.go#L25>)

```go
func (p ProvisionalInfraFailure) Attempt() Attempt
```

Attempt is the execution the mark names, for matching its pods.

<a name="ReapCandidate"></a>
## type [ReapCandidate](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L43-L47>)

ReapCandidate is one running dag run the reaper is considering, with the timestamp of its most recent observable activity \(max of the run's started\_at and its task instances' started\_at / ended\_at\). The reaper compares the gap from this stamp to "now" against a stall threshold; a non\-zero gap larger than the threshold means the run is orphaned and should be failed.

```go
type ReapCandidate struct {
    RunID        string
    DagID        string
    LastActivity time.Time
}
```

<a name="ReapCursor"></a>
## type [ReapCursor](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L20-L23>)

ReapCursor is a keyset position in a reaper's candidate list: the time the list orders by \(started\_at for pod\-lost, queued\_at for dispatch\-lost\) and the task instance id that breaks ties. The zero cursor is the start of the list.

A list that always returned the oldest ReapPageSize rows let that many live attempts hide a lost one behind them forever \(R\-07, \#1597\): every sweep deferred the same live rows and never reached the rest. The reapers now keep a cursor across sweeps and ask for the page after it.

```go
type ReapCursor struct {
    At  time.Time
    ID  string
}
```

<a name="ReapCursor.After"></a>
### func \(ReapCursor\) [After](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L31>)

```go
func (c ReapCursor) After(o ReapCursor) bool
```

After reports whether a row at c comes after the cursor o in \(time, id\) order. Task instance ids are canonical lowercase UUIDs, whose text order is their byte order, the order Postgres sorts uuid in.

<a name="ReapCursor.IsZero"></a>
### func \(ReapCursor\) [IsZero](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L26>)

```go
func (c ReapCursor) IsZero() bool
```

IsZero reports whether the cursor is the start of the list.

<a name="Request"></a>
## type [Request](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/execution.go#L41-L186>)

Request bundles everything an executor needs to run a single task instance.

```go
type Request struct {
    TaskInstanceID string
    TenantID       string
    DagID          string
    RunID          string
    TaskID         string
    TryNumber      int
    // AttemptEpoch is the execution of TryNumber the dispatcher claimed for this
    // request (ADR 0051 amendment). It is stamped into the pod's identity
    // annotation so the exchanged token names this execution.
    AttemptEpoch int
    // LeaderTerm is the scheduler lease term of the leader that created this
    // request (ADR 0106), 0 when unknown. It is stamped on the pod as
    // LeaderTermAnnotation.
    LeaderTerm int64
    // Branch marks a branch or short-circuit task (ADR 0064): its pod is
    // labeled so the reconciler settles a recovered success only with the
    // decision the record carries.
    Branch bool

    Image           string
    ImagePullPolicy string
    Operator        string
    Entrypoint      string
    Env             map[string]string
    Resources       domain.Resources
    Execution       domain.Execution
    // DefaultServiceAccount is the operator's default task ServiceAccount, the
    // one the dispatcher fills into Execution.ServiceAccount when the task names
    // none. The execution allowlist does not govern it, so the executor's
    // re-check of the allowlist skips exactly this account and checks any other
    // (issue #537 C2).
    DefaultServiceAccount string
    TimeoutSeconds        int
    // AttemptLifetimeCeilingSeconds is the operator's attempt credential ceiling
    // (auth.max_attempt_credential_lifetime) in whole seconds. The Kubernetes
    // executor floors the task pod's ActiveDeadlineSeconds with it when the task
    // declares no TimeoutSeconds, so no task pod is immortal: the agent's reports
    // retry for as long as the control plane is unreachable, and without a floor
    // a total control-plane outage would leave every such pod Running forever,
    // holding its requests and blocking node scale-down. Past the ceiling the pod
    // can do nothing useful: heartbeat renewal stops and its bearer lapses. A
    // user-declared TimeoutSeconds always wins, even when longer. Non-positive
    // means "no ceiling" (the same convention as the warm worker's attempt
    // watchdog for the same knob) and applies no floor. Ignored by the subprocess
    // executor, which has no pod.
    AttemptLifetimeCeilingSeconds int64

    // PodSecurity carries the two hardening choices that can change how a task
    // runs. Everything else BuildPod applies is unconditional, because dropping
    // capabilities, blocking privilege escalation and setting a seccomp profile
    // cost a normal task nothing. Zero value is the secure default.
    PodSecurity PodSecurity

    // ExecutionPolicy is the operator's allowlist of Execution fields (issue
    // #629). The dispatcher refuses a task that breaks it before building the
    // request; the Kubernetes executor checks it again before it builds the pod,
    // so no path that builds a Request can place a pod the operator did not
    // allow. Nil allows everything.
    ExecutionPolicy *domain.ExecutionPolicy
    // AuthoredExecution, when not nil, is the task's own execution settings
    // before an admission hook changed them (ADR 0100 §4). The allowlist
    // governs what a DAG author sets, so the re-check below reads these
    // instead of Execution; the dispatcher already checked the service account
    // a hook set. Nil: Execution is what the author set.
    AuthoredExecution *domain.Execution

    // Source is the dag.py text captured at compile time. The SubprocessExecutor
    // materializes it to a per-TI temp dir so `python -m leoflow_runtime
    // dag:<task>` can importlib it from there; this is how multi-DAG Lite setups
    // avoid the ModuleNotFoundError that hit Lima 2026-06-01 when the agent's
    // global workdir didn't carry the user's dag.py. The K8s executor ignores it
    // unless SourceMode is set (the container image carries the source).
    Source string
    // SourceMode tells the K8s executor to ship Source into the pod as dag.py
    // (ADR 0067 §3). The dispatcher sets it only for a version on the operator's
    // runtime image that carries a source. Ignored by the subprocess executor,
    // which always materializes Source.
    SourceMode bool
    // SourcePackage is the version's source package in source mode (ADR
    // 0125): the K8s executor ships it instead of Source, and the agent
    // extracts it before the task starts. Nil ships Source as dag.py.
    SourcePackage *domain.SourcePackage

    // Agent connection details injected into the worker environment.
    ControlPlaneAddr string
    AgentToken       string

    // AgentTokenTransport selects how the agent's bearer credential reaches the
    // pod (ADR 0055 Fix #3): "" / "envvar" (the default) sets AgentToken as a
    // plaintext LEOFLOW_AGENT_TOKEN env var, today's behavior, byte-identical;
    // "exchange" keeps the plaintext token OFF the pod object and instead projects
    // a ServiceAccount token the agent exchanges for a task-scoped JWT. Ignored by
    // the subprocess executor (Lite has no pod/SA).
    AgentTokenTransport string
    // AgentTokenAudience is the audience of the projected ServiceAccount token
    // under the exchange transport (the control plane's audience). Empty falls back
    // to the default control-plane audience.
    AgentTokenAudience string
    // AgentTokenExpirationSeconds is the projected token's expiration under the
    // exchange transport. Floored to a safe minimum so a very short task's
    // bootstrap token has not already expired at exchange time.
    AgentTokenExpirationSeconds int64
    // AgentTokenSecretName / AgentTokenSecretKey select the SecretKeyRef fallback
    // for the exchange transport (a cluster that cannot project an SA token): when
    // AgentTokenSecretName is set, LEOFLOW_AGENT_TOKEN is sourced from that Secret
    // via SecretKeyRef rather than projected, still off the plaintext pod spec.
    AgentTokenSecretName string
    AgentTokenSecretKey  string

    // StagingClaim, when set, is the name of the per-DAG-run RWX PVC mounted at
    // /staging in the task pod for large intermediate data shared across the run
    // (ADR 0022). Empty means no staging volume. StagingSize/StagingStorageClass
    // are used to provision the claim on first use.
    StagingClaim        string
    StagingSize         string
    StagingStorageClass string
    // StagingAccessMode is the PVC access mode (default ReadWriteMany; single-node
    // dev uses ReadWriteOnce). Empty means ReadWriteMany.
    StagingAccessMode string

    // AgentTLSCAConfigMap, when set, is the name of a ConfigMap holding the CA
    // (key ca.crt) the agent uses to verify the control plane's gRPC TLS cert
    // (issue #58). It is mounted into the task pod and selects TLS for the agent.
    AgentTLSCAConfigMap string

    // TaskSecretName, when set, is a Kubernetes Secret mounted read-only into the
    // task pod at TaskSecretMountPath. It carries a credential a task references by
    // path (e.g. a GCP service-account key via the connection's key_path), keeping
    // the key in the cluster's secret store rather than in Dexaflow (ADR 0035).
    TaskSecretName      string
    TaskSecretMountPath string
    // TaskSecretAliasPath, when set and different from TaskSecretMountPath,
    // mounts the same Secret there too. The server sets it to the path the
    // leoflow default used while the mount path is the dexaflow default, so a DAG
    // that reads the old path keeps working (#2155).
    TaskSecretAliasPath string

    // SecretsBackend / SecretsBackendKwargs, when set, are the operator's external
    // secrets backend (ADR 0060): the provider class the in-pod resolver drives and
    // its raw kwargs JSON. Injected as LEOFLOW_SECRETS_BACKEND[_KWARGS] pod env, in
    // the leoflow-owned group (operator-sourced: an author's task env cannot set
    // LEOFLOW_ keys, #828). Empty = no external backend (chain stays vault-only).
    SecretsBackend       string
    SecretsBackendKwargs string
}
```

<a name="RunRef"></a>
## type [RunRef](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L83-L86>)

RunRef names a run in its tenant, as the pod labels carry them.

```go
type RunRef struct {
    Tenant string
    Run    string
}
```

<a name="SkipOutcomeReporter"></a>
## type [SkipOutcomeReporter](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/outcome.go#L62-L64>)

SkipOutcomeReporter settles a task whose code skipped itself \(\#2347\) from its recovered record, guarded like SucceedTaskIfActive. A reporter that is not one leaves such an attempt to the reapers.

```go
type SkipOutcomeReporter interface {
    SkipTaskIfActive(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error)
}
```

<a name="StaleQueuedCandidate"></a>
## type [StaleQueuedCandidate](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L129-L153>)

StaleQueuedCandidate is one task instance in \`queued\` whose dispatch may have been lost, typically because the scheduler crashed mid\-tick between committing the scheduled→queued transition and actually dispatching the TI to an executor. The reaper compares the gap from QueuedAt to "now" against a dispatch\-lost threshold; a non\-zero gap larger than the threshold means the dispatch is presumed gone and the TI is failed with reason \`dispatch\_lost\`. This unblocks the orphan\-run reaper, which keeps stuck runs out of its candidate set as long as any TI looks active \(\#202\).

```go
type StaleQueuedCandidate struct {
    TaskInstanceID string
    DagRunID       string
    // TenantID names the attempt's log stream for a start_expired marker.
    TenantID string
    DagID    string
    TaskID   string
    // TryNumber is the attempt the queued row is on, so a best-effort pod
    // delete after the mark targets exactly that attempt's pod (#474).
    TryNumber int
    // AttemptEpoch is the epoch the row's current execution was dispatched
    // with (ADR 0051 amendment). The mark and the pod teardown are pinned to it
    // as well as to TryNumber, so a row re-placed or re-dispatched between the
    // list and the write is a different attempt and is left alone.
    AttemptEpoch int
    QueuedAt     time.Time
    // WarmWorkerID is the warm pod durably bound to this attempt (ADR 0058
    // N1d-a2), or "" for a dedicated task or a warm attempt not yet acked. When
    // set AND the worker is in the live warm-pod set, the dispatch-lost reaper
    // DEFERS: the warm worker holds this attempt and is merely slow to transition
    // queued->running, so failing it would double-run the task (review finding
    // H3). A warm attempt has no task pod, so the existing pod-presence gate
    // cannot protect it; this warm check is what does.
    WarmWorkerID string
}
```

<a name="StaleQueuedCandidate.Attempt"></a>
### func \(StaleQueuedCandidate\) [Attempt](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L157>)

```go
func (c StaleQueuedCandidate) Attempt() Attempt
```

Attempt is the execution this candidate names, for the presence reads and the pod teardown.

<a name="StaleQueuedCandidate.Cursor"></a>
### func \(StaleQueuedCandidate\) [Cursor](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/reap.go#L189>)

```go
func (c StaleQueuedCandidate) Cursor() ReapCursor
```

Cursor is the candidate's keyset position in the queued list.

<a name="WarmBoundTI"></a>
## type [WarmBoundTI](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/warm.go#L9-L22>)

WarmBoundTI is one \`running\` task instance durably bound to a warm worker \(ADR 0058 N1d\-a2\): WarmWorkerID is the warm pod that acked and is serving this attempt. The failover reaper matches WarmWorkerID against the live warm\-pod set to find attempts a dead warm pod held.

```go
type WarmBoundTI struct {
    TaskInstanceID string
    DagRunID       string
    TaskID         string
    TryNumber      int
    // AttemptEpoch pins the failover mark to the bound execution (ADR 0051
    // amendment).
    AttemptEpoch int
    WarmWorkerID string
    // TenantID and DagID locate the attempt's log stream for the killed marker
    // (#861).
    TenantID string
    DagID    string
}
```

<a name="WarmTarget"></a>
## type [WarmTarget](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/warm.go#L58-L74>)

WarmTarget is one active dag\_version the warm\-pool reconciler keeps warm workers ready for \(model A2, ADR 0058 N1d\-b\). Image is the DAG's image the warm worker runs the agent from.

EffectiveMinIdle is the number of IDLE workers to keep ready for this version: the warm buffer, already resolved through the clamp/fallback/flag gate \(see config.ExecutionSection.EffectiveMinIdle\). It is NOT a total pool size: busy workers do not count against it, so under load the pool grows past min\_idle to keep the idle buffer available.

MaxPoolSize is the TOTAL ceiling of live workers \(idle \+ busy\) the version may hold at once \(config.ExecutionSection.MaxPoolSize\). The reconciler never creates past it, so the pool breathes between EffectiveMinIdle\-idle \+ busy and this cap. The N1a boot validation guarantees max\_pool\_size \>= 1 when warm pools are on and EffectiveMinIdle is clamped to it upstream, so MaxPoolSize \>= EffectiveMinIdle in practice; the reconciler still handles MaxPoolSize \< EffectiveMinIdle defensively by taking the effective ceiling as max\(EffectiveMinIdle, MaxPoolSize\): the idle buffer must always be creatable. TenantID is the tenant that owns this dag\_version, threaded through so the per\-tenant aggregate warm\-pod cap \(M4\) can sum a tenant's promised idle floors and ration its shared budget across versions. It comes from the active run's tenant\_id \(or the DAG's, for a prewarm target\); the reconciler groups targets and live pods by it.

Prewarm marks a target held only because the version is its DAG's current version \(\#1707, ADR 0082\): no active run needs it yet, and its pool is started so the first run finds warm workers. Under a per\-tenant cap its floor shares what the cap leaves and never raises the budget \(boundPrewarm\); otherwise the reconciler treats it like any other target and only logs and meters when a prewarm pool starts.

DagID is the DAG's id, which orders a tenant's prewarm targets when the per\-tenant cap cannot cover all of their floors, so the same DAGs keep their pools from one reconcile to the next.

```go
type WarmTarget struct {
    DagVersionID     string
    DagID            string
    Image            string
    EffectiveMinIdle int
    MaxPoolSize      int
    TenantID         string
    // TenantName is the owning tenant's name, which the per-tenant execution
    // allowlist is keyed by (#2686). Empty when no tenant entry is configured.
    TenantName string
    Prewarm    bool
    // Rationed marks a prewarm target whose floor boundPrewarm lowered to
    // its share of the tenant cap. Its idle workers above the share are not
    // deleted: it only stops creating, and the excess retires with the worker
    // idle TTL, so a share that moves between ticks does not churn pods.
    Rationed bool
}
```

<a name="WarmTargetSource"></a>
## type [WarmTargetSource](<https://github.com/dexadata/dexaflow/blob/main/internal/execution/warm.go#L85-L87>)

WarmTargetSource yields the dag\_versions to keep warm and their effective warm target: the current version of each unpaused DAG that declares min\_idle\_workers, and the versions of active runs that are still current \(ADR 0082\). A version absent from it drains. It is implemented on the storage/scheduler side \(it reads active runs, the DAGs' current versions and their cached specs and applies the operator's clamp/fallback\), and is defined HERE so the executor's reconciler depends on a narrow capability rather than importing the scheduler or storage package \(which would be a dependency cycle: storage already imports executor\).

```go
type WarmTargetSource interface {
    ActiveWarmTargets(ctx context.Context) ([]WarmTarget, error)
}
```

Generated by [gomarkdoc](<https://github.com/princjef/gomarkdoc>)
