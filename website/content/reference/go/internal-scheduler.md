---
title: "internal/scheduler"
linkTitle: "internal/scheduler"
weight: 2
---

```go
import "github.com/dexadata/dexaflow/internal/scheduler"
```

Package scheduler implements the Dexaflow scheduling state machine and loop.

## Index

- [Constants](<#constants>)
- [Variables](<#variables>)
- [func CampaignAndRun\(ctx context.Context, leader Lease, sched \*Scheduler, logger \*slog.Logger\)](<#CampaignAndRun>)
- [func CanTransition\(from, to domain.TaskState\) bool](<#CanTransition>)
- [func CanTransitionDagRun\(from, to domain.DagRunState\) bool](<#CanTransitionDagRun>)
- [func DagRunTransitions\(\) \[\]\[2\]domain.DagRunState](<#DagRunTransitions>)
- [func FinalizeRun\(run RunState\) \(domain.DagRunState, bool\)](<#FinalizeRun>)
- [func InfraReplaceMaxDelay\(\) time.Duration](<#InfraReplaceMaxDelay>)
- [func PlannerTransitions\(\) \[\]\[2\]domain.TaskState](<#PlannerTransitions>)
- [func PoolKey\(tenant, pool string\) string](<#PoolKey>)
- [func RetryDelay\(run RunState, taskID string\) time.Duration](<#RetryDelay>)
- [func TaskTransitions\(\) \[\]\[2\]domain.TaskState](<#TaskTransitions>)
- [func TriggeredRunID\(sourceRunID, taskID string\) string](<#TriggeredRunID>)
- [type Alerter](<#Alerter>)
- [type AsyncDispatchFailures](<#AsyncDispatchFailures>)
  - [func NewAsyncDispatchFailures\(store AsyncDispatchStore, logger \*slog.Logger\) \*AsyncDispatchFailures](<#NewAsyncDispatchFailures>)
  - [func \(a \*AsyncDispatchFailures\) HandleDispatchFailure\(ctx context.Context, runID, taskID string, disp execution.Disposition, cause error\) error](<#AsyncDispatchFailures.HandleDispatchFailure>)
  - [func \(a \*AsyncDispatchFailures\) MarkTaskDispatchFailed\(ctx context.Context, runID, taskID, reason string\) error](<#AsyncDispatchFailures.MarkTaskDispatchFailed>)
  - [func \(a \*AsyncDispatchFailures\) SetBackpressureSignal\(sig \*BackpressureSignal\)](<#AsyncDispatchFailures.SetBackpressureSignal>)
- [type AsyncDispatchStore](<#AsyncDispatchStore>)
- [type BackpressureSignal](<#BackpressureSignal>)
  - [func \(b \*BackpressureSignal\) Mark\(at time.Time\)](<#BackpressureSignal.Mark>)
- [type CallbackGate](<#CallbackGate>)
- [type ChangeRequest](<#ChangeRequest>)
- [type ChangeSet](<#ChangeSet>)
- [type ClaimedRun](<#ClaimedRun>)
- [type DagCallbackAttempt](<#DagCallbackAttempt>)
- [type DagCallbackStore](<#DagCallbackStore>)
- [type Dispatcher](<#Dispatcher>)
- [type ExternalTarget](<#ExternalTarget>)
- [type ExternalWaitPoll](<#ExternalWaitPoll>)
- [type ExternalWaitStore](<#ExternalWaitStore>)
- [type ExternalWaiter](<#ExternalWaiter>)
- [type IncrementalMode](<#IncrementalMode>)
- [type Lease](<#Lease>)
- [type LeaseTerms](<#LeaseTerms>)
- [type LineageEmitter](<#LineageEmitter>)
- [type PastRun](<#PastRun>)
- [type PlannedTransition](<#PlannedTransition>)
  - [func PlanRun\(run RunState\) \[\]PlannedTransition](<#PlanRun>)
- [type PoolReservation](<#PoolReservation>)
- [type PoolWait](<#PoolWait>)
- [type Recorder](<#Recorder>)
- [type RunSettle](<#RunSettle>)
- [type RunState](<#RunState>)
- [type RunTriggerer](<#RunTriggerer>)
- [type ScheduledDAG](<#ScheduledDAG>)
- [type Scheduler](<#Scheduler>)
  - [func NewScheduler\(store Store, logger \*slog.Logger, interval time.Duration\) \*Scheduler](<#NewScheduler>)
  - [func \(s \*Scheduler\) Backpressure\(\) \*BackpressureSignal](<#Scheduler.Backpressure>)
  - [func \(s \*Scheduler\) ClearSteppingDown\(\)](<#Scheduler.ClearSteppingDown>)
  - [func \(s \*Scheduler\) ConfineUndefinedPools\(\)](<#Scheduler.ConfineUndefinedPools>)
  - [func \(s \*Scheduler\) DatabaseFailover\(\)](<#Scheduler.DatabaseFailover>)
  - [func \(s \*Scheduler\) EnableEagerPromotion\(\)](<#Scheduler.EnableEagerPromotion>)
  - [func \(s \*Scheduler\) EnablePools\(\)](<#Scheduler.EnablePools>)
  - [func \(s \*Scheduler\) FencedLeading\(\) bool](<#Scheduler.FencedLeading>)
  - [func \(s \*Scheduler\) Heartbeat\(\) \(bool, time.Time\)](<#Scheduler.Heartbeat>)
  - [func \(s \*Scheduler\) IncrementalTick\(\) IncrementalMode](<#Scheduler.IncrementalTick>)
  - [func \(s \*Scheduler\) IsLeading\(\) bool](<#Scheduler.IsLeading>)
  - [func \(s \*Scheduler\) LeaderSince\(\) time.Time](<#Scheduler.LeaderSince>)
  - [func \(s \*Scheduler\) LeaderTerm\(\) int64](<#Scheduler.LeaderTerm>)
  - [func \(s \*Scheduler\) MarkSteppingDown\(reason string\)](<#Scheduler.MarkSteppingDown>)
  - [func \(s \*Scheduler\) OnDatabaseFailover\(fn func\(\)\)](<#Scheduler.OnDatabaseFailover>)
  - [func \(s \*Scheduler\) RecordReacquireSince\(stepDownAt time.Time\)](<#Scheduler.RecordReacquireSince>)
  - [func \(s \*Scheduler\) ResyncInterval\(\) time.Duration](<#Scheduler.ResyncInterval>)
  - [func \(s \*Scheduler\) Run\(ctx context.Context\) error](<#Scheduler.Run>)
  - [func \(s \*Scheduler\) SetAlertConcurrency\(n int\)](<#Scheduler.SetAlertConcurrency>)
  - [func \(s \*Scheduler\) SetAlerter\(a Alerter\)](<#Scheduler.SetAlerter>)
  - [func \(s \*Scheduler\) SetDagCallbacks\(store DagCallbackStore, gate CallbackGate\)](<#Scheduler.SetDagCallbacks>)
  - [func \(s \*Scheduler\) SetDispatchTenantLimit\(n int\)](<#Scheduler.SetDispatchTenantLimit>)
  - [func \(s \*Scheduler\) SetDispatchTickBudget\(d time.Duration\)](<#Scheduler.SetDispatchTickBudget>)
  - [func \(s \*Scheduler\) SetDispatcher\(d Dispatcher\)](<#Scheduler.SetDispatcher>)
  - [func \(s \*Scheduler\) SetIncrementalTick\(mode IncrementalMode, source ViewSource\)](<#Scheduler.SetIncrementalTick>)
  - [func \(s \*Scheduler\) SetLeading\(on bool\)](<#Scheduler.SetLeading>)
  - [func \(s \*Scheduler\) SetLeaseTerms\(t LeaseTerms\)](<#Scheduler.SetLeaseTerms>)
  - [func \(s \*Scheduler\) SetLineageEmitter\(e LineageEmitter\)](<#Scheduler.SetLineageEmitter>)
  - [func \(s \*Scheduler\) SetPlanTenantLimit\(n int\)](<#Scheduler.SetPlanTenantLimit>)
  - [func \(s \*Scheduler\) SetPoolStarvationThreshold\(d time.Duration\)](<#Scheduler.SetPoolStarvationThreshold>)
  - [func \(s \*Scheduler\) SetRecorder\(r Recorder\)](<#Scheduler.SetRecorder>)
  - [func \(s \*Scheduler\) SetResyncInterval\(d time.Duration\)](<#Scheduler.SetResyncInterval>)
  - [func \(s \*Scheduler\) SetRunTriggerer\(t RunTriggerer\)](<#Scheduler.SetRunTriggerer>)
  - [func \(s \*Scheduler\) SetStepTimeout\(d time.Duration\)](<#Scheduler.SetStepTimeout>)
  - [func \(s \*Scheduler\) StalledFor\(limit time.Duration\) \(bool, time.Time\)](<#Scheduler.StalledFor>)
  - [func \(s \*Scheduler\) Step\(ctx context.Context\) error](<#Scheduler.Step>)
  - [func \(s \*Scheduler\) SteppingDown\(\) bool](<#Scheduler.SteppingDown>)
  - [func \(s \*Scheduler\) TermCurrent\(ctx context.Context\) bool](<#Scheduler.TermCurrent>)
  - [func \(s \*Scheduler\) Wake\(\)](<#Scheduler.Wake>)
- [type Store](<#Store>)
- [type TaskGraph](<#TaskGraph>)
  - [func NewTaskGraph\(tasks \[\]domain.TaskSpec\) \*TaskGraph](<#NewTaskGraph>)
  - [func \(g \*TaskGraph\) Lookup\(taskID string\) \(int, bool\)](<#TaskGraph.Lookup>)
- [type TenantStopper](<#TenantStopper>)
- [type TenantTickRecorder](<#TenantTickRecorder>)
- [type TimeWaitStore](<#TimeWaitStore>)
- [type TriggerDecision](<#TriggerDecision>)
  - [func EvaluateTriggerRule\(rule domain.TriggerRule, upstreams \[\]domain.TaskState\) TriggerDecision](<#EvaluateTriggerRule>)
- [type TriggerOutcome](<#TriggerOutcome>)
- [type TriggerRequest](<#TriggerRequest>)
- [type TriggerResult](<#TriggerResult>)
- [type ViewDriftRecorder](<#ViewDriftRecorder>)
- [type ViewSource](<#ViewSource>)


## Constants

<a name="CallbackInvariantEvery"></a>CallbackInvariantEvery is how often the dispatch step checks that every claimed run has its callback attempt \(ADR 0113, section 2\).

```go
const CallbackInvariantEvery = 5 * time.Minute
```

<a name="DefaultDispatchTickBudget"></a>DefaultDispatchTickBudget is the default for scheduler.dispatch.tick\_budget: the wall time one tick may spend dispatching before it stops and leaves the rest for the next tick \(\#1596\). Well below the 30 s step timeout, so a tick that dispatches a wide fan\-out under the Kubernetes client's rate limit still reaches every other run and finishes in seconds; long enough that a healthy tick, which dispatches in milliseconds, never meets it.

```go
const DefaultDispatchTickBudget = 5 * time.Second
```

<a name="DefaultResyncInterval"></a>DefaultResyncInterval is the default of scheduler.resync\_interval: how often a leader in incremental\_tick on compares its kept view with a fresh read of every active run \(ADR 0115 section 3\).

```go
const DefaultResyncInterval = time.Minute
```

<a name="InfraConfirmMaxWait"></a>InfraConfirmMaxWait is the liveness valve of the infra confirmation gate \(ADR 0052 amendment, part 2\): how long after a provisional infra mark's ended\_at the planner keeps the task active waiting for the pod reconciler to confirm the mark or settle a durable SUCCESS over it. Past it the planner acts on the guess as before. It must exceed a stopped task pod's termination grace plus two maintenance intervals \(the reconciler needs the container to exit and then one sweep\), and stay below the orphan\-run threshold; both orderings are rungs of the boot\-time resilience ladder. The store reads it too, to guard the re\-place rail.

```go
const InfraConfirmMaxWait = 2 * time.Minute
```

<a name="MaxRetryDelay"></a>MaxRetryDelay is the ceiling of a backoff delay whatever the multiplier and the try, Airflow's \[core\] max\_task\_retry\_delay default \(one day\).

```go
const MaxRetryDelay = 24 * time.Hour
```

## Variables

<a name="ErrLeaseSuperseded"></a>ErrLeaseSuperseded is what a Lease check returns when another replica took a newer lease term \(ADR 0106\): this replica no longer leads, whatever its own session says, and steps down at once.

```go
var ErrLeaseSuperseded = errors.New("scheduler lease superseded by a newer term")
```

<a name="ErrViewNotReady"></a>ErrViewNotReady is what a ViewSource's Load answers while the change feed cannot be trusted yet: its switch is set, but a transaction that read it as off may still be running. The tick then reads every active run, as the full tick does, and the next tick tries the load again, so a long transaction delays the incremental tick but never scheduling.

```go
var ErrViewNotReady = errors.New("the change feed is not ready yet")
```

<a name="CampaignAndRun"></a>
## func [CampaignAndRun](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leadership.go#L68>)

```go
func CampaignAndRun(ctx context.Context, leader Lease, sched *Scheduler, logger *slog.Logger)
```

CampaignAndRun acquires scheduler leadership \(polling every leaderCheckInterval\) and runs the loop only while leader, so a single replica schedules at a time \(ADR 0009\). If leadership is lost mid\-run \(the advisory lock dropped because the connection blipped, was idle\-reaped, or recycled\), it steps down and re\-campaigns rather than scheduling alongside the new leader. It returns when ctx is done.

<a name="CanTransition"></a>
## func [CanTransition](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/state_machine.go#L111>)

```go
func CanTransition(from, to domain.TaskState) bool
```

CanTransition reports whether a task instance may move from one state to another under the Dexaflow state machine.

<a name="CanTransitionDagRun"></a>
## func [CanTransitionDagRun](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/state_machine.go#L116>)

```go
func CanTransitionDagRun(from, to domain.DagRunState) bool
```

CanTransitionDagRun reports whether a dag run may move from one state to another.

<a name="DagRunTransitions"></a>
## func [DagRunTransitions](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/state_machine.go#L329>)

```go
func DagRunTransitions() [][2]domain.DagRunState
```

DagRunTransitions lists every legal dag run state transition as \(from, to\) pairs, sorted.

<a name="FinalizeRun"></a>
## func [FinalizeRun](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/plan.go#L587>)

```go
func FinalizeRun(run RunState) (domain.DagRunState, bool)
```

FinalizeRun reports the terminal dag\-run state once every task is terminal. A failed task that still has retry budget \(or an infra re\-place budget\) counts as non\-terminal, so the run keeps running until it resolves. The boolean is false while any task is still non\-terminal.

The state follows the leaf tasks, those no other task depends on, as Airflow 3 decides it \(dagrun.py, \_tis\_for\_dagrun\_state; \#3097\): a leaf that failed or is upstream\_failed fails the run, and otherwise the run succeeded, even when a task in the middle failed and a leaf with all\_done, one\_failed or a join rule ran past it. A removed leaf is not counted. Before 0.7.0 any failed or upstream\_failed task failed the run \(ADR 0064 named the difference\).

<a name="InfraReplaceMaxDelay"></a>
## func [InfraReplaceMaxDelay](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/dispatch_backoff.go#L76>)

```go
func InfraReplaceMaxDelay() time.Duration
```

InfraReplaceMaxDelay is the longest the planner may park an infra\-failed task before re\-placing it: the backoff before the last permitted re\-place \(attempt infraMaxAttempts\) plus the full de\-synchronizing jitter window. It is the upper bound on how long a run whose only live task is infra\-parked shows no activity, so the executor's orphan\-run threshold must sit above it or the orphan reaper fails a run that is still recovering. The two values live in packages that depend in one direction only \(the scheduler imports the executor\), so this is exported for the server to hand to the executor's boot\-time resilience ladder rather than read from there.

<a name="PlannerTransitions"></a>
## func [PlannerTransitions](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/state_machine.go#L317>)

```go
func PlannerTransitions() [][2]domain.TaskState
```

PlannerTransitions lists the task state transitions the planner can ask for, as \(from, to\) pairs, sorted.

<a name="PoolKey"></a>
## func [PoolKey](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/plan.go#L204>)

```go
func PoolKey(tenant, pool string) string
```

PoolKey composes the cross\-DAG admission\-budget key for a \(tenant, pool\) pair. Pools are tenant\-scoped, so a pool name is only meaningful within its tenant; the key namespaces the pool budget and occupancy maps by tenant. The NUL separator cannot occur in a tenant UUID or an Airflow pool name, so the join is unambiguous. The scheduler store builds its budget map with the same key.

<a name="RetryDelay"></a>
## func [RetryDelay](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/plan.go#L408>)

```go
func RetryDelay(run RunState, taskID string) time.Duration
```

RetryDelay is how long a task waits in up\_for\_retry after its failed try, computed as Airflow 3 does \(TaskInstance.next\_retry\_datetime, \#2454\).

Without a backoff multiplier \(0, 1 or unset\) it is retry\_delay\_seconds. With one, the floor is retry\_delay times multiplier to the power of the failed try minus one, at least one second; the delay is that floor plus a deterministic jitter below it, so tasks that failed together do not all come back in the same tick. It is capped by MaxRetryDelay, then by the task's max\_retry\_delay. As in Airflow, max\_retry\_delay applies only with a multiplier.

<a name="TaskTransitions"></a>
## func [TaskTransitions](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/state_machine.go#L323>)

```go
func TaskTransitions() [][2]domain.TaskState
```

TaskTransitions lists every legal task state transition as \(from, to\) pairs, sorted, for tests that check the storage queries against the table.

<a name="TriggeredRunID"></a>
## func [TriggeredRunID](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/trigger_dag_run.go#L96>)

```go
func TriggeredRunID(sourceRunID, taskID string) string
```

TriggeredRunID is the run id a trigger\_dag\_run task creates when it names none: derived from the source run's key and the task, so every retry and every leader finds the same run, and short whatever the ids' lengths.

<a name="Alerter"></a>
## type [Alerter](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L690-L695>)

Alerter dispatches a DAG's on\-failure alert rules for a run that finalized in the failed state. Implementations resolve each rule's managed connection to an endpoint and send \(Slack/webhook\). The scheduler calls it from a detached goroutine, so an implementation may block on network I/O without stalling the tick; it MUST treat every send as best\-effort, a delivery failure is logged, never propagated, so alerting can never fail a run.

```go
type Alerter interface {
    // AlertRunFailed sends every on_failure rule and reports whether all of them
    // were delivered. The caller stamps delivery only on true, so a failed send
    // stays retryable instead of being marked and lost.
    AlertRunFailed(ctx context.Context, run RunState) bool
}
```

<a name="AsyncDispatchFailures"></a>
## type [AsyncDispatchFailures](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/async_dispatch.go#L43-L50>)

AsyncDispatchFailures handles a dispatch that failed inside a buffered dispatch worker exactly as handleDispatchFailure handles a synchronous one: cluster backpressure \(a quota 403, a 429\) is re\-offered without spending the dispatch budget, an unavailable Kubernetes API \(a 503, a 504, a 500, a connection refused or reset, the client deadline\) is re\-offered without spending it until dispatchUnavailableWindow passes \(ADR 0093\), any other error \(a rejection\) is re\-offered with a counted attempt and a growing backoff, and the task fails as dispatch\_failed only once dispatchMaxAttempts is spent. It is the dispatch.FailureSink the buffered dispatcher reports to.

```go
type AsyncDispatchFailures struct {
    // contains filtered or unexported fields
}
```

<a name="NewAsyncDispatchFailures"></a>
### func [NewAsyncDispatchFailures](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/async_dispatch.go#L59>)

```go
func NewAsyncDispatchFailures(store AsyncDispatchStore, logger *slog.Logger) *AsyncDispatchFailures
```

NewAsyncDispatchFailures builds the handler over store.

<a name="AsyncDispatchFailures.HandleDispatchFailure"></a>
### func \(\*AsyncDispatchFailures\) [HandleDispatchFailure](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/async_dispatch.go#L75>)

```go
func (a *AsyncDispatchFailures) HandleDispatchFailure(ctx context.Context, runID, taskID string, disp execution.Disposition, cause error) error
```

HandleDispatchFailure re\-offers or fails a task whose buffered dispatch failed with the given disposition. A task that is no longer scheduled or queued \(the agent reported, an operator acted\) is left alone.

<a name="AsyncDispatchFailures.MarkTaskDispatchFailed"></a>
### func \(\*AsyncDispatchFailures\) [MarkTaskDispatchFailed](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/async_dispatch.go#L68>)

```go
func (a *AsyncDispatchFailures) MarkTaskDispatchFailed(ctx context.Context, runID, taskID, reason string) error
```

MarkTaskDispatchFailed fails the task outright; the buffered dispatcher uses it for a failure that is not a dispatch error \(a worker panic\).

<a name="AsyncDispatchFailures.SetBackpressureSignal"></a>
### func \(\*AsyncDispatchFailures\) [SetBackpressureSignal](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/async_dispatch.go#L54>)

```go
func (a *AsyncDispatchFailures) SetBackpressureSignal(sig *BackpressureSignal)
```

SetBackpressureSignal makes cluster backpressure met by a buffered dispatch mark sig, normally the scheduler's \(Scheduler.Backpressure\).

<a name="AsyncDispatchStore"></a>
## type [AsyncDispatchStore](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/async_dispatch.go#L15-L31>)

AsyncDispatchStore is what AsyncDispatchFailures needs from storage.

```go
type AsyncDispatchStore interface {
    // DispatchAttempts returns the task's consecutive dispatch failures while it
    // is still scheduled or queued; active is false once it has moved on.
    DispatchAttempts(ctx context.Context, runID, taskID string) (attempts int, active bool, err error)
    // RequeueDispatch moves a scheduled or queued task back to scheduled, held
    // until nextAt, adding one dispatch attempt when countAttempt, and clearing
    // the start of an outage window (ADR 0093) when clearUnavailable.
    RequeueDispatch(ctx context.Context, runID, taskID string, countAttempt, clearUnavailable bool, nextAt time.Time) (bool, error)
    MarkTaskDispatchFailed(ctx context.Context, runID, taskID, reason string) error
    // FailDispatchRefused fails a refused task and spends its retry budget, as
    // on the sync path.
    FailDispatchRefused(ctx context.Context, runID, taskID, reason string) error
    // RecordDispatchUnavailable re-offers a task whose pod create met an
    // unavailable Kubernetes API without counting an attempt, as on the sync
    // path (ADR 0093).
    RecordDispatchUnavailable(ctx context.Context, runID, taskID string, now time.Time, minDelay, maxDelay time.Duration) (since, nextAt time.Time, applied bool, err error)
}
```

<a name="BackpressureSignal"></a>
## type [BackpressureSignal](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/tenant_backpressure.go#L20-L22>)

BackpressureSignal records when a task pod create last met cluster backpressure. The scheduler's synchronous dispatch and the buffered dispatch workers both mark it, and the tick reads it, so it is safe for concurrent use. A nil signal records nothing.

```go
type BackpressureSignal struct {
    // contains filtered or unexported fields
}
```

<a name="BackpressureSignal.Mark"></a>
### func \(\*BackpressureSignal\) [Mark](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/tenant_backpressure.go#L25>)

```go
func (b *BackpressureSignal) Mark(at time.Time)
```

Mark records cluster backpressure at at.

<a name="CallbackGate"></a>
## type [CallbackGate](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/dag_callbacks.go#L81-L83>)

CallbackGate reports whether every control plane replica seen recently handles callback attempts \(ADR 0113, section 6\). Until it does, runs settle with no callback.

```go
type CallbackGate interface {
    CallbacksEnabled(ctx context.Context) (bool, error)
}
```

<a name="ChangeRequest"></a>
## type [ChangeRequest](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/view_source.go#L47-L58>)

ChangeRequest is what a tick asks of ViewSource.Changes besides the feed.

```go
type ChangeRequest struct {
    // Reload lists runs to read again whatever the feed says: the runs whose
    // planning reads their previous run (depends_on_past), which the view
    // does not hold.
    Reload []string
    // Full also returns every active run, in the store's order, read in the
    // same snapshot: the full tick of shadow mode.
    Full bool
    // Resync, when set, is called with every active run, a page at a time,
    // read in the same snapshot: the resync of ADR 0115 section 3.
    Resync func(page []RunState) error
}
```

<a name="ChangeSet"></a>
## type [ChangeSet](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/view_source.go#L61-L76>)

ChangeSet is what ViewSource.Changes found.

```go
type ChangeSet struct {
    // Reload reports that the changes cannot be trusted to be complete (the
    // switch had lapsed, or a failover moved the transaction counter back or
    // changed the server): the caller loads its full view again.
    Reload bool
    // Runs are the active runs the feed named or the request asked for, in
    // the store's order.
    Runs []RunState
    // Gone lists the runs the feed named, or the request asked for, that are
    // no longer active (finished, deleted).
    Gone []string
    // PoolsChanged reports that a pool's slots changed.
    PoolsChanged bool
    // Full is every active run, when the request asked for it.
    Full []RunState
}
```

<a name="ClaimedRun"></a>
## type [ClaimedRun](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/dag_callbacks.go#L53-L56>)

ClaimedRun is a settled run whose callback is claimed, by its id and tenant.

```go
type ClaimedRun struct {
    RunID    string
    TenantID string
}
```

<a name="DagCallbackAttempt"></a>
## type [DagCallbackAttempt](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/dag_callbacks.go#L29-L50>)

DagCallbackAttempt is a callback attempt that waits to start \(ADR 0113\): a row of the dispatch page, which the settled\-run dispatch step dispatches, or of the deadline sweep, which it fails.

```go
type DagCallbackAttempt struct {
    RunID        string
    TenantID     string
    DagID        string
    DagVersionID string
    State        domain.TaskState
    TryNumber    int
    // DispatchAttempts and NextDispatchAt back a failed dispatch off as for a
    // task (ADR 0031 Amendment A).
    DispatchAttempts int
    NextDispatchAt   *time.Time
    // ClaimedAt is when the settle claimed the callback, zero when the run
    // has no claim time; StartWithin is the DAG's callbacks.start_within.
    ClaimedAt   time.Time
    StartWithin time.Duration
    // Suspension is the tenant's suspension mode, empty when it is not
    // suspended. The dispatch page holds no suspended tenant's callback; the
    // step still holds one it is handed.
    Suspension domain.SuspensionMode
    // Task is the synthetic spec the dispatcher launches (DAGSpec.CallbackTask).
    Task domain.TaskSpec
}
```

<a name="DagCallbackStore"></a>
## type [DagCallbackStore](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/dag_callbacks.go#L61-L76>)

DagCallbackStore is what the scheduler reads and writes for callback attempts. internal/storage implements it. Each read is bounded and judges time by the database's clock.

```go
type DagCallbackStore interface {
    // DispatchableDagCallbacks lists up to limit callback attempts that can
    // start now: scheduled, of a tenant that is not suspended, past their
    // dispatch backoff, oldest claim first.
    DispatchableDagCallbacks(ctx context.Context, limit int) ([]DagCallbackAttempt, error)
    // DagCallbacksPastStartDeadline lists up to limit callback attempts in
    // none, scheduled or queued that waited past their start deadline since
    // their claim. A run with no claim time is never listed.
    DagCallbacksPastStartDeadline(ctx context.Context, limit int) ([]DagCallbackAttempt, error)
    // FailDagCallbackNotStarted fails cb with reason when it is still waiting
    // on the try the caller read, and reports whether it did.
    FailDagCallbackNotStarted(ctx context.Context, cb DagCallbackAttempt, reason string) (bool, error)
    // ClaimedRunsWithoutCallback lists up to limit recently settled runs whose
    // callback is claimed and that have no live callback attempt.
    ClaimedRunsWithoutCallback(ctx context.Context, limit int) ([]ClaimedRun, error)
}
```

<a name="Dispatcher"></a>
## type [Dispatcher](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L413-L415>)

Dispatcher launches a task instance for execution. The scheduler dispatches a task as it becomes queued; the concrete implementation builds the executor request and routes it to the right executor.

```go
type Dispatcher interface {
    Dispatch(ctx context.Context, runID, dagID, dagVersionID string, task domain.TaskSpec) (execution.Disposition, error)
}
```

<a name="ExternalTarget"></a>
## type [ExternalTarget](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/external_wait.go#L70-L89>)

ExternalTarget is what the store found for one waiter.

```go
type ExternalTarget struct {
    // AttemptEpoch is the waiter's attempt epoch as read, the fence of the
    // write that follows.
    AttemptEpoch int32
    // ExistenceChecked reports that this read checked check_existence: only
    // the first look of a wait does.
    ExistenceChecked bool
    // WaitingSince is when the waiter first deferred; nil when unknown.
    WaitingSince *time.Time
    // DagExists reports that the target DAG exists, and is active, in the
    // waiter's tenant.
    DagExists bool
    // RunFound reports a target run; RunState and TaskStates are its states.
    RunFound   bool
    RunState   domain.DagRunState
    TaskStates map[string]domain.TaskState
    // CurrentTaskIDs are the task ids of the target DAG's current version,
    // read only when the waiter checks existence.
    CurrentTaskIDs []string
}
```

<a name="ExternalWaitPoll"></a>
## type [ExternalWaitPoll](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/external_wait.go#L32-L37>)

ExternalWaitPoll is one deferred wait to look at again at Next.

```go
type ExternalWaitPoll struct {
    RunID  string
    TaskID string
    Epoch  int32
    Next   time.Time
}
```

<a name="ExternalWaitStore"></a>
## type [ExternalWaitStore](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/external_wait.go#L15-L29>)

ExternalWaitStore is the store side of external\_wait tasks \(ADR 0103, \#2342\). A store without it never defers such a task, so it stays in none.

```go
type ExternalWaitStore interface {
    // DeferExternalWaits moves the listed none tasks of a run to deferred and
    // returns the ids that moved.
    DeferExternalWaits(ctx context.Context, runID string, taskIDs []string) ([]string, error)
    // ExternalWaitTargets reads, in one round trip, what each waiter looks
    // at. The result is indexed like waiters.
    ExternalWaitTargets(ctx context.Context, waiters []ExternalWaiter) ([]ExternalTarget, error)
    // PollExternalWaits sets, in one write, when each deferred wait is looked
    // at next. A wait whose attempt epoch moved is left alone.
    PollExternalWaits(ctx context.Context, polls []ExternalWaitPoll) error
    // SettleExternalWait ends a deferred wait of attempt epoch in state to.
    // final spends the retry budget, for a verdict no retry can change (a
    // timeout). It reports false when a clear or a mark came first.
    SettleExternalWait(ctx context.Context, runID, taskID string, epoch int32, to domain.TaskState, reason string, final bool) (bool, error)
}
```

<a name="ExternalWaiter"></a>
## type [ExternalWaiter](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/external_wait.go#L48-L67>)

ExternalWaiter is one deferred external\_wait task and the run it targets.

```go
type ExternalWaiter struct {
    RunID    string
    TaskID   string
    TenantID string
    // OwnDagID is the DAG of the waiting run, the label of its metrics.
    OwnDagID string
    // DagID and LogicalDate name the target run (ADR 0103 item 2).
    DagID       string
    LogicalDate time.Time
    // TaskIDs are the target tasks; empty means the whole run.
    TaskIDs []string
    // CheckExistence asks for the target DAG's current task ids.
    CheckExistence bool
    // Woken marks a waiter due only because the snapshot shows its target
    // settled; one the store finds not met is not re-polled, so its own
    // poke_interval schedule stands.
    Woken bool
    // contains filtered or unexported fields
}
```

<a name="IncrementalMode"></a>
## type [IncrementalMode](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/view_source.go#L9>)

IncrementalMode is scheduler.incremental\_tick \(ADR 0115 section 4\).

```go
type IncrementalMode string
```

<a name="IncrementalOff"></a>Modes of the incremental tick.

```go
const (
    // IncrementalOff reads every active run each tick, as before.
    IncrementalOff IncrementalMode = "off"
    // IncrementalShadow keeps the view and computes the incremental plan next
    // to the full tick, compares the two and applies the full one.
    IncrementalShadow IncrementalMode = "shadow"
    // IncrementalOn plans from the kept view and the change feed.
    IncrementalOn IncrementalMode = "on"
)
```

<a name="Lease"></a>
## type [Lease](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leadership.go#L28-L34>)

Lease is the leadership the scheduler campaigns for: the advisory lock of ADR 0009, taken and checked on a session of its own. internal/storage implements it \(SchedulerLease\) and internal/serverapp wires it, so the decision layer holds no database pool \(\#2329\).

```go
type Lease interface {

    // Release gives up leadership, so a follower can take it at once instead
    // of after the session drops.
    Release(ctx context.Context) error
    // contains filtered or unexported methods
}
```

<a name="LeaseTerms"></a>
## type [LeaseTerms](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/lease_fence.go#L13-L18>)

LeaseTerms is the term side of the leadership lease \(ADR 0106\): the term this replica took at its latest acquisition, and whether it is still the lease's current one. internal/storage implements it with the Lease.

```go
type LeaseTerms interface {
    // Term is the term of this replica's latest leadership, 0 before any.
    Term() int64
    // Current reads whether that term is still the lease's.
    Current(ctx context.Context) (bool, error)
}
```

<a name="LineageEmitter"></a>
## type [LineageEmitter](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/lineage.go#L13-L19>)

LineageEmitter receives the runs the scheduler starts and settles, to emit them as OpenLineage events \(ADR 0059\). Both calls must return at once: the emitter queues the event and sends it off the tick, and a full queue drops it. Nil \(the default\) emits nothing.

```go
type LineageEmitter interface {
    // RunStarted is a queued run the scheduler just moved to running.
    RunStarted(run RunState, at time.Time)
    // RunEnded is a run the scheduler just settled in state, with the final
    // state of each of its tasks in run.States.
    RunEnded(run RunState, state domain.DagRunState, at time.Time)
}
```

<a name="PastRun"></a>
## type [PastRun](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/depends_on_past.go#L10-L24>)

PastRun is what depends\_on\_past reads of the previous run of a DAG \(\#2350\), as Airflow's PrevDagrunDep does. The previous run is the run of the same DAG with the latest earlier logical date; with catchup on, manual runs are passed over. The store loads it only for a run with a task that waits on its past and is still in none.

```go
type PastRun struct {
    // States holds the state of each task instance of the previous run. A
    // task with no instance there (added in a later version, or the run
    // never materialized) is absent.
    States map[string]domain.TaskState
    // Earlier marks a task absent from States that has an instance in some
    // run with an earlier logical date. ignore_first_depends_on_past starts
    // the task only when it has none.
    Earlier map[string]bool
    // Queued reports that the previous run is still queued. Dexaflow creates
    // a run's task instances when it starts, where Airflow creates them with
    // the run, so a task absent from a queued run waits as it would on an
    // instance in none.
    Queued bool
}
```

<a name="PlannedTransition"></a>
## type [PlannedTransition](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/plan.go#L13-L20>)

PlannedTransition is a decided state change for a task instance within a run.

```go
type PlannedTransition struct {
    TaskID string
    To     domain.TaskState
    // Decision is set on the success of a task the scheduler settles itself
    // with a branch decision, a latest_only (#2348) or time_branch (#2349)
    // task. The decision is written with the success in one guarded write.
    Decision *domain.BranchDecision
}
```

<a name="PlanRun"></a>
### func [PlanRun](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/plan.go#L32>)

```go
func PlanRun(run RunState) []PlannedTransition
```

PlanRun computes the task transitions for one dag run. It first handles retries: a failed task with retry budget moves to up\_for\_retry, and an up\_for\_retry task resets \(none, try\_number\+1\), then plans the rest off the resulting effective states: none \-\> scheduled \(or skipped / upstream\_failed per the trigger rule\) and scheduled \-\> queued. A failed task that can still recover: app\-retriable, or infra\-failed with re\-place budget left \(even while parked in its re\-place backoff\): is treated as still active, so downstream tasks wait rather than seeing a failure; a downstream is condemned to upstream\_failed only once its upstream is terminally failed. The result is deterministic: identical inputs yield identical output.

<a name="PoolReservation"></a>
## type [PoolReservation](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/plan.go#L165-L168>)

PoolReservation names the task a pool is reserved for \(ADR 0066 §4\).

```go
type PoolReservation struct {
    RunID  string
    TaskID string
}
```

<a name="PoolWait"></a>
## type [PoolWait](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/plan.go#L41-L45>)

PoolWait is a scheduled task of more than one slot held only by its pool this tick: it passed its dispatch backoff and its DAG's max\_active\_tasks, and did not fit the pool's free slots \(ADR 0066 §4\). The scheduler tracks how long each has waited to decide when a pool is reserved.

```go
type PoolWait struct {
    TaskID string
    Pool   string // budget key, PoolKey(tenant, pool)
    Slots  int
}
```

<a name="Recorder"></a>
## type [Recorder](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L379-L408>)

Recorder records scheduler metrics. observability.Metrics implements it.

```go
type Recorder interface {
    RecordSchedulerDecision(decisionType string)
    RecordTaskTransition(from, to, dagID string)
    // RecordUndispatchable counts tasks queued with no executor to launch them.
    RecordUndispatchable(reason string)
    // RecordSchedulerStepDown counts a leader step-down by reason, the rate
    // of this counter is the operator-facing SLI for leader-churn (#311). A
    // nil Recorder is tolerated by the scheduler so tests need not stub it.
    RecordSchedulerStepDown(reason string)
    // ObserveSchedulerReacquire records the wall-clock duration of a step-down
    // → re-acquire cycle (#311). Operators alert on P99 to spot churn that
    // starts to delay scheduling latency.
    ObserveSchedulerReacquire(d time.Duration)
    // RecordAlert counts one on-failure alert outcome by dag, channel type, and
    // result. The scheduler records result="dropped" when its dispatch semaphore
    // is saturated (#435); the dispatcher records "sent"/"failed" for deliveries.
    RecordAlert(dagID, channelType, result string)
    // ObserveSchedulerLoop records the wall time of one leader tick, whether
    // its step succeeded or not (#1186).
    ObserveSchedulerLoop(d time.Duration)
    // RecordTaskRetry counts one retry released for a task (#1186).
    RecordTaskRetry(dagID, taskID string)
    // RecordSchedulerWokenTick counts a tick started early by Wake
    // (scheduler.eager_promotion) instead of by the loop interval.
    RecordSchedulerWokenTick()
    // ObserveScheduleDelay records how late a scheduled run was created: the
    // time from its slot to its creation, for the latest slot a tick created
    // for a DAG (#2175).
    ObserveScheduleDelay(d time.Duration)
}
```

<a name="RunSettle"></a>
## type [RunSettle](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/dag_callbacks.go#L16-L24>)

RunSettle is one write of a run's state by the leader: from the state the tick read to the next one, inside the run's tenant. ClaimCallback asks the same statement to claim the run's DAG\-level callback and create its callback attempt \(ADR 0113, section 2\).

```go
type RunSettle struct {
    RunID    string
    TenantID string
    From     domain.DagRunState
    To       domain.DagRunState
    // ClaimCallback is set only when the run settles in success or failed, its
    // version declares the matching callback and the capability gate is open.
    ClaimCallback bool
}
```

<a name="RunState"></a>
## type [RunState](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L45-L221>)

RunState is the scheduler's snapshot of a dag run: its topology and the current state of each task.

```go
type RunState struct {
    // RunID is the dag_runs primary key (a UUID). It is what dispatch, the agent
    // token and the log sink key on, so it must not be swapped for the
    // user-facing id.
    RunID string
    // DisplayRunID is the dag_runs.run_id column, the identifier an operator
    // sees in the UI and passes to the API ("manual__2026-07-30T12:00:00+00:00").
    // Alerts render this one: a UUID is not something anyone can act on.
    DisplayRunID string
    // LogicalDate is the run's logical date in RFC3339, empty for an unscheduled
    // run. Carried here so an alert can say which interval failed without a
    // second query.
    LogicalDate string
    // DataIntervalEnd is the run's data interval end in RFC3339, empty when
    // it has none. A TimeDeltaSensor counts from it (#2345).
    DataIntervalEnd string
    // Trigger is the run's dag_runs.trigger (scheduled, manual, backfill or
    // dataset). With Schedule and ScheduleTimezone, the DAG version's schedule,
    // it is what a latest_only task decides on (#2348).
    Trigger          string
    Schedule         string
    ScheduleTimezone string
    DagID            string
    // DagVersionID is the dag_versions row this run pins (dag_runs.dag_version_id).
    // It names the warm-worker pool a task is placed onto (ADR 0058 N1b1-place):
    // dispatch threads it to the placer so an attempt reuses a worker of the exact
    // version it compiled against. Empty for runs loaded by paths that do not set
    // it; the dedicated pod path ignores it.
    DagVersionID string
    // QueuedAt is the run's dag_runs.queued_at, the order the store lists
    // active runs in. The incremental tick keeps its view in that order
    // (ADR 0115).
    QueuedAt time.Time
    TenantID string
    State    domain.DagRunState
    // Held reports that the run's DAG is paused. A held run that is still
    // queued waits: the tick does not start it, materialize its task instances
    // or dispatch anything for it until the DAG is unpaused, as Airflow 3 does
    // (#1705). A held run that is already running advances as usual, so the
    // tasks it started finish. Either way a held run stays in the tick's
    // snapshot: it counts toward max_active_runs, and its queued and running
    // task instances count toward max_active_tasks and the pool caps (ADR
    // 0053, ADR 0066). A clear on a running run puts it back in queued while
    // other tasks of it may still run, so a queued held run can hold slots.
    Held bool
    // Suspension is the suspension mode of the run's tenant, empty when it is
    // not suspended (#2181). Under drain or stop the tick dispatches nothing
    // of the run and does not start it while it is queued; under stop it also
    // fails the run's queued and running task instances (stopSuspended).
    Suspension domain.SuspensionMode
    // MaxActiveRuns is the DAG's max_active_runs, read from its dags row (the
    // same value run creation caps on). The tick starts a queued run only
    // while fewer than this many runs of the DAG are running, oldest logical
    // date first, as Airflow's _start_queued_dagruns does (#1766). Zero or
    // negative means unlimited.
    MaxActiveRuns int
    // DagCallbacks is the version's dag_callbacks (ADR 0113): the DAG-level
    // callbacks a settle of the run may claim.
    DagCallbacks []string
    Tasks        []domain.TaskSpec
    // Graph is the task index for Tasks, built once per dag_version by the store
    // and shared read-only by every run of that version. Nil means "build it
    // when needed", so callers that construct a RunState by hand need not set it.
    Graph  *TaskGraph
    States map[string]domain.TaskState
    // Tries and MaxTries hold the current and maximum attempt counts per task,
    // driving retry decisions. Absent entries mean no retry budget.
    Tries    map[string]int
    MaxTries map[string]int
    // EndedAt holds the failure timestamp per task (only meaningful for tasks
    // currently in `up_for_retry`). Combined with RetryDelaySeconds + Now, it
    // gates the `up_for_retry → none` transition so retries honor user-
    // declared backoff (issue #201). Absent entries mean no cooldown applies.
    EndedAt           map[string]*time.Time
    RetryDelaySeconds map[string]int
    // RetryBackoff is Airflow's retry_exponential_backoff per task: the
    // multiplier applied to the delay once per earlier try (#2454). Zero or one
    // (and an absent entry) keeps the delay constant.
    RetryBackoff map[string]float64
    // MaxRetryDelaySeconds caps a backoff delay (Airflow's max_retry_delay).
    // Absent or zero means only the global cap, MaxRetryDelay, applies.
    MaxRetryDelaySeconds map[string]int
    // RescheduleAt holds the next-poke time per task (only meaningful for tasks in
    // up_for_reschedule). The planner re-dispatches such a task once Now >=
    // reschedule_at, without consuming retry budget (#380). Absent/zero entries
    // re-dispatch immediately (preserves the test seam, like EndedAt).
    RescheduleAt map[string]*time.Time
    // NextDispatchAt holds the earliest time a `scheduled` task may be dispatched
    // again after a synchronous dispatch failure (ADR 0031 Amendment A). The
    // planner does not promote scheduled→queued while Now < next_dispatch_at.
    // Absent/zero entries dispatch immediately (the common case: never failed).
    NextDispatchAt map[string]*time.Time
    // DispatchAttempts counts consecutive synchronous dispatch failures per task.
    // It is a separate counter from try_number, a dispatch failure is infra, not
    // a task failure, and drives the dispatch_failed give-up at
    // dispatchMaxAttempts. Absent entries mean zero.
    DispatchAttempts map[string]int
    // InfraFailed marks a `failed` task whose failure was infra-caused (agent/pod/
    // dispatch lost), from the durable last_failure_kind signal. Such a task
    // re-places without consuming the task's retry budget (ADR 0051 Phase 1), an
    // infrastructure fault is not the user's task failing.
    InfraFailed map[string]bool
    // InfraProvisional marks an InfraFailed task whose mark the pod reconciler
    // has not confirmed yet (infra_confirmed_at NULL, ADR 0052 amendment). Until
    // it is confirmed, or InfraConfirmMaxWait has passed since ended_at, the
    // task is active: no re-place and no downstream condemnation, so a durable
    // SUCCESS record can still settle it. Absent entries mean confirmed.
    InfraProvisional map[string]bool
    // InfraAttempts counts asynchronous infra re-placements per task, the
    // try_number-free analog of DispatchAttempts for agent/pod/dispatch-lost faults.
    // It bounds the re-place at infraMaxAttempts so a poison placement cannot loop
    // forever. Absent entries mean zero.
    InfraAttempts map[string]int
    // BranchDecision holds, per branch task, the decision it reported with its
    // success (ADR 0064 D1). The planner skips a none task its direct branch
    // parent did not follow (D2). Absent entries mean no decision: a branch
    // task marked success by hand filters nothing, as in Airflow.
    BranchDecision map[string]*domain.BranchDecision
    // Past is the previous run of the DAG as a task that depends on its past
    // reads it (#2350). Nil means there is no previous run, or no task of
    // this run waits on it, so nothing is held.
    Past *PastRun
    // Now is the wall-clock value the planner compares against EndedAt. Zero
    // means "skip the cooldown gate" so legacy callers + tests that don't set
    // retry_delay get the previous (immediate-retry) behavior.
    Now time.Time
    // Alerts carries the DAG's native on-failure alerting config (#424), loaded
    // from the dag.json alongside Tasks. nil means no alerting; the scheduler
    // dispatches these rules once the run finalizes as failed.
    Alerts *domain.AlertsConfig
    // MaxActiveTasks is the DAG's task-concurrency cap per DAG run (Airflow 3's
    // max_active_tasks, ADR 0053 Stage 1 as amended by #2427), loaded from the
    // spec. Zero or negative means unlimited, the admission gate is a no-op, so a
    // DAG that never sets it (and all of Lite) plans exactly as before.
    MaxActiveTasks int
    // ActiveTaskCount is the number of this run's task instances that are
    // queued or running. PlanRun subtracts it from MaxActiveTasks to derive the
    // run's admission headroom; other runs of the DAG do not count, as in
    // Airflow 3. The Step loop populates it (runActiveTasks); it defaults to
    // zero, leaving the gate unlimited when MaxActiveTasks is unset.
    ActiveTaskCount int
    // DagTaskActive counts, per task id, the instances of the DAG's tasks
    // that are queued or running across every active run of the DAG, plus what
    // earlier runs admitted this tick. A task with max_active_tis_per_dag
    // (#2428) is held while its count is at the cap. The Step loop sets it only
    // for tasks that declare a cap and shares it across the DAG's runs; nil
    // means no task of the DAG is capped.
    DagTaskActive map[string]int
    // PoolsEnabled turns on the named-pool slot gate (ADR 0053 Stage 3). The
    // Step loop sets it from the scheduler's pools flag (scheduler.pools.enabled).
    // Left false, the pool gate is a no-op and planning is byte-identical to the
    // max_active_tasks-only path.
    PoolsEnabled bool
    // ConfineUndefinedPools makes a task that names a pool its tenant has not
    // defined draw on default_pool instead of running unlimited. The Step loop
    // sets it when tenant pool writes are locked (server.pools_read_only): a
    // tenant cannot create pools then, so an undefined name would otherwise be a
    // way around the default_pool budget (#646).
    ConfineUndefinedPools bool
    // PoolBudgets is the per-pool slot cap keyed by PoolKey(TenantID, pool). A pool
    // with a non-positive or absent budget is unlimited (fail open, never
    // deadlock). The Step loop sets it from the once-per-tick PoolBudgets snapshot;
    // nil in Lite. Shared read-only across sibling runs.
    PoolBudgets map[string]int
    // PoolActive is the cross-DAG number of slots held by currently non-terminal
    // (queued+running) task instances per pool (each takes its pool_slots, ADR
    // 0066), keyed like PoolBudgets, plus any this tick already admitted into the
    // same pool by earlier runs. PlanRun adds its own within-call
    // promotions on top. The Step loop sets it and folds each run's admissions back
    // in so a single tick cannot breach a pool across runs; nil in Lite.
    PoolActive map[string]int
    // PoolReservations holds, per pool key, the starved task the pool is
    // reserved for (ADR 0066 §4): while set, the pool admits only that task.
    // The Step loop sets it from the leader's in-memory reservations; nil
    // means no pool is reserved. Shared read-only across sibling runs.
    PoolReservations map[string]PoolReservation
}
```

<a name="RunTriggerer"></a>
## type [RunTriggerer](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/trigger_dag_run.go#L17-L23>)

RunTriggerer creates the run a trigger\_dag\_run task asks for \(ADR 0103 item 4, \#2343\), in the source task's tenant only.

```go
type RunTriggerer interface {
    // TriggerRunFromTask creates, finds or resets the requested run, in one
    // transaction, and reports what it did and the run's state. It reads the
    // source task's attempt epoch, the fence of the settle that follows, and
    // does nothing for a source task that is no longer deferred.
    TriggerRunFromTask(ctx context.Context, req TriggerRequest) (TriggerOutcome, error)
}
```

<a name="ScheduledDAG"></a>
## type [ScheduledDAG](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L227-L260>)

ScheduledDAG is a cron\-scheduled DAG and the logical date of its latest run. Catchup and StartDate drive the per\-tick catchup decision \(\#129\): when a leader has been down across multiple slots, catchup=true backfills every missed slot while catchup=false jumps straight to the most recent one.

```go
type ScheduledDAG struct {
    // TenantID is the UUID of the tenant that owns the DAG. A dag_id is unique
    // only within its tenant, so every per-DAG decision keys on the pair (#209).
    TenantID string
    DagID    string
    Schedule string
    // Timezone is the zone the cron fields of Schedule are read in, the DAG's
    // schedule_timezone, which the parser takes from the start_date (#2453).
    // Empty means UTC.
    Timezone    string
    LastLogical *time.Time
    StartDate   *time.Time
    Catchup     bool
    // MaxActiveRuns caps how many runs of this DAG may be active (queued or
    // running) at once. Zero means "unlimited" (Airflow-faithful: a missing
    // limit is unbounded). The scheduler enforces the cap in createDueRuns:
    // once the active-run count reaches this value, additional due slots are
    // skipped on this tick (issue #200). Starting a queued run is capped
    // separately, on the running runs alone (RunState.MaxActiveRuns, #1766).
    MaxActiveRuns int
    // NextRunAt is the next due time the scheduler stored for the DAG
    // (SetNextRunAt, #2175), nil when none is stored. ScheduleEpoch counts the
    // changes that invalidate it (a new current version, a deleted run); a
    // write conditioned on the epoch the list returned is dropped when the DAG
    // changed in between.
    NextRunAt     *time.Time
    ScheduleEpoch int64
    // TrackedSince is when the scheduler started answering for every slot of
    // the DAG's schedule (#2631): when the DAG was created, last unpaused, had
    // its schedule changed, or had a run deleted. A slot of a DAG with catchup
    // off that is after it, after the latest run and before the slot being
    // created was skipped, and is recorded as a failed run. Nil records none.
    TrackedSince *time.Time
}
```

<a name="Scheduler"></a>
## type [Scheduler](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L432-L565>)

Scheduler advances dag runs by applying the planning rules each tick.

```go
type Scheduler struct {
    // contains filtered or unexported fields
}
```

<a name="NewScheduler"></a>
### func [NewScheduler](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L568>)

```go
func NewScheduler(store Store, logger *slog.Logger, interval time.Duration) *Scheduler
```

NewScheduler builds a Scheduler over the given store, ticking every interval.

<a name="Scheduler.Backpressure"></a>
### func \(\*Scheduler\) [Backpressure](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/tenant_backpressure.go#L42>)

```go
func (s *Scheduler) Backpressure() *BackpressureSignal
```

Backpressure is the scheduler's backpressure signal, for the buffered dispatch failure handler to mark \(NewAsyncDispatchFailures\).

<a name="Scheduler.ClearSteppingDown"></a>
### func \(\*Scheduler\) [ClearSteppingDown](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leading.go#L59>)

```go
func (s *Scheduler) ClearSteppingDown()
```

ClearSteppingDown ends the step\-down window opened by MarkSteppingDown. Idempotent, calling it when no step\-down is active is a no\-op.

<a name="Scheduler.ConfineUndefinedPools"></a>
### func \(\*Scheduler\) [ConfineUndefinedPools](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L668>)

```go
func (s *Scheduler) ConfineUndefinedPools()
```

ConfineUndefinedPools makes tasks that name an undefined pool draw on their tenant's default\_pool \(see RunState.ConfineUndefinedPools\). Main calls it when server.pools\_read\_only is on. Call once before the scheduler ticks.

<a name="Scheduler.DatabaseFailover"></a>
### func \(\*Scheduler\) [DatabaseFailover](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/incremental.go#L296>)

```go
func (s *Scheduler) DatabaseFailover()
```

DatabaseFailover runs the hooks OnDatabaseFailover registered. The source calls it when it sees the transaction counter move back or the server's identity change.

<a name="Scheduler.EnableEagerPromotion"></a>
### func \(\*Scheduler\) [EnableEagerPromotion](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/eager_promotion.go#L37>)

```go
func (s *Scheduler) EnableEagerPromotion()
```

EnableEagerPromotion turns on scheduler.eager\_promotion: same\-tick re\-planning of a run after its own state changes, and early ticks on Wake. Off by default \(ADR 0062\), in which case the tick promotes one step per interval and Wake is inert. Call once before the scheduler starts running.

<a name="Scheduler.EnablePools"></a>
### func \(\*Scheduler\) [EnablePools](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L663>)

```go
func (s *Scheduler) EnablePools()
```

EnablePools turns on the cross\-DAG named\-pool admission gate \(ADR 0053 Stage 3\). main calls it when scheduler.pools.enabled is on, which unset means the cluster edition. Left unset, the pool gate stays a no\-op and the tick never queries pool budgets, so planning is byte\-identical. Call once before the scheduler starts ticking.

<a name="Scheduler.FencedLeading"></a>
### func \(\*Scheduler\) [FencedLeading](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/lease_fence.go#L119>)

```go
func (s *Scheduler) FencedLeading() bool
```

FencedLeading is IsLeading for leader\-only side effects with lease fencing on: leading, and on the lease's current term.

<a name="Scheduler.Heartbeat"></a>
### func \(\*Scheduler\) [Heartbeat](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L775>)

```go
func (s *Scheduler) Heartbeat() (bool, time.Time)
```

Heartbeat reports whether the scheduling loop is live and when it last ticked. Only a leader is expected to tick, so a non\-leader \(a follower, or an instance that stepped down after losing the lock\) reports healthy without ticking, it is correctly idle, not stalled. A leader is healthy during the startup grace \(before its first tick\) and while ticks stay within a small multiple of the loop interval; a stalled leader goes unhealthy so the UI/monitor surfaces it. The server wraps it \(api.LeaderAwareHeartbeat\) so a follower also checks that some replica leads \(\#2770\).

<a name="Scheduler.IncrementalTick"></a>
### func \(\*Scheduler\) [IncrementalTick](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/incremental.go#L88>)

```go
func (s *Scheduler) IncrementalTick() IncrementalMode
```

IncrementalTick reports the tick's mode.

<a name="Scheduler.IsLeading"></a>
### func \(\*Scheduler\) [IsLeading](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leading.go#L38>)

```go
func (s *Scheduler) IsLeading() bool
```

IsLeading reports whether this instance currently holds scheduler leadership. Background sweeps that mutate cluster state, the pod reconciler and the staging\-volume GC, gate on this so that at replicaCount\>1 only the leader sweeps; otherwise every replica would reconcile and delete the same pods.

<a name="Scheduler.LeaderSince"></a>
### func \(\*Scheduler\) [LeaderSince](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leading.go#L26>)

```go
func (s *Scheduler) LeaderSince() time.Time
```

LeaderSince reports when this instance last acquired scheduler leadership, or the zero time if it is not currently leading. The agent\-lost reaper uses it to suppress reaping within a grace window after a \(re\-\)election \(\#858\).

<a name="Scheduler.LeaderTerm"></a>
### func \(\*Scheduler\) [LeaderTerm](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/lease_fence.go#L75>)

```go
func (s *Scheduler) LeaderTerm() int64
```

LeaderTerm is the lease term of this replica's latest leadership, 0 without a lease.

<a name="Scheduler.MarkSteppingDown"></a>
### func \(\*Scheduler\) [MarkSteppingDown](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leading.go#L50>)

```go
func (s *Scheduler) MarkSteppingDown(reason string)
```

MarkSteppingDown records that a graceful step\-down has begun. The campaign loop calls this BEFORE canceling the scheduler's run\-context, so any in\-flight reaper/Step that returns "context canceled" inside the window logs at WARN \(expected\) instead of ERROR. It also increments the step\-down counter labeled by reason, so operators can alert on the \*rate\* of churn \(rate\(...\[5m\]\)\) instead of grep'ing log content. ClearSteppingDown closes the window; outside it, context.Canceled stays ERROR, the tripwire that catches an unexpected cancel a flat downgrade would silently swallow.

<a name="Scheduler.OnDatabaseFailover"></a>
### func \(\*Scheduler\) [OnDatabaseFailover](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/incremental.go#L287>)

```go
func (s *Scheduler) OnDatabaseFailover(fn func())
```

OnDatabaseFailover registers fn to run when the incremental tick's source detects a database failover \(ADR 0115 section 2\): the pod sweep's memory of settled pods is cleared then, since the settles it remembers may be among the commits the failover lost \(section 5\). Safe for concurrent use.

<a name="Scheduler.RecordReacquireSince"></a>
### func \(\*Scheduler\) [RecordReacquireSince](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leading.go#L65>)

```go
func (s *Scheduler) RecordReacquireSince(stepDownAt time.Time)
```

RecordReacquireSince records the time spent stepped down \(\#311\). It is called by the campaign loop immediately after a successful re\-acquire, with the timestamp captured at the moment of step\-down. A zero stepDownAt \(no prior step\-down, first acquisition at boot\) is ignored.

<a name="Scheduler.ResyncInterval"></a>
### func \(\*Scheduler\) [ResyncInterval](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/incremental.go#L76>)

```go
func (s *Scheduler) ResyncInterval() time.Duration
```

ResyncInterval reports how often the tick in incremental\_tick on resyncs its kept view, DefaultResyncInterval when unset.

<a name="Scheduler.Run"></a>
### func \(\*Scheduler\) [Run](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L705>)

```go
func (s *Scheduler) Run(ctx context.Context) error
```

Run drives the scheduling loop until ctx is canceled. The loop is crash\-proof: a panic or error in a tick is recovered and logged, so the scheduler keeps ticking, it may fall behind, but it never dies \(the critical invariant\).

With eager promotion on, a Wake also starts a tick, no sooner than wakeGap after the start of the previous one, and restarts the interval so it stays the upper bound between ticks. With it off the wake channel is nil, which never fires, so the loop ticks on the interval alone.

<a name="Scheduler.SetAlertConcurrency"></a>
### func \(\*Scheduler\) [SetAlertConcurrency](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L677>)

```go
func (s *Scheduler) SetAlertConcurrency(n int)
```

SetAlertConcurrency caps how many on\-failure alert dispatches may run at once \(\#424\). n \< 1 is treated as 1. Mainly a config/test seam; the default is defaultAlertConcurrency.

<a name="Scheduler.SetAlerter"></a>
### func \(\*Scheduler\) [SetAlerter](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L672>)

```go
func (s *Scheduler) SetAlerter(a Alerter)
```

SetAlerter attaches the on\-failure alerter \(optional; \#424\). Without it, or for a DAG with no alert rules, the scheduler finalizes failures silently.

<a name="Scheduler.SetDagCallbacks"></a>
### func \(\*Scheduler\) [SetDagCallbacks](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/dag_callbacks.go#L100>)

```go
func (s *Scheduler) SetDagCallbacks(store DagCallbackStore, gate CallbackGate)
```

SetDagCallbacks wires DAG\-level callbacks \(ADR 0113\): store lists and fails callback attempts, gate says whether every replica handles them. Unset, the default, a settle claims no callback and the tick dispatches none.

<a name="Scheduler.SetDispatchTenantLimit"></a>
### func \(\*Scheduler\) [SetDispatchTenantLimit](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L613>)

```go
func (s *Scheduler) SetDispatchTenantLimit(n int)
```

SetDispatchTenantLimit caps how many tasks one tenant may dispatch in one tick \(scheduler.dispatch.max\_per\_tenant\_per\_tick\), so a tenant with a wide fan\-out or many runs leaves dispatch room for the others. 0 or less means no cap. Call before the scheduler starts ticking.

<a name="Scheduler.SetDispatchTickBudget"></a>
### func \(\*Scheduler\) [SetDispatchTickBudget](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L602>)

```go
func (s *Scheduler) SetDispatchTickBudget(d time.Duration)
```

SetDispatchTickBudget sets how long one tick may spend dispatching \(scheduler.dispatch.tick\_budget\). 0 or less disables the budget, which dispatches every ready task in the tick however long it takes. Call before the scheduler starts ticking.

<a name="Scheduler.SetDispatcher"></a>
### func \(\*Scheduler\) [SetDispatcher](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L656>)

```go
func (s *Scheduler) SetDispatcher(d Dispatcher)
```

SetDispatcher attaches the executor dispatcher \(optional; without it the scheduler advances state only and launches nothing\).

<a name="Scheduler.SetIncrementalTick"></a>
### func \(\*Scheduler\) [SetIncrementalTick](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/incremental.go#L61>)

```go
func (s *Scheduler) SetIncrementalTick(mode IncrementalMode, source ViewSource)
```

SetIncrementalTick selects the tick of ADR 0115 \(scheduler.incremental\_tick\) and the source it reads through. Off, or a nil source, keeps the full tick. Call before the scheduler starts ticking.

<a name="Scheduler.SetLeading"></a>
### func \(\*Scheduler\) [SetLeading](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leading.go#L10>)

```go
func (s *Scheduler) SetLeading(on bool)
```

SetLeading marks whether this instance currently holds scheduler leadership. The leadership manager sets it true while the loop runs and false when it steps down \(lost lock\) or stops. Becoming leader resets the tick clock so the startup grace applies afresh and a stale pre\-step\-down heartbeat is not mistaken for a stall. It governs Heartbeat: only a leader is expected to tick.

<a name="Scheduler.SetLeaseTerms"></a>
### func \(\*Scheduler\) [SetLeaseTerms](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/lease_fence.go#L66>)

```go
func (s *Scheduler) SetLeaseTerms(t LeaseTerms)
```

SetLeaseTerms gives the scheduler its lease's terms, for the pod term annotation and the gate in front of leader\-only side effects. Call it before Run.

<a name="Scheduler.SetLineageEmitter"></a>
### func \(\*Scheduler\) [SetLineageEmitter](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/lineage.go#L22>)

```go
func (s *Scheduler) SetLineageEmitter(e LineageEmitter)
```

SetLineageEmitter attaches the OpenLineage emitter \(optional\).

<a name="Scheduler.SetPlanTenantLimit"></a>
### func \(\*Scheduler\) [SetPlanTenantLimit](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L623>)

```go
func (s *Scheduler) SetPlanTenantLimit(n int)
```

SetPlanTenantLimit caps how many runs of one tenant one tick plans \(scheduler.max\_runs\_per\_tenant\_per\_tick, \#2327\). 0 or less means no cap. Call before the scheduler starts ticking.

<a name="Scheduler.SetPoolStarvationThreshold"></a>
### func \(\*Scheduler\) [SetPoolStarvationThreshold](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/pool_reservation.go#L24>)

```go
func (s *Scheduler) SetPoolStarvationThreshold(d time.Duration)
```

SetPoolStarvationThreshold sets scheduler.pool\_starvation\_threshold: how long a task held only by its pool waits before the pool is reserved for it. Zero \(the default for a Scheduler built without it\) disables reservations. Call before the scheduler ticks.

<a name="Scheduler.SetRecorder"></a>
### func \(\*Scheduler\) [SetRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L652>)

```go
func (s *Scheduler) SetRecorder(r Recorder)
```

SetRecorder attaches a metrics recorder \(optional\).

<a name="Scheduler.SetResyncInterval"></a>
### func \(\*Scheduler\) [SetResyncInterval](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/incremental.go#L70>)

```go
func (s *Scheduler) SetResyncInterval(d time.Duration)
```

SetResyncInterval sets scheduler.resync\_interval, how often the tick in incremental\_tick on compares its view with a fresh read of every active run \(ADR 0115 section 3\). 0 or less keeps DefaultResyncInterval. Call before the scheduler starts ticking.

<a name="Scheduler.SetRunTriggerer"></a>
### func \(\*Scheduler\) [SetRunTriggerer](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/trigger_dag_run.go#L91>)

```go
func (s *Scheduler) SetRunTriggerer(t RunTriggerer)
```

SetRunTriggerer lets the scheduler create the runs of trigger\_dag\_run tasks.

<a name="Scheduler.SetStepTimeout"></a>
### func \(\*Scheduler\) [SetStepTimeout](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L649>)

```go
func (s *Scheduler) SetStepTimeout(d time.Duration)
```

SetStepTimeout overrides the per\-tick timeout \(optional; mainly for tests\).

<a name="Scheduler.StalledFor"></a>
### func \(\*Scheduler\) [StalledFor](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L794>)

```go
func (s *Scheduler) StalledFor(limit time.Duration) (bool, time.Time)
```

StalledFor reports whether this process leads and its scheduling loop has not started an iteration for longer than limit, with the time of the last one. A follower, and a leader before its first tick, are never stalled. A database outage does not stall the loop: Step marks its start before it reads anything and fails fast, so only a loop that stopped iterating \(a blocked goroutine\) is reported. It backs the opt\-in liveness check of server.liveness\_scheduler\_stall \(\#539\).

<a name="Scheduler.Step"></a>
### func \(\*Scheduler\) [Step](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L814>)

```go
func (s *Scheduler) Step(ctx context.Context) error
```

Step runs one deterministic scheduling iteration over every active run. Each run is advanced in isolation \(see advanceSafely\): a panic or error in one run is contained, so it never blocks the other runs or new\-run creation. The reaper runs independently of createDueRuns success, they share no dependency, and silencing the reaper when scheduling has a hiccup would let orphans accumulate exactly when the operator is most likely to notice the counter is wrong. The first non\-nil infra\-level error is returned \(logged by the caller\); the later phases still execute.

<a name="Scheduler.SteppingDown"></a>
### func \(\*Scheduler\) [SteppingDown](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/leading.go#L76>)

```go
func (s *Scheduler) SteppingDown() bool
```

SteppingDown exposes the current step\-down state for tests and callers that want to classify an error themselves: the scheduler's own log sites pass it to logSchedulerError, and the execution reaper receives it \(as the inStepDown callback\) so an expected step\-down cancel logs at WARN, not ERROR \(\#311\).

<a name="Scheduler.TermCurrent"></a>
### func \(\*Scheduler\) [TermCurrent](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/lease_fence.go#L88>)

```go
func (s *Scheduler) TermCurrent(ctx context.Context) bool
```

TermCurrent reports whether this replica's term is still the lease's current one, from a cache at most termCacheTTL old. Without a lease, and when the lease cannot be read, it answers true: the gate narrows the window of a deposed leader's side effects, it does not stop a leader whose database blinked, and the database fence still refuses that leader's writes \(ADR 0106, point 6\).

<a name="Scheduler.Wake"></a>
### func \(\*Scheduler\) [Wake](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/eager_promotion.go#L44>)

```go
func (s *Scheduler) Wake()
```

Wake asks the loop to tick now instead of at the next interval, typically because a task just settled and its downstreams may be ready. It never blocks: wakes coalesce into at most one pending tick. With eager promotion off the loop does not listen and Wake does nothing. A woken follower runs its usual empty tick, so leader\-only semantics are unchanged.

<a name="Store"></a>
## type [Store](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L264-L376>)

Store is the scheduler's view of persistent state. The concrete implementation is sqlc\-backed; tests use a fake.

```go
type Store interface {
    ActiveRuns(ctx context.Context) ([]RunState, error)
    // PoolBudgets returns every named pool's slot cap keyed by PoolKey(tenant,
    // pool), the cross-DAG admission budget the pool gate enforces (ADR 0053
    // Stage 3). Called once per tick, and ONLY on the Pro path (poolsEnabled);
    // Lite never invokes it.
    PoolBudgets(ctx context.Context) (map[string]int, error)
    MaterializeTasks(ctx context.Context, runID string, tasks []domain.TaskSpec) error
    ApplyTransition(ctx context.Context, runID, taskID string, to domain.TaskState) error
    // MarkQueued is the scheduled -> queued write after an accepted dispatch,
    // guarded to the slot the tick planned: still scheduled, with the
    // next_dispatch_at the tick read. It reports false when the row moved on (a
    // buffered dispatch worker already failed or re-offered the task, or the
    // agent already reported), so that newer outcome is never overwritten.
    MarkQueued(ctx context.Context, runID, taskID string, expectNextDispatchAt *time.Time) (bool, error)
    // ApplyTransitions moves every listed task of a run that is still in the
    // from state to the SAME target state in one statement. The scheduler groups
    // a tick's plain state-set transitions (scheduled/skipped/upstream_failed/
    // up_for_retry) by source and target state and flushes each group here, so R
    // updates collapse to one per group. from is the state the tick's snapshot
    // read: a row a concurrent writer moved since (a user's mark or clear, an
    // agent's report under an overlapping leader) is left alone (#1605). It
    // returns the task ids that actually moved; the guarded none-rail resets stay
    // on their own methods.
    ApplyTransitions(ctx context.Context, runID string, taskIDs []string, from, to domain.TaskState) ([]string, error)
    // SettleLatestOnly moves a latest_only task from none (or scheduled, by a
    // replica of an older release) to success with its branch decision in one
    // write (#2348), guarded on the task still being in one of those states and
    // its run running. It reports false when the row moved on (a
    // user's mark, a clear), and then writes nothing.
    SettleLatestOnly(ctx context.Context, runID, taskID string, decision domain.BranchDecision) (bool, error)
    // ResetForRetry returns a task to 'none' and increments its try number so a
    // retry re-evaluates and re-runs it. It is guarded to the up_for_retry source
    // state; the bool reports whether the reset actually fired (false = the TI was
    // no longer up_for_retry, nothing reset) so the caller does not record a
    // phantom retry on a lost race.
    ResetForRetry(ctx context.Context, runID, taskID string) (bool, error)
    // ResetForInfraReplace returns a task a reaper failed as infra to 'none' for a
    // re-run, PRESERVING try_number and bumping infra_attempts instead, an infra
    // fault must not consume the retry budget (ADR 0051 Phase 1). Guarded to the
    // failed+infra source; the bool reports whether the reset fired (false = no
    // longer a failed-infra candidate) so the caller does not record a phantom
    // re-placement on a lost race.
    ResetForInfraReplace(ctx context.Context, runID, taskID string) (bool, error)
    // RedispatchReschedule returns a task parked in up_for_reschedule to 'none' for
    // re-dispatch, PRESERVING try_number (reschedule is not a retry; #380).
    RedispatchReschedule(ctx context.Context, runID, taskID string) error
    // RecordDispatchFailure backs off a scheduled task after a synchronous dispatch
    // failure: it increments dispatch_attempts and sets next_dispatch_at so the
    // planner does not re-attempt until the backoff elapses (ADR 0031 Amendment A).
    RecordDispatchFailure(ctx context.Context, runID, taskID string, nextAt time.Time) error
    // RecordDispatchBackpressure backs off a scheduled task after a retriable-
    // forever cluster-backpressure dispatch failure (quota 403 / APF 429): it sets
    // next_dispatch_at WITHOUT incrementing dispatch_attempts, so the task is
    // re-offered once the backoff elapses but never accumulates toward the
    // dispatch_failed cap (ADR 0053).
    RecordDispatchBackpressure(ctx context.Context, runID, taskID string, nextAt time.Time) error
    // RecordDispatchUnavailable re-offers a task whose pod create met an
    // unavailable Kubernetes API, WITHOUT incrementing dispatch_attempts, held
    // for the time already spent in the outage clamped to [minDelay, maxDelay].
    // It returns when the task's outage window started and the next attempt;
    // applied is false when the task is no longer scheduled or queued (ADR 0093).
    RecordDispatchUnavailable(ctx context.Context, runID, taskID string, now time.Time, minDelay, maxDelay time.Duration) (since, nextAt time.Time, applied bool, err error)
    // FailDispatchExhausted fails a scheduled task as dispatch_failed once its
    // dispatch-attempt budget is spent, so the run finalizes instead of looping.
    FailDispatchExhausted(ctx context.Context, runID, taskID, reason string) error
    // FailDispatchRefused fails a task whose dispatch the executor refused (ADR
    // 0066 section 3) and spends its retry budget: the refusal is permanent, so
    // the planner must not retry it.
    FailDispatchRefused(ctx context.Context, runID, taskID, reason string) error
    // SettleRun moves a run from the state the tick's snapshot read to
    // another one, inside its tenant, and reports whether it moved. False
    // means the run moved on after the tick read it (a clear re-opened it, a
    // user marked it), so the tick leaves it alone (#2047). With
    // ClaimCallback the same write claims the run's DAG-level callback and
    // creates its callback attempt (ADR 0113).
    SettleRun(ctx context.Context, settle RunSettle) (bool, error)
    // StartQueuedRun moves a queued run to running, guarded on the run still
    // being queued, and reports whether it moved. False means the run moved on
    // after the tick read it (a user marked or deleted it), so the tick leaves
    // it alone (#1766).
    StartQueuedRun(ctx context.Context, runID, tenantID string) (bool, error)
    // ClaimAlertAttempt atomically claims ONE on-failure send attempt, reporting
    // true iff this call won it. It refuses when the episode was already
    // delivered, when the attempt budget is spent, or when the backoff has not
    // elapsed, so a dead endpoint stops being retried instead of being hit once
    // per tick for the life of the run (#431, and the delivery split below).
    // It returns the attempt number won, or 0 when the claim was refused.
    ClaimAlertAttempt(ctx context.Context, runID string, maxAttempts int, backoff time.Duration) (int, error)
    // MarkRunAlertDelivered stamps the episode as paged, for the attempt the
    // caller won. Claiming and stamping were once the same operation, which meant
    // every failed send was a page lost with no retry. The attempt is part of the
    // call because the send is detached from the tick: an operator clear can start
    // a new episode mid-send, and a stamp from the superseded one must not land.
    MarkRunAlertDelivered(ctx context.Context, runID string, attempt int) error
    // ScheduledDAGs lists the scheduled DAGs the tick must look at: those with
    // no stored next due time and those whose time is at or before now, which
    // is the scheduler's clock so the store's own clock never delays a run.
    ScheduledDAGs(ctx context.Context, now time.Time) ([]ScheduledDAG, error)
    // SetNextRunAt stores when the DAG is next due, unless its schedule epoch
    // is no longer epoch.
    SetNextRunAt(ctx context.Context, tenantID, dagID string, epoch int64, at time.Time) error
    CreateScheduledRun(ctx context.Context, tenantID, dagID string, logical time.Time) error
    // CreateMissedRuns records the slots a DAG with catchup off skipped as
    // failed runs with the note, so a skipped slot shows in the UI (#2631). A
    // slot whose run exists is left alone. It returns the runs it created,
    // oldest first, with what an on-failure alert needs (ids, logical date,
    // alert rules).
    CreateMissedRuns(ctx context.Context, tenantID, dagID string, slots []time.Time, note string) ([]RunState, error)
    // SetTaskNote attaches operational context to a task instance (shown in the
    // UI), e.g. why it is queued but not running.
    SetTaskNote(ctx context.Context, runID, taskID, note string) error
}
```

<a name="TaskGraph"></a>
## type [TaskGraph](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/task_graph.go#L24-L42>)

TaskGraph is the index\-addressed form of a run's task list: each task\_id resolved to a position, and each task's upstreams resolved to positions, so the planner and dispatch look tasks up in O\(1\) instead of scanning the list.

A graph depends only on the task list \(ids and dependencies\), which is immutable per dag\_version, so the store builds it the first time the scheduler reads a version and every run of that version shares it read\-only. A graph built for one task list must only be used with a list of the same ids in the same order; PlanRun falls back to building one when RunState.Graph is nil.

Positions mirror the map\-keyed planner this replaced: a task\_id that appears more than once \(compile validation rejects that, but the planner never trusted it\) shares one state slot, the slot of its first occurrence; lookup returns that first occurrence, and its upstreams are those of its last occurrence.

```go
type TaskGraph struct {
    // contains filtered or unexported fields
}
```

<a name="NewTaskGraph"></a>
### func [NewTaskGraph](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/task_graph.go#L46>)

```go
func NewTaskGraph(tasks []domain.TaskSpec) *TaskGraph
```

NewTaskGraph indexes a task list. It is O\(T \+ E\) and allocation\-bounded by the list, so building it once per version is cheap.

<a name="TaskGraph.Lookup"></a>
### func \(\*TaskGraph\) [Lookup](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/task_graph.go#L121>)

```go
func (g *TaskGraph) Lookup(taskID string) (int, bool)
```

Lookup returns the position of the task with the given id \(its first occurrence\), or false when the task is not in the list.

<a name="TenantStopper"></a>
## type [TenantStopper](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/tenant_stop.go#L13-L15>)

TenantStopper is the optional store seam of the stop suspension mode \(\#2181\): it fails the queued and running task instances of a tenant suspended in stop mode and returns how many it failed. A store without it leaves stop applying only what drain does.

```go
type TenantStopper interface {
    FailStoppedTenantTaskInstances(ctx context.Context, tenantID string) (int64, error)
}
```

<a name="TenantTickRecorder"></a>
## type [TenantTickRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/scheduler.go#L634-L636>)

TenantTickRecorder is an optional Recorder extension: the time one tick spent advancing one tenant's runs and the task instances of those runs \(\#2327\). It is called once per tenant per tick, and only with a tenant cap set, so an install that does not use the cap gets no per tenant series.

```go
type TenantTickRecorder interface {
    RecordSchedulerTenantTick(tenant string, d time.Duration, taskInstances int)
}
```

<a name="TimeWaitStore"></a>
## type [TimeWaitStore](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/time_wait.go#L13-L25>)

TimeWaitStore is the store side of time\_wait tasks \(ADR 0103 item 8, \#2345\). A store without it never defers such a task, so it stays in none.

```go
type TimeWaitStore interface {
    // DeferTimeWait moves a none (or scheduled) task of a run to deferred
    // until at. It reports false when the task is in neither state.
    DeferTimeWait(ctx context.Context, runID, taskID string, at time.Time) (bool, error)
    // FailTimeWait ends a none (or scheduled) task at once in state to,
    // spending the retry budget: a target beyond the timeout, which no retry
    // can change. It reports false when the task is in neither state.
    FailTimeWait(ctx context.Context, runID, taskID string, to domain.TaskState, reason string) (bool, error)
    // SucceedTimeWaits ends, in one write, the listed deferred waits of a run
    // whose target has passed on the database's clock, and returns the ids
    // that moved.
    SucceedTimeWaits(ctx context.Context, runID string, taskIDs []string) ([]string, error)
}
```

<a name="TriggerDecision"></a>
## type [TriggerDecision](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/state_machine.go#L13>)

TriggerDecision is the scheduler's decision for a task given its trigger rule and the states of its upstream tasks.

```go
type TriggerDecision int
```

<a name="DecisionWait"></a>Possible scheduler decisions for a task.

```go
const (
    // DecisionWait means the upstreams are not yet settled; re-evaluate later.
    DecisionWait TriggerDecision = iota
    // DecisionSchedule means dependencies are satisfied; move the task to scheduled.
    DecisionSchedule
    // DecisionSkip means the trigger rule can no longer be satisfied; skip the task.
    DecisionSkip
    // DecisionUpstreamFailed means a required upstream failed; propagate the failure.
    DecisionUpstreamFailed
)
```

<a name="EvaluateTriggerRule"></a>
### func [EvaluateTriggerRule](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/state_machine.go#L159>)

```go
func EvaluateTriggerRule(rule domain.TriggerRule, upstreams []domain.TaskState) TriggerDecision
```

EvaluateTriggerRule decides what to do with a task given its trigger rule and the current states of its upstream tasks. A task with no upstreams \(a root task\) is always scheduled.

Each rule follows Airflow 3.2 \(ADR 0064 D2\): every evaluator owns its handling of upstream\_failed, so an upstream\_failed upstream counts as a failure for the rules that look at failures \(all\_failed and one\_failed run on it\) instead of condemning every rule. An unknown rule waits, so a DAG the schema let through with a rule this build does not know never runs a task it was not meant to.

<a name="TriggerOutcome"></a>
## type [TriggerOutcome](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/trigger_dag_run.go#L73-L81>)

TriggerOutcome is TriggerRunFromTask's answer.

```go
type TriggerOutcome struct {
    Result TriggerResult
    // Epoch is the source task's attempt epoch as read.
    Epoch int32
    // RunState is the run's state, for created, existing and reset.
    RunState domain.DagRunState
    // Reason is the refusal, for refused.
    Reason string
}
```

<a name="TriggerRequest"></a>
## type [TriggerRequest](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/trigger_dag_run.go#L26-L42>)

TriggerRequest is one trigger\_dag\_run task's run.

```go
type TriggerRequest struct {
    TenantID     string
    SourceRunID  string // the source run's primary key
    SourceDagID  string // for the audit entry
    SourceTaskID string
    DagID        string
    RunID        string
    // LogicalDate is the created run's logical date. A run that exists keeps
    // its own.
    LogicalDate time.Time
    Conf        json.RawMessage
    Reset       bool
    // SkipWhenExists and FailWhenPaused are the operator's
    // skip_when_already_exists and fail_when_dag_is_paused.
    SkipWhenExists bool
    FailWhenPaused bool
}
```

<a name="TriggerResult"></a>
## type [TriggerResult](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/trigger_dag_run.go#L45>)

TriggerResult is what TriggerRunFromTask did.

```go
type TriggerResult string
```

<a name="TriggerCreated"></a>The results of TriggerRunFromTask.

```go
const (
    // TriggerCreated: the run did not exist and was created.
    TriggerCreated TriggerResult = "created"
    // TriggerExisting: the run exists and this task created it, in this
    // attempt or (without reset_dag_run) in an earlier one.
    TriggerExisting TriggerResult = "existing"
    // TriggerReset: the run existed and was cleared (reset_dag_run).
    TriggerReset TriggerResult = "reset"
    // TriggerMissing: no active DAG with the id in the tenant.
    TriggerMissing TriggerResult = "missing"
    // TriggerPaused: the DAG is paused and fail_when_dag_is_paused is set.
    TriggerPaused TriggerResult = "paused"
    // TriggerConflict: a run with the id exists that this task did not create.
    TriggerConflict TriggerResult = "conflict"
    // TriggerSkip: as TriggerConflict, with skip_when_already_exists set.
    TriggerSkip TriggerResult = "skip"
    // TriggerStale: the source task is no longer deferred (a clear or a mark
    // came first); nothing was written.
    TriggerStale TriggerResult = "stale"
    // TriggerRefused: the tenant's limits refused the run (its daily run
    // limit, or a suspension); Reason says which.
    TriggerRefused TriggerResult = "refused"
)
```

<a name="ViewDriftRecorder"></a>
## type [ViewDriftRecorder](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/incremental.go#L23-L26>)

ViewDriftRecorder is an optional Recorder extension: the differences the resync found between the kept view and a fresh read \(dexaflow\_scheduler\_resync\_drift\_total, by field\) and the differences shadow mode found between the incremental and the full tick \(dexaflow\_scheduler\_shadow\_drift\_total, by kind\). Drift is a bug.

```go
type ViewDriftRecorder interface {
    RecordSchedulerResyncDrift(field string)
    RecordSchedulerShadowDrift(kind string)
}
```

<a name="ViewSource"></a>
## type [ViewSource](<https://github.com/dexadata/dexaflow/blob/main/internal/scheduler/view_source.go#L31-L44>)

ViewSource is what the incremental tick reads through \(ADR 0115 section 2\): the full view, loaded once per leadership and after a gap, then the runs the change feed names since the previous read. Every read goes to the primary; internal/serverapp wires a source over the plan\_changes feed.

```go
type ViewSource interface {
    // Load sets the feed's switch, waits until no transaction that read it as
    // off is running, and loads every active run in one REPEATABLE READ
    // transaction, whose snapshot becomes the watermark.
    Load(ctx context.Context) ([]RunState, error)
    // Changes reads the feed rows committed since the watermark and, in the
    // same snapshot, the active runs they name (a run, or every run of a named
    // DAG or tenant) and the runs req asks for. The watermark moves to that
    // snapshot.
    Changes(ctx context.Context, req ChangeRequest) (ChangeSet, error)
    // Prune deletes the feed rows below the watermark's xmin and exports the
    // feed's health.
    Prune(ctx context.Context) error
}
```

Generated by [gomarkdoc](<https://github.com/princjef/gomarkdoc>)
