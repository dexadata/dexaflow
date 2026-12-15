---
title: "ADR 0113: a DAG's on_failure_callback and on_success_callback run once per settled run, as a callback attempt in the DAG's image"
linkTitle: "0113 · DAG-level callbacks"
weight: 1130
description: "ADR 0113: a DAG-level on_failure_callback or on_success_callback runs once when a run settles in that state, as a short callback attempt in the DAG's own image that imports the DAG module and calls the callable with Airflow 3.2's callback context; it is visible on the run, never changes the run's state and is not retried."
---

**Status:** Accepted (2026-12-15)
**Date:** 2026-12-15
**Relates:** ADR 0023 (DAG authoring config binding), ADR 0051 (attempt epoch), ADR 0055 (secret scoping), ADR 0064 (branching and skip), ADR 0084 (template render errors), ADR 0086 (clear moves a run to the current version), #424 (task on_failure_callback), #2449 (callbacks refused at compile), #2565 (a failing callback is visible), #2568

## Context

A DAG-level `on_failure_callback` is refused at compile today (#2449). The
refusal says to move it to `default_args`, so every task runs it on its own
final failure, or to use an `alerts:` block in `dexaflow.yaml`. Neither keeps
what the DAG says:

- **Airflow runs a DAG-level callback once per run.** When a run fails, the
  callback is called once with the run's context. Under `default_args` it runs
  once per failed task, so a run where five tasks fail calls it five times: a
  team that paged once per failed run now gets five pages, and a callback that
  opens a ticket opens five.
- **Airflow 3 delivers it at most once.** The scheduler sends a
  `DagCallbackRequest` and the DAG processor runs the callables
  (`_execute_dag_callbacks` in `dag_processing/processor.py`). An exception is
  logged and counted, never retried, and a request lost with its processor is
  not sent again. One try with no retries is what Airflow does.
- **Migrated DAGs use the DAG-level form often.** It is the usual place for a
  Slack or ticket hook in Airflow 2 and 3 code, and the private DAGs compiled
  against 0.6.x refuse on it (#2568).
- **`alerts:` is not a replacement for code.** It sends a templated message to
  a webhook. A callback that calls an internal API, reads the run's conf or
  writes a row cannot move there.

What exists:

- **Task callbacks run in the task's pod.** The compiler records that a task
  has an `on_failure_callback` (the callable itself cannot be serialised); on
  the task's final failure the agent sets `LEOFLOW_ON_FAILURE_CALLBACK=1`, and
  the runtime imports `dag.py`, reads the callable off the task and calls it
  (#424, `internal/agent/command.go`, `runtime/python/leoflow_runtime/runner.py`).
  A failing callback is written to the attempt's log and noted on the task
  (#2565). This only works because a task pod exists and runs DAG code.
- **The run settles in the scheduler.** The leader sets the run's final state
  through `SetRunState`, one guarded `StampDagRunState` UPDATE
  (`internal/storage/queries/runs.sql`) with no transaction around it and no
  tenant predicate. For a failed run, the `alerts:` rules are claimed
  afterwards, outside that statement, by `ClaimAlertAttempt`, with attempts,
  backoff and fail-open delivery; since migration 020 `dag_runs.alerted_at`
  means "delivered", not "claimed" (`internal/scheduler/alerts.go`). Clearing a
  run resets those columns (`ResetDagRunToVersion`,
  `ReopenDagRunKeepingVersion`), which is what makes alerts fire once per
  failure episode, and again after an operator clears the run and it fails
  again.
- **Task instances are keyed by task id.** `task_instances` has no type
  column; its unique key is `(dag_run_id, task_id, map_index, try_number)`.
  The agent RPCs resolve the caller's task by looking its id up in the DAG
  version's spec (`taskOfRun` in `internal/storage/agent_store.go`), and
  `FetchXCom` (`internal/agentrpc/server.go`) only lets a task read a declared
  input or an ancestor.
- **A settled run waits for its task instances.** `ListSettledRunIDs` (the pod
  reconciler) and `LockExpiredSettledRuns` (retention) treat a run as settled
  only when no task instance is outside success, failed, skipped,
  upstream_failed and removed.
- **Runs recorded as missed schedule slots** are created already failed
  (`internal/scheduler/missed_slots.go`); no task of the DAG ran in them.
- **The scheduler never runs DAG code.** It runs in the control plane with
  credentials a DAG must never see (ADR 0048), and the DAG's dependencies live
  only in its image.

So a DAG-level callback needs DAG code to run after the run is settled, once,
somewhere that is not the scheduler.

## Decision

### 1. Compile records the callbacks

The compiler stops refusing `on_failure_callback` and `on_success_callback`
on the DAG. It records, in the DAG version's spec, which of the two the DAG
declares (`dag_callbacks: ["on_failure"]`), never the callable. A DAG that
declares a list of callables is recorded the same way; the runtime calls each
in order, as Airflow does. `on_success_callback` on a task, `on_retry_callback`,
`on_execute_callback`, `on_skipped_callback` and `sla_miss_callback` stay
refused, with their current advice.

The task id `__dag_callback__` is reserved: the compiler refuses a DAG that
declares a task with that id, so no user task can share a row, a token or an
XCom key with the callback attempt.

### 2. A settled run gets one callback attempt, created with the claim

When the leader settles a run as `failed` and its version declares
`on_failure`, or as `success` and it declares `on_success`, the settle claims
the callback. The claim and the callback attempt's row are written by the
same statement: `StampDagRunState` becomes a data-modifying CTE that updates
the run (state, timestamps and `dag_runs.callback_claimed_at`, an additive
column) and, only when that UPDATE returned the row, inserts the callback
attempt or revives the parked one (section 7). A crash, a lost connection or a
leader change between the two is impossible: either the run is settled with
its callback row, or it is not settled. A run with `callback_claimed_at` set
and no callback row is never produced, so no sweep is needed; an integration
test kills the statement's connection at each point of the settle (before,
during and after commit) and asserts the pair is all or nothing, and the
dispatcher's invariant check logs any claimed run without a row. Unlike
alerts, the claim is part of settling, so a re-tick or a leader change cannot
dispatch twice.

The settle statement gains `tenant_id = $tenant` (the planner already has the
run's tenant), and so do every claim, dispatch and reset statement this ADR
adds. A tenant suspended in any mode (#2181) gets no claim dispatched: the
dispatch query joins `tenants` and skips a suspended tenant as the planner
does, the callback rows wait in `scheduled` while it is paused, a stop
suspension fails a queued or running one with
`FailStoppedTenantTaskInstances` like any other attempt, and the start
deadline below fails one that waited too long. Each
statement is added to the tenant predicate integration tests
(`internal/storage/tenant_predicates_*_integration_test.go`).

Only the scheduler settling a run claims a callback:

- Marks made by hand through the UI, CLI or API never run it, as Airflow
  documents for state changes made outside a worker.
- Runs recorded as missed slots get no callback: no DAG code ran in them, and
  a long outage would otherwise start one pod per missed slot.
- Runs settled by a replica of the previous release get none either
  (section 6).

The claim creates one **callback attempt**: a task instance of the run with
the reserved id `__dag_callback__`, `type = 'dag_callback'` (a new column,
`'task'` for every other row), `max_tries = 1` and no retries. It runs in the
DAG version's image with the DAG's executor defaults (the callback is DAG
code, it runs where the DAG's code runs). Planning only dispatches task
instances of running runs, so a settled-run dispatch step picks up claimed
callback attempts. It reads a partial index,
`(tenant_id) WHERE type = 'dag_callback' AND state IN ('none', 'scheduled')`,
built `CONCURRENTLY` in a file of its own like `idx_ti_active_tenant`, so the
tick's cost is the number of callbacks waiting, not the size of
`task_instances`. A benchmark in `internal/scheduler/perf_bench_test.go` runs
the steady-state tick with and without pending callbacks and holds the
difference to the dispatch of the callbacks themselves.

The callback attempt takes no pool slot (Airflow runs DAG callbacks outside
pools, and a full pool would starve it) and does not count against
`max_active_tasks` or `max_active_runs`, but its pod counts against the
tenant's pod quota like any attempt.

**Timeouts.** A callback attempt has two deadlines, both with defaults and
both settable per DAG under `callbacks:` in `dexaflow.yaml`:

- `start_within` (default 30 minutes): a callback attempt still in `none`,
  `scheduled` or `queued` that long after its claim is failed with "the
  callback did not start within 30m". Without it, a callback that can never be
  placed (a quota that never frees, a node selector nothing matches) keeps its
  run unsettled for `ListSettledRunIDs` and retention forever.
- `timeout` (default 10 minutes): the attempt's execution timeout, enforced by
  the agent as `execution_timeout` is for a task. A callback is a short hook;
  one that hangs on a dead endpoint must not hold a pod.

If the callback cannot start (the DAG version or its image is gone, the image
cannot be pulled, or the version was delivered in source mode, ADR 0095, and
its bundle is missing), the callback attempt fails with that reason and is not
retried. Reusing the task instance means it gets an attempt token,
logs, the heartbeat and reaper, the attempt epoch fence, the pod lifecycle and
the tenant scoping every other attempt has, with no new path into the control
plane.

**Secret scope.** The union of the tasks' secrets is not enough: a callback
often uses a connection no task does (a Slack or ticketing connection). The
DAG declares the callback's scope in `dexaflow.yaml`:

```yaml
callbacks:
  connections: [slack_alerts]
  variables: [oncall_channel]
```

The compiler records it in the spec next to `dag_callbacks`. Without a
`callbacks:` block, the callback gets the DAG-level `connections:` and
`variables:` declaration, which is what a task with no narrowing of its own
gets today (`declaredConnections` in `internal/storage/agent_store.go`); under
enforce mode a DAG with neither gets none, as ADR 0055 requires. A name in
`callbacks:` that the tenant does not know is refused at registration, as for
tasks.

**Every lookup keyed by task id.** The callback attempt reaches each of them
with its own task id, and each handles it as follows, each with a test:

- `TaskSpec` (`internal/storage/agent_store.go`), behind `GetTaskSpec`, the
  secret RPCs and the attempt spec cache: resolves `__dag_callback__` to a
  synthetic spec (the callback mode, the relevant task instance of section 4,
  the callback's secret scope, `max_tries` 1, the callback timeout) instead of
  failing in `taskOfRun` with "task not found".
- The attempt spec cache (`internal/agentrpc/attempt_spec_cache.go`): keyed
  by the whole attempt identity, so it needs no change; the callback's cached
  view carries `XComAncestors` set to every task id of the DAG version and no
  XCom schema, branch or inputs.
- `FetchXCom`: allowed from every task of the callback's own run (the cached
  ancestors above), never from another run; `PushXCom` is refused for the
  callback, so it leaves no XCom behind.
- `ReportState` and `Heartbeat`: unchanged; they write the row by
  `(run, task id, try, epoch)`, and a success report carries no branch
  decision.
- The reapers: the agent-lost and dispatch-lost reapers apply as to any
  attempt, and their verdict on a callback is final. The orphan reaper only
  looks at running runs and never sees one.
- Retry planning and infra replacement (`planRun`, `FinalizeRun`,
  `ResetTaskInstanceForRetry`, `ResetTaskInstanceInfraReplace`): never pick a
  `dag_callback` row; the planner only reads the version's tasks of a running
  run, and the reset statements gain `type = 'task'`.
- The alerts' failed task list, the run rollup and `max_active_tasks` counts:
  filter on `type = 'task'`.

### 3. The callback attempt never changes the run

- The run's state is final before the callback attempt exists. The run state
  rollup, `max_active_tasks`, the run's duration, the "failed tasks" list in
  alerts and the scheduler's planning all skip `dag_callback` instances.
- The grid does not draw it as a task of the DAG. The run's detail page lists
  it under **Callbacks**, with its state, each try and its log. The API returns
  it with the run's callbacks endpoint. The `/api/v2` task-instance lists
  exclude it, so Airflow clients never see a task id the DAG does not declare.
- Its own failure is recorded on the callback attempt and logged like #2565.
  It is not retried and does not fail anything else. A callback that keeps
  failing is a bug in DAG code the author fixes, not an outage to retry
  through.
- It does keep the run out of `ListSettledRunIDs` and retention while it is
  pending or running, as any live attempt does, which the start deadline and
  the timeout above bound.

### 4. The runtime calls the callable with Airflow 3.2's context

The agent starts `python -m leoflow_runtime --dag-callback on_failure` (or
`on_success`). The runtime imports the DAG module, finds the `DAG` object by
the run's `dag_id`, and builds the context the way Airflow 3.2 does
(`_execute_dag_callbacks` in `dag_processing/processor.py`, from the relevant
task instance `DagRun.update_state` picks in `models/dagrun.py`):

- **The relevant task instance.** On failure, the failed task instance of the
  run with the latest end; on success, the succeeded one with the latest end.
  The control plane picks it when it builds the callback's spec and passes its
  identity (task id, map index, try number, state, start and end) and the run
  (run id, logical date, data interval, conf, state, start and end, run type).
- **When there is one**, the context is that task instance's full template
  context, built by the same code that builds a task's context: `task`, `ti`,
  `dag`, `dag_run`, `params` (layered as `TaskSpec` layers them for that task),
  `ds`, `ts`, `logical_date`, the data interval, `macros`, `var`, `conn`,
  `run_id` and the rest, with `ti.xcom_pull` working against the run's XCom
  through the callback's token, and `reason` added.
- **When there is none** (a failed run whose tasks are all upstream failed or
  skipped after a branch, for example), the context is only `dag`, `run_id`
  and `reason`, as in Airflow; there is no `ti` key, not `ti=None`.

`reason` is `"task_failure"` for a failed run and `"success"` for a
succeeded one. Those are the only two values Dexaflow produces. Airflow 3.2
has two more: `"all_tasks_deadlocked"`, for a run whose unfinished tasks can
no longer be scheduled, and `"timed_out"`, from the scheduler's
`dagrun_timeout` check. Dexaflow's planner moves every task to a terminal
state (a task whose upstream cannot succeed becomes `upstream_failed` or
`skipped`), so `FinalizeRun` (`internal/scheduler/plan.go`) has no deadlocked
outcome, and `dagrun_timeout` is refused at compile
(`_UNHONORED_DAG_ARGS` in `parser/leoflow_parser/compiler.py`). If either is
supported later, its reason is added with it.

The context contract test (`runtime/python/tests/test_task_sdk_context_contract.py`)
compares the callback context, key by key and type by type, with the whole
context Airflow 3.2 builds for both branches (with and without a relevant task
instance), before the change ships. The alerts keep naming every failed task.
The callback gets the connections and variables of its scope (section 2),
through the same agent RPCs, and nothing else.

### 5. Order with alerts

`alerts:` rules and the callback are independent: neither waits for the other,
and a DAG may use both. Alerts keep firing from the scheduler without starting
a pod, so a page does not depend on the cluster having room for one.

### 6. Upgrade and rollback

During a rolling upgrade, replicas of the previous release share the database
with the new ones, and each of them mishandles a callback row: an old leader
settles a run without a claim, an old `ResetAllFailedTaskInstances` resets a
failed callback row to `none` (and the run would never settle again), and an
old `/api/v2` lists the reserved task id. So:

- **Claims wait for the whole control plane.** Every scheduler and API
  replica records its release and capabilities in a small additive table at
  startup and on its lease renewal. The leader claims callbacks only while
  every replica seen within the lease window reports the `dag_callbacks`
  capability. Until then runs settle as today, with no callback, and a
  replica of the previous release that appears again (a rollback, a stuck
  pod) stops new claims at once.
- **Runs settled before the gate opens get no callback.** It is not
  backfilled: Airflow would not run a callback for a run that settled before
  the DAG declared one, and a late page is worse than none.
- **Rollback drops pending callbacks.** The down migration deletes every
  `dag_callback` row, then drops the index, `type` and `callback_claimed_at`,
  so the previous release never reads a row it does not know. A callback that
  was pending or running at the rollback does not run (its pod is fenced by
  the deleted row and told to stop at its next heartbeat). Rolling back the
  binaries requires running the down migration first; the release notes say
  so.

### 7. Clear and re-run

One run has at most one callback row, and every path that re-opens a run
parks it in the same transaction: the row is archived into
`task_instance_history` under its current try, set to `removed` (a settled
state, so it blocks nothing and is never dispatched), its `try_number` and
`attempt_epoch` are bumped, and `callback_claimed_at` is reset. The next
settle revives the parked row into `scheduled` instead of inserting one, so
the unique key `(dag_run_id, task_id, map_index, try_number)` never
collides, each episode's callback keeps its try and its log, and the epoch
bump fences a callback pod still running from the previous episode: its next
heartbeat or report matches no live row and the agent is told to terminate,
as for any superseded attempt (ADR 0051). The paths:

- **Clear of the whole run** (no task list; `ResetAllFailedTaskInstances`, or
  every task reset to `none`) with `reset_dag_runs`: the reset statements skip
  `type = 'dag_callback'`, and the re-open (`ReopenDagRunKeepingVersion`)
  parks the callback row.
- **Clear of named tasks** (`ResetFailedTaskInstance`,
  `ResetTaskInstanceToNone`): `__dag_callback__` cannot be named, the API
  refuses it; with `reset_dag_runs` the re-open parks the callback row.
- **Clear without `reset_dag_runs`**: the run is not re-opened, so the
  callback row is left as it is.
- **Clear with `run_on_latest_version`** (`ResetDagRunToVersion`, ADR 0086):
  parks the row like the other re-opens. A running callback does not keep the
  run on its version (`keepVersionReason` skips `dag_callback` rows); it is
  fenced instead. Alignment to the new version (`alignTaskInstances`) skips
  `dag_callback` rows, so the row is parked, not marked removed as an
  undeclared task, and the new version's `dag_callbacks` decides the next
  claim.
- **Mark run queued or running** (`SetDagRunState` to a non-terminal state):
  parks the row; the run settles again through the scheduler.
- **Mark run success or failed** by hand: claims nothing.
  `SettleTaskInstancesForRunVerdict` skips `type = 'dag_callback'`, so a
  callback already claimed by the scheduler's settle runs to its end; it
  belongs to that settle.
- **Deleting runs** (`ClearDagRuns`, retention): the row goes with the run.

## Alternatives considered

- **Run the callback in the last failing task's pod.** No new attempt, but a
  run fails without a task failing in it (a run whose tasks are all upstream
  failed after a skip, a run failed by the operator), the last failing task is
  not well defined when tasks fail in parallel, and a warm worker returns to
  its pool before the run settles. It also cannot serve `on_success`.
- **Run the callback in the scheduler or the API server.** It would need the
  DAG's dependencies in the control plane and would run tenant code next to
  control plane credentials (ADR 0048). Refused.
- **A separate callback table and dispatch path, not a task instance.** Cleaner
  in the database, but it would duplicate tokens, logs, reaping, fencing and
  tenant scoping that the task instance already has, each a place to get
  security wrong. The reserved task instance costs real work instead: the
  `type` column and its partial index, exclusions in the rollup, planning,
  counts, the grid, `/api/v2` and the reset statements, a settled-run dispatch
  step, a synthetic spec for every lookup keyed by task id, its secret scope
  and its parking on clear, each covered by a test.
- **Insert the callback row after the settle, with a sweep for missing rows.**
  Keeps `StampDagRunState` as it is, but leaves a window where a claimed run
  has no callback, and a sweep that must tell "not yet inserted" from "lost".
  Writing both in one statement removes the window.
- **Retry a failing callback.** Airflow does not, and a callback that pages or
  opens a ticket must not do it twice for one run.
- **Keep refusing, improve the advice.** Leaves the most common Airflow hook
  unported and the per-task workaround changes how often teams are paged.

## Consequences

- Migrated DAGs with a DAG-level `on_failure_callback` compile and behave as
  in Airflow: one call per failed run, at most once, with the same context.
- A failed run costs one extra short pod when the DAG declares a callback; a
  DAG without one pays nothing, and the tick reads only the callbacks waiting.
  A cluster with no room for the pod delays the callback up to its start
  deadline, never the run's state or its alerts.
- Runs settled during an upgrade, before every replica runs this release, get
  no callback, and a rollback drops the callbacks pending at that moment.
- A callback can read the XCom of every task of its run, which a task cannot;
  it is still confined to its run and tenant, and it cannot push.
- Specs and changes that follow: the compiler, the reserved id and the spec
  fields (`dag_callbacks`, `callbacks:` scope and deadlines); the migrations
  for `callback_claimed_at`, `type`, the replica capability table and the
  partial index, with a down migration that deletes the callback rows; the
  settle CTE and its crash-injection test; the gated, tenant-scoped dispatch
  step and its benchmark; the synthetic spec and the XCom rule; the
  `dag_callback` exclusions and the parking on each clear path (each with a
  test, the tenant predicate tests included); the runtime entry point and its
  context contract test; the run detail page; docs in `author-dags`
  (callbacks) and the compatibility table.
- `on_success_callback` on the DAG becomes supported in the same change; on a
  task it stays refused.
- The callback attempt has a bounded per-attempt timeout with a default
  (10 minutes) and a start deadline (30 minutes), both settable per DAG; the
  open question of whether it needs one is answered yes.
