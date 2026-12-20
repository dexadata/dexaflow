---
title: "ADR 0103: Cross-DAG waits and triggers are evaluated by the scheduler, without a pod"
linkTitle: "0103 · Cross-DAG dependencies in the scheduler"
weight: 1030
description: "ADR 0103: ExternalTaskSensor and TriggerDagRunOperator compile to declarative task types that the scheduler evaluates against its own database, scoped to the tenant, with no pod and no user code in the control plane. A waiting task sits in the reserved deferred state and wakes when the task it waits for settles. This is the one place where deferrable=True is honored, because the trigger is built in."
---

**Status:** Accepted
**Date:** 2026-11-04
**Accepted:** 2026-11-04 (proposed and accepted the same day by the project owner)
**Amends:** ADR 0016 (deferrable tasks, a conscious non-goal) for these operators only: their wait is built in, so honoring `deferrable=True` runs no user code.
**Relates:** ADR 0040 (Airflow operator support), ADR 0043 (TaskGroup), ADR 0048 (no user code in the control plane), ADR 0051 (orchestration vs execution state machines), ADR 0064 (branching and skip)
**Issues:** #2340 (this ADR), #2336 (compile-time refusal until this ships), #2338 (TaskGroup), #2342 to #2345 (phases)

## Context

Airflow users express a dependency between DAGs with three standard operators:

- `ExternalTaskSensor` waits until a task (or a whole run) of another DAG
  reaches an allowed state, for the run whose logical date matches its own,
  shifted by `execution_delta`.
- `TriggerDagRunOperator` starts a run of another DAG and, with
  `wait_for_completion=True`, waits for it to finish.
- `ExternalTaskMarker` makes a clear of the upstream task also clear the
  matching downstream task in the other DAG.

On Dexaflow they compile as `airflow_operator` and fail on their first attempt
(documented in #2319, refused at compile by #2336). In Airflow 3 each of them
reads or writes the metadata database through the task runner's supervisor
(`ti.get_ti_count`, `ti.get_dr_count`, `ti.get_task_states`, and a
`DagRunTriggerException` the runner turns into a new run). A Dexaflow task pod
has no such channel by design.

Airflow itself already treats this wait as control-plane work. With
`deferrable=True`, `ExternalTaskSensor` hands the wait to the triggerer as a
built-in `WorkflowTrigger` that does nothing but count task instances in the
metadata database every `poke_interval`; `TriggerDagRunOperator` uses a
built-in `DagStateTrigger` the same way. No user code runs in either trigger.

Two designs were weighed:

- **A. Run the real operator in the pod, and give the runtime the missing
  reads.** The agent would answer `get_ti_count` and its siblings by asking
  the control plane. The provider class runs unchanged, `execution_date_fn`
  works. But every poke costs a pod start (on GKE, scheduling, image pull and
  start, typically 5 to 20 seconds, more on Autopilot), a sensor waiting for
  hours holds node capacity and quota in poke mode, and the task pod gains a
  new read path into the control plane's state, which widens what a
  compromised task can learn.
- **B. Compile the operator to a declarative task the scheduler evaluates.**
  No pod, no new pod-to-control-plane channel, no user code: the scheduler
  answers the question from the tables it already owns, as Airflow's
  triggerer does.

## Decision

Take **B**.

1. **Two new task types in `dag.json`.** The compiler maps the operators to
   them instead of `airflow_operator`:

   | Operator | `type` | Captured fields |
   | --- | --- | --- |
   | `ExternalTaskSensor` | `external_wait` | `external_dag_id`, `external_task_ids` (from `external_task_id` or `external_task_ids`; empty means the whole run), `allowed_states`, `failed_states`, `skipped_states`, `execution_delta` (seconds), `check_existence`, `poke_interval`, `timeout`, `soft_fail` |
   | `TriggerDagRunOperator` | `trigger_dag_run` | `trigger_dag_id`, `conf` (JSON literal), `logical_date` (literal or absent), `trigger_run_id` (literal or absent), `reset_dag_run`, `wait_for_completion`, `allowed_states`, `failed_states`, `poke_interval` |

   `mode` and `deferrable` are accepted and ignored: every mode takes the same
   path. Every captured value must be a JSON literal. The compiler refuses,
   with a message naming the field: `execution_date_fn` and any other
   callable; a value containing a Jinja expression (rendering an author's
   template in the control plane would run the author's code); and
   `external_task_group_id` until TaskGroup exists (#2338).

2. **The scheduler evaluates them; nothing is dispatched.** When an
   `external_wait` task's own dependencies are met, the planner does not hand
   it to the dispatcher. It moves the task to the reserved `deferred` state
   (migration 006), which the Airflow UI already renders, and evaluates the
   condition. The state machine (ADR 0051) gains `none` to `deferred`, and
   `deferred` to `success`, `failed`, `none` (a clear) and `removed`. A
   deferred task holds no pool slot: the admission gate counts only queued
   and running tasks. The pools API reports deferred tasks in a pool's
   occupancy, as Airflow does, without charging them.

   - the target run is the one of `external_dag_id` in the **same tenant**
     whose logical date equals this run's logical date minus
     `execution_delta`, an exact match as in Airflow (a manual run therefore
     matches only a target run with the same logical date). When several
     target runs share that logical date, the most recently queued one
     counts;
   - **met**: every target task (or the run, when no task is named) is in
     `allowed_states` (default `success`). The task succeeds.
   - **failed**: any target is in `failed_states`. The task fails, or is
     skipped when `soft_fail` is set; the skip waits for the skip support of
     ADR 0064, and until then `soft_fail=True` is refused at compile.
   - **not yet**: the task stays `deferred` with `reschedule_at` set to now
     plus `poke_interval`. This reuses the column the reschedule rail added
     (#380), and like a reschedule it consumes no try.
   - **timeout**: when `timeout` (Airflow's default, seven days) has passed
     since the task first deferred, it fails with a reason that names the
     target. Two DAGs that wait on each other for the same date therefore end
     in two timeouts, not in a stuck scheduler.
   - `check_existence=True` fails the task at once when the target DAG or task
     does not exist in the tenant.

3. **Wake on the event, poll as a fallback.** When a task instance or run
   settles, the scheduler sets `reschedule_at` to now for the waiters on that
   (tenant, DAG, logical date), so a wait ends on the next tick instead of
   after a full `poke_interval`. The periodic check stays as the fallback,
   and is batched: one query per tick for all due waiters, served by an index
   on `(tenant_id, dag_id, logical_date)` for runs and the existing task
   instance keys. All state is in the database, so a waiter survives a leader
   change and a server restart.

4. **Triggering a run is a control-plane write with a deterministic id.** A
   `trigger_dag_run` task creates the run of `trigger_dag_id` in the same
   tenant, with `conf`, the given or the current logical date, and run id
   `trigger_run_id` or, when absent, a deterministic id derived from the
   source run and task. The insert is idempotent on that id, so a retry or a
   leader change never starts a second run. `reset_dag_run=True` clears the
   existing run instead of failing on the duplicate. The run is created
   `queued` and waits under the target DAG's `max_active_runs` and paused
   state, as a manual trigger does since #2426; it records the source DAG,
   run and task, and writes an audit event. With `wait_for_completion=True`
   the task then waits on that run exactly as in item 2; otherwise it
   succeeds once the run exists.

5. **Tenant scope is absolute.** Both types resolve the target DAG inside the
   task's tenant only. A target in another tenant is indistinguishable from a
   missing one. No pod gains any read or write path it does not have today.
   Roles are per tenant today, so a DAG that may run in a tenant may trigger
   any DAG of that tenant, as an author with the trigger permission could by
   hand. If per-DAG permissions are ever added, `trigger_dag_run` is checked
   against them.

6. **`ExternalTaskMarker` comes in a second phase.** It compiles to a no-op
   marker carrying `external_dag_id`, `external_task_id` and
   `recursion_depth`, and the clear API follows it into the downstream DAG
   (same tenant, depth bounded by `recursion_depth`, default 10). Until that
   phase it stays refused at compile.

7. **Lite gets it for free.** The scheduler is the same on Lite, and the
   design needs no pod, so both types work there unchanged.

8. **Time waits follow the same pattern** (added 2026-11-04, accepted by the
   project owner). The standard time sensors compile to `type: time_wait`
   and never start a pod:

   | Sensor | Captured | Target time |
   | --- | --- | --- |
   | `TimeDeltaSensor(delta=...)` | `delta` in seconds | data interval end plus `delta` |
   | `DateTimeSensor(target_time=...)` | a literal datetime | that instant |
   | `TimeSensor(target_time=...)` | a time of day | its next occurrence in the DAG's timezone |
   | `WaitSensor(time_to_wait=...)` | seconds | task start plus the wait |

   > **Note (2026-12, #2345).** `TimeSensor` takes `target_time` on the date
   > the wait starts, in the DAG's timezone, as the provider builds it (a
   > time already past that day ends the wait at once), not its next
   > occurrence. An `int` `delta` or `time_to_wait` is minutes, as in the
   > provider. With `soft_fail=True` a timeout skips the task instead of
   > failing it, and a deferrable `TimeSensor` or `DateTimeSensor` has no
   > timeout, as in Airflow. A templated `target_time` or `delta` is not
   > refused: the sensor keeps running in its pod, as before. See
   > [Operators and sensors](/author-dags/operators-sensors/).

   When the task's dependencies are met, the scheduler computes the target
   once, defers the task with `reschedule_at` set to it, and marks it
   `success` on the first tick past it: one wake, no polling, no try
   consumed. A target beyond `timeout` fails the task at once. The `...Async`
   variants and `deferrable=True` take the same path. A `target_time`
   containing Jinja is refused at compile, with a message suggesting
   `TimeDeltaSensor`, for the reason given in item 1. Sensors that wait on
   an external system (S3, BigQuery, HTTP and the like) are **not** in this
   set: their triggers are provider code that makes network calls with the
   author's credentials, so they keep running in the pod, in `mode="reschedule"`
   for long waits, and ADR 0016 still applies to them.

## Consequences

- A cross-DAG wait costs one indexed query per tick for all waiters and no
  pod, instead of a pod per poke. On a busy cluster this is the difference
  between a wait that is free and one that competes with real work for nodes.
- The scheduler now carries sensor semantics that Airflow keeps in the
  provider (`allowed_states`, `execution_delta`, the run match). They are a
  small, stable surface, and a contract test runs the same cases against the
  provider's own `ExternalTaskSensor` logic so the two do not drift.
- `execution_date_fn`, templated fields and `soft_fail` (until ADR 0064) are
  refused. These are the cases where the operator would need author code or
  a state Dexaflow does not have yet; the refusal is loud, at compile.
- ADR 0016 stays the rule for every other operator: `deferrable=True` is
  honored here only because the trigger is built in.
- The UI's DAG dependencies view (`/ui/dependencies`, a stub today) can be
  filled from the new task types, since the compiler records every
  cross-DAG edge.

## Rollout

1. `external_wait` for `ExternalTaskSensor`: compiler, scheduler, `deferred`
   state wiring, event wake, docs. Removes the compile refusal of #2336 for
   that class.
2. `trigger_dag_run` for `TriggerDagRunOperator`, including
   `wait_for_completion`.
3. `ExternalTaskMarker` and clear propagation; `/ui/dependencies`.
4. Time waits (item 8), after phase 1, in #2345.
5. After #2338: `external_task_group_id`. After ADR 0064: `soft_fail`.

## Amendment (2026-11-30): bounds from the security review of #2342

A Kubernetes and control-plane security review of the `external_wait`
implementation confirmed the three claims above: no author code runs in the
control plane, a wait reads only its own tenant, and no channel from a pod to
the control plane is added. It asked for bounds so that a DAG file cannot make
the scheduler do unbounded work:

1. **Event wake, read from the tick's snapshot.** Item 3 is implemented
   without a write per event: a waiter wakes early only when the tick's
   snapshot shows its target already in a state that settles it (every
   target task allowed, or any in a failed or skipped state; for a whole
   run, the state the run finalizes in). A target that is merely active
   wakes nothing, and a woken wait that turns out not met keeps its own
   schedule, with no write.
2. **Caps.** One tick evaluates at most 1000 waits, at most 200 of one
   tenant, oldest due first; the rest stay due for the next tick. The
   re-polls of a tick are one write. Waits of a suspended tenant are not
   evaluated, and a stop suspension fails them with the tenant's other
   active task instances.
3. **Bounded specs.** `timeout`, `poke_interval` and `execution_delta` are at
   most ten years; `poke_interval` under 30 seconds waits 30 seconds; at most
   100 target tasks, with the DAG and task id patterns. A wait on its own run
   as a whole, or on itself, with no `execution_delta` is refused at
   registration, since it can never end.
4. **Existence once.** `check_existence` is checked on the first look only.
5. **Fence.** Every re-poll and settle is guarded on the attempt epoch the
   tick read, so a clear or a mark in between wins. A run verdict and the
   orphan reaper settle a deferred wait like any unfinished task instance.
6. **Labels and reasons.** Transition metrics carry the waiting DAG's id, not
   the target named in the DAG file; a reason names at most five task ids.

## Alternatives rejected

- **A, the agent answers the metastore reads** (see Context): faithful to the
  provider class, but it costs a pod per poke and opens a new read path from
  every task pod into the control plane's state.
- **Assets** (Airflow 3's data-aware scheduling) express "run when this data
  is ready" rather than "run after that task", and do not cover existing DAGs
  written against `ExternalTaskSensor`. They are complementary and stay a
  separate design.
- **Ask authors to rewrite the wait as a sensor on the data** (for example
  `S3KeySensor`): this is the documented workaround today, not a migration
  path for DAGs that already use the standard operators.

## Amendment (2026-12-15): what phase 2 settled (#2343)

`trigger_dag_run` follows item 4, with these choices made while building it:

- The derived run id is `triggered__` and 24 hex digits of a hash of the
  source run's key and the task id: stable across retries and failovers, and
  short whatever the ids' lengths.
- The created run records the source run, the task and the task's attempt
  epoch (migration 070). Within one attempt, a second look finds the run and
  writes nothing. A new attempt (a retry or a clear of the task) waits on the
  run it created before; with `reset_dag_run` it clears it first, which is what
  a retry does in Airflow, where each attempt makes a new run. A run with the
  id that the task did not create is a conflict, or a skip with
  `skip_when_already_exists`.
- `fail_when_dag_is_paused` and `skip_when_already_exists` are honored; both
  are decided from the target's row, with no pod.
- The one template the compiler accepts is the source run's own logical date
  (`{{ logical_date }}`, `{{ ts }}`, `{{ dag_run.logical_date }}`), resolved by
  the scheduler from the run it already holds: nothing is rendered.
- The run is created through the repository, so it is charged to the tenant's
  daily run limit and refused for a suspended tenant like an API trigger.

## Amendment (2026-12-15): what phase 3 settled (#2344)

`ExternalTaskMarker` follows item 6, with these choices:

- The marker is a `bash` task running `true` (like `EmptyOperator`) carrying
  `external_task_marker`, not a new task type: the scheduler needs nothing new,
  and the cost is one short pod.
- Only the run's own logical date is accepted (the operator's default); any
  other `logical_date` is refused at compile, since the clear would have to
  render it.
- The clear API (task instance clear and run clear) follows the markers among
  the task instances it resets, as Airflow does, into every run of the other
  DAG at that logical date in the same tenant, and applies `only_failed`
  there too. The first marker's `recursion_depth` bounds the chain; a deeper
  one is refused before anything is written. A run is reached once per clear,
  at most 500 runs per clear and 100 runs of one DAG at one logical date.
- The other DAGs' runs keep their own version. Each DAG is written by its own
  clear call, so a failure part way leaves the earlier DAGs cleared; Airflow
  writes them in one transaction.
- `/ui/dependencies` lists external waits and triggers; markers are not drawn
  as edges, since the wait they usually pair with already is.
