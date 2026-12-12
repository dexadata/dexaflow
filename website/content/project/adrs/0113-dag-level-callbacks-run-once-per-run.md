---
title: "ADR 0113: a DAG's on_failure_callback and on_success_callback run once per settled run, as a callback attempt in the DAG's image"
linkTitle: "0113 · DAG-level callbacks"
weight: 1130
description: "ADR 0113: a DAG-level on_failure_callback or on_success_callback runs once when a run settles in that state, as a short callback attempt in the DAG's own image that imports the DAG module and calls the callable with a run-level context; it is visible on the run, never changes the run's state and is not retried in a loop."
---

**Status:** Proposed
**Date:** 2026-12-12
**Relates:** ADR 0023 (DAG authoring config binding), ADR 0064 (branching and skip), ADR 0084 (template render errors), #424 (task on_failure_callback), #2449 (callbacks refused at compile), #2565 (a failing callback is visible), #2568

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
  (`SetRunState`). For a failed run, the `alerts:` rules are claimed afterwards,
  outside that transaction, by `ClaimAlertAttempt`, with attempts, backoff and
  fail-open delivery; since migration 020 `dag_runs.alerted_at` means
  "delivered", not "claimed" (`internal/scheduler/alerts.go`). Clearing a run
  resets those columns (`runs.sql`), which is what makes alerts fire once per
  failure episode, and again after an operator clears the run and it fails
  again.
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

### 2. A settled run gets one callback attempt

When the leader settles a run as `failed` and its version declares
`on_failure`, or as `success` and it declares `on_success`, it sets
`dag_runs.callback_claimed_at` (additive migration) in the same UPDATE as
`SetRunState`. Unlike alerts, the claim is part of settling, so a re-tick or a
leader change cannot dispatch twice. Clearing the run resets
`callback_claimed_at` and archives the previous callback attempt, so a run an
operator clears and that settles again gets a new callback, with try number 1
in its new episode.

Only the scheduler settling a run claims a callback:

- Marks made by hand through the UI, CLI or API never run it, as Airflow
  documents for state changes made outside a worker.
- Runs recorded as missed slots get no callback: no DAG code ran in them, and
  a long outage would otherwise start one pod per missed slot.

The claim creates one **callback attempt**: a task instance of the run with a
reserved id (`__dag_callback__`), type `dag_callback`, one try and no retries.
It runs in the DAG version's image with the DAG's executor defaults (the
callback is DAG code, it runs where the DAG's code runs). Planning only
dispatches task instances of running runs, so a settled-run path in the
dispatcher picks up claimed callback attempts. It takes no pool slot (Airflow
runs DAG callbacks outside pools, and a full pool would starve it) and does not
count against `max_active_tasks` or `max_active_runs`, but its pod counts
against the tenant's pod quota like any attempt.

Its secret scope is the union of the connections and variables the DAG's tasks
declare. `TaskSpec`, which drives scope enforcement
(`internal/agentrpc/secrets.go`), resolves `__dag_callback__` to a spec with
that union, so under enforce mode the callback gets what the DAG's tasks get
and nothing more.

If the callback cannot start (the DAG version or its image is gone, the image
cannot be pulled, or the version was delivered in source mode, ADR 0095, and
its bundle is missing), the callback attempt fails with that reason and is not
retried. Reusing the task instance means it gets an attempt token,
logs, the heartbeat and reaper, the attempt epoch fence, the pod lifecycle and
the tenant scoping every other attempt has, with no new path into the control
plane.

### 3. The callback attempt never changes the run

- The run's state is final before the callback attempt exists. The run state
  rollup, `max_active_tasks`, the run's duration, the "failed tasks" list in
  alerts and the scheduler's planning all skip `dag_callback` instances.
- The grid does not draw it as a task of the DAG. The run's detail page lists
  it under **Callbacks**, with its state and its log. The API returns it with
  the run's callbacks endpoint. The `/api/v2` task-instance lists exclude it,
  so Airflow clients never see a task id the DAG does not declare.
- Its own failure is recorded on the callback attempt and logged like #2565.
  It is not retried and does not fail anything else. A callback that keeps
  failing is a bug in DAG code the author fixes, not an outage to retry
  through.

### 4. The runtime calls the callable with a run-level context

The agent starts `python -m leoflow_runtime --dag-callback on_failure` (or
`on_success`). The runtime imports the DAG module, finds the `DAG` object by
the run's `dag_id`, and calls each callable with a context that carries what
Airflow 3 passes to a DAG callback: `dag`, `dag_run` (run id, logical date,
conf, state, start and end), `run_id`, `logical_date`, `reason`
(`"task_failure"` for a failed run, `"success"` otherwise) and `ti`. As in
Airflow 3.2, `ti` is the latest failed task instance on failure and the latest
succeeded one on success; a run with no such task instance (every task upstream
failed or skipped) passes `ti` as `None`. The alerts keep naming every failed
task. The exact field
list is pinned against Airflow 3.2's callback context in the runtime's
contract test before the change ships. It gets the connections and
variables a task of the DAG gets, through the same agent RPCs, and nothing
else.

### 5. Order with alerts

`alerts:` rules and the callback are independent: neither waits for the other,
and a DAG may use both. Alerts keep firing from the scheduler without starting
a pod, so a page does not depend on the cluster having room for one.

## Alternatives considered

- **Run the callback in the last failing task's pod.** No new attempt, but a
  run fails without a task failing in it (a run cleared to failed, a run whose
  tasks are all upstream failed after a skip, a run failed by the operator), the
  last failing task is not well defined when tasks fail in parallel, and a
  warm worker returns to its pool before the run settles. It also cannot serve
  `on_success`.
- **Run the callback in the scheduler or the API server.** It would need the
  DAG's dependencies in the control plane and would run tenant code next to
  control plane credentials (ADR 0048). Refused.
- **A separate callback table and dispatch path, not a task instance.** Cleaner
  in the database, but it would duplicate tokens, logs, reaping, fencing and
  tenant scoping that the task instance already has, each a place to get
  security wrong. The reserved task instance costs real work instead: a
  column that tells it apart (`task_instances` has no type today), exclusions
  in the rollup, planning, counts, the grid and `/api/v2`, a settled-run
  dispatch path, its secret scope and its reset on clear, each covered by a
  test.
- **Keep refusing, improve the advice.** Leaves the most common Airflow hook
  unported and the per-task workaround changes how often teams are paged.

## Consequences

- Migrated DAGs with a DAG-level `on_failure_callback` compile and behave as
  in Airflow: one call per failed run.
- A failed run costs one extra short pod when the DAG declares a callback; a
  DAG without one pays nothing. A cluster with no room for the pod delays the
  callback, never the run's state or its alerts.
- Specs and changes that follow: the compiler and the spec field; migration
  for `callback_claimed_at`; the scheduler claim and dispatch; the `dag_callback`
  type excluded from the rollup, planning, counts, the grid and alerts (each
  with a test); the runtime entry point and its context; the run detail page;
  docs in `author-dags` (callbacks) and the compatibility table.
- `on_success_callback` on the DAG becomes supported in the same change; on a
  task it stays refused.
- Open question for review: whether the callback attempt needs a per-DAG
  timeout setting, or the attempt timeout default is enough.
