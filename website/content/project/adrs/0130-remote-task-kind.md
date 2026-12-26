---
title: "ADR 0130: a remote task submits work to an external system and follows it from short pokes, with no pod while it waits"
linkTitle: "0130 · Remote task kind"
weight: 1300
description: "ADR 0130: the remote task kind of the engine runtime. A remote task submits a warehouse query, an HTTP request or an external job under a token written ahead to the task state store, then exits with a reschedule; each later poke is one short pod that reads the handle, asks for the status once and either reschedules, succeeds or fails. A clear wipes the handle, so the first attempt after it finds and cancels the earlier job by its tag before it submits again."
---

**Status:** Proposed
**Date:** 2026-12-26
**Relates:** ADR 0002 (pod per task), ADR 0016 (deferrable tasks), ADR 0048 (no user code in the control plane), ADR 0051 (attempt epoch fence), ADR 0053 (admission and placement), ADR 0089 (warm pools), ADR 0103 (scheduler waits with no pod), ADR 0123 (SIGTERM and a grace), ADR 0124 (task state store), ADR 0126 (Dexa Engine), ADR 0129 (connector contract), #2963

## Context

Many tasks only orchestrate: they submit a query to a warehouse, call an
HTTP API that answers "accepted" and runs the work later, or start a job
on another system (a Databricks run, a Dataproc batch, a dbt Cloud job),
then wait for it. The wait is minutes to hours; the work done in the task
is a few requests.

Today such a task is an `airflow_operator` task. Its pod and its Python
runtime live for the whole wait, since `deferrable=True` is refused (ADR
0016). A thousand one hour queries hold a thousand pods for an hour. A
reschedule mode sensor already shows the cheaper shape: it pokes, exits,
and the scheduler dispatches it again at the time it asked for, keeping
its try number. What a sensor lacks is memory of the job it submitted;
ADR 0124 gives every task instance a small store that survives retries and
reschedules and is wiped on clear.

ADR 0126 item 2 names the `remote` task kind of Dexa Engine and fixes its
outline: submit, store the handle in the task state store, report a
reschedule, reattach on the next poke, cancel on stop where the system
allows, and no long lived shared worker. This ADR is the detailed design
that the outline left open: the dag.json shape, the state machine a poke
runs, what happens to the job on retry, on clear and on stop, and the
measurement that decides whether a per tenant poller is ever needed.

Three constraints shape it:

- **ADR 0048.** The statement, the request and the job parameters are
  author input. They are sent only from a task pod under the tenant's
  ServiceAccount and NetworkPolicy, never from the control plane, so the
  scheduler cannot poll an external system for the task.
- **ADR 0126 item 11.** Nothing changes in the scheduler, the executor or
  the default task path before 1.0. A poke is an ordinary attempt that
  ends in `up_for_reschedule`, which both already handle.
- **ADR 0124 item 2.** A clear deletes the task instance's state in the
  clear's transaction. The handle of a job still running is gone after a
  clear, and the control plane cannot cancel the job itself.

## Decision

1. **Shape.** A task of type `remote` carries a `remote` property in
   dag.json, set only on that type:

   - `conn_id`: the managed connection of the external system. Its
     `conn_type` picks the remote connector (ADR 0129), and the task must
     declare it under `connections`, as a stream task does.
   - Exactly one action: `sql` (a statement for the warehouse), `http` (a
     `method`, an `endpoint` that is a path under the connection's host,
     optional `headers` and `body`), or `job` (a JSON object the connector
     defines, such as a job id and its parameters). An `endpoint` that is
     an absolute URL is refused: the connection fixes the host, so a DAG
     cannot point the task at another one.
   - `poll_interval_seconds` (default 60, 30 to 86,400; the floor was 5
     until the measurement of item 8 showed what a short wait costs) and
     `max_poll_interval_seconds` (default ten times the interval, at most
     86,400; at least the interval). The wait after the n-th poll is
     `min(interval x 2^n, max)`, so by default it backs off from one minute
     to ten. A cap equal to the interval keeps the wait fixed. With a fixed
     one minute wait, 1,000 waiting tasks would start 1,000 pods a minute;
     many waits on one DAG are expected to run on a warm pool (ADR 0089).
   - `timeout_seconds`: how long the job may run, counted from the first
     submit across pokes and retries of the same try; unset means no limit
     beyond the task's own retries. On timeout the poke cancels the job and
     fails the attempt.
   - `cancel_on_stop` (default true): whether a stop cancels the job.

   The statement, the body and the job parameters are bounded (256 KiB,
   64 KiB and 64 KiB) so the handle and the spec stay small. Templates use
   the engine's native render subset shared with the Bash pilot (#2943);
   the engine has no interpreter, so a template outside the subset is a
   compile error.

2. **The handle.** One key of the task state store, `dexaflow.remote`, holds
   a JSON record: `phase` (`submitting`, `running`, `succeeded`, `failed`),
   the submit `token`, the system's `job_id` once known, the `try_number`
   that submitted it, `submitted_at`, the poll count and the last status.
   It stays far under the store's 64 KiB value limit. Only the live attempt
   writes it (ADR 0124 item 4), so a superseded pod cannot overwrite the
   record of the attempt that replaced it.

3. **A poke is one short attempt.** The engine reads the handle and acts on
   its phase:

   - No handle: run the orphan sweep of item 5, write `submitting` with a
     fresh random token, submit with that token, write `running` with the
     job id, then reschedule.
   - `submitting` (the previous attempt died between submit and the
     second write): submit again with the same token. The `submitting`
     write is fenced (ADR 0124 item 4) and comes before the submit, so a
     superseded pod never submits. What the resubmit guarantees depends on
     the connector's class, which each connector declares (ADR 0129) and
     its docs name, as the sinks of ADR 0127 do:
     - **idempotent**: the system dedupes on a client token (BigQuery's
       client chosen job id, Databricks' idempotency token, Snowflake's
       request id), so the resubmit returns the first job. Generic HTTP is
       idempotent only where the server honors an idempotency key header,
       which carries the token.
     - **at least once**: the connector looks the job up by the token tag
       of item 5 and submits only if none is found. The lookup and the
       submit are not one atomic step, and a system's tag search can lag
       behind a submit, so a job submitted just before the pod died can be
       missed and run twice. Generic HTTP without an idempotency key is in
       this class.
   - `running`: ask the status once. Still running: write the poll count
     and reschedule at the next wait of item 1. Done: write `succeeded`
     with the result and exit 0. Failed: write `failed` with the system's
     message and exit with a failure, so the task's retries apply.
   - `failed` with a `try_number` below the attempt's: the job of the
     previous try failed, so this try submits a new one (back to "no
     handle"). `failed` with the same try number cannot be met by a live
     attempt and is reported as a contract error.
   - `succeeded`: exit 0 with the stored result. A retry after a lost
     report does not run the job twice.

   A reschedule is the contract reschedule mode sensors already use: the
   engine writes the next poke time to the file the agent names in
   `LEOFLOW_RESCHEDULE_PATH` and exits with code 75. The try number does
   not change, and `LEOFLOW_FIRST_RESCHEDULE_AT` gives the first
   reschedule time that `timeout_seconds` counts from (the handle's
   `submitted_at` on the first poke).

4. **Retries reattach.** A pod lost during a poke (preemption, OOM, a lost
   node) leaves the handle in `running`. The retry reads it and polls the
   same job: the external work runs once, apart from the window of item 3
   for an at least once connector. Retries are the task's own
   (`retries`, `retry_delay`); a failed job is a failed try.

5. **A clear finds the earlier job by its tag.** Every submit tags the job
   with the task instance (`dexaflow_ti`, the task instance id) and the
   token (`dexaflow_token`) where the system supports tags or labels
   (BigQuery labels, Databricks run tags, Snowflake query tags). After a
   clear the handle is gone, so the first attempt has no handle. Before it
   submits, it asks the connector for the jobs still running with its
   `dexaflow_ti` tag and cancels each one (when `cancel_on_stop` holds).
   The search covers only running jobs, in the project or account of the
   task's connection. A search that fails (an error, a timeout, a denied
   permission) fails the poke, so the task never submits over a blind
   spot; it is retried as any failed try.
   A connector whose system has no such search declares it in its
   capabilities (ADR 0129); for it, the earlier job runs to its end, and
   the docs of that connector say so. The store is not changed: the wipe
   on clear stays as ADR 0124 decided, and the tag is what survives it.

6. **Stop.** The agent knows why it stops a task (ADR 0123 item 4) and
   writes the reason to a file named by `DEXAFLOW_STOP_REASON_FILE` before
   it sends SIGTERM: `requested` (mark failed, a clear of a running task,
   a stopped run), `timeout`, or `shutdown` (the kubelet's SIGTERM: pod
   deletion, a preemption). During a poke, the engine cancels the job on
   `requested` and `timeout` when `cancel_on_stop` holds, and never on
   `shutdown`: the retry reattaches instead, which is the point of item 4.
   A stop that lands while no pod exists (the task is waiting in
   `up_for_reschedule`) reaches no engine. Before 1.0 the job then runs to
   its end unless a clear follows (item 5). After 1.0 a stop of a waiting
   remote task may dispatch one short cancel attempt; that is a scheduler
   change and gets its own decision. Until then the note recorded on a stop
   of a waiting remote task says that the external job keeps running, and
   the docs of the task kind say so too.

7. **Never in the control plane.** Submit, poll and cancel run in the task
   pod, in the engine runtime, with the typed fields of exactly the
   connections the task declares (ADR 0129 item 5). The scheduler only
   honors the reschedule time the attempt reported. No poll is done by the
   control plane, and no process holds the jobs of several tasks.
   For `http`, the request goes to the connection's host only: a redirect
   to another host is not followed, a status URL the system returns is
   followed only when it is on the connection's host, and a header the DAG
   sets never replaces the connection's authentication header (the
   connection's headers are applied last).

8. **Footprint and the per tenant poller.** While it waits a remote task
   holds no pod: one task instance row in `up_for_reschedule` and one state
   store row of under a kilobyte. Each poke costs a pod start, or a warm
   worker (ADR 0089) when the DAG has one. A per tenant poller (one engine
   process per tenant, in a pod under the tenant's ServiceAccount and
   NetworkPolicy, holding the handles of many waiting tasks and driven
   through the same state store) is the condition ADR 0016 names to
   revisit deferrable execution.

   The measurement (2026-12-26, #2945) ran the real scheduler, dispatcher
   and execution store against Postgres 16 with the pod replaced by the
   calls of one poke, at 1,000 and 10,000 waiting tasks (harness
   `test/load/remote_waits`):

   | waiting tasks, wait | pokes/s | tick p95 | control plane + Postgres CPU | DB tx/s | WAL/day |
   |---|---:|---:|---:|---:|---:|
   | 10,000, no poke due | 0 | 29 ms | 0.04 core | 12 | 0.1 GB |
   | 1,000, 600 s (default cap) | 1.6 | 13 ms | 0.02 core | 24 | 0.7 GB |
   | 10,000, 600 s (default cap) | 16 | 67 ms | 0.12 core | 187 | 6.9 GB |
   | 10,000, fixed 60 s | 154 | 356 ms | 0.65 core | 1,706 | 56 GB |

   One poke is 11 to 15 transactions and about 4 KB of WAL; its delay from
   due to dispatch stayed at two to three ticks at every size. A prototype
   poller held 10,000 jobs in 21 MiB and 0.04 core at a 60 s interval; a
   one shot poke process (read the handle, one status request, write it)
   used about 3 ms of CPU and 4.2 MiB.

   So the control plane is not what limits waiting tasks; Kubernetes is.
   Pod creates a second are waiting tasks over the wait, and each needs a
   create on the dispatch client (50 requests a second under the cluster
   profile) and a delete on the maintenance client. 10,000 tasks at the
   default cap need 17 a second; the same tasks at a fixed minute need
   167, which the dispatch client cannot serve. Three guards follow:

   - The floor of `poll_interval_seconds` is 30 s (item 1): at 5 s, 1,000
     tasks would ask for 200 creates a second.
   - Register warns, without refusing, when a DAG's remote tasks could
     start more than 5 poke pods a second: one per task per
     `max_poll_interval_seconds`, across `max_active_runs` runs (16 when
     unset).
   - The per tenant poller is designed, in a new ADR that would supersede
     item 7's last sentence, when one tenant needs more than about 5
     sustained poke creates a second (about 3,000 waiting tasks at the
     default cap, or 300 at a fixed minute). The rate is chosen for the
     dispatch client, a tenth of its budget, not for cost: by an estimate
     of a 6 s poke pod at a 100m request, 5 creates a second already keep
     about 30 pods and 3 cores of requests, against well under one core
     for a poller pod. The node cost of a pod start was not measured.

9. **Result.** A succeeded poke returns, as the task's XCom return value,
   the job id, the final status, a link to the job where the system has
   one, and the system's statistics the connector maps (rows affected,
   bytes processed or billed). Rows and bytes also go to the outcome
   metrics of #2942. The rows a query returns never travel through XCom;
   a task that needs them writes them where the next task reads them. The
   status message kept in the handle and in the result is cut to 4 KiB.

10. **Experimental and off.** A remote task is an engine task: the server
    refuses a version with one unless `experimental.engine` is on, and the
    compiler refuses it unless `DEXAFLOW_EXPERIMENTAL_ENGINE` is set
    (ADR 0126 item 10).

## Delivery

1. The dag.json shape, its validation, the experimental gate and the
   `remote(...)` authoring function of `dag.py` (this ADR's first change).
2. The agent contract: the spec on the task spec, the launch of
   `dexaflow-engine remote`, the stop reason file; the engine's state
   machine of item 3 against a fake connector, with kill injection at every
   step (between the two writes, during a poll, during a cancel).
3. Connectors: asynchronous HTTP (202 and a status URL), BigQuery jobs,
   then a Snowflake or Databricks statement API.
4. The measurement of item 8, done on 2026-12-26, and its guards.

## Consequences

- An orchestration only task costs seconds of pod time per poke instead of
  a pod for the whole wait, with no new component to run.
- The external job runs once across retries and lost pods with an
  idempotent connector. With an at least once connector a pod lost right
  after a submit can run the job twice. After a clear the earlier job is
  cancelled where the system can find jobs by tag; elsewhere it may still
  run when the new one starts. Each connector's docs name its class.
- A stop while the task waits does not cancel the job before 1.0 unless a
  clear follows. The docs of the task kind say so.
- Pod churn grows with the number of waiting tasks over the poll wait.
  The default backoff, the 30 s floor and warm workers bound it, register
  warns past 5 poke pods a second, and item 8 names the rate at which the
  per tenant poller gets designed.

## Alternatives rejected

- **Poll from the scheduler.** It is the cheapest wait, and it is the
  control plane sending author influenced requests with the cluster's
  reach (ADR 0048).
- **A per tenant poller now.** ADR 0126 kept it out until a measured
  workload asks for it; item 8 defines that measurement.
- **Keep the handle on clear.** It would change ADR 0124 item 2 for every
  task, and a cleared task would reattach to the job the user meant to
  replace. The tag sweep keeps the wipe and still cancels the earlier job.
- **Cancel on every SIGTERM.** A preemption would then cancel a job that
  the retry could have reattached to, paying for it twice.
- **Run these as `airflow_operator` with `deferrable=True`.** It needs a
  triggerer that runs author coroutines in a shared process, which ADR 0016
  rejected.
