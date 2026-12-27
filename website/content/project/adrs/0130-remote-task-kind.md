---
title: "ADR 0130: a remote task submits work to an external system and follows it from short pokes, with no pod while it waits"
linkTitle: "0130 · Remote task kind"
weight: 1300
description: "ADR 0130: the remote task kind of the engine runtime. A remote task submits a warehouse query, an HTTP request or an external job under a token written ahead to the task state store, follows it in process for a short attach window, then detaches and exits with a reschedule; each later poke is one short pod that reads the handle, asks for the status once and either reschedules, succeeds or fails. Pokes are jittered, bucketed and held to a per tenant and cluster wide budget; a stop while the task waits records a cancellation that a short cancel pod carries out; a clear also sweeps the earlier job by its tag."
---

**Status:** Accepted (2026-12-27)
**Date:** 2026-12-26
**Relates:** ADR 0002 (pod per task), ADR 0016 (deferrable tasks), ADR 0048 (no user code in the control plane), ADR 0051 (attempt epoch fence), ADR 0053 (admission and placement), ADR 0066 (pools), ADR 0089 (warm pools), ADR 0103 (scheduler waits with no pod), ADR 0115 (incremental tick), ADR 0123 (SIGTERM and a grace), ADR 0124 (task state store), ADR 0126 (Dexa Engine), ADR 0129 (connector contract), #2945, #2963

## Context

Many tasks only orchestrate: they submit a query to a warehouse, call an
HTTP API that answers "accepted" and runs the work later, or start a job
on another system (a Databricks run, a Dataproc batch, a dbt Cloud job),
then wait for it. The wait is seconds to hours; the work done in the task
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
runs, how pokes are paced, what happens to the job on retry, on clear and
on stop, and the measurement that decides whether a per tenant poller is
ever needed.

Three constraints shape it:

- **ADR 0048.** The statement, the request and the job parameters are
  author input. They are sent only from a task pod under the tenant's
  ServiceAccount and NetworkPolicy, never from the control plane, so the
  scheduler cannot poll or cancel an external job for the task.
- **ADR 0126 item 11.** Nothing changes in the scheduler, the executor or
  the default task path before 1.0. Item 10 below needs a scheduler change
  for remote tasks and resolves this openly.
- **ADR 0124 item 2.** A clear deletes the task instance's state in the
  clear's transaction. The handle of a job still running is gone after a
  clear, and the control plane cannot cancel the job itself.

Reliability comes first, then efficiency: the job runs once where the
system allows it, a stop cancels it, a wait never outlives its handle, and
a burst of waiting tasks slows down instead of crowding out other tasks.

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
   - `attach_seconds` (default 120, 0 to 3,600): how long the first pod
     follows the job in process before it detaches (item 4).
   - `poll_interval_seconds` (default 60, 30 to 86,400) and
     `max_poll_interval_seconds` (default ten times the interval, at most
     86,400; at least the interval). The wait after the n-th detached poll
     is `min(interval x 2^n, max)`, shortened by item 5's jitter, so by
     default it backs off from one minute to ten. A cap equal to the
     interval keeps the wait fixed. The cap is the task's maximum
     staleness: the scheduler may poke earlier, never later, apart from
     item 6's budget.
   - `timeout_seconds` (default 86,400, one day; 1 to 2,592,000): how long
     the job may run, counted from the first submit across pokes and
     retries of the same try. An unset timeout never means forever: the
     cap is the task state store's 30 day retention (ADR 0124), since a
     wait that outlives its handle could neither poll nor cancel. On
     timeout the poke cancels the job and fails the attempt.
   - `cancel_on_stop` (default true): whether a stop or a timeout cancels
     the job (item 10).
   - `hold_pool_slot` (default false): whether the task keeps its pool
     slot while it waits with no pod (item 11).

   The statement, the body and the job parameters are bounded (256 KiB,
   64 KiB and 64 KiB) so the handle and the spec stay small. Templates use
   the engine's native render subset shared with the Bash pilot (#2943);
   the engine has no interpreter, so a template outside the subset is a
   compile error.

2. **The handle.** One key of the task state store, `dexaflow.remote`, holds
   a versioned JSON record: `v` (1), `phase` (`submitting`, `running`,
   `succeeded`, `failed`), the submit `token`, the system's `job_id` once
   known, the `try_number` that submitted it, `submitted_at`, the last
   status and, once done, the result. It stays far under the store's 64 KiB
   value limit. A reader that meets a `v` it does not know stops with a
   contract error instead of guessing.

   Polling is a pure function of the handle and the connection: given the
   same record, any process that polls (a poke pod today, a poller later)
   asks the same request and reaches the same next record. Nothing a poll
   needs lives outside the record.

   Only the holder of the task's wait lease writes the record. Today the
   lease is the live attempt, fenced by its attempt epoch (ADR 0124 item 4,
   ADR 0051), so a superseded pod cannot overwrite the record of the
   attempt that replaced it. A later poller holds the lease the same way
   (item 13); the record never has two writers.

3. **A poke runs one step of a state machine.** The engine reads the handle
   and acts on its phase:

   - No handle: run the orphan sweep of item 9, write `submitting` with a
     fresh random token, submit with that token, write `running` with the
     job id, then follow it (item 4).
   - `submitting` (the previous attempt died between submit and the
     second write): submit again with the same token. The `submitting`
     write is fenced and comes before the submit, so a superseded pod
     never submits. What the resubmit guarantees depends on the
     connector's class, which each connector declares (ADR 0129) and its
     docs name, as the sinks of ADR 0127 do:
     - **idempotent**: the system dedupes on a client token (BigQuery's
       client chosen job id, Databricks' idempotency token, Snowflake's
       request id), so the resubmit returns the first job. Generic HTTP is
       idempotent only where the server honors an idempotency key header,
       which carries the token.
     - **at least once**: the connector looks the job up by the token tag
       of item 9 and submits only if none is found. The lookup and the
       submit are not one atomic step, and a system's tag search can lag
       behind a submit, so a job submitted just before the pod died can be
       missed and run twice. Generic HTTP without an idempotency key is in
       this class.
   - `running`: ask the status once. Still running: reschedule at item 5's
       next poke time, writing the record only if the status changed.
       Done: write `succeeded` with the result and exit 0. Failed: write
       `failed` with the system's message and exit with a failure, so the
       task's retries apply.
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

4. **Attach, then detach.** One kind covers short and long jobs. The pod
   that submits follows the job in process for `attach_seconds`: it polls
   every 5 s for the first 30 s and every 10 s after, and a job that ends
   in that window costs one pod and no reschedule, with the latency of an
   attached operator. When the window closes with the job still running,
   the pod reschedules (item 3) and exits; from then on each poke is a new
   short pod. `attach_seconds: 0` detaches right after the submit, for
   jobs known to be long. A retry of a lost attached pod reattaches like
   any poke and does not open a new window. While attached the task holds
   its pod and its pool slot, as any running task does.

5. **Jitter and buckets.** The next poke time is the backed off wait
   shortened by a uniform draw of up to 20%, then moved down to a bucket
   boundary: `truncate(now + wait x (1 - 0.2u), bucket)`. Both steps only
   shorten the wait, so `max_poll_interval_seconds` stays the maximum
   staleness of the job's status. The jitter spreads the tasks of one run
   that were submitted together. The bucket is the scheduler's 1 s tick.
   A 5 s bucket was measured (item 13): with one redispatch statement per
   task instance it gathers a bucket's pokes into one tick of five, and at
   10,000 tasks on a fixed minute it raised the tick p95 from 467 ms to
   1,351 ms and the poke delay p95 from 3.1 s to 5.6 s. A wider bucket is
   measured again once item 7's batched redispatch exists, and adopted
   only if it lowers the tick cost there. The function is pure (the caller
   passes the clock and the draw), and the mean wait at the cap is
   `0.9 x cap - bucket / 2`, which the projected rate of item 13 uses.

6. **An enforced poke budget.** Each poke that a warm worker does not take
   is a pod create and a delete. The scheduler holds two token buckets for
   remote pokes: one per tenant and one for the whole installation,
   refilled at `engine.remote.poke_rate_per_tenant` (default 5 a second)
   and `engine.remote.poke_rate` (default 20 a second, two fifths of the
   dispatch client's 50 requests a second under the cluster profile), each
   holding one second of its rate. The redispatch step takes due remote
   pokes oldest first, round robin across tenants, while both buckets have
   tokens; the rest stay due and are taken in the next tick. So past the
   budget the waits stretch and the staleness grows; no poke is dropped,
   no task fails for it, and other tasks keep their share of the dispatch
   client. Attached work (item 4) and the first submit are not pokes and
   do not take tokens. The buckets live in the leader's memory: a failover
   starts them full, which is at most one second of burst. With
   `scheduler.lease_fencing` off, two schedulers that both believe they
   lead can briefly double the budget until one steps down; that is
   accepted, since the budget protects the dispatch client and does not
   decide correctness. The scheduler
   exports the pokes taken and deferred and the oldest due poke's age, per
   tenant and in total.

7. **Fewer writes per poke.** A detached poke that finds the job still
   running costs, on top of the pod: the spec read, the running report, the
   handle read and the reschedule.

   - The handle is written only when its record changes (a new status, a
     phase change); a poll count is not kept.
   - A poke that ends before the agent's first heartbeat interval sends no
     heartbeat; the running report and the reschedule show it alive.
   - The redispatch of due remote pokes is one statement per tick that moves
     the tick's due task instances to `queued` and returns them, instead of
     one statement per task instance.
   - A poke that reschedules emits no usage event. The reschedule's update
     adds the poke's pod seconds to the attempt, and the attempt's one
     usage event, when it ends, carries the sum and the number of pokes.

8. **Retries reattach.** A pod lost during a poke (preemption, OOM, a lost
   node) leaves the handle in `running`. The retry reads it and polls the
   same job: the external work runs once, apart from the window of item 3
   for an at least once connector. Retries are the task's own
   (`retries`, `retry_delay`); a failed job is a failed try.

9. **A clear finds the earlier job by its tag.** Every submit tags the job
   with the task instance (`dexaflow_ti`, the task instance id) and the
   token (`dexaflow_token`) where the system supports tags or labels
   (BigQuery labels, Databricks run tags, Snowflake query tags). A clear
   of a waiting remote task records a cancellation first (item 10); the
   sweep is the backstop for a cancellation that could not run. After a
   clear the handle is gone, so the first attempt has no handle. Before it
   submits, it asks the connector for the jobs still running with its
   `dexaflow_ti` tag and cancels each one (when `cancel_on_stop` holds).
   The search covers only running jobs, in the project or account of the
   task's connection. A search that fails (an error, a timeout, a denied
   permission) fails the poke, so the task never submits over a blind
   spot; it is retried as any failed try. A connector whose system has no
   such search declares it in its capabilities (ADR 0129); for it, the
   earlier job runs to its end unless item 10's cancellation reached it,
   and the docs of that connector say so. The store is not changed: the
   wipe on clear stays as ADR 0124 decided.

10. **Stop cancels the job, with or without a pod.** The agent knows why it
    stops a task (ADR 0123 item 4) and writes the reason to a file named by
    `DEXAFLOW_STOP_REASON_FILE` before it sends SIGTERM: `requested` (mark
    failed, a clear of a running task, a stopped run), `timeout`, or
    `shutdown` (the kubelet's SIGTERM: pod deletion, a preemption). During
    a poke or an attached wait, the engine cancels the job on `requested`
    and `timeout` when `cancel_on_stop` holds, and never on `shutdown`: the
    retry reattaches instead, which is the point of item 8.

    A stop that lands while the task waits with no pod reaches no engine,
    so the stop itself records the cancellation. In the transaction that
    moves a waiting remote task instance out of `up_for_reschedule` (mark
    failed or success, a clear, a stopped run, a deleted run, the timeout),
    the server copies the handle into a `remote_cancellations` row (tenant,
    task instance, try, the handle, the connection id, attempts, next
    attempt time) when `cancel_on_stop` holds. The dispatcher launches a
    short cancel pod for each row, under the tenant's ServiceAccount and
    NetworkPolicy, with the task's declared connection: the engine runs
    `cancel` on the handle and exits. A cancel that fails is retried with
    backoff for an hour; the row then ends as abandoned with the system's
    message, shown on the task instance, and a metric counts it. A job
    already finished makes the cancel a no op. The cancel pod takes a
    token of item 6's budget like a poke.

    A cancel always targets one job: the job id of the copied handle or,
    for a handle copied in phase `submitting` (no job id yet), the job
    found by its token, through the connector's idempotent resubmit lookup
    or the `dexaflow_token` tag of item 9. Finding none ends the row as
    done. Since the row names one job id or token, it can never cancel the
    job that a new attempt submitted after a clear.

    The cancel pod needs only the engine image and the connection: not the
    DAG version, the task spec or the run, so a deleted run or a
    deregistered DAG can still be cancelled. When the connection itself
    was deleted, the row ends as abandoned at once with that reason. The
    row stores the handle and the connection id, never connection fields
    or secrets; the pod gets the connection's typed fields at launch, as a
    task does (item 12). Done and abandoned rows are kept 30 days, the
    task state store's retention, then deleted.

    This is a scheduler and dispatcher change, which ADR 0126 item 11
    forbids before 1.0. This ADR supersedes item 11 for remote tasks only:
    the change runs only for task instances of type `remote`, which
    register refuses while `experimental.engine` is off, so the default
    path does not change, and it ships after 1.0 with the rest of the
    remote kind (F3). Detached waiting ships only together with this
    cancel path: a build without it keeps `attach_seconds` as the whole
    wait and refuses `attach_seconds: 0`.

11. **Pool slot while waiting.** A task waiting in `up_for_reschedule` does
    not occupy a pool slot today, as in Airflow: a pool bounds the pods.
    With `hold_pool_slot`, a remote task keeps its slot from its first
    dispatch until it ends, so a pool bounds the jobs running in the
    external system (a warehouse's concurrency limit). The pool's occupied
    count adds the waiting remote task instances that hold their slot; a
    waiting task never takes a new slot to poke. The same supersession of
    item 10 covers this change.

12. **Never in the control plane.** Submit, poll and cancel run in a task
    pod, in the engine runtime, with the typed fields of exactly the
    connections the task declares (ADR 0129 item 5). The scheduler only
    honors the reschedule time the attempt reported and launches cancel
    pods; it never polls or cancels itself, and no process holds the jobs
    of several tasks. For `http`, the request goes to the connection's host
    only: a redirect to another host is not followed, a status URL the
    system returns is followed only when it is on the connection's host,
    and a header the DAG sets never replaces the connection's
    authentication header (the connection's headers are applied last).

13. **Footprint and the per tenant poller.** While it waits a remote task
    holds no pod: one task instance row in `up_for_reschedule` and one state
    store row of under a kilobyte. Each poke costs a pod start, or a warm
    worker (ADR 0089) when the DAG has one. A per tenant poller (one engine
    process per tenant, in a pod under the tenant's ServiceAccount and
    NetworkPolicy, holding the handles of many waiting tasks) is the
    condition ADR 0016 names to revisit deferrable execution.

    The measurement (#2945) ran the real scheduler, dispatcher and
    execution store against Postgres 16 with the pod replaced by the calls
    of one poke (harness `test/load/remote_waits`). The pokes are
    simulated: the numbers below are the control plane and database side
    of a poke, not the pod's.

    Two rounds, both on Postgres 16 with all migrations, a 1 s tick, the
    cluster profile's buffered dispatch (512 slots, 16 workers) and a 2 s
    simulated poke. The first (2026-12-26) had no jitter and the full tick;
    the second (2026-12-27, a 4 core container shared with Postgres) adds
    the herd, the jitter, the buckets, the incremental tick of ADR 0115 and
    the lean poke of item 7.

    | round, waiting tasks, wait, mode | pokes/s | tick p50 / p95 | poke delay p95 | control plane + Postgres cores | DB tx per poke |
    |---|---:|---:|---:|---:|---:|
    | 1, 10,000, no poke due | 0 | n/a / 29 ms | n/a | 0.04 | n/a |
    | 1, 1,000, 600 s | 1.6 | n/a / 13 ms | n/a | 0.02 | 11 to 15 |
    | 1, 10,000, 600 s | 16 | n/a / 67 ms | n/a | 0.12 | 11 to 15 |
    | 1, 10,000, fixed 60 s | 154 | n/a / 356 ms | n/a | 0.65 | 11 to 15 |
    | 2, 10,000, 600 s, full tick | 16.5 | 54 / 76 ms | 2.1 s | 0.05 + 0.06 | 11.5 |
    | 2, 10,000, 600 s, incremental | 16.4 | 44 / 82 ms | 3.0 s | 0.02 + 0.06 | 11.7 |
    | 2, 10,000, 600 s, incremental, lean | 16.4 | 39 / 84 ms | 3.0 s | 0.02 + 0.05 | 9.6 |
    | 2, 10,000, fixed 60 s, full tick, no jitter | 157 | 289 / 508 ms | 3.2 s | 0.17 + 0.43 | 10.9 |
    | 2, 10,000, 60 s, incremental, jitter, 5 s buckets | 176 | 374 / 1,351 ms | 5.6 s | 0.20 + 0.53 | 10.7 |
    | 2, 10,000, 60 s, incremental, jitter | 169 | 295 / 467 ms | 3.1 s | 0.17 + 0.47 | 10.9 |
    | 2, 10,000, 60 s, incremental, jitter, lean | 169 | 300 / 623 ms | 3.1 s | 0.16 + 0.40 | 9.0 |

    The 600 s rows see the seeded spread of one unjittered wait, since a
    rescheduled poke comes due after the 120 s window; the 60 s rows see
    two waves of rescheduled pokes. WAL was 5 to 6 KB per poke in every
    row; the lean poke cuts transactions by about a sixth and Postgres CPU
    by 15 to 20%, not WAL, which the task instance update dominates. The
    incremental tick halves the control plane's CPU at 10,000 waiting
    tasks and adds about one tick of delay.

    A herd of 1,000 tasks due at one instant (fixed 60 s, either tick)
    made its first pokes within 5.2 to 5.8 s (a 3 s dispatch delay and the
    2 s poke), the longest tick was 1.1 to 1.6 s, and no poke failed.
    Without jitter the second wave put 683 pokes in one 5 s window; the
    jitter cut that to 422 to 448, spread over 12 s at a 60 s wait and over
    two minutes at the default cap.

    A prototype poller held 10,000 jobs in 21 MiB and 0.04 core at a 60 s
    interval; a one shot poke process (read the handle, one status request,
    write it) used about 3 ms of CPU and 4.2 MiB.

    So the control plane is not what limits waiting tasks; Kubernetes is.
    Pod creates a second are waiting tasks over the mean wait, and each
    needs a create on the dispatch client and a delete on the maintenance
    client. Three guards follow: the 30 s floor of `poll_interval_seconds`
    (at 5 s, 1,000 tasks would ask for 200 creates a second), item 6's
    budget, and a register warning, without refusing, when a DAG's remote
    tasks could start more than 5 poke pods a second (one per task per
    mean wait at the cap, across `max_active_runs` runs, 16 when unset).

    The poller is designed, in a new ADR that would supersede item 12's
    last sentence, when one tenant sustains more than 5 poke creates a
    second or the installation more than 20, measured by item 6's metrics
    (pokes taken and deferred), whichever comes first. That ADR keeps what
    this one fixes, so the poller is a new holder of the same state, not a
    new state: the handle record and its version (item 2), polling as a
    pure function of the record, `max_poll_interval_seconds` as the maximum
    staleness the poller must meet, and the state store's write authority
    held by whoever has the wait lease. The poller takes the lease of a
    task instance from the scheduler, fenced by the attempt epoch as a
    pod's lease is, and gives it back on stop or on its own loss. The rate
    is chosen for the dispatch client, not for cost: by an estimate of a
    6 s poke pod at a 100m request, 5 creates a second keep about 30 pods
    and 3 cores of requests, against well under one core for a poller pod.
    The node cost of a pod start was not measured.

14. **Result.** A succeeded poke returns, as the task's XCom return value,
    the job id, the final status, a link to the job where the system has
    one, and the system's statistics the connector maps (rows affected,
    bytes processed or billed). Rows and bytes also go to the outcome
    metrics of #2942. The rows a query returns never travel through XCom;
    a task that needs them writes them where the next task reads them. The
    status message kept in the handle and in the result is cut to 4 KiB.

15. **Experimental and off.** A remote task is an engine task: the server
    refuses a version with one unless `experimental.engine` is on, and the
    compiler refuses it unless `DEXAFLOW_EXPERIMENTAL_ENGINE` is set
    (ADR 0126 item 10).

## Delivery

1. The dag.json shape, its validation, the experimental gate, the poke
   time function of item 5 and the `remote(...)` authoring function of
   `dag.py` (this ADR's first change).
2. The agent contract: the spec on the task spec, the launch of
   `dexaflow-engine remote`, the stop reason file; the engine's state
   machine of items 3 and 4 against a fake connector, with kill injection
   at every step (between the two writes, during a poll, during a cancel).
   Attached only: detached waiting is refused until step 3 lands.
3. The scheduler side, after 1.0: the cancellation rows and cancel pods
   (item 10), the poke budget (item 6), the batched redispatch and lean
   pokes (item 7) and the held pool slot (item 11), each with an
   integration test that a task of another type is untouched.
4. Connectors: asynchronous HTTP (202 and a status URL), BigQuery jobs,
   then a Snowflake or Databricks statement API.
5. The measurement of item 13, rerun on the scheduler side of step 3.

## Consequences

- An orchestration only task costs seconds of pod time per poke instead of
  a pod for the whole wait, with no new component to run; a short job
  costs one pod and returns as fast as an attached operator.
- The external job runs once across retries and lost pods with an
  idempotent connector. With an at least once connector a pod lost right
  after a submit can run the job twice. A stop cancels the job whether or
  not a pod is running; when the cancel fails for an hour the task
  instance says so.
- A burst of waiting tasks slows down instead of crowding out other tasks:
  the jitter spreads it, the budget paces it, and the staleness grows past
  `max_poll_interval_seconds` only while the budget is short.
- The scheduler gains remote specific paths (cancellations, budget, held
  slots). They are reachable only with `experimental.engine` on, and they
  are the only exception to ADR 0126 item 11.
- A wait ends within 30 days at most, the store's retention.

## Alternatives rejected

- **Poll from the scheduler.** It is the cheapest wait, and it is the
  control plane sending author influenced requests with the cluster's
  reach (ADR 0048).
- **A per tenant poller now.** ADR 0126 kept it out until a measured
  workload asks for it; item 13 defines that measurement and what the
  poller must keep.
- **Two kinds, attached and detached.** Authors would have to guess a
  job's length up front. One kind with an attach window serves both, and
  `attach_seconds` is the knob.
- **Only warn on the poke rate.** A warning at register does not stop
  many DAGs that each stay under it from crowding the dispatch client
  together; the budget does.
- **Leave a stop while waiting uncancelled until a poller exists.** The
  job would keep running and billing after a user stopped it, and
  detached waiting is the default. The cancel pod reuses the dispatch
  path and keeps ADR 0048.
- **Keep the handle on clear.** It would change ADR 0124 item 2 for every
  task, and a cleared task would reattach to the job the user meant to
  replace. The cancellation row and the tag sweep keep the wipe and still
  cancel the earlier job.
- **Cancel on every SIGTERM.** A preemption would then cancel a job that
  the retry could have reattached to, paying for it twice.
- **Run these as `airflow_operator` with `deferrable=True`.** It needs a
  triggerer that runs author coroutines in a shared process, which ADR 0016
  rejected.
