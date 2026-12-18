---
title: "ADR 0115: the scheduler tick and the pod sweep cost what changed, not what exists"
linkTitle: "0115 · Incremental tick and sweep"
weight: 1150
description: "ADR 0115 amends ADR 0031: the leader keeps its view of active runs between ticks and reads only the runs a committed change or a due timer touched, from a change feed the database writes in the same transaction, with a full resync every minute; the executor's pod sweep stops re-settling pods it already settled and collects finished pods on its own Kubernetes client within a budget, with a backlog metric."
---

**Status:** Accepted
**Date:** 2026-12-15 (proposed 2026-12-12)
**Amends:** ADR 0031 (scheduler architecture)
**Relates:** ADR 0052 (durable task outcome), ADR 0096 (usage events, the transaction id feed), ADR 0106 (leader writes fenced by a lease term), #1610, #2332, #2324, #2325, #2327, #2329

## Context

ADR 0031 describes a reconciliation loop in the Kubernetes family, but two of
its loops cost in proportion to the size of the system, not to how much of it
changed.

**The tick re-reads every active task instance every second.**
`SchedulerStore.ActiveRuns` (`internal/storage/scheduler_store.go`) lists every
active run, then every task instance of those runs, settled ones included, and
projects each run for the planner. #2325 cut the read to the thirteen columns
the planner uses and dropped the sort, but the read is still one row per task instance
of every active run, every tick. The re-audit measured 0.5 to 0.6 s per tick at
100k active task instances and 1.5 to 2 s at 300k, where a tick allocated
1.6 GiB, over the 512Mi default limit. Most of those rows did not change since
the previous tick.

**The pod sweep re-settles every finished pod every 30 seconds.** The
reconciler (`internal/executor/reconcile.go`) lists the task pods and, for
every terminal pod, records its outcome again: each settle is an attempt- and
epoch-guarded write that is a no-op the second time, but it is still one or two
round trips per pod, every sweep, for the ten minutes the pod is kept. Finished
pods are then deleted one call at a time. The settled-run collection (one
`DeleteCollection` per settled run, `run_settle_collect.go`) exists but is off
by default and needs a chart RBAC verb. The re-audit measured a sustained limit
of about 2.5 tasks per second on defaults and 20 on the Helm busy profile;
above it finished pods pile up and each sweep grows.

**Maintenance shares the dispatch client's token bucket by default.**
`KubeClientSection` (`internal/config/server_execution.go`) limits the dispatch
client to client-go's defaults, 5 QPS with a burst of 10, and the reconciler,
the reapers and the other maintenance loops use that same client unless
`executor.kube_client.maintenance_qps` is set, which it is not by default
(`server_defaults.go`). Every delete the sweep makes is a token pod creation
cannot use.

What is in place that a change can build on:

- The leader's writes can be fenced by a lease term (ADR 0106): with
  `scheduler.lease_fencing` on, the scheduler's writers run on a dedicated pool
  whose sessions carry the term, and the statement triggers of migration 060
  refuse a write from a session tagged with an older term. The setting is off
  by default (`server_defaults.go`), and the trigger returns at once for an
  untagged session, so without it nothing in SQL stops a deposed leader.
- The database already keeps a transaction ordered feed: usage events are
  written by a trigger with `pg_current_xact_id()` and read back by snapshot
  `xmin` (ADR 0096, migration 055), so out of order commits are handled
  without a lock. That trigger is gated by a one-row switch table,
  `usage_events_switch`, that the leader writes and the trigger function reads
  first.
- `BenchmarkActiveRunsIntegration` (#2324) measures the tick's read against a
  real Postgres.

## Decision

### 1. A change feed written by the database

A small table `plan_changes (xid xid8, kind smallint, key uuid)` with a primary
key on all three columns records, for every committed write that can change a
planning decision, what it touched:

- a row of `task_instances` (its `dag_run_id`), on insert, delete, or an update
  of a column `ListTaskInstancePlanStateByRuns` selects (`dag_run_id`,
  `task_id`, `state`, `try_number`, `max_tries`, `ended_at`, `reschedule_at`,
  `dispatch_attempts`, `next_dispatch_at`, `last_failure_kind`,
  `infra_confirmed_at`, `infra_attempts`, `branch_decision`);
- a row of `dag_runs` (its id), on insert, delete, or an update of a column the
  run projection reads: `run_id`, `logical_date`, `trigger`, `tenant_id`,
  `queued_at` (the order of `ListActiveDagRuns`), `state` and `dag_version_id`.
  `conf` is not one of them: the planner never reads it;
- a row of `dags` (paused, `max_active_runs`, the current version), `pools` or
  the tenant suspension and share columns (their id). `max_active_tasks` and
  the other per-DAG limits come from the version's spec, which never changes,
  so a run's version change is what covers them.

Triggers write it, like the usage events, so every Go path that changes those
rows is covered without being edited, and `ON CONFLICT DO NOTHING` keeps one
row per key per transaction however many task instances a statement touched.
The update trigger names its columns (`UPDATE OF`) and adds a `WHEN` clause,
`OLD.c IS DISTINCT FROM NEW.c OR ...` over the same list, because `UPDATE OF`
fires for a column that is assigned even when its value does not change; so
heartbeats, log pointer writes and an idempotent rewrite of the same state add
nothing. It is a row trigger: `UPDATE OF` cannot be combined with the
transition tables a statement trigger would need, so a statement that fans out
over 10k task instances calls it 10k times, each an insert that conflicts on
the same key after the first. `xid8` is 64 bits and does not wrap.

The column lists are not written twice. A test builds them from the
projection, the columns `ListTaskInstancePlanStateByRuns` selects and the
`dag_runs` fields `projectRunState` and the order of `ListActiveDagRuns` read,
and compares them with the trigger definitions in the catalog, so a new
planner input cannot be missed silently.

Recording is gated by a switch, as migration 055 gates usage events: a one-row
`plan_changes_switch (enabled_until timestamptz)` that the trigger function
reads first, returning before anything else when `enabled_until` is null or
past. A trigger `WHEN` clause cannot hold a subquery, so the check is the
function's first statement, as in `record_usage_event`. A leader in `shadow` or
`on` sets `enabled_until` five minutes ahead and renews it every 30 s; a leader
in `off` clears it. Nobody else writes it, so with the mode `off`, after a
rollback to `off`, or after a downgrade to a release that does not know the
table, recording stops within five minutes and the feed stops growing. The
leader renews it before a tick's feed read, and if it finds the switch already
expired it treats the gap as lost feed rows and loads the full view again (§2).

### 2. The leader keeps its view and reads only what moved

On becoming leader in `shadow` or `on`, the scheduler first sets the switch,
then waits until `pg_snapshot_xmin(pg_current_snapshot())` is above the xid of
the transaction that set it, so no transaction that read the switch as off is
still running, and only then loads the full view in one `REPEATABLE READ`
transaction and keeps that transaction's snapshot as the watermark.

The feed read, the snapshots and the reloads go to the primary, never to the
read replica of `database.read_url` (#2331): a replica's snapshot and xid
counter are not the primary's, and its lag would read as missing rows.

It loads the full view again after any tick error, after an expired switch,
and on a failover. A failover is detected by the xid counter going backwards,
`pg_snapshot_xmax(new) < pg_snapshot_xmax(watermark)`, since promoting an
asynchronous replica can lose the last commits and move the counter back; and,
where the application role may call them, by a change of the system identifier
(`pg_control_system()`) or the timeline (`pg_control_checkpoint()`), which a
connection pool does not report otherwise. Some managed Postgres offerings do
not grant those functions to an application role, so the leader checks them
once at start, logs when they are refused and then relies on the xid counter
alone. The same failover event clears the pod sweep's memory (§5), since the
settles it remembers may be among the lost commits.

`scheduler.incremental_tick` other than `off` requires
`scheduler.lease_fencing`: configuration validation refuses to start with it
off, because only a term-tagged session is fenced in SQL (migration 060), and
the feed's prune and every write planned from a kept view rely on that
fence: a deposed leader still planning from its view must not write.

Each tick then:

1. reads, in one statement that also returns its own snapshot, the feed rows
   whose `xid` is at or above the previous snapshot's `xmax` or is in its list
   of in-flight transactions (`pg_snapshot_xip`). A transaction in flight at
   the previous read is in that list and is read once it commits; a row can be
   read twice, which only marks a run dirty twice;
2. keeps this snapshot as the next watermark. A long transaction, or a
   forgotten prepared one, stays in the in-flight list without widening the
   read and holds back the prune below. There is no fallback to a full read on
   the watermark's age: the age of its `xmin` and the size of `plan_changes`
   are exported, and the chart's PrometheusRule warns on either past a bound,
   which is a problem for the operator (a stuck transaction) that a full read
   would not solve;
3. reloads the runs, task instances, DAG rows, pools and tenants the rows name,
   in the same queries as today scoped to those ids, and adds the runs whose
   timers are due (below);
4. plans the dirty runs against the kept view of all the others.

A run can be blocked with admissible work only by a shared limit: a pool, the
DAG's `max_active_runs` or `max_active_tis_per_dag`, a tenant share or the
dispatch budget of the tick. Such a run stays dirty until it is admitted, and a
change that frees capacity in a pool, a DAG or a tenant marks every run waiting
on it, so it starts on the next tick as it does today, not at the next resync.
The same holds for a run the tick passed over for fairness rather than
capacity: a run left out by the tenant turns of
`scheduler.max_runs_per_tenant_per_tick` (`tenantTurns`, `tenant_fairness.go`)
and the run a deferred dispatch left behind (`deferredRun`) stay dirty until
the tick plans them.

A run's planning also reads other runs. An external wait is woken by its
target's state in the snapshot (`settledInSnapshot`,
`internal/scheduler/external_wait.go`), so the kept view holds an index from
target (tenant, DAG and logical date, as `targetKey` builds it) to its
waiters, and a change to run B marks dirty every run A that waits on B.

Pool occupancy, active task counts, tenant shares and external waiters are
kept as totals updated with each reloaded run, instead of walked over the
whole view every tick as `activePoolCounts`, `activeTasks` and `tenantPlan`
do today. The acceptance benchmark measures the whole `Step`, not only the
read.

The planner rules that depend on the clock (a retry delay, `reschedule_at`,
`next_dispatch_at` and the dispatch backoff, a stalled run, `latest_only`,
the planner's `InfraConfirmMaxWait` valve, and the reschedule time at which an
external wait reads its target) register
the time they next need to look at a run in an in-memory heap; a run whose time
has come is planned even with no change. A rule that reads the clock without
registering a time is caught by the shadow comparison below and, at worst, acts
at the next resync.

The leader prunes the feed after each tick, in small batches, on its
term-tagged pool. It deletes only rows with `xid < pg_snapshot_xmin(watermark)`,
never up to the watermark's `xmax`: a transaction in the watermark's
`pg_snapshot_xip` can commit between the read and the `DELETE`, and its rows,
below `xmax`, have not been read yet. An integration test holds a transaction
open across a read, commits it before the prune and checks that its rows
survive the prune and are read by the next tick. The `plan_changes` table
carries the fence trigger of migration 060, so a deposed leader cannot delete
rows the new leader has not read yet. With the switch off, a leader in `off`
deletes the remaining rows the same way, so a rollback to `off` leaves an
empty table.

### 3. A full resync every minute

Every `scheduler.resync_interval` (60 s by default) the tick re-reads every
active run in batches and compares, for each run, the fresh projection (the
`RunState` the store builds) with the kept one, so the resync never holds a
second full view. It compares projected state, not a replan of each batch,
since a batch planned against a view that is partly older than itself would
report differences that are not drift.

Each batch reads with its own snapshot, newer than the kept view's watermark. A
run with feed rows whose xid is committed in the batch's snapshot but not in
the watermark changed in between: the resync skips it, since the next tick
reloads it as a dirty run. Once every batch is read, the totals (pool
occupancy, active task counts, tenant shares, the external waiter index) are
rebuilt from scratch over the kept view and compared with the ones kept
incrementally.

A difference is logged with the run or total and the field, counted in
`dexaflow_scheduler_resync_drift_total`, and the fresh value replaces the kept
one. Drift is a bug; the resync bounds its effect to one interval.

### 4. Rollout behind a mode

`scheduler.incremental_tick` takes `off` (today's tick), `shadow` and `on`.
Shadow needs the planner split into a plan and an apply: today `advance`
(`internal/scheduler/scheduler.go`, called through `advanceSafely` in
`run_creation.go`) writes as it plans, materializing, starting and finalizing
runs and dispatching tasks as it goes. With the split, the full tick and the
incremental tick each produce the set of writes and dispatches they would
make, computed with one `now` and one run order, and the two sets are
compared; any difference is logged and counted, and only the full tick's set
is applied. Shadow costs the full read and its memory again, so it is meant
for CI and the Lite end to end runs.

The default stays `off` for one release while CI and Lite run `shadow` and
production installs may opt in to `on` (with `lease_fencing`); it becomes `on`,
with `lease_fencing` on by default in the same release, only once CI and Lite
report no shadow difference and the opted-in production installs report a
`dexaflow_scheduler_resync_drift_total` of zero. The change is accepted when,
at 100k active task instances and no changes, the whole tick (`Step` with its
read, against a real Postgres) costs under 5 ms, and an integration test that
deletes a feed row before the leader reads it sees the resync repair the run.

### 5. The pod sweep skips what it already settled

The reconciler remembers, in memory and by pod UID, the terminal pods it
settled or found already settled, from a sweep or from `SettleFromEvent`, until
the pod is gone. A pod whose settle answered `errAttemptStarted` (a newer
attempt started since the pod was read, `pending_bound.go`) is remembered too:
its attempt is over and a second settle would answer the same. The next sweep
skips the database call for them, and only that call: the pod still feeds the
infra confirmation, the settled-run tracker and the age based collection. A UID
names one pod, so a cleared and redispatched attempt, or a legacy reschedule
poke with epoch 0, is never confused with an earlier one. Skipping changes
nothing: the second settle was already a guarded no-op. A failed settle is not
remembered, so it is retried as now.

The sweep and `SettleFromEvent` run concurrently, so the map is behind a lock.
It is cleared when the process loses leadership and on a failover (§2), and a
new leader starts with an empty memory, which costs its first sweep the round
trips of today.

### 6. Finished pods are collected within a budget, on their own client

- Maintenance gets its own Kubernetes client by default:
  `executor.kube_client.maintenance_qps` defaults to 100 and
  `maintenance_burst` to 200, so the sweep's deletes never take tokens from
  pod creation, which keeps its 5 QPS bucket. Setting `maintenance_qps` to 0
  still shares the dispatch client, as before, and validation warns that the
  GC budget then comes out of dispatch.
- `executor.collect_settled_run_pods` becomes on by default, and the chart
  grants `deletecollection` on pods to match. The 403 fallback stays for a Role
  managed by hand.
- The age based deletes of the remaining pods run on a small worker pool (4 by
  default) and take their tokens from the maintenance client's bucket. The
  per-sweep budget is expressed against that bucket:
  `executor.pod_gc_share` (0.6 by default) of the tokens it refills in one
  sweep interval, 1800 deletes per 30 s sweep at the default 100 QPS, above the
  1500 a sweep needs at 50 finished tasks per second, since settled-run
  collection does not reach the pods of runs still running. The rest of the
  bucket stays for the pod list, the reapers and the other maintenance loops.
  The one by one deletes of the 403 fallback count against the budget too.
  What is left waits for the next sweep. On a shared client the same share of
  5 QPS is 90 deletes per sweep, which is why sharing is no longer the default.
- `dexaflow_executor_finished_pods` reports the finished pods the sweep saw,
  and the chart's PrometheusRule warns when it keeps growing for 15 minutes.

The change is accepted when a benchmark of the sweep, running through the real
client-go rate limiters of both clients against a fake apiserver with the
measured 220 us round trip, sustains 50 finished tasks per second on defaults
with a flat backlog, while pod creation at the same rate is never delayed by
the dispatch client's limiter waiting on a maintenance call.

## Alternatives considered

- **A change sequence column on each run.** Bumping `dag_runs.change_seq` from
  every task instance write takes the run's row lock in every settle, which
  serializes the settles of a wide fan-out on one row. The feed table only
  inserts.
- **An `updated_at` column read with `>`.** Timestamps commit out of order and
  repeat, so a reader that advances past a value misses a transaction that
  committed later with an earlier time. The transaction id feed is the same
  technique ADR 0096 already relies on.
- **`LISTEN`/`NOTIFY` to wake the loop.** Useful only to wake the tick early,
  and `LISTEN` needs a session connection, which PgBouncer in transaction mode
  does not keep. The one second tick reading a small feed is cheap enough; it
  can be added later as a wake-up only.
- **Planning dirty runs in parallel.** Pools, `max_active_tasks` and tenant
  fairness are shared budgets across runs, so parallel planning needs a shared
  allocator. The target is met without it; it is left until a profile shows
  planning, not reading, dominates.
- **Only excluding settled rows from the read.** It shrinks the read but keeps
  it proportional to the live work, which is the case that grows with load.
- **A full read when the watermark gets old.** It costs the most exactly when
  a stuck transaction already strains the database, and it does not unstick
  anything; an alert on the `xmin` age and the feed's size does.
- **Pruning in every mode instead of a switch.** It keeps the feed small while
  a Dexaflow leader runs, but not after a downgrade to a release that knows
  nothing of the table, where the triggers would write forever.

## Consequences

- A tick with nothing changed costs one indexed read of the feed, the heap and
  the totals, instead of one row per active task instance. The leader keeps its
  view in memory between ticks instead of rebuilding it each second, and the
  resync works in batches, so steady memory is one view and the per-tick
  allocation drops.
- Every write the planner cares about inserts one small row more, and a fan-out
  statement calls the row trigger once per row. The settle, dispatch and
  dispatch fan-out benchmarks are run before and after with benchstat. The
  primary key leads with `xid`, so concurrent inserts land on the rightmost
  leaf of the index; the benchmarks run with concurrent writers to show
  whether that page becomes a point of contention. `plan_changes` is set to
  `autovacuum_vacuum_scale_factor = 0` with a fixed
  `autovacuum_vacuum_threshold`, since a table that is mostly inserted and
  deleted stays small and a proportional threshold would let dead rows pile up.
- One migration (the table, the switch and the triggers) and its `-- rollback:`
  marker; a previous release ignores the tables and, once the switch expires,
  the triggers write nothing. `CREATE TRIGGER` takes a SHARE ROW EXCLUSIVE lock
  on each of five hot tables (`task_instances`, `dag_runs`, `dags`, `pools`,
  `tenants`), which waits behind the writes in flight and holds new writes
  until the file commits. The migration sets the same 5 s `lock_timeout` and
  carries the same recovery note as migration 055, and the release notes ask
  for it to run in a quiet window, with the scheduler scaled down or idle, and
  with `incremental_tick` left `off` until it has applied.
- The finished pod sweep scales with finished pods per second rather than
  finished pods kept, and a backlog is visible before it hurts. Maintenance
  moves to its own token bucket by default, so a cluster's apiserver sees up to
  100 QPS more from the control plane at a busy sweep; the busy profile can
  raise or lower it.
- With settled-run collection on by default, a failed pod of a settled run is
  deleted on the next sweep instead of after ten minutes, so it can no longer be
  inspected with kubectl; its logs and outcome stay in Dexaflow. The setting
  stays to turn it off.
- `incremental_tick` other than `off` now needs `lease_fencing`, so an install
  that opts in gets the dedicated, term-tagged scheduler pool of ADR 0106.
- Specs and changes that follow: the feed, its switch and its triggers with the
  column list test built from the projection; the plan and apply split of
  `advance`; the kept view, watermark, failover check, external waiter index
  and heap in the scheduler store; the prune and its test; the resync and drift
  metric; the shadow mode; the reconciler memory; the maintenance client
  default, the GC budget, metric, chart default and alerts; the scheduler and
  executor configuration pages.

## Amendment (2026-12-15): notes from the implementation

- **A pod whose settle answered `errAttemptStarted` is not remembered** (§5
  said it would be). That answer means a Pending bound's attempt started
  after the sweep read the pod: the attempt is live, not over, and its pod's
  real end must still be settled when it comes. Remembering the pod's UID
  would skip that settle for as long as the pod exists, so `settleOnce` in
  `internal/executor/reconcile.go` remembers only a settle that succeeded.
- **The memory never decides a delete.** A remembered pod is settled once
  more right before the sweep deletes it, on its age or with its settled run,
  and kept when that fails. With `incremental_tick` off nothing detects a
  failover to clear the memory (§2), and the pod is the only signal of an
  outcome a failover lost.
- **The horizon is an id taken after the switch, not the switch's own** (§2).
  A `READ COMMITTED` writer given an id after the switch's can run its
  trigger before the switch commits, read it as off and write no row, and
  `pg_snapshot_xmin` can pass the switch's id while that writer still runs.
  The leader takes a new id in a transaction of its own once the switch has
  committed and waits for the horizon to pass it: every writer that read the
  switch as off was given its id before that. A load after a tick error does
  not wait again while the switch stayed on in the same leadership.
- **A failover is read from the current timeline and the start time** (§2).
  `pg_control_system()`'s system identifier does not change when a replica is
  promoted, and `pg_control_checkpoint()` reports the new timeline only after
  the next checkpoint. The leader compares the first eight characters of
  `pg_walfile_name(pg_current_wal_lsn())`, which a promotion moves at once,
  and `pg_postmaster_start_time()`, which a restart moves, with the system
  identifier kept only to tell another cluster apart. All but
  `pg_control_system()` are granted to every role by default.
