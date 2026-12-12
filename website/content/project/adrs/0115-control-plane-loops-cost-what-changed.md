---
title: "ADR 0115: the scheduler tick and the pod sweep cost what changed, not what exists"
linkTitle: "0115 · Incremental tick and sweep"
weight: 1150
description: "ADR 0115 amends ADR 0031: the leader keeps its view of active runs between ticks and reads only the runs a committed change or a due timer touched, from a change feed the database writes in the same transaction, with a full resync every minute; the executor's pod sweep stops re-settling pods it already settled and collects finished pods within a budget, with a backlog metric."
---

**Status:** Proposed
**Date:** 2026-12-12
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

What is in place that a change can build on:

- The leader's writes are fenced by a lease term (ADR 0106), so only one
  process plans at a time and a new leader can start from a clean read.
- The database already keeps a transaction ordered feed: usage events are
  written by a trigger with `pg_current_xact_id()` and read back by snapshot
  `xmin` (ADR 0096, migration 055), so out of order commits are handled
  without a lock.
- `BenchmarkActiveRunsIntegration` (#2324) measures the tick's read against a
  real Postgres.

## Decision

### 1. A change feed written by the database

A small table `plan_changes (xid xid8, kind smallint, key uuid)` with a primary
key on all three columns records, for every committed write that can change a
planning decision, what it touched:

- a row of `task_instances` (its `dag_run_id`), on insert, delete, or an update
  of a column the planner reads;
- a row of `dag_runs` (its id), on insert, delete, or an update of its state,
  conf or version;
- a row of `dags` (paused, `max_active_runs`, the current version), `pools` or
  the tenant suspension and share columns (their id). `max_active_tasks` and
  the other per-DAG limits come from the version's spec, which never changes,
  so a run's version change is what covers them.

Triggers write it, like the usage events, so every Go path that changes those
rows is covered without being edited, and `ON CONFLICT DO NOTHING` keeps one
row per key per transaction however many task instances a statement touched.
The trigger fires only for an update of a column the planner reads (`UPDATE OF`
with that list), so heartbeats and log pointer writes add nothing. It is a row
trigger: `UPDATE OF` cannot be combined with the transition tables a statement
trigger would need. `xid8` is 64 bits and does not wrap. A test
asserts that the list matches the columns of `ListTaskInstancePlanStateByRuns`
and of the run projection, so a new planner input cannot be missed silently.

### 2. The leader keeps its view and reads only what moved

On becoming leader the scheduler loads the full view in one `REPEATABLE READ`
transaction and keeps that transaction's snapshot as the watermark. It loads
the full view again after any tick error, when a snapshot's `xmin` is below
the watermark, or when the database's system identifier or timeline changes (a
failover, which a connection pool does not report otherwise). Each tick then:

1. reads, in one statement that also returns its own snapshot, the feed rows
   whose `xid` is at or above the previous snapshot's `xmax` or is in its list
   of in-flight transactions (`pg_snapshot_xip`). A transaction in flight at
   the previous read is in that list and is read once it commits; a row can be
   read twice, which only marks a run dirty twice;
2. keeps this snapshot as the next watermark. A long transaction, or a
   forgotten prepared one, stays in the in-flight list without widening the
   read; the watermark's age is exported, and past a bound the tick falls back
   to a full read;
3. reloads the runs, task instances, DAG rows, pools and tenants the rows name,
   in the same queries as today scoped to those ids, and adds the runs whose
   timers are due (below);
4. plans the dirty runs against the kept view of all the others.

A run can be blocked with admissible work only by a shared limit: a pool, the
DAG's `max_active_runs` or `max_active_tis_per_dag`, a tenant share or the
dispatch budget of the tick. Such a run stays dirty until it is admitted, and a
change that frees capacity in a pool, a DAG or a tenant marks every run waiting
on it, so it starts on the next tick as it does today, not at the next resync.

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

The leader deletes the feed rows below its watermark in small batches after
each tick. The prune `DELETE` checks the lease term in SQL, as the fenced
writes do (ADR 0106), so a deposed leader whose watermark is ahead cannot
delete rows the new leader has not read yet.

### 3. A full resync every minute

Every `scheduler.resync_interval` (60 s by default) the tick re-reads every
active run in batches, replans each batch, and compares it with the kept view
batch by batch, so the resync never holds a second full view. A difference is logged with the run and the field, counted in
`dexaflow_scheduler_resync_drift_total`, and the fresh view replaces the kept
one. Drift is a bug; the resync bounds its effect to one interval.

### 4. Rollout behind a mode

`scheduler.incremental_tick` takes `off` (today's tick), `shadow` (both run;
the incremental tick's decisions are compared with the full tick's every tick,
any difference is logged and counted, and only the full tick's decisions are
applied) and `on`. Shadow costs the full read and its memory again, so it is
meant for CI and the Lite end to end runs. The default stays `off` for one
release while CI and Lite run `shadow`, then becomes `on` once they report no
drift. The change is accepted when, at 100k active task instances and no
changes, the whole tick (`Step` with its read, against a real Postgres) costs
under 5 ms, and an integration test that deletes a
feed row before the leader reads it sees the resync repair the run.

### 5. The pod sweep skips what it already settled

The reconciler remembers, in memory and by pod UID, the terminal pods it
settled or found already settled, from a sweep or from `SettleFromEvent`, until
the pod is gone. The next sweep skips the database call for them, and only that
call: the pod still feeds the infra confirmation, the settled-run tracker and
the age based collection. A UID names one pod, so a cleared and redispatched
attempt, or a legacy reschedule poke with epoch 0, is never confused with an
earlier one. Skipping changes nothing: the
second settle was already a guarded no-op. A failed settle is not remembered, so
it is retried as now. A new leader starts with an empty memory, which costs its
first sweep the round trips of today.

### 6. Finished pods are collected within a budget

- `executor.collect_settled_run_pods` becomes on by default, and the chart
  grants `deletecollection` on pods to match. The 403 fallback stays for a Role
  managed by hand.
- The age based deletes of the remaining pods run on a small worker pool (4 by
  default) with a per-sweep budget (`executor.pod_gc_budget`, 2000 deletes by
  default, above the 1500 a 30 s sweep needs at 50 finished tasks per second,
  since settled-run collection does not reach the pods of runs still running);
  the one by one deletes of the 403 fallback count against it too. What is
  left waits for the next sweep.
- `dexaflow_executor_finished_pods` reports the finished pods the sweep saw,
  and the chart's PrometheusRule warns when it keeps growing for 15 minutes.

The change is accepted when a benchmark of the sweep against a fake apiserver
with the measured 220 us round trip sustains 50 finished tasks per second on
defaults with a flat backlog.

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

## Consequences

- A tick with nothing changed costs one indexed read of the feed, the heap and
  the totals, instead of one row per active task instance. The leader keeps its
  view in memory between ticks instead of rebuilding it each second, and the
  resync works in batches, so steady memory is one view and the per-tick
  allocation drops.
- Every write the planner cares about inserts one small row more; the settle
  and dispatch benchmarks are run before and after with benchstat, and a perf
  specialist review applies.
- One migration (the table and the triggers, taking the same short lock as
  migration 055, with the same `lock_timeout` and recovery note) and its
  `-- rollback:` marker; a previous release ignores the table.
- The finished pod sweep scales with finished pods per second rather than
  finished pods kept, and a backlog is visible before it hurts.
- With settled-run collection on by default, a failed pod of a settled run is
  deleted on the next sweep instead of after ten minutes, so it can no longer be
  inspected with kubectl; its logs and outcome stay in Dexaflow. The setting
  stays to turn it off.
- Specs and changes that follow: the feed and its triggers with the column
  list test; the kept view, watermark and heap in the scheduler store; the
  resync and drift metric; the shadow mode; the reconciler memory; the GC
  budget, metric, chart default and alert; the scheduler and executor
  configuration pages.
- Open question for review: the bound on the watermark's age past which the
  tick falls back to a full read.
