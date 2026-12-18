---
title: DexaflowPlanFeedRowsHigh
weight: 200
description: What DexaflowPlanFeedRowsHigh means and what to do when it fires.
---

**Symptom.** `dexaflow_scheduler_plan_feed_rows`, the rows the scheduler
leader left in the `plan_changes` feed after its last prune, stayed over
`metrics.prometheusRule.thresholds.planFeedRows` (1000000 by default) for
15 minutes ([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)).
The series exists only while `scheduler.incremental_tick` is `shadow` or
`on`.

**Impact.** Each read of the feed scans more rows and the table and its
index take space. The tick keeps planning correctly.

**First commands.**

```sql
SELECT n_live_tup, n_dead_tup, last_autovacuum FROM pg_stat_user_tables WHERE relname = 'plan_changes';
```

and the control plane's log for `plan feed`.

**Decide.**

- `DexaflowPlanFeedXminStuck` firing as well: a long transaction holds the
  prune back; follow [its runbook](../plan-feed-xmin-stuck/).
- Prune errors in the log, or a stale leader term: look at the leader
  election first ([DexaflowSchedulerStepDowns](../scheduler-step-downs/)).
- A burst of planner writes (a backfill of many runs) fills the feed faster
  than one prune of 20 batches of 5000 rows a tick drains: it drains on its
  own once the burst ends.
- Many dead tuples and no recent autovacuum: check that autovacuum runs on
  the table.
