---
title: DexaflowPlanFeedXminStuck
weight: 190
description: What DexaflowPlanFeedXminStuck means and what to do when it fires.
---

**Symptom.** `dexaflow_scheduler_plan_feed_xmin_age_seconds`, how long the
xmin of the plan feed watermark has not moved, is over
`metrics.prometheusRule.thresholds.planFeedXminAgeSeconds` (600 by default).
The scheduler leader prunes the `plan_changes` feed only below that xmin
([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)), so a
transaction that stays open holds every row written since it began. The
series exists only while `scheduler.incremental_tick` is `shadow` or `on`.

**Impact.** Nothing fails yet. The feed grows, each read of it scans more
rows, and the same open transaction also holds back vacuum on every table.

**First commands.**

```sql
SELECT pid, usename, application_name, state, now() - xact_start AS open_for, left(query, 80)
FROM pg_stat_activity
WHERE backend_xid IS NOT NULL OR backend_xmin IS NOT NULL
ORDER BY xact_start
LIMIT 10;

SELECT slot_name, xmin, catalog_xmin FROM pg_replication_slots;
SELECT gid, prepared FROM pg_prepared_xacts;
```

**Decide.**

- A session `idle in transaction`, a long report or a `pg_dump` on the
  primary: end it (`SELECT pg_terminate_backend(<pid>)`) or move it to a
  replica, and set `idle_in_transaction_session_timeout`.
- A replication slot or a forgotten prepared transaction holding `xmin`:
  drop the slot or roll the transaction back.
- A standby with `hot_standby_feedback` on reports its own oldest query as
  the primary's horizon: look for long queries there.
- If nothing can be ended soon, set `scheduler.incremental_tick: off`: the
  next leader clears the switch and empties the feed once the transaction
  ends.
