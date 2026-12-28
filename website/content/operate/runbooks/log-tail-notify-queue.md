---
title: DexaflowLogTailNotifyQueueFilling
weight: 186
description: What DexaflowLogTailNotifyQueueFilling means and what to do when it fires.
---

**Symptom.** `dexaflow_log_tail_notify_queue_usage`, the value of
`pg_notification_queue_usage()` the live log tail reads every 10 seconds,
has been over 0.5 for 10 minutes. It applies to the Postgres datastore,
where the live tail runs on `LISTEN/NOTIFY`.

**Impact.** Postgres keeps every notification until every listening session
has read it. The queue fills when one session listens and stops reading,
usually a connection stuck in a long transaction. When it is full, every
`NOTIFY` fails: live log views stop receiving lines. Stored logs, XCom and
scheduling are unaffected, and Dexaflow's own listening connections never
hold a transaction open.

**First commands.**

```promql
dexaflow_log_tail_notify_queue_usage
increase(dexaflow_log_tail_listen_reconnects_total[1h])
```

```sql
SELECT pg_notification_queue_usage();
-- The oldest open transactions: a listening session among them holds the queue.
SELECT pid, application_name, usename, state, xact_start, left(query, 80) AS query
  FROM pg_stat_activity
 WHERE xact_start IS NOT NULL
 ORDER BY xact_start
 LIMIT 10;
```

**Decide.**

- A session that is `idle in transaction` with an old `xact_start` holds the
  queue: end it with `SELECT pg_terminate_backend(<pid>)`. The queue drains
  as soon as it is gone.
- Another application on the same database uses `LISTEN` and fell behind:
  fix it, or give Dexaflow a database of its own.
- Nothing holds a transaction and the usage still climbs: the live tail is
  publishing more than the listeners read. Check that `logs.tail.publish` is
  `on_demand` and how many live log views are open.

Why the live tail runs this way is in [Datastore profiles](/operate/datastore/).
