---
title: DexaflowXComSweepFailing
weight: 185
description: What DexaflowXComSweepFailing means and what to do when it fires.
---

**Symptom.** `dexaflow_xcom_sweep_failures_total` of one server process grew
on three cycles in a row. The sweep runs every 10 minutes on every process
of the Postgres datastore and removes the XCom values past their TTL; on
the Redis datastore it does not run.

**Impact.** Nothing fails for tasks: an expired value is never read. The
expired rows stay in `xcom_values` and `xcom_store` until a cycle succeeds,
so the tables, the WAL and the backups grow. A cycle that fails on one
partition still sweeps the others.

**First commands.**

```promql
increase(dexaflow_xcom_sweep_failures_total[1h])
dexaflow_xcom_table_bytes
increase(dexaflow_xcom_swept_rows_total[1h])
```

```bash
kubectl logs -n <namespace> <pod> | grep 'sweeping expired xcom'
```

```sql
SELECT relname, n_live_tup, n_dead_tup, last_autovacuum
  FROM pg_stat_user_tables
 WHERE relname LIKE 'xcom_values_s%' OR relname = 'xcom_store';
```

**Decide.**

- The log names a lock or a statement timeout: a long transaction holds the
  table. Find it with `pg_stat_activity` (`state = 'idle in transaction'`,
  old `xact_start`) and end it; the next cycle catches up.
- The log names a permission: the database role of the server must own the
  XCom tables, as it does when the server ran the migrations.
- The database is unreachable: see
  [DexaflowSchemaNotReady](../schema-not-ready/) first.

Sizing XCom in Postgres is in [Datastore profiles](/operate/datastore/#sizing-xcom-in-postgres).
