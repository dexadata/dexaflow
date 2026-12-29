---
title: Datastore profiles
linkTitle: Datastore profiles
weight: 32
description: "The two datastore profiles of a Cluster install, Postgres alone or Postgres with Redis: what each keeps where, how to choose, how to size XCom in Postgres, and how to move an install off Redis."
---

A Cluster install keeps short-lived data next to its metadata: XCom values,
the live log tail, the sign-in and API rate limits and the dashboard cache. The `datastore` setting (Helm `datastore`) picks where they live
([ADR 0117](/project/adrs/0117-redis-optional-in-the-cluster-edition/)):

| | `postgres` | `redis` |
|---|---|---|
| **XCom values** | Postgres, written in the same transaction as their index row | Redis, one key per value; the index row in Postgres |
| **Live log tail** | Postgres `LISTEN/NOTIFY`, one listening connection per replica | Redis streams, one per followed attempt |
| **Sign-in rate limits** | an `UNLOGGED` Postgres table shared by every replica | Redis counters |
| **API request limits** (`server.rate_limit`, off by default) | each replica enforces `1/server.rate_limit.replicas` of each budget | one budget shared by every replica |
| **Dashboard and grid cache** | each replica's memory | Redis, shared by every replica |
| **Services to run** | Postgres | Postgres and Redis ([Redis requirements](/operate/redis/)) |

Unset, `datastore` means `redis` when `redis.*` is configured and `postgres`
otherwise, in the server and in the chart. Since 0.6.3 a new install that
sets no `redis.*` therefore runs on Postgres alone, and an install whose
values already set `redis.url`, `redis.existingSecret`, `redis.sentinel` or
`redis.cluster` keeps Redis on upgrade: an existing values file never changes
profile on its own. Before 0.6.3 the chart refused to render without Redis
unless `datastore: postgres` was set. Scheduling, dispatch, pools and leader election live in
Postgres in both profiles.

Local always runs the Postgres profile, with the log tail in process
([ADR 0026](/project/adrs/0026-lite-datastore-no-redis/)). On the Postgres
profile the live tail runs on Postgres `LISTEN/NOTIFY` in the Cluster edition
and in any server started with `server.role: api` or `server.role: scheduler`,
so a follower on one process sees the lines another process received.

## Which one to choose

Start with `postgres`. One stateful service is one store to size, back up,
secure and fail over, and an XCom value commits with its index row, so a
failure cannot leave one without the other.

Add Redis when one of these is measured, not expected:

- **XCom write rate.** Postgres sustained about 2,600 pushes a second of 1 KiB
  values on one connection and 545 a second of 200 KiB values in the
  measurements behind ADR 0117. An install running 50,000 tasks a day
  averages under one push a second. Redis pays off when XCom pushes are a
  visible share of the database's write load.
- **XCom storage.** The values of the last 7 days sit in Postgres, in its WAL
  and in its backups (see [Sizing](#sizing-xcom-in-postgres)). When that
  volume is a cost you do not want in the database, Redis holds it instead.
- **Many dashboard viewers.** Without Redis each API replica refreshes the
  dashboard aggregates on its own, one query per aggregate every
  `ui.dashboard_cache_ttl` per replica.

The live tail publishes only while someone follows a task
(`logs.tail.publish: on_demand`); `always` is refused on the Postgres
profile, because every notification takes a commit lock across the database.
For the same reason, when the check for followers fails or takes longer than
250 ms, a log stream on the Postgres profile keeps its last answer
instead of publishing every line: a stream that was serving a follower goes
on, and one nobody followed stays quiet. On Redis a failed check still
publishes every line.

## Sizing XCom in Postgres

Each value is at most 256 KiB and lives 7 days. The table holds roughly:

```
pushes per day x average value size x 7
```

0.6.3 wrote each value twice, to `xcom_values` and to the older
`xcom_store`, so a rollback to 0.6.2 found it; from 0.6.4 a value is written
once (see the [version notes](/operate/upgrades/version-notes/)).

The XCom table is partitioned by expiry day, so expired values are dropped a
partition at a time instead of row by row, and deleting a run deletes its
values. The WAL and backups carry the same bytes as the table: size the
database disk and the backup retention for them.

`dexaflow_xcom_table_bytes` reports the size of the XCom tables after each
sweep, and `dexaflow_xcom_sweep_failures_total` counts the sweep cycles that
failed; the chart's [DexaflowXComSweepFailing](/operate/runbooks/xcom-sweep-failing/)
alert fires after three failed cycles in a row. The live tail reports its
reconnects in `dexaflow_log_tail_listen_reconnects_total` and the Postgres
NOTIFY queue in `dexaflow_log_tail_notify_queue_usage`
([DexaflowLogTailNotifyQueueFilling](/operate/runbooks/log-tail-notify-queue/)).

## Sizing the database for the Postgres profile

What moves from Redis to Postgres also moves onto its connections and its
primary:

- **XCom from tasks goes through the agent pool** (`database.agent_max_conns`)
  when it is set, next to heartbeats and state reports; without it, through
  the main pool (`database.max_open_conns`), next to the API and the UI. The
  UI and the API read XCom on the main pool either way. A push holds one
  connection for one short transaction, a read for one query. Since 0.6.5 the
  agent pool carries the pushes, so size it for the XCom calls at the same
  time on top of the heartbeats: `8` serves a few hundred running tasks that
  push XCom. Watch
  [DexaflowDatabasePoolCanceledAcquires](/operate/runbooks/database-pool-canceled-acquires/)
  for both pools.
- **Each server process holds one more connection**, the listening connection
  of the live tail. The connection estimate in the chart's install notes
  counts it, and so does the error the server logs when Postgres has no free
  slots.
- **API request limits** are a share per replica: set
  `server.rate_limit.replicas` (Helm: `extraEnv`
  `DEXAFLOW_SERVER_RATE_LIMIT_REPLICAS`) to the API replica count, or to the
  HPA's usual count. The chart does not set it for you.
- **Each counted sign-in is a write** on the primary (an upsert on the
  `UNLOGGED` `rate_limit_counters` table, so no WAL). A flood of failed
  sign-ins lands on the database the scheduler uses, where it landed on
  Redis before; keep the sign-in routes behind the ingress's own rate limit
  if they are exposed to the internet.

## Moving an install off Redis

1. Upgrade to a release that ships the Postgres profile.
2. Set `datastore: postgres` and keep `redis.*` as it is. New XCom values go
   to Postgres. Reads try Postgres first and then Redis, so values pushed
   before the change are still found. The live tail, the rate limits and the
   dashboard cache stop using Redis at once, and Redis no longer counts
   toward `/readyz`. Redis stays on two paths until step 4: a server checks
   it can reach Redis when it starts, and deleting a run or clearing a task
   deletes its XCom values in both stores, so those fail while Redis is
   down rather than leave an old value readable.
3. Wait one XCom TTL, 7 days, so the values in Redis expire. Nothing is
   copied between the stores.
4. Remove `redis.*` and roll out again. Redis can then be shut down.

While the rollout of step 2 runs, replicas on the old setting still push to
and read from Redis only, so a task whose upstream value was pushed through a
new replica can miss it, fail its try and pass on retry. Roll it out at a
quiet time, or give the DAGs that pass XCom retries.

During step 2 a failure to reach Redis fails a read of a key that Postgres
does not hold, rather than reporting it missing: the task fails its try and
retries, instead of running with no input.

To go back to Redis, set `datastore: redis` (or unset it) with `redis.*`
configured. Values pushed to Postgres in the meantime are not read from
Redis, so do it before tasks that depend on them run, or rerun those runs.
