---
title: Redis requirements
linkTitle: Redis requirements
weight: 33
description: "What a Cluster install keeps in Redis, the settings and topologies an install that adds Redis needs, how to size it, and what a flush or a lost instance costs."
---

Redis is an optional profile of a Cluster control plane (`redis.url`, or a
Sentinel or Redis Cluster, see [Supported topologies](#supported-topologies)).
With `datastore: postgres` a Cluster install runs on Postgres alone, and Local
never needs Redis ([ADR 0117](/project/adrs/0117-redis-optional-in-the-cluster-edition/),
[ADR 0026](/project/adrs/0026-lite-datastore-no-redis/)).
[Datastore profiles](/operate/datastore/) compares the two and says when to add
Redis. This page applies to installs that keep Redis, which since 0.7.0 are
outside the [production profile](/operate/production-profile/): it runs on
Postgres alone.

## What Redis holds

| Data | Written by | Lifetime | Lost on a flush |
|---|---|---|---|
| **XCom values** | the agent, through the control plane, when a task returns a value or pushes one | 7 days from the push (a TTL on every key, [ADR 0006](/project/adrs/0006-xcom-redis/)); the Postgres index row of each value is kept with its run | Yes. A downstream task of a run in flight that pulls a lost value fails. Finished runs keep their state, but their XCom values are gone from the UI and the API. |
| **Live log tail** | the control plane, one stream entry per log line while someone follows | a stream per followed attempt (every running attempt with `logs.tail.publish: always`), about 500 lines, gone 2 minutes after its last line | No data: a follower watching a log reconnects and the full log stays in the log sink. |
| **Dashboard aggregates** | the first API replica a dashboard poll reaches after the value expired | `ui.dashboard_cache_ttl`, 2 seconds by default ([#2359](https://github.com/dexadata/dexaflow/issues/2359)) | No data: the next poll reads the database. If Redis is unreachable, each replica reads the database, one query per key at a time. |
| **Sign-in rate limits** | every API replica, one increment per counted attempt | the current one-minute window | The counts restart at zero: an address gets a fresh minute of attempts. If Redis is unreachable, each replica counts on its own until it is back. |

The rate limits of the sign-in routes (failed password logins, token
renewal, SSO, CLI device sign-in, CI token exchange) count in Redis so that
the limit holds across API replicas and the HPA. A Cluster server running
without Redis ([ADR 0117](/project/adrs/0117-redis-optional-in-the-cluster-edition/)) counts them in
the `UNLOGGED` Postgres table `rate_limit_counters` instead, one upsert per
counted attempt, with the same fallback to a per replica count while the
database is unreachable; a database crash restarts the current window, as a
Redis flush does ([#2734](https://github.com/dexadata/dexaflow/issues/2734)).

A Cluster server running without Redis ([ADR 0117](/project/adrs/0117-redis-optional-in-the-cluster-edition/))
streams the live tail over Postgres `LISTEN/NOTIFY` instead: each replica
holds one listening connection of its own (on the database URL, so never
through a transaction-mode pooler, like the leader election connection),
publishes only while someone follows an attempt, and records who follows in
the `UNLOGGED` table `log_tail_followers`
([#2733](https://github.com/dexadata/dexaflow/issues/2733)).

Nothing takes a lock in Redis. Scheduling, leader election and dispatch state
live in Postgres only, so a Redis outage never runs a task twice or loses a
run: it fails the XCom calls made during the outage.

### What a Redis outage does

Every control-plane replica shares the same Redis, so an outage reaches them
all at once. It does not take them out of the Service: `/readyz` answers 200
with `{"status": "degraded", "degraded": ["redis"]}` and logs
`readiness check degraded` with the cause, while Postgres stays the
dependency that decides readiness ([#2637](https://github.com/dexadata/dexaflow/issues/2637)).
During the outage:

- The scheduler keeps creating runs and dispatching tasks, and agents keep
  registering and reporting their state.
- A task that pushes or pulls XCom gets the error and, like any failed task,
  fails its try; one with retries runs again.
- Followers of a live log stop receiving lines; the full log stays in the log
  sink.
- Dashboards read the database, and the sign-in rate limits count per replica
  (see the table above).

`/api/v2/monitor/health` keeps reporting the metadatabase only, as before.

## Required settings

| Setting | Value | Why |
|---|---|---|
| Version | A tested or supported version, with ACLs | The [compatibility page](/reference/compatibility/) lists them. |
| `maxmemory-policy` | `noeviction` | Every XCom key carries a TTL, so the `volatile-*` policies, the default of several managed services, evict exactly the XCom values of running DAGs first when memory fills, and the downstream task fails with "not found" (#2354). With `noeviction` a full Redis refuses the write and the pushing task fails with the reason instead. Dexaflow reads the policy from `INFO memory` at boot and every 30 seconds: anything else logs a warning, and `redis.require_noeviction` (Helm `redis.requireNoEviction`) refuses to boot instead. |
| Persistence | AOF (`appendfsync everysec`) or the provider's replication with persistence | A restart without persistence is a flush (see the table above). AOF loses at most about a second of writes; RDB snapshots lose everything since the last snapshot, which can be minutes of XCom. |
| TLS | `rediss://` URL; `redis.caConfigMap` when the provider signs with its own CA | Memorystore, ElastiCache in-transit encryption and Azure Cache sign with a provider CA ([verified TLS](https://github.com/dexadata/dexaflow/blob/main/helm/dexaflow/README.md#verified-tls-to-managed-redis-312)). |
| Credentials | in `redis.existingSecret` (key `redisUrl`) | The URL carries the password. |

## Keep task pods away from Redis

Redis holds the XCom values and the live log tail of every tenant in one
keyspace, and only the control plane connects to it: an agent pushes and pulls
XCom and streams logs over gRPC. A task pod that can reach a Redis with no
password can read and overwrite the values of every other tenant's runs. So:

- **Set a password**, or an ACL user with its password, in the URL
  (`redis://:<password>@host:6379/0`). The server logs a warning at boot when
  the URL carries none.
- **Keep task pods off its address.** For a managed Redis outside the cluster
  (Memorystore, ElastiCache, Azure Cache), add its address to
  `taskNetworkPolicy.extraExcept` (`[10.0.0.5/32]`); do the same for the
  Postgres address. For a Redis inside the cluster, an `ipBlock` does not
  reliably match pod or Service addresses: give Redis its own NetworkPolicy
  that admits ingress only from the control-plane pods
  (`app.kubernetes.io/name: dexaflow` and `app.kubernetes.io/instance:
  <release>`, in the release namespace).

Turning on `taskNetworkPolicy.blockPrivateNetworks` covers a Redis on an
RFC 1918 address as well, along with every other private service.

## Supported topologies

- **A single primary** (self-hosted, with persistence).
- **A managed primary endpoint with automatic failover**: ElastiCache
  (replication group primary endpoint), Memorystore (Standard tier), Azure
  Cache for Redis (Standard or Premium). The client reconnects to the same
  name after a failover.

- **Redis Sentinel** (since 0.6.0, [#2358](https://github.com/dexadata/dexaflow/issues/2358)):
  set `redis.sentinel.master` and `redis.sentinel.addrs` (Helm the same
  names). The client asks the sentinels for the master and follows a
  failover to the new one. `redis.url`, when set, only gives the master's
  user and password, the database and TLS (`rediss://`); its host is not
  dialed, so any name does, for example `rediss://:<password>@sentinel/0`.
  A master with a password needs that URL. `redis.sentinel.existingSecret`
  (key `sentinelPassword`) holds the sentinels' own password when they have
  one. With TLS, the sentinels and the master share the URL's TLS settings
  and CA, and each certificate is checked against the address dialed (the
  master's is the address the sentinels report).
- **Redis Cluster** (since 0.6.0): list seed nodes in `redis.cluster.addrs`;
  one configuration endpoint (ElastiCache cluster mode) is enough. The client
  discovers the other nodes and follows slot moves. A Cluster has database 0
  only. The URL, when set, gives the user, password and TLS the same way, and
  each node's certificate is checked against the address the cluster reports
  for it. XCom reads several keys at once with one pipelined batch per node
  instead of an `MGET`, which a Cluster refuses across hash slots, so the keys
  keep their format and values pushed before a move to a Cluster stay
  readable.

A failover is ridden through: the errors of its window (a refused
connection, `READONLY` from a demoted master, `MASTERDOWN`) are the transient
kind the agent retries, so a task pushing or pulling XCom during it waits
instead of failing. The integration test of #2358 fails a Sentinel pair over
(`SENTINEL FAILOVER`) while tasks push and fetch, and checks that every push
and fetch either succeeds or fails with an error the agent retries. After a
crashed master the sentinels wait their `down-after-milliseconds` first, and
the lower timeouts below make the client notice sooner. Redis replicates
asynchronously, and a Sentinel failover is not a coordinated switch, even one
started by hand: a write the old master acknowledged but had not sent to its
replica, or accepted before the sentinels demoted it, is lost. The test
counts those; the task that reads such a value fails with a missing XCom and
is retried as usual.

### Client timeouts and pool

| Setting | Default | When to change it |
|---|---|---|
| `redis.dial_timeout` (Helm `redis.dialTimeout`) | 5 s | Lower it (for example `2s`) so a reconnect after a failover gives up on a dead node sooner. |
| `redis.read_timeout` (Helm `redis.readTimeout`) | 3 s | Lower it so a read on a dead master fails, and is retried on the new one, sooner. Keep it above the slowest XCom read, a 256 KB value over your network. |
| `redis.write_timeout` (Helm `redis.writeTimeout`) | the read timeout | Rarely; a write is bounded like a read. |
| `redis.pool_size` (Helm `redis.poolSize`) | 10 per CPU, per node | Raise it when `dexaflow_redis_pool_total_conns` sits at the pool size under load. On a Cluster that metric sums every node's pool, so compare it with the pool size times the number of nodes. |

## Sizing

XCom is the only data that occupies memory. Size for the values alive inside
the TTL:

```text
memory ≈ XCom pushes per day × average value size × factor × 7
```

`7` is the TTL in days. The factor covers the key, the envelope and Redis
overhead, which weigh most on small values. With the default
`redis.xcom_format: json` (Helm `redis.xcomFormat`), whose envelope holds the
value base64 encoded, it is about `1.6` for values of a few KB and `1.4` for
large ones; with `binary`, which holds the value as is (#2360), about `1.35`
and `1.1`. A single value is capped at 256 KB. For example, 200,000 pushes a
day of 2 KB each need about 4.5 GB with `json` and about 3.8 GB with
`binary`. For a sharper figure, sample `MEMORY USAGE` on a few of your own
keys. Set `maxmemory` with headroom above that, since `noeviction` turns a
full instance into failed pushes.

Turn on `binary` once every replica runs a release that reads it, and no
rollback would return to one that does not: an older release cannot read a
value written that way, and setting the format back to `json` does not
rewrite the values already written. A rollback is safe again one TTL (7 days
by default) after the last binary write. Every release that has the setting
reads both formats, so values written before the switch stay readable until
their TTL.

Deleting a run, or purging it with [retention](/operate/data-retention/), deletes
its XCom values too, so the TTL bounds only the values of runs you keep.

## What a loss costs

The [Redis failure injection run](https://github.com/dexadata/dexaflow/blob/main/test/e2e/redis-faults.sh)
(`make redis-faults`, in CI as "E2E Redis faults" on the first rc of every minor) measures each case on
a running DAG: `produce` pushes an XCom value, `hold` runs while the fault
lands, and `consume` pulls the value after it. No task retries, so a lost value
shows as a failure. First run, 2026-11-25:

| Case | Setup in the run | What the run did | Control plane |
|---|---|---|---|
| **Restart with persistence on** | AOF, `appendfsync everysec`, restarted after one fsync period | The run succeeded: `consume` read the value written before the restart. Redis was back in about 1 s. | 0 failed Redis commands |
| **Failover to a replica** | Replica caught up, primary stopped, replica promoted behind the same endpoint | The run succeeded. The endpoint was down about 1 s. | 2 failed Redis commands, no restart needed |
| **Flush, or an instance replaced without its data** | `FLUSHALL` while `hold` runs | `produce` stays success; `consume` failed ("task exited non-zero") and the run failed, settled 52 s after the flush. The API shows no XCom value for `produce`. The next run succeeded, 57 s after the flush. | No restart needed |

What follows from it:

- With persistence on, a restart costs nothing a DAG can see; without it, a
  restart is the flush row.
- A failover keeps what the replica had received. The run waited until the
  replica's replication offset matched the primary's before the switch; with
  asynchronous replication, writes of the last moments before an unplanned
  failover can still be lost, and then the failover behaves like a flush for
  those values.
- After a flush, the runs whose next task pulls a lost value fail, and only
  those. Recovery is to clear the run from its producing task (the producer
  pushes the value again) or to trigger a new run; nothing in the control
  plane needs a restart. Finished runs show no XCom.

## Monitoring

Every role exports `dexaflow_redis_command_failures_total`,
`dexaflow_redis_dial_failures_total`, `dexaflow_redis_dial_duration_seconds`
and the pool gauges (`dexaflow_redis_pool_*`), listed in the
[metrics reference](/reference/metrics/). The control plane also reads `INFO`
every 30 seconds into `dexaflow_redis_eviction_policy_safe` (1 for
`noeviction`), `dexaflow_redis_used_memory_bytes` and
`dexaflow_redis_evicted_keys`. The chart's alerts page on evictions
([DexaflowRedisEvictingKeys](/operate/runbooks/redis-evicting-keys/)) and open
a ticket for an unsafe policy
([DexaflowRedisEvictionPolicyUnsafe](/operate/runbooks/redis-eviction-policy-unsafe/)).
Watch the provider's failover metrics as well.

## Related

- [Production profile](/operate/production-profile/)
- [Helm chart](/operate/helm-chart/)
- [Control-plane HA](/operate/control-plane-ha/)
- [Backup and restore](/operate/backup-restore/#cluster-helm)
