---
title: "ADR 0117: Redis is optional in the Cluster edition, and Postgres is the default datastore"
linkTitle: "0117 · Redis optional"
weight: 1170
description: "ADR 0117: a Cluster install runs on Postgres alone by default, with XCom, the live log tail, the sign-in rate limits and the dashboard cache served from Postgres or process memory; configuring Redis keeps today's Redis backends as a scale profile."
---

**Status:** Accepted (2026-12-15)
**Date:** 2026-12-15
**Refines:** ADR 0006 (XCom with Redis backend), ADR 0026 (Lite datastore, no Redis)

## Context

The Cluster edition requires Redis: the chart refuses to render without
`redis.url`, a Secret, Sentinel or Cluster addresses. Redis serves four jobs
today:

| Job | Data | Lost on a flush |
|-----|------|-----------------|
| XCom values | one key per value, at most 256 KiB, TTL 7 days | yes: a downstream task of a run in flight fails |
| Live log tail | pub/sub, `on_demand` by default since 0.6.1 | nothing |
| Dashboard aggregates (#2359) | one key per aggregate, TTL 2 s | nothing |
| Sign-in rate limits (#2357) | one counter per key per one-minute window | the window restarts |

Three of the four are disposable. The fourth, XCom, is the only data that
matters, and it is already split: every push writes the value to Redis and an
index row to Postgres (`xcom_index`), in two systems with no shared
transaction. A failed index insert leaves an orphan value; a Redis flush or an
asynchronous failover leaves index rows whose values are gone. To make that
tolerable the [Redis operator page](/operate/redis/) asks for `noeviction`,
AOF persistence, replication and TLS, which is running Redis as a second
database next to the first one.

ADR 0006 chose Redis for latency, native TTL and isolation from the metadata
database. Isolation no longer holds, since each push inserts a Postgres row
anyway. Latency was measured on 2026-12-15 on one 4 vCPU host, Postgres 16
with default durability and Redis 7, both local, with the real `xcom_store`
and `xcom_index` tables:

| Push, value + index | Redis path | Postgres path |
|---------------------|------------|---------------|
| 1 KiB, one connection | 0.23 ms p50, 3,683/s | 0.33 ms p50, 2,629/s |
| 1 KiB, 32 connections | 15,828/s | 12,123/s |
| 200 KiB, one connection | 0.47 ms p50, 1,819/s | 1.50 ms p50, 545/s |
| 200 KiB, 32 connections | 5,972/s | 1,517/s |

Postgres is 1.5 to 4 times slower, and both sides pay a network round trip in a
real install. One push happens per task that returns a value: an install
running 50,000 tasks a day averages under one push a second, two to three
orders of magnitude below what Postgres sustains here. For the live tail, a
`pg_notify` of 50 lines (6,000 bytes) ran at 8,891 messages a second from one
publisher and 15,204 from 32, and `on_demand` publishes only while someone
follows the attempt.

Lite already runs all four jobs without Redis (ADR 0026); only the tail's
in-process fan-out is limited to one process.

## Decision

### 1. Postgres is the default datastore of the Cluster edition

A Cluster install with no Redis configured runs on Postgres alone:

- **XCom** on the `xcom_store` table, with the value and its index row written
  in one transaction.
- **Live log tail** on Postgres `LISTEN/NOTIFY`: each replica holds one
  dedicated listening connection (never through a transaction-mode pooler, like
  the leader election connection), a batch is split under the 8,000 byte
  payload limit, and publishing stays `on_demand` with the existing replay ring.
- **Sign-in rate limits** on an `UNLOGGED` table, one upsert per counted
  attempt; a crash resets the window, as a Redis flush does today.
- **Dashboard aggregates** in each replica's memory (the existing
  `MemoryStore`), one query per key per TTL per replica.
- **Read caches added later** (grid summaries, DAG and run lists) use the same
  store interface: process memory by default, Redis when configured. Data that
  is immutable per DAG version (graph and grid structure, DAG source) is cached
  in process memory in every profile, since it needs no coherence between
  replicas.

### 2. Redis stays as a supported profile

Configuring `redis.*` keeps today's backends for all four jobs, unchanged: the
eviction policy check, Sentinel and Cluster topologies, the fault injection run
and the runbooks keep applying to that profile. The operator page states when
to add Redis: a measured XCom write rate or XCom storage that Postgres should
not carry.

### 3. The XCom table is made fit for the Cluster edition

Before it serves a Cluster install, `xcom_store`:

- carries `tenant_id` and the tenant row security policy of ADR 0104, as
  `xcom_index` does;
- is partitioned by time, so expiry drops partitions instead of deleting rows;
- deletes a run's values with the run, as the Redis backend does since #2360.

Moving values above a threshold to the object store when the object log sink
is configured is allowed later and is not part of this decision.

### 4. Rollout

- The Postgres datastore ships opt-in first (`datastore: postgres`, with Redis
  unset), then becomes the default for new installs in 0.6.3 (see the
  amendment below). An install with `redis.*` set keeps Redis until its
  operator removes it.
- An install that moves from Redis to Postgres reads XCom from Postgres first
  and falls back to Redis for one TTL window; nothing is copied.
- The chart stops failing without Redis once the Postgres tail exists, since
  the tail is the only job whose Lite backend is single process.

### 5. What does not move to Redis

Unchanged from ADR 0026: scheduling state, the dispatch queue, pool slots and
leadership stay in Postgres. Heartbeats and per-request authentication lookups
stay in Postgres too: a Redis outage must never read as dead tasks, and a cache
in front of the user lookup would delay revocation, which is immediate today.

## Consequences

- A Cluster install needs one stateful service instead of two: one store to
  size, back up, secure and fail over. The Redis requirements stop applying to
  installs that do not opt into Redis, and task pods have one shared service
  less to be kept away from (#2729).
- XCom value and index commit together on the default path, which removes the
  orphan value and the lost value cases on it.
- Postgres carries XCom bytes: WAL, backups and storage grow with XCom volume.
  Partitioning keeps expiry cheap; the operator page gives the sizing and the
  point to add Redis.
- The tail on `NOTIFY` adds a global commit lock for each notification; it is
  acceptable because publishing is `on_demand`, and it is why `always` is not
  offered on the Postgres path.
- Two datastore profiles must both stay tested: the existing Redis fault run
  for the Redis profile, and a Postgres-only run with several API replicas and
  the split scheduler for the default.

## Amendment A (2026-12-21): the default moves to 0.6.3

The rollout above made Postgres the default for new installs in 1.0, one
release after the opt-in. The maintainer moved it to 0.6.3, the release that
ships the Postgres backends (#2736). What decides the profile is unchanged:
with `datastore` unset, the server and the chart both choose `redis` when any
`redis.*` key is set and `postgres` otherwise, so an upgrade keeps the profile
an install already runs and only a new install without Redis lands on
Postgres. The chart sets `DEXAFLOW_DATASTORE=postgres` in that case, and still
refuses `datastore: redis` with no Redis to reach.

The Postgres-only run of the consequences is the split end-to-end test run a
second time with no Redis service: two API processes, the scheduler with a
standby that takes over a killed leader, an XCom read back through the second
API process and a live log tail followed on it while the scheduler process
receives the lines. The Redis profile keeps its own leg of the same test and
the Redis fault run.
