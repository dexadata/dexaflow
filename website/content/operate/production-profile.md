---
title: Production profile
linkTitle: Production profile
weight: 31
description: "The one Cluster configuration the project recommends for production until 1.0, the configuration every reliability test, alert and upgrade check runs on. Anything else is best effort."
---

The operate pages describe many valid configurations. Only one of them is the
configuration the project recommends for production, and it is the one every
reliability test, alert rule and upgrade check of a release runs on: a test
matrix cannot cover an open set of combinations, it can cover one profile.

Until 1.0, the **production profile** is the configuration below. A Cluster
install that departs from it is supported on a best-effort basis: bugs are
fixed, but nothing in the release checklist proves that combination before a
release ships.

## The profile

| Area | Production profile | Why, and where the detail is |
|---|---|---|
| Edition and topology | Cluster edition, non-split, `replicaCount: 2`, from [`values-ha.yaml`](https://github.com/dexadata/dexaflow/blob/main/helm/dexaflow/examples/values-ha.yaml) | A leader-elected scheduler with a warm standby and an active-active API. Split mode needs `split.scheduler.replicaCount: 2` for the same failover ([control-plane HA](/operate/control-plane-ha/#split-mode-with-a-scheduler-standby)). |
| Placement | Replicas spread across nodes, and across zones on a multi-zone cluster | Two replicas on one node or in one zone are one replica ([control-plane HA](/operate/control-plane-ha/#two-replicas-on-one-node-are-one-replica)). |
| Postgres | Managed Postgres in a [tested version](/reference/compatibility/), with high availability and point-in-time recovery | The only durable state of the control plane. Direct connections, or PgBouncer in **session** mode, for every process that runs the scheduler: the leader election holds a session advisory lock ([connection budget](/operate/control-plane-ha/#postgres-connection-budget)). |
| Query bound | `database.statementTimeoutMs` left unset: the chart's `cluster` profile renders `30000` (30 s) on the API and UI pool, from 0.7.0 | A slow list or a missing index fails its request at the bound instead of holding a pool connection without limit. The scheduler and agent pools are not bounded. Set another value to change it, `0` for none ([0.7.0 notes](/operate/upgrades/version-notes/#upgrading-to-070-api-queries-are-bounded-at-30-seconds)). |
| Datastore | Postgres alone: `datastore` unset and no `redis.*`, or `datastore: postgres` | XCom values, the live log tail and the sign-in limits live in the same Postgres, so there is one stateful service to size, back up and fail over ([datastore profiles](/operate/datastore/)). Since 0.7.0 the profile has no Redis; the [failover drill](https://github.com/dexadata/dexaflow/issues/3077) of each release runs on this datastore. Each replica holds one more Postgres connection for the log tail, counted in the [connection budget](/operate/control-plane-ha/#postgres-connection-budget). |
| Task logs | Object storage sink (`logs.sink.provider: s3` or `gcs`), no log PVC | A `ReadWriteOnce` log volume cannot follow a second replica ([control-plane HA](/operate/control-plane-ha/#the-storage-precondition)). |
| Task execution | Dedicated task pods | Warm pools (`execution.warmPoolsEnabled`) are **experimental** and outside the profile ([warm pools](/operate/warm-pools/)). |
| Retention | On, with the [starting configuration](/operate/data-retention/#a-starting-configuration) | Without it `dag_runs`, `task_instances` and `audit_log` grow without bound. |
| Monitoring | `metrics.serviceMonitor.enabled` and `metrics.prometheusRule.enabled` | The rules the chart ships page on the states that stop work silently, such as a schema that is not ready ([helm chart](/operate/helm-chart/)). They also record the [service level objectives](/operate/service-level-objectives/) this profile is held to and alert on their error budgets. `metrics.grafanaDashboard.enabled` adds the overview dashboard ([metrics](/reference/metrics/#grafana-dashboard)). |
| Versions | A pinned chart version, whose `appVersion` pins the images, upgraded along the [supported path](/operate/upgrades/) | A minor is upgraded from the latest patch of the previous minor ([versioning](/project/versioning/#upgrade-path)). |
| Backups | The RPO and RTO targets of [Cluster backup](/operate/backup-restore/#cluster-helm) | Postgres, the log bucket and the secrets are separate state, each with its own loss. |

## Install it

Start from the HA overlay, then set the database, secrets and bucket it marks
`CHANGEME`:

```bash
helm upgrade --install dexaflow oci://ghcr.io/dexadata/charts/dexaflow \
  --version <x.y.z> -n dexaflow -f values-ha.yaml -f values-prod.yaml
```

with a `values-prod.yaml` that turns on what the overlay leaves to you:

```yaml
metrics:
  serviceMonitor:
    enabled: true
  prometheusRule:
    enabled: true
  grafanaDashboard:
    enabled: true
```

and the [retention settings](/operate/data-retention/#turn-it-on) through
`config` or `extraEnv`. Leave `image.tag` and `migrations.image.tag` empty:
they then follow the chart's `appVersion`, so the pinned chart version also
pins the images, and the release signature covers them
([verify a release](/operate/helm-chart/#install-from-the-published-oci-chart)).

## What best effort means

Outside the profile, for example a single replica, split mode, a log PVC,
warm pools, the Redis datastore (standalone, Sentinel or Cluster), or a
transaction-mode pooler in front of the scheduler:

- the configuration is documented and expected to work, and a bug in it is a
  bug;
- no reliability row of the
  [release checklist](https://github.com/dexadata/dexaflow/blob/main/test/release/perf-reliability-checklist.md)
  and no row of the
  [RC cluster validation](https://github.com/dexadata/dexaflow/blob/main/test/release/rc-cluster-validation.md)
  runs on it, so a regression there can reach a release;
- some combinations are refused at render time instead, with the reason, such
  as two replicas on a `ReadWriteOnce` log volume.

The profile changes only with a release, and the changelog names the change.

## Related

- [Editions](/concepts/editions/#dexaflow-cluster-chart-installable)
- [Helm chart](/operate/helm-chart/)
- [Control-plane HA](/operate/control-plane-ha/)
- [Datastore profiles](/operate/datastore/)
- [Redis requirements](/operate/redis/), for an install outside the profile
- [Backup and restore](/operate/backup-restore/)
