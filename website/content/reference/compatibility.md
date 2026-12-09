---
title: Compatibility
weight: 64
description: "The platforms Dexaflow runs on and talks to, per release line, and whether each is tested in CI, supported or best effort."
---

What each release line runs on and talks to. Read it before installing and
before upgrading your cluster, database or Python line.

Every cell carries one of three marks:

- **Tested in CI**: a CI job runs Dexaflow against it; the job is linked.
- **Supported**: expected to work and fixed when it does not, but no CI job
  runs it.
- **Best effort**: not tested and not promised; reports are welcome.

## 0.6.x

Read against the CI jobs below on 2026-12-08, for `v0.6.0-rc.3`. The
PostgreSQL rows are those of 0.6.1, which moved CI to PostgreSQL 18
([#2572](https://github.com/dexadata/dexaflow/issues/2572)); 0.6.0 was tested
on 16.

| Platform | Version | Status | Evidence |
|---|---|---|---|
| Kubernetes | the node image of the pinned kind release | Tested in CI | [`helm-ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/helm-ci.yaml) (chart install on kind), [`e2e-daemonless-deploy.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/e2e-daemonless-deploy.yaml), [`chaos-weekly.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/chaos-weekly.yaml) (k3d) |
| Kubernetes | 1.27 to 1.31 | Tested in CI | [`pro-netpol-rwx.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/pro-netpol-rwx.yaml) runs every minor weekly (kind with Calico and an NFS RWX volume); 1.27 is the oldest the chart renders for |
| Kubernetes | GKE Standard and EKS, versions the provider still supports | Supported | validated by hand per release candidate ([cluster validation runbook](https://github.com/dexadata/dexaflow/blob/main/test/release/rc-cluster-validation.md)); GKE Standard 1.36 (regional, Dataplane V2) ran a 48 hour soak with faults on `v0.6.0-rc.3` and a 7 day soak on `v0.6.0-rc.2` in December 2026 ([record](https://github.com/dexadata/dexaflow/blob/main/test/release/results/v0.6.0-rc.3.md)) |
| Kubernetes | version skew across minors | Best effort | not tested ([#526](https://github.com/dexadata/dexaflow/issues/526)) |
| Helm | v4.2 | Tested in CI | [`helm-ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/helm-ci.yaml) |
| Helm | v3 | Supported | the chart is `apiVersion: v2`, which Helm 3 installs |
| PostgreSQL | 18 | Tested in CI | [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml) (integration tests, E2E Lite), [`helm-ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/helm-ci.yaml) and every other workflow with a database; the version the [production profile](/operate/production-profile/) names |
| PostgreSQL | 16 | Tested in CI | the integration tests in [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml) run on 16 too, once per change in the merge queue; supported upstream until November 2028 |
| PostgreSQL | 17 | Supported | between the two tested majors; no CI job runs it |
| PostgreSQL | 16 on Cloud SQL (Enterprise, regional HA) | Supported | failover and point-in-time restore drilled on `v0.6.0-rc.2` in December 2026 ([record](https://github.com/dexadata/dexaflow/blob/main/test/release/results/v0.6.0-rc.3.md)) |
| PostgreSQL | 15 | Supported | still supported upstream until November 2027; no CI job runs it |
| PostgreSQL | 13 and 14 | Best effort | both have reached their upstream end of life (13 in November 2025, 14 in November 2026); move to 16 or later |
| PostgreSQL | managed by `dexaflow lite` on Ubuntu 22.04, 24.04 and 26.04 | Tested in CI | [`lite-managed-pg-distros.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/lite-managed-pg-distros.yaml) |
| Redis | 7, standalone, Sentinel and Cluster | Tested in CI | [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml) (integration tests against a Sentinel pair and a three-node Cluster), [`e2e-redis-faults.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/e2e-redis-faults.yaml) (restart, failover, flush) |
| Redis | 6.0 and later | Supported | ACLs are required, so Redis 5 and earlier do not work |
| Python (DAG runtime) | 3.11 | Tested in CI | [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml) (`python-runtime`, `python-parser`) |
| Python (DAG runtime) | 3.12, 3.13 | Supported | a `dexaflow-runtime` base is built, scanned and published for each on every release ([`release.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/release.yaml), [published images](/reference/published-images/)) |
| Python (DAG runtime) | 3.10 | Retired | last published by 0.5.7; see [`python_version`](/reference/configuration/) |
| Python (parser on the host) | 3.11 to 3.13 | Supported | `dexaflow setup` uses one of these, or provisions 3.11 ([installation](/get-started/installation/)) |
| Airflow REST API | `/api/v2` of Airflow 3.2.x | Supported | the surface the CLI, `pkg/client` and the UI use; [API compatibility](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/api-compat.yaml) fails a pull request that breaks Dexaflow's own published spec |
| Airflow UI | 3.3.2, embedded | Tested in CI | `ui-smoke` in [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml); see [UI compatibility](/concepts/ui-compatibility/) |
| Binaries (`dexaflow`, server, agent, MCP) | Linux (glibc and musl) and macOS, amd64 and arm64 | Tested in CI on Linux amd64; built for all four | [`release.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/release.yaml) (install smoke) |
| Container images | linux/amd64, linux/arm64 | Supported | [published images](/reference/published-images/) |
| Windows | WSL2 | Supported | a glibc Linux; see [installation](/get-started/installation/) |
| Windows | native | Best effort | no Windows binary is published |

## 0.5.x

| Platform | Version | Status | Evidence |
|---|---|---|---|
| Kubernetes | the node image of the pinned kind release | Tested in CI | [`helm-ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/helm-ci.yaml) (chart install on kind), [`e2e-daemonless-deploy.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/e2e-daemonless-deploy.yaml) (k3d) |
| Kubernetes | EKS and GKE Standard, current versions | Supported | validated by hand per release candidate ([cluster validation runbook](https://github.com/dexadata/dexaflow/blob/main/test/release/rc-cluster-validation.md)) |
| Kubernetes | version skew across minors | Best effort | not tested ([#526](https://github.com/dexadata/dexaflow/issues/526)) |
| Helm | v4.2 | Tested in CI | [`helm-ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/helm-ci.yaml) |
| Helm | v3 | Supported | the chart is `apiVersion: v2`, which Helm 3 installs |
| PostgreSQL | 16 | Tested in CI | [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml) (integration tests, E2E Lite), [`helm-ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/helm-ci.yaml) |
| PostgreSQL | 13 and later | Supported | 13 is the minimum ([datastore compatibility](https://github.com/dexadata/dexaflow/blob/main/helm/dexaflow/README.md#datastore-compatibility)) |
| PostgreSQL | managed by `dexaflow lite` on Ubuntu 22.04 and 24.04 | Tested in CI | [`lite-managed-pg-distros.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/lite-managed-pg-distros.yaml) |
| Redis | 7 | Tested in CI | [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml), [`helm-ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/helm-ci.yaml) |
| Redis | 6.0 and later | Supported | ACLs are required, so Redis 5 and earlier do not work |
| Python (DAG runtime) | 3.11 | Tested in CI | [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml) (`python-runtime`, `python-parser`) |
| Python (DAG runtime) | 3.12, 3.13 | Supported | a `dexaflow-runtime` base is built, scanned and published for each on every release ([`release.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/release.yaml), [published images](/reference/published-images/)) |
| Python (DAG runtime) | 3.10 | Retired | last published by 0.5.7; see [`python_version`](/reference/configuration/) |
| Airflow REST API | `/api/v2` of Airflow 3.2.x | Supported | the surface the CLI, `pkg/client` and the UI use; [API compatibility](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/api-compat.yaml) fails a pull request that breaks Dexaflow's own published spec |
| Airflow UI | 3.3.2, embedded | Tested in CI | `ui-smoke` in [`ci.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/ci.yaml); see [UI compatibility](/concepts/ui-compatibility/) |
| Binaries (`dexaflow`, server, agent, MCP) | Linux and macOS, amd64 and arm64 | Tested in CI on Linux amd64; built for all four | [`release.yaml`](https://github.com/dexadata/dexaflow/blob/main/.github/workflows/release.yaml) (install smoke) |
| Container images | linux/amd64, linux/arm64 | Supported | [published images](/reference/published-images/) |
| Windows | any | Best effort | no Windows binary is published |

## Keeping this page true

A row changes in the same pull request that changes what it describes: a new
Python line, a datastore image bump in CI, a Helm or kind pin. Before each
minor release the release owner reads it against the CI jobs it links and
against the upstream end-of-life dates, adds the new line's table, and checks
that every other page stating a requirement says the same
([RELEASING.md](https://github.com/dexadata/dexaflow/blob/main/RELEASING.md)).
