---
title: Stability levels
weight: 26
description: Which Dexaflow features are Stable, Beta or Experimental, and what each level promises across releases.
---

Every Dexaflow feature has one of three levels
([ADR 0133](/project/adrs/0133-the-1.0-contract-and-the-road-to-it/)). A pull
request that adds a feature, or moves one to another level, updates this page.

| Level | Default | What may change |
|---|---|---|
| **Stable** | on, or documented for production | only gains things within a major; a removal goes through [deprecation](/project/versioning/#deprecation) |
| **Beta** | on by default or documented for production | may change in a minor, with a changelog entry and an upgrade note; never in a patch |
| **Experimental** | off, behind a setting or flag | may change or be removed in any minor; no default, chart value or production profile turns it on |

## Experimental

| Feature | How it is turned on | Record |
|---|---|---|
| Dexa Engine: Bash pilot | `DEXAFLOW_ENGINE_BASH` | [ADR 0126](/project/adrs/0126-native-engine-runtime/) |
| Dexa Engine image `dexaflow-engine` | nothing uses it yet | [published images](/reference/published-images/) |
| Incremental scheduler tick (`shadow`, `on`) | `scheduler.incremental_tick` | [ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/) |
| MCP server | separate binary | [MCP server](/mcp/) |
| Go package `pkg/mcp` | imported by a program that builds its own MCP server | [Go packages](/reference/go/#compatibility-of-the-public-packages) |

Stream and remote task kinds, the `streams` section of `dexaflow.yaml` and
dynamic task mapping (`expand()`) are not in any release yet. They will be
Experimental when they land.

## Beta

| Feature | How it is turned on | Record |
|---|---|---|
| Warm pools | `execution.warm_pools_enabled` | [warm pools](/operate/warm-pools/) |

## Stable

Everything else that is documented: the surfaces listed in
[ADR 0133](/project/adrs/0133-the-1.0-contract-and-the-road-to-it/#1-what-100-promises)
and the features of the [Airflow compatibility](/reference/compatibility/)
page marked as supported. For operators that embed or integrate the server,
that includes by name:

- the Go packages `pkg/server`, `pkg/authn`, `pkg/admission`, `pkg/logsink`,
  `pkg/xcomstore`, `pkg/client` and `pkg/dagspec` ([Go packages](/reference/go/));
- the operator service API under `/api/v2/service/` (tenants, users,
  suspension and usage events), authenticated by the service token and
  described in `docs/api/openapi.yaml`.

A package added under `pkg/` starts Experimental until the pull request that
adds it lists it here.
