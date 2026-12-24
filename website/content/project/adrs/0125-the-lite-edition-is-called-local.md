---
title: "ADR 0125: the Lite edition is called Local, and every Lite name keeps working"
linkTitle: "0125 · Lite is called Local"
weight: 1250
description: "ADR 0125: the installable edition is renamed from Lite to Local (Dexaflow Local, dexaflow local). Every name users type keeps its Lite spelling as an alias with no removal planned in 0.6.x or 1.x; on-disk names do not change."
---

**Status:** Accepted (2026-12-24)
**Date:** 2026-12-24
**Relates:** ADR 0027 (product editions), ADR 0028 (one version for both editions), #2870

## Context

ADR 0027 named the installable binary edition Lite. "Lite" reads as a reduced
or limited product, but the edition is the same commit and the same license as
the cluster edition (ADR 0028): what differs is only where it runs. The earlier
renames of this project (leoflow to dexaflow, `ui.edition: pro` to `cluster`)
kept every old name working, and installs upgraded with nothing to change.

## Decision

The edition is called **Local**: Dexaflow Local in prose, `dexaflow local` on
the command line, pairing with Cluster.

Every name users type keeps its Lite spelling, with no warning:

| Lite name | Local name | How the Lite name is read |
|---|---|---|
| `dexaflow lite ...`, `dexaflow dev ...` | `dexaflow local ...` | cobra aliases of the same command, every subcommand included |
| `lite_executor`, `lite_port` (config file) | `local_executor`, `local_port` | both are read; the `local_*` key wins when both are set. A rewrite of a file that uses the `lite_*` keys keeps them, so an older binary reads the file after a downgrade |
| `ui.edition: lite` | `ui.edition: local` | `IsLocalEdition` treats both the same, as `IsClusterEdition` does `pro` and `cluster` |
| `DEXAFLOW_LITE_VENVS_ROOT`, `LEOFLOW_LITE_VENVS_ROOT` | `DEXAFLOW_LOCAL_VENVS_ROOT` | read in that order after the new name |
| docs URLs `lite-to-cluster`, `lite-web-editor`, `dexaflow_lite*` | `local-*`, `dexaflow_local*` | Hugo aliases on the new pages |

On-disk and resource names do not change: the `leoflow_dev` database, the
`leoflow-dev` k3d cluster, the directories under `~/.dexaflow`, the
`lite-key-lock` file, the compose project names. Renaming them would force a
data migration on every install for no user benefit. Internal Go identifiers,
file names and test names keep "lite" so history stays readable; the CI job
named E2E Lite keeps its name because it is a required check.

ADRs written before this one keep "Lite" as written: they are records.

## Consequences

- Removing a Lite name is not planned in 0.6.x or 1.x. If it ever happens, it
  goes through a `breaking-change` issue with at least one minor release of
  notice.
- Prose capitalizes the edition (Local, Dexaflow Local) so it stays distinct
  from the common word "local".
- Screenshots that show the old LITE pill are recaptured as the pages they
  illustrate change, not in one pass.
