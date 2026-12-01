---
title: "ADR 0112: dbt artifacts are stored with the DAG version and the task attempt"
linkTitle: "0112 · dbt artifacts"
weight: 1120
description: "ADR 0112: the manifest.json a dbt DAG was compiled from is stored with its DAG version and can be exported, which makes Slim CI a supported procedure; a fused dbt group keeps its run_results.json per attempt, so a retry runs dbt retry instead of rebuilding the group, only when the retry provably runs the same manifest."
---

**Status:** Proposed
**Date:** 2026-12-01
**Relates:** ADR 0042 (dbt native rendering), ADR 0043 (fused task groups), ADR 0050 (MCP server), #569, #570, #576

## Context

Three open dbt issues need the same missing piece: a dbt artifact that outlives
the compile or the pod that produced it.

1. **Slim CI (#570).** dbt's Slim CI builds only what changed:
   `dbt build --select state:modified+ --defer --state <prod manifest dir>`.
   It needs the manifest of what is deployed. Today the compile reads or
   generates `manifest.json`, renders the tasks and throws it away. With
   `dbt.manifest` set the file may be in the image; with a fresh `dbt parse` it
   is in a scratch directory that is deleted (#1060). There is no supported way
   to get the deployed manifest back, and the compiler cannot select by state.
2. **Resumable fused retries (#569).** A fused group (`granularity: level` or
   `folder`) runs one `dbt build --select <members>` in one pod. A retry
   rebuilds the whole group, green models included. `dbt retry` (dbt 1.6 and
   later) resumes from `target/run_results.json`, but each attempt is a new pod
   and nothing carries that file across.
3. **dbt-aware MCP (#576).** Mapping a failed task back to dbt models and their
   downstream needs the manifest at query time, on the server.

Each attempt being an independent pod built from an immutable image is an
invariant worth keeping: a retry that silently skips a model that should run is
worse than a retry that rebuilds green models.

## Decision

### 1. The manifest is stored with the DAG version

`dexaflow compile` keeps the `manifest.json` each dbt project was rendered from,
and `dexaflow push` uploads it with the DAG version. The server stores it in a
table of its own, `dbt_manifests (dag_version_id, project, sha256, body)`, body
gzip-compressed, outside the `spec` JSONB so the GIN index and the scheduler's
spec reads never see it.

- A fixed size cap of 256 MiB uncompressed refuses a larger upload with a
  `400` and a clear error. Large projects' manifests are tens of MiB, and
  compressed they are a few, so the cap leaves room without a setting; one is
  added if a real project reaches it.
- A DAG version without a stored manifest (pushed before this change) answers
  `404` with a detail that says to push again.
- The task spec carries the manifest's `sha256` (`dbt_manifest_sha256`), so a
  pod and the server agree on which manifest a task was rendered from.
- Read: `GET /api/v2/dags/{dag_id}/dbtManifest?project=<name>&version=<v>`
  (current version by default), with the DAG read permission, and
  `dexaflow dags dbt-manifest <dag_id> [-o file]`. Lite serves it the same way.

The alternative, baking the manifest into the DAG image and reading it back from
the registry, was rejected: there are several build paths (Dockerfile, code
layer of ADR 0073, Lite with no image), a registry pull needs credentials the CI
may not have, and the MCP server (#576) would need registry access too.

### 2. Slim CI is a compile option

`dexaflow.yaml` gains two dbt keys:

```yaml
dbt:
  project: .
  state: prod-state      # a directory with the deployed manifest.json
  select: state:modified+  # any dbt selector; requires state
```

With `state` set the compile runs `dbt ls --select <select> --state <state>
--output json` and renders only the selected executable nodes. Every task
command gets `--defer --state <state>` so a `ref()` to a node that was not
selected resolves to the deployed relation. The state directory is part of the
project, so it is in the image or the Lite workspace like the rest. A CI job:

```bash
dexaflow dags dbt-manifest shop -o prod-state/manifest.json
dexaflow compile . --image registry/shop:ci-$SHA --build
```

`select` without `state`, or a selection that leaves no executable node, fails
the compile. A Slim CI DAG is meant to be pushed under its own `dag_id` (or to a
CI server); the docs say so, since pushing it over the production DAG would
replace the production task set.

### 3. A fused group keeps run_results.json per attempt

After a fused group's `dbt build` exits non-zero, the runtime uploads
`target/run_results.json` through the agent as an artifact of that task attempt
(stored like XCom values, under the attempt's key, kept with the task instance
and deleted with the run). A retry pod:

1. asks the agent for the previous attempt's `run_results.json`;
2. runs `dbt retry` only when all of these hold: the file exists and parses,
   the task spec's `dbt_manifest_sha256` equals the one recorded with the file,
   the attempt that wrote it ended by dbt's own exit (not a kill or an OOM,
   which the agent knows), and the dbt version supports `retry`;
3. otherwise runs the full `dbt build --select <members>`, as today, and logs
   why it did not resume.

`dbt retry` re-runs the errored and skipped nodes of that file, which are a
subset of the group's members, so it never runs a node outside the task. A
clear (as opposed to a retry) always rebuilds the group: a clear means "run this
again", not "resume". `dbt.resume_retries: false` turns resumption off per DAG.

Node granularity is unchanged: each node is its own task and already retries
alone.

### 4. Order

1. The manifest store, export endpoint and CLI (#570, part 1).
2. Slim CI compile options and the cookbook (#570, part 2).
3. Resumable fused retries (#569), first on Lite, where `target/` already sits
   in the task's working directory, then on Kubernetes through the agent.
4. #576 reads the stored manifest; no new storage.

## Consequences

- The deployed manifest becomes an API resource: CI can diff against it, and the
  MCP server can name dbt models in a diagnosis.
- Postgres stores one compressed manifest per DAG version that has dbt. DAG
  version retention bounds it like the versions themselves.
- A fused retry may run fewer nodes than before, only under conditions that make
  the skipped nodes provably unchanged since they succeeded. Every condition that
  is not met falls back to today's full rebuild.
- Each attempt is still an independent pod from an immutable image; the only new
  input is a small file the attempt before it wrote, checked against the
  manifest hash.
