---
title: "ADR 0112: dbt artifacts are stored with the DAG version and the task attempt"
linkTitle: "0112 · dbt artifacts"
weight: 1120
description: "ADR 0112: the manifest.json a dbt DAG was compiled from is stored with its DAG version and can be exported, which makes Slim CI a supported procedure; a fused dbt group keeps its run_results.json per attempt, so a retry runs dbt retry instead of rebuilding the group, only when the retry provably runs the same manifest."
---

**Status:** Accepted (2026-12-01)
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
and `dexaflow push` uploads it after the register with
`PUT /api/v2/dags/{dag_id}/versions/{version}/dbtManifest?group=<dbt_group>`.
The DAG spec does not change: its schema refuses unknown fields, so a new field
would break a push to an older server, which instead answers 404 to the upload
and the CLI warns. The manifest lives in tables of its own, outside the `spec`
JSONB, so the GIN index and the scheduler's spec reads never see it:
`dbt_manifest_blobs (tenant_id, sha256, size_bytes, body)` holds each distinct
manifest once per tenant, gzip-compressed, and `dag_version_dbt_manifests
(dag_version_id, grp, tenant_id, sha256)` says which one each project of a
version was compiled from. A blob is deleted with the last version that refers
to it.

- A version keeps the manifest it was first pushed with: the same one again is
  accepted, another one is a `409`. A version is immutable.
- The control plane never holds more than the compressed body. The request
  body is capped at 64 MiB as sent (a `413` past it, whatever
  `server.max_upload_body_bytes` says), and the uncompressed manifest is
  counted, hashed and checked as one JSON object while it streams, refused
  past 256 MiB. At most two uploads or downloads hold a body at once, so CI
  jobs pushing together cannot take a pod past the chart's memory limit.
  Large projects' manifests are tens of MiB, and compressed they are a few.
- A proxy may cap bodies lower (ingress-nginx: 1 MiB by default). The CLI
  names the setting on a `413`, and retries a 404, 405 or 5xx twice, which
  covers an older replica during a rolling upgrade.
- A DAG version without a stored manifest (pushed before this change, or whose
  upload was refused) answers `404` with a detail that says to push again.
- Read: `GET /api/v2/dags/{dag_id}/dbtManifest?group=<name>&version=<v>`
  (current version by default) and `GET /api/v2/dags/{dag_id}/dbtManifests`,
  with the DAG read permission that a deploy token also has, and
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

The compile wraps a fused group's `dbt build` in a runtime step. After the
build exits non-zero, the step keeps `target/run_results.json` and a small record
of the attempt (try number, attempt budget, DAG version, exit code) in a
directory that outlives the attempt: the run's staging volume on Kubernetes
(ADR 0022, so the DAG enables it), or a directory per run that the Lite executor
names. Both are deleted with the run, and a success removes the task's part. A
retry:

1. reads the record and the `run_results.json` the attempt before it left;
2. runs `dbt retry` only when all of these hold: the record is from the
   attempt right before this one, under the same attempt budget (a clear
   restores the budget, so a cleared task is told apart from a retry); the
   retry runs the same DAG version as the attempt that wrote the file (the
   same version is the same image and the same rendered manifest); that
   attempt ended by dbt's own exit (the step deletes the record before dbt
   starts, so a kill or an OOM leaves none); and the dbt version supports
   `retry`;
3. otherwise runs the full `dbt build --select <members>`, as today, and logs
   why it did not resume.

The first version of this ADR sent the file through the agent as an artifact of
the attempt. The staging volume already is per-run storage every attempt
mounts, so the agent stays out of it; a DAG without the volume rebuilds on retry
and the task log says why.

`dbt retry` re-runs the errored and skipped nodes of that file, which are a
subset of the group's members, so it never runs a node outside the task. A
clear (as opposed to a retry) always rebuilds the group: a clear means "run this
again", not "resume". `dbt.resume_retries: false` turns resumption off per DAG.

Node granularity is unchanged: each node is its own task and already retries
alone.

### 4. Order

1. The manifest store, export endpoint and CLI (#570, part 1).
2. Slim CI compile options and the cookbook (#570, part 2).
3. Resumable fused retries (#569), on Lite and on Kubernetes with the staging
   volume.
4. #576 reads the stored manifest; no new storage.

## Consequences

- The deployed manifest becomes an API resource: CI can diff against it, and the
  MCP server can name dbt models in a diagnosis.
- Postgres stores each distinct compressed manifest once per tenant; a deploy
  that does not change the dbt project adds a reference, not a copy. Nothing
  prunes DAG versions yet, so the distinct manifests of a DAG's history stay
  until the DAG is deleted; version retention is a separate decision.
- A fused retry may run fewer nodes than before, only under conditions that make
  the skipped nodes provably unchanged since they succeeded. Every condition that
  is not met falls back to today's full rebuild.
- Each attempt is still an independent pod from an immutable image; the only new
  input is a small file the attempt before it wrote, checked against the DAG
  version.
