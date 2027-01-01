---
title: Source mode
weight: 112
description: Run a Cluster DAG straight from its dag.py on a shared runtime image, with no image build.
---

Status: **Cluster**, off by default ([ADR 0067](/project/adrs/0067-mcp-run-control-scopes-source-mode/),
issue #1475).

## What it is

In Cluster, every DAG normally runs on an image that carries its `dag.py`, built
and pushed before the version is registered. Source mode lets a simple DAG
skip that build: the version names the operator's **runtime image** and
carries its `dag.py` as the version's `source`, and each task pod gets that
file at start.

A version runs in source mode when all three hold:

- `execution.source_mode.enabled` is `true`;
- the version's `image` is exactly `execution.source_mode.image`;
- the version carries a `source`.

Every other version runs exactly as before, and with the mode off Cluster ignores
a version's source, as it always has.

Turning the mode on also applies to versions already registered on the runtime
image. Register checks the 128 KiB cap only while the mode is on, so dispatch
checks it again: an attempt whose source is over the cap fails once, with no
retries, and the same message register gives.

## Turning it on

```bash
DEXAFLOW_EXECUTION_SOURCE_MODE_ENABLED=true
DEXAFLOW_EXECUTION_SOURCE_MODE_IMAGE=ghcr.io/dexadata/dexaflow-runtime:py3.11-{{< latest-version v >}}@sha256:<digest>
```

The legacy `LEOFLOW_EXECUTION_SOURCE_MODE_ENABLED` and
`LEOFLOW_EXECUTION_SOURCE_MODE_IMAGE` names still work; when both forms are
set, the `DEXAFLOW_` one wins. The same keys can go in the server config file
as `execution.source_mode.enabled` and `execution.source_mode.image`.

With the Helm chart, set the two values under `execution.sourceMode`
(and `deploy.defaults.sourceMode` to advertise the image to deploys, see
[Deploying in source mode](#deploying-in-source-mode)):

```yaml
execution:
  sourceMode:
    enabled: true
    image: ghcr.io/dexadata/dexaflow-runtime:py3.11-{{< latest-version v >}}@sha256:<digest>
```

The chart renders `LEOFLOW_EXECUTION_SOURCE_MODE_ENABLED` and
`LEOFLOW_EXECUTION_SOURCE_MODE_IMAGE` on every control-plane Deployment (the
`api` and the `scheduler` of a split install too) only while `enabled` is
true, and refuses to render an image that is not pinned by a full digest, the
same check the server makes at boot. An install that set the variables through
`extraEnv` keeps working: `extraEnv` renders after the chart's entries, so its
value wins. Move them to the values above and drop the `extraEnv` entries.

The image must be pinned by a full digest, `@sha256:` followed by 64
lowercase hex characters; the server refuses to start with a tag alone or a
short digest, so every source-mode task runs the exact image you vetted. Use
the runtime image your release ships, or your own image built on it with the
packages your teams need.

A source-mode DAG can import only what the image holds, and the base runtime
holds the Task SDK and little else. From v0.5.7, each release
also ships a **data variant**, `dexaflow-runtime:py3.11-data-v<X.Y.Z>`: the
base plus the Airflow providers for Postgres, MySQL, Amazon, Google,
Databricks, Snowflake, HTTP and common SQL, and dbt with its Postgres,
Snowflake, BigQuery and Databricks adapters. Its pinned list, with hashes, is
[`runtime/data/requirements.txt`](https://github.com/dexadata/dexaflow/blob/main/runtime/data/requirements.txt).
It is about 1.6 GB installed (about 500 MB compressed), against about 200 MB
for the base, so a task pod on a fresh node pulls more.

On the data variant, keep the `connectors` your DAG's operators need (for
example `connectors: [http, postgres]`): when every one of them is a provider
the variant installs, source mode accepts them without a build, and compile
uses them to check each operator's provider. A connector whose provider the
variant lacks still needs a build, and the refusal names it. The data
variant is recognized by its tag, `py<version>-data-<release>`, so keep the
tag in `source_mode_image` next to the digest.

## Deploying in source mode

`dexaflow deploy` registers a source-mode version when the target it deploys
to names the runtime image as `source_mode_image`. Set it on the target in
`dexaflow.workspace.yaml`:

```yaml
targets:
  dev:
    server: https://cluster.example.com
    source_mode_image: ghcr.io/dexadata/dexaflow-runtime:py3.11-{{< latest-version v >}}@sha256:<digest>
```

or on a target of your config file (`dexaflow target add dev
https://cluster.example.com --source-mode-image <image>`, with `--global` inside
a workspace). The value must be `execution.source_mode.image` byte for byte;
`deploy` and `target add` refuse an image that is not pinned by a full
digest, since the server never runs one in source mode.

The platform team can instead advertise the runtime image for the whole
cluster, so no repository has to copy it:

```yaml
deploy:
  defaults:
    sourceMode: true    # requires execution.sourceMode.enabled
```

The server then serves its own `execution.source_mode.image` as
`source_mode_image` on `GET /api/v2/deployDefaults`
([cluster deploy defaults](/operate/workspaces-and-targets/#cluster-deploy-defaults)).
The precedence is that of the other deploy defaults: the target's
`source_mode_image`, then `defaults.source_mode_image` in the workspace file,
then the cluster, with two rules of its own:

* The cluster's image applies only when no local source chose a registry
  (`--registry`, `DEXAFLOW_REGISTRY`, `registry.url` in `dexaflow.yaml`, a
  target, the workspace defaults or the config file): a registry you set
  means you build, so a cluster that starts advertising source mode does not
  turn your deploy into another one.
* A local `source_mode_image` that differs from the cluster's is refused,
  naming both values and where each came from: the server runs a
  source-mode version only on its own runtime image, so that deploy could
  never run.

To build anyway, set `source_mode_image: none` on a target or in the
workspace defaults, which clears the image a less specific layer or the
cluster sets, or pass `--no-source-mode` to one `deploy` (and to `status`,
so it computes the same label). `target add --source-mode-image none`
writes that value.

The value must also be an image reference by the usual grammar (lowercase
repository, no whitespace or control characters); the deploy prints it with
control and format characters removed.

Before anything else the deploy prints the image and where it came from:

```text
server:     https://cluster.example.com (target dev, from default_target in /work/dags/dexaflow.workspace.yaml)
image:      ghcr.io/dexadata/dexaflow-runtime:py3.11-{{< latest-version v >}}@sha256:<digest> (source mode, from target "dev" in /work/dags/dexaflow.workspace.yaml): dag.py runs on this runtime image, nothing is built or pushed
```

`dexaflow deploy <dag_id>` then:

1. refuses a DAG that needs a build, before any network call when the
   setting is local (after reading the cluster's defaults when it comes from
   there), and names every reason: a `requirements.txt` or a `Dockerfile`
   beside `dag.py`, other Python modules beside it, a subdirectory with
   Python files (a package), or `dependencies`, `connectors` (except, on
   the data variant, those whose providers it installs), `system_packages`, `include_paths`, `base_image`, `build.dockerfile`,
   `dbt` or `dbt_groups` in
   `dexaflow.yaml`. The project is walked as the content label walks it, so
   `exclude_paths` and the `.dockerignore` apply; Python test files
   (`test_*.py`, `*_test.py`, `conftest.py`) and an empty top-level
   `__init__.py` do not count. Other files a build would have copied (data,
   SQL, templates) do not refuse the deploy, but a warning names them, since
   the task will not see them. `--dockerfile` is refused, and `--registry`,
   `--platform`, `--rebuild` and `--builder` print a note that they change
   nothing;
2. runs the usual [preflight](/operate/cicd-deploy/#checks-before-the-build-preflight)
   of the control plane and the token (there is no registry to check);
3. compiles `dag.json` with exactly the runtime image, and checks that it
   carries `source` and that the source is at most 131072 bytes, the check
   the register makes;
4. sends it to the server's dry run (when the server offers one), then
   registers it. Nothing is built or pushed, and no registry is needed.

`--plan` works the same way: it says `build no (source mode)` and
`push no (source mode)`, and `--output json` marks the plan with
`"source_mode": true`. The content label hashes the runtime image too, so
a new runtime image is a new version, and the check that a label is already
the current version works as for any deploy; `dexaflow status` computes the
same label. `deploy --watch` registers each saved `dag.py` the same way.

To deploy one DAG that needs a build to a target that sets
`source_mode_image`, pass `--no-source-mode` or use another target.

### By hand

Any deploy flow of your own can register the same version without
`dexaflow deploy` (ADR 0067 §4):

1. Compile the DAG with the runtime image and no build:

   ```bash
   dexaflow compile --image "$RUNTIME_IMAGE" --output dag.json
   ```

   `$RUNTIME_IMAGE` must be byte for byte the value of
   `execution.source_mode.image`. Another spelling of the same image (a tag
   added before the digest, a `docker.io/library/` prefix) does not match:
   the version then runs the bare runtime image and its tasks fail with
   `ModuleNotFoundError: No module named 'dag'`.
2. Check that `dag.json` carries `source` (the `dag.py` text the compiler
   captures) and that it is at most 131072 bytes.
3. Register it:

   ```bash
   dexaflow push dag.json --server https://cluster.example.com
   ```

   `push` sends the file as it is to `POST /api/v2/dags/{dag_id}/versions`.
   The token must be allowed to write the DAG (with a scoped issuer token,
   `dexaflow:deploy`).

A `400` names the problem: no source, or a source over the cap.

## Moving the runtime image

A version runs in source mode only while its `image` matches a runtime image the
server runs in source mode. When you move `execution.source_mode.image` to a
new digest, for example on an upgrade that ships a new runtime, every DAG
deployed on the old digest stops matching: its Python tasks start without their
`dag.py` and fail with `No module named 'dag'`, runs in flight included. The
server and your deploys cannot switch at the same instant, so list the old
digest as a previous image for the switch:

```yaml
execution:
  sourceMode:
    enabled: true
    image: ghcr.io/dexadata/dexaflow-runtime:py3.11-<new>@sha256:<new digest>
    previousImages:
      - ghcr.io/dexadata/dexaflow-runtime:py3.11-<old>@sha256:<old digest>
```

1. Upgrade with the new `image` and the old one in `previousImages`
   (`DEXAFLOW_EXECUTION_SOURCE_MODE_PREVIOUS_IMAGES`, comma separated, outside
   the chart). Versions on the old digest keep running from their `dag.py` on
   the old runtime; new deploys register on the new one.
2. Deploy every source-mode DAG again, so its versions name the new image.
3. Once no run of a version on the old digest is active, remove it from
   `previousImages`.

Each previous image must be pinned by a full digest, as `image` is; the server
refuses to start otherwise, and the chart refuses to render it. A new deploy
that names a previous image is refused, so new versions move to the new one,
and making an older version current again still works. If you narrow
`executor.defaults.execution_allowlist.images`, keep the old digest allowed
until its runs are done, or dispatch refuses them.

## What a source-mode DAG can and cannot do

- **One file, unless packages are on.** The task gets `dag.py` and nothing
  else: no sibling modules, no `requirements.txt`, no data files. With
  [`packages`](#projects-of-several-files) on, `include_paths` can bring the
  local modules and data files beside it, but never a `requirements.txt`.
- **Only the runtime image's packages.** A DAG that imports anything else
  fails at import time.
- **No `dexaflow.yaml` build steps.** There is no build, so nothing from the
  build section runs.
- **128 KiB at most.** Registering a version on the runtime image answers
  `400` when its source is empty or over 131072 bytes. The cap is fixed,
  not a setting.
- **Cold pods, unless warm pools are on for source mode.** By default every
  task attempt gets its own pod. With
  [`warm_pools`](#warm-workers) on, attempts can also run on
  [warm workers](/operate/warm-pools/), which receive the `dag.py` with each
  assignment.
- **Read-only working directory.** On a dedicated pod the task runs from the
  directory that holds `dag.py`, which is read only. Write to `$TMPDIR`,
  `/tmp` or [`/staging`](/operate/staging-volume/), as on any task pod.

A DAG that needs more builds an image, as today.

## How the file reaches the pod

The Kubernetes executor puts the source in the task pod's
`leoflow.io/dag-source` annotation and projects that annotation into the task
container as a read-only `dag.py` through a downward API volume at
`/opt/leoflow/source`. The container's working directory is that volume, so
the Python runtime imports `dag` from it, as Dexaflow Local does from its work
directory.

There is no new Kubernetes object, no new RBAC and nothing to clean up: the
file lives and dies with the pod. Pod-per-task, the task NetworkPolicy and
secret delivery are unchanged. The control plane never imports or runs
`dag.py`; it only carries the text. The source is no more exposed than
before through the API, since `GET /api/v2/dagSources/{dag_id}` already
returns it to readers, but the annotation reaches readers outside the
engine's access control:

- anyone who can get or watch pods in the task namespace, which all tenants
  share;
- the apiserver audit log, at the `Request` level and above;
- log pipelines that copy pod annotations onto every record. The Fluent Bit
  `kubernetes` filter and Vector's `kubernetes_logs` source both do by
  default, so every log line of a source-mode task carries up to 128 KiB of
  source, which multiplies log volume and puts the code in the log store.

## Warm workers

A [warm worker](/operate/warm-pools/) is started before its task is known, so
its pod cannot carry the `dag.py` annotation. By default a source-mode version
therefore gets no warm pool, and the register's execution report says
`no warm pool for this version: source mode`.

`execution.source_mode.warm_pools` (Helm: `execution.sourceMode.warmPools`,
environment `DEXAFLOW_EXECUTION_SOURCE_MODE_WARM_POOLS`, default `false`)
lets source-mode versions use warm pools
([ADR 0095](/project/adrs/0095-source-mode-on-warm-workers/)). It needs
`execution.warm_pools_enabled` too. The control plane then sends the
version's `dag.py` with each warm assignment, over the worker's
authenticated assignment stream, together with its SHA-256:

- the worker checks the text against the SHA-256 and refuses the assignment
  when they differ, so the attempt is placed again. This catches a copy
  damaged on the way; it is the same stored source a dedicated pod gets, so
  it says nothing about who wrote it;
- it writes the file as `dag.py` into a directory of its per-attempt scratch
  and runs the attempt from there, as a dedicated pod runs from its projected
  file. A worker that cannot write it ends, and the pool replaces it;
- it removes the file with the rest of the attempt's scratch once the attempt
  is done, before it takes the next one.

On a warm worker the source never goes in a pod annotation, so it does not
reach pod readers, the audit log or a log shipper the way the annotation
does. The working directory differs from a dedicated pod's: it is a writable
directory under the worker's scratch, not `/opt/leoflow/source`, so `__file__`
names that path, and it is wiped after every attempt. A DAG that reads files
next to `dag.py` by an absolute `/opt/leoflow/source` path behaves
differently there; build paths from `__file__` instead.

The worker has to run an agent from 0.5.7 or later, which says so when it
registers. The agent comes with the runtime image, so every warm worker of a
version runs the agent of that version's image, and recycling a worker does
not change it. To turn the setting on:

1. Rebuild your runtime image on a runtime from 0.5.7 or later and set
   `execution.source_mode.image` to its new digest.
2. Deploy every source-mode DAG again, so its versions name the new image. A
   version on the old digest no longer matches the runtime image, so it no
   longer runs in source mode and its tasks would run without their `dag.py`,
   unless you list the old digest in `previousImages` while you redeploy
   ([Moving the runtime image](#moving-the-runtime-image)).
3. Turn `execution.source_mode.warm_pools` on.

A warm worker that does not confirm source delivery is never given a
source-mode attempt: the attempt takes a dedicated pod, and the server logs a
warning with `reason=warm_worker_no_source_delivery` and counts it once per
worker in
`dexaflow_scheduler_decisions_total{decision_type="warm_worker_no_source_delivery"}`.
Such a pool never serves its version, since its workers all run the same
image: when the counter moves, redeploy the DAG on the new image or turn the
setting off.

Exclude the annotation in your log shipper before turning source mode on, for
example:

- Fluent Bit: `Annotations Off` in the `kubernetes` filter, or a
  `record_modifier` / Lua step that removes
  `kubernetes.annotations['leoflow.io/dag-source']`;
- Vector: `del(.kubernetes.pod_annotations."leoflow.io/dag-source")` in a
  `remap` transform, or turn off pod annotation enrichment.

With [packages](#projects-of-several-files) on, exclude
`leoflow.io/dag-source-package` the same way.

The control plane's own pod cache drops the annotation, so it does not hold
the source of every task pod in memory.

The annotation can be changed after the pod is created by anyone with `patch
pods` in the task namespace, and the kubelet refreshes `dag.py` when it is.
Keep `patch pods` there to the control plane.

## Projects of several files

A DAG that keeps helpers in local modules (`lib/transform.py`), reads SQL
files next to `dag.py` or loads a small JSON file can run in source mode too,
as a **source package**
([ADR 0125](/project/adrs/0125-source-mode-packages/)). Everything it imports
from outside the project must still be on the runtime image.

`execution.source_mode.packages` (Helm: `execution.sourceMode.packages`,
environment `DEXAFLOW_EXECUTION_SOURCE_MODE_PACKAGES`, default `false`) turns
it on. Turn it on only when `execution.source_mode.image` carries an agent
from 0.6.4 or later: an older agent would start the task without the
package's files. `GET /api/v2/deployDefaults` then answers
`"source_mode_packages": true`, whether or not `deploy.defaults.source_mode`
advertises the runtime image.

`dexaflow deploy` in source mode reads that answer:

- against a server that runs packages, a project whose DAG source sits at
  the project root and lists `include_paths` travels as a package: the DAG
  source and the `include_paths` entries, the same files a build copies into
  the image (`exclude_paths` and the `.dockerignore` apply), at their paths
  in the project. A local module that no entry covers is refused with the
  fix, as a build would leave it out too. A project without `include_paths`
  is still sent as a single file;
- against a server that does not, or one from before 0.6.4, `include_paths`
  and local modules are refused as before, and other files are only warned
  about;
- whatever the server, anything that needs a build (`dependencies`,
  `requirements.txt`, `system_packages`, `base_image`, a `Dockerfile`, dbt)
  is refused with the current message.

```yaml
# dexaflow.yaml
dag_source: dag.py
include_paths: [lib, sql]
```

The version label hashes the same files, so editing `lib/transform.py` makes
a new version, and `deploy --watch` redeploys on it. The package is stored
with the version and in the task pod's annotation, where whoever can read
the DAG's code can read it: a deploy refuses a symbolic link and a file that
looks like a credential (`.env`, `.env.*`, `credentials.json`, a `.ssh`
directory and the other names the build warns about). Add it to
`exclude_paths`, or to `allow_baked_files` to send it on purpose.

The package is a gzip compressed tar, base64 encoded in the version's spec
next to `source`, which stays the text of `dag.py`, so the Code view shows
what runs. Its encoded size counts against the same 131072 byte cap: about
96 KiB of gzip, which holds a few hundred KiB of Python and SQL. A deploy
over the cap is refused with the size before anything is sent; add what the
task does not need to `exclude_paths`, or build an image.

The register checks the package, and the task pod's agent checks it again
before it extracts:

- regular files only: no symbolic or hard links, devices, FIFOs or
  directory entries;
- clean relative paths of ASCII letters, digits and `. _ - + = @ /`, at most
  255 bytes each, with no `..`, no leading `/` and no two paths that differ
  only by case;
- at most 1000 files, 4 MiB for one file and 16 MiB in all once
  decompressed, counted on the bytes read, not on what a header claims;
- the package's SHA-256 matches the version's, and the package holds the
  DAG source (its file name, `dag.py` in most projects) with exactly the
  version's `source`.

A server that predates packages refuses a version that carries one, since
its schema has no such field.

On the pod, the executor puts the package in the
`leoflow.io/dag-source-package` annotation, projected as
`/opt/leoflow/source/source-package.b64`, and its SHA-256 in the container's
environment. The agent reads the file once, checks it against that
SHA-256, which a later patch of the annotation cannot change, extracts it
into a new directory under `$TMPDIR` (the writable `/tmp` mount when the root
filesystem is read only) with files read only, and runs the task from there.
The task's working directory is that directory and is first on `sys.path`,
so `from lib.transform import clean` and `open("sql/orders.sql")` work as they
do in a build. A package that fails a check fails the attempt before the task
starts, with the reason "the agent could not check or extract the task's
source package".

Making a package version current again (a rollback) works while its image
is the runtime image or one of `previous_images`. The local server of
`dexaflow local` runs tasks in the project directory and never advertises
packages.

Package versions always run on dedicated pods: warm workers do not receive
packages, even with `warm_pools` on, and the register's execution report says
`no warm pool for this version: source package`. Turning `packages` off
later refuses the attempts of package versions at dispatch, with a message
that names the setting.

## Cutting first-pull time on fresh nodes

The first source-mode task scheduled onto a Kubernetes node that has never
pulled the runtime image waits while containerd downloads and unpacks it. The
`data` variant (`dexaflow-runtime:py3.11-data-{{< latest-version v >}}`) is
about **758 MiB compressed** (one layer of about 628 MiB holds the Airflow
providers and dbt) and roughly **2 GB unpacked** on node disk. Whenever the
cluster autoscaler adds a node, a spot node is preempted, a node pool upgrades,
or a new Dexaflow release changes the runtime digest, the first task pod on
each fresh node can wait tens of seconds before starting.

### Recommended on GKE: Image Streaming (Artifact Registry)

On Google Kubernetes Engine, mirror the pinned runtime image into a regional
**Artifact Registry** repository in the same region as the cluster and enable
**Image Streaming** on the node pool (`--enable-image-streaming`). Containerd
then mounts image layers on demand over the network so task pods start in a
few seconds without waiting for the full 758 MiB download. Point
`execution.sourceMode.image` at the Artifact Registry digest-pinned reference.

### Any Kubernetes cluster: pre-pull DaemonSet

On clusters without image streaming (EKS, AKS, self-managed Kubernetes, or GKE
Standard without Image Streaming), run a lightweight `DaemonSet` on your task
node pool that pulls the exact digest configured in
`execution.sourceMode.image` onto every node as soon as the node joins:

```yaml
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: dexaflow-runtime-prepull
  namespace: dexaflow
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: dexaflow-runtime-prepull
  template:
    metadata:
      labels:
        app.kubernetes.io/name: dexaflow-runtime-prepull
    spec:
      # Match the nodeSelector / tolerations of your task pods so every task
      # node warms the image on join.
      initContainers:
        - name: prepull
          # Pin to the exact digest configured in execution.sourceMode.image.
          image: ghcr.io/dexadata/dexaflow-runtime:py3.11-data-{{< latest-version v >}}@sha256:<digest>
          command: ["true"]
          resources:
            requests:
              cpu: 10m
              memory: 32Mi
      containers:
        - name: pause
          image: registry.k8s.io/pause:3.10
          resources:
            requests:
              cpu: 1m
              memory: 8Mi
            limits:
              memory: 16Mi
```

Update the `initContainers[0].image` digest in the same release step that
updates `execution.sourceMode.image`, so a rolling upgrade of the DaemonSet
pre-pulls the new runtime image across existing nodes before task pods switch
to it.

### Node disk sizing and image garbage collection

Kubelet's image garbage collector evicts unused images whenever node ephemeral
storage crosses its high threshold (default `imageGCHighThresholdPercent: 85`).
If a node runs tight on disk, kubelet can evict the cached runtime image and
bring the cold first-pull wait back on the next task pod. Size node boot disks
with comfortable headroom for the `data` image (**about 2 GB unpacked**, plus
any previous digest kept in `execution.sourceMode.previousImages` during a
rollout, and your custom DAG images).

