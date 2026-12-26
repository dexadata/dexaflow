---
title: "ADR 0125: a source-mode version may carry a source package of the files beside its DAG source, checked at register and extracted by the agent of a dedicated pod"
linkTitle: "0125 · Source mode packages"
weight: 1250
description: "ADR 0125: source mode carries, besides dag.py, an optional package of the local modules and data files beside it: a deterministic gzip compressed tar, base64 encoded in the spec, under the same 128 KiB cap. The register and the agent run the same checks, the agent extracts it with os.Root and runs the task from the copy, the digest travels in the pod's environment, and package versions run on dedicated pods only."
---

**Status:** Proposed (2026-12-23)
**Date:** 2026-12-23
**Relates:** ADR 0067 §3 (source mode), ADR 0095 (source mode on warm workers), ADR 0004 (thin agent), #1772

## Context

Source mode (ADR 0067 §3) registers a version's `dag.py` as its source on the
operator's runtime image, so a deploy needs no build and no registry. It
carries one file: the Kubernetes executor puts the source in the pod
annotation `leoflow.io/dag-source` and projects it as `dag.py`, capped at
`domain.MaxSourceModeBytes` (128 KiB).

A project that keeps helpers in local modules, reads SQL files next to the
DAG or loads a small data file cannot use it: `dexaflow deploy` refuses local
modules before it builds anything and only warns that data files will be
missing, and the user falls back to an image build even when every package
the project imports is already on the runtime image.

The bytes come from whoever may deploy to a tenant, the task namespace is
shared by every tenant, and the runtime image named by
`execution.source_mode.image` or `previous_images` may carry an agent older
than the server. Python's `tarfile` extraction filters exist only on recent
patch releases, and several bypasses were fixed only in 3.11.13, 3.12.11 and
3.13.4.

## Decision

1. **Format.** `DAGSpec.source_package` is optional: `format` (`tar+gzip/v1`,
   the only one), `entry` (the DAG source's file at the package root),
   `sha256` (hex SHA-256 of the decoded bytes) and `data` (base64, standard
   encoding). `source` stays the text of the DAG source, which the Code view,
   the MCP resource and `dexaflow status` read; the package's `entry` must
   hold exactly that text. A version without a package is unchanged.
2. **Contents.** Regular files only: no links, devices, FIFOs or directory
   entries. Paths are clean relative slash paths (`fs.ValidPath`, no `..`,
   no leading `/`) of ASCII letters, digits and `. _ - + = @ /`, at most 255
   bytes, with no two that differ only by case and no file where another
   needs a directory. At most 1000 files, 4 MiB for one file and 16 MiB in
   all decompressed, counted on the bytes read. The encoded `data` counts
   against `MaxSourceModeBytes`, the cap the single file already has, so the
   worst case per pod does not change.
3. **One checker.** `internal/sourcepkg` holds the checks and links nothing
   else of the module, so the agent links it without the domain (and its
   Kubernetes dependencies). The register runs them through
   `internal/sourcecheck`, and so does `dexaflow deploy` before it sends
   anything; the agent runs them again as it extracts.
4. **Deterministic build.** The CLI builds the tar with sorted paths, mode
   0644, owner 0, modification time 0 and a gzip header with no name or time,
   so the same files give the same bytes from the same CLI. The version
   label comes from the files, not from the compressed bytes, so a CLI whose
   compressor output differs does not make a new version.
5. **Operator switch.** `execution.source_mode.packages` (default off) says
   the runtime image's agent extracts packages. Off, the register refuses a
   version with a package and dispatch refuses its attempts, naming the
   setting. A package registers only in source mode on the current runtime
   image, so a package version only ever names an image that was current
   while the switch was on; making it current again also takes an image of
   `previous_images`, as dispatch does. Only a server whose tasks run in pods
   turns it on: the subprocess executor of a local install never reads a
   package, so it neither advertises nor takes one.
6. **Capability.** `GET /api/v2/deployDefaults` serves
   `source_mode_packages`, the switch, whether or not
   `deploy.defaults.source_mode` advertises the runtime image. `dexaflow
   deploy` in source mode sends a package only to a server that serves it
   true, only for a project whose DAG source sits at its root and lists
   `include_paths`. The package holds the DAG source and those entries,
   walked as the version label walks them (`exclude_paths` and the
   `.dockerignore` applied): what a build would copy into the image, so the
   label moves whenever the package does and a local module no entry covers
   is refused with the fix. The CLI refuses a symbolic link and a
   credential-looking file (the names the build warns about) unless
   `allow_baked_files` lists it, since the package is stored with the
   version. Otherwise `include_paths` and local modules are refused as
   before, after the deploy defaults are read. An older server refuses a spec with the field,
   since its schema allows no unknown property.
7. **Delivery.** The executor puts `data` in the annotation
   `leoflow.io/dag-source-package` instead of `leoflow.io/dag-source`,
   projects it as `source-package.b64` under `/opt/leoflow/source`, and sets
   `DEXAFLOW_SOURCE_PACKAGE` (the file) and `DEXAFLOW_SOURCE_PACKAGE_SHA256`
   (the digest) in the container. An environment variable cannot change
   after the pod is created, unlike the annotation (ADR 0067 §3, "Integrity
   of the source"). The pod informer drops the new annotation from its cache
   like the old one.
8. **Extraction.** Before anything else of the task runs, the agent reads
   the file once, refuses one over the cap, checks the digest, extracts into
   a new directory under `$TMPDIR` through an `os.Root` (files 0444,
   directories 0755) and runs the task from that directory, which `python
   -m` puts first on `sys.path`. A failure ends the attempt before the task
   with a closed, operator-facing reason, never the error text.
9. **Dedicated pods only.** Warm workers do not receive packages: a version
   with one gets no warm pool and its attempts take a dedicated pod, even
   with `execution.source_mode.warm_pools` on. The warm assignment format of
   ADR 0095 is unchanged, so an older warm agent can never be handed a
   package it would write as `dag.py`.
10. **Compile.** The parser already runs in the project folder with it on
    `sys.path`; a compile for a packaged deploy only stops warning about local
    imports a build would leave out (`DEXAFLOW_SOURCE_PACKAGE_COMPILE`).

## Consequences

- A project of several files deploys in source mode with no build, as long
  as what it imports from outside the project is on the runtime image.
- The annotation is no larger than before per pod, but more projects will
  sit near the cap, so more bytes per task pod reach etcd, the audit log and
  log shippers that copy annotations: the source mode page asks operators to
  exclude the new annotation as well.
- A downgrade of the server below 0.6.4 keeps package versions in the
  database, but no longer ships their files: their tasks fail on import.
  Deploy them again with a build, or on a server that runs packages, before
  downgrading.
- The tar format is fixed at `v1`; a new format is a new value the register
  refuses until a server knows it.

## Not decided here

- Delivery of packages to warm workers (a new registration flag beside
  `source_delivery`, ADR 0095).
- A ConfigMap per version, which would lift the annotation cap past 128 KiB
  at the cost of a new object, RBAC and garbage collection.
- dbt projects inside a package, and DAG sources outside the project root.
