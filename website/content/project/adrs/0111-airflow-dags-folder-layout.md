---
title: "ADR 0111: an Airflow dags folder is a workspace layout, with one image per DAG built from the files it uses"
linkTitle: "0111 · Airflow dags folder"
weight: 1110
description: "ADR 0111: a workspace that sets dags_folder is discovered the way Airflow's DagBag does it (every .py file that mentions airflow and dag, .airflowignore honored). Each DAG becomes a project, the folder is on sys.path at parse, in Lite and in the pod, and each DAG's image carries the local modules its file imports (seen at parse and found statically) plus the include_paths the workspace names. Per-DAG settings live in a dags: map of dexaflow.workspace.yaml."
---

**Status:** Proposed
**Date:** 2026-11-30
**Relates:** #2443, ADR 0067 (source mode), #2564 (stdlib ahead of the DAG folder), [Lite as a development environment](/author-dags/dag-authoring/)

## Context

An Airflow repository keeps its DAGs as plain files in one folder, with shared
code and files that are read rather than imported next to them:

```
dags/
  sales.py
  billing.py
  team_a/orders.py
  modules/util.py
  sql/daily_totals.sql
  .airflowignore
```

Dexaflow's unit is a project: a folder with a `dag.py` and an optional
`dexaflow.yaml`, built into one image. Discovery only finds folders that hold a
`dag.py`, so `sales.py` is never found. Moving each DAG into its own folder does
not help with the shared parts: `include_paths` refuses a path that leaves the
project (`../modules`), so `modules/` and `sql/` would have to be copied into
every DAG. This is the main reason a team cannot point Lite at its Airflow
repository, or build it, as it is.

Six points had to be decided (#2443):

1. Whether the layout is opt-in or recognized on its own.
2. Which files are DAG files.
3. Where Python finds `modules.util` at parse time, in Lite and in the pod.
4. What each DAG's image carries, when the folder is shared.
5. Files that are read, not imported (`sql/`, templates).
6. Per-DAG settings, and a file that declares several DAGs.

## Decision

1. **Opt-in, with a hint.** `dexaflow.workspace.yaml` takes `dags_folder: <path>`,
   relative to the workspace (Airflow's `[core] dags_folder`), and `dexaflow lite`
   and `dexaflow build` take `--dags-folder` for the same. Without it discovery
   is unchanged. A workspace with no `dag.py` anywhere and `.py` files that look
   like DAG files gets a one-line hint naming the setting, instead of an empty
   Lite. Recognizing the layout on its own would turn helper files of existing
   workspaces into parse attempts.

2. **Discovery as Airflow's DagBag does it.** Under `dags_folder`, every `.py`
   file whose text contains both `airflow` and `dag` (case-insensitive,
   Airflow's safe-mode heuristic) is a candidate. `.airflowignore` files are
   honored with Airflow 3's default glob syntax. Hidden folders and
   `__pycache__` are skipped, and the depth cap of today's discovery applies.
   The parser imports each candidate in list mode and returns the DAG ids it
   declares. A file that declares none is a helper and is skipped quietly. A
   file that fails to import is an import error of that file alone, shown the
   way a failed compile is shown today, and the other files go on. A `dag.py`
   project folder inside `dags_folder` stays a project as today, and its files
   are not candidates.

3. **The folder is on `sys.path`, after the standard library.** As in Airflow,
   `from modules.util import x` resolves from the root of `dags_folder`. The
   parser, Lite's task processes and the pod all put the folder right after the
   standard library entries (#2564), so a file named like a stdlib module does
   not shadow it. A DAG file in a subfolder is imported by its dotted path
   (`team_a.orders`), which needs no `__init__.py`.

4. **One image per DAG, carrying the files the DAG uses.** The image keeps the
   folder's relative paths under the task workdir. It carries the DAG file and
   the closure of the local modules it imports: the modules under `dags_folder`
   that were loaded while the parser ran the file, together with the modules
   found by reading the `import` statements of every carried file, including
   those inside functions, which a task body often uses and the parse does not
   run. A package's `__init__.py` files come along. The DAG's version hashes
   these files, so a change to `modules/util.py` gives a new version to the DAGs
   that use it and to no other.

5. **Files that are read come from `include_paths`.** `dexaflow.workspace.yaml`
   takes `include_paths` under the folder's settings, paths relative to
   `dags_folder` that are copied into every DAG's image (for example `sql`).
   A DAG's own `include_paths` adds to them. A folder in the DAG's
   `template_searchpath` that lies inside `dags_folder` is included on its own,
   because Airflow reads templates from it.

6. **Per-DAG settings in a `dags:` map, one project per DAG id.**
   `dexaflow.workspace.yaml` takes `dags: {<dag_id>: {...}}` with the keys of
   `dexaflow.yaml` except `dag_id` and `dag_source`. A file that declares
   several DAGs gives one project per DAG id, each compiled from the same file
   with the DAG it names. Two files that declare the same `dag_id` fail loud,
   naming both files, as two projects do today (Airflow keeps the last one and
   reports an import error).

Source mode (ADR 0067) accepts a DAG of this layout whose closure is its own
file and nothing in `include_paths`. Any other one needs a build, and the
refusal names the files.

## Alternatives considered

- **Recognize the layout without a setting.** Simpler to start, but existing
  workspaces keep helper `.py` files next to project folders, and each would
  become a parse attempt with a new import error. The hint covers the case of a
  user pointing Lite at an Airflow repository for the first time.
- **One image for the whole folder.** Closest to Airflow, where every worker
  has every file. It breaks the property that one DAG's version and image change
  only when that DAG's code changes, and a change to one file would roll every
  DAG.
- **Copy the whole folder into every image.** Correct without any analysis, but
  the same version problem as above: every DAG's hash would change with any file.
- **Only the modules seen at parse time.** Misses the imports inside a task
  body, the most common place for a heavy import, and fails in the pod.
- **Per-DAG `dexaflow.yaml` files next to the DAG files** (`sales.dexaflow.yaml`).
  Doubles the files of a folder and leaves a file with several DAGs without a
  place for each one's settings.

## Consequences

- The parser gains a list mode (DAG ids of a file, the local modules it loaded)
  and compiles one DAG of a file by id.
- Discovery, Lite's watcher (a change to a shared module recompiles the DAGs
  whose closure holds it), the build context, the version hash and source mode
  learn the layout. The `dag.py` layout is unchanged.
- An import done only through `importlib` with a computed name, or a file read
  from a path the DAG builds at run time, is not found: it goes in
  `include_paths`. The docs say so.
- Implemented in increments: (1) discovery, list mode, `sys.path` and Lite;
  (2) the image closure and the version hash; (3) the `dags:` map and
  `include_paths`; (4) `.airflowignore`; (5) source mode.
