---
title: "ADR 0121: the runtime base is built from the Airflow constraints of its version, the UI bundle is pinned on its own, and a DAG's dependencies stay free unless the project opts in"
linkTitle: "0121 · Runtime from the Airflow constraints"
weight: 1210
description: "ADR 0121: the runtime base and Lite install the Task SDK under the official Airflow constraints of one declared Airflow version, the embedded UI bundle keeps its own pin checked against the server API, moving the runtime to another Airflow version is one documented step, and a DAG's own dependencies resolve freely unless dexaflow.yaml opts in to a constraints file."
---

**Status:** Accepted (2026-12-21)
**Date:** 2026-12-21
**Relates:** ADR 0003 (DAG as image), ADR 0024 (the parser's structural shim), ADR 0078 (the dependency image from wheels), #2831

## Context

#2831: on the default `py3.11` base of v0.6.2, a DAG image built without a
daemon resolved `apache-airflow-providers-google` 6.0.0, a release for
Airflow 2 that fails to import under Airflow 3, with exit 0 and no message.
The base pins the Task SDK, certifi, pip and setuptools, but nothing else
the Task SDK pulls in, so `tenacity` was whatever release was newest when the
image was built (9.2.1). Every recent `google-genai`, which the current
provider needs, caps `tenacity<9.2.0`, and the dependency layer resolves
with every package of the base pinned, so uv walked back to a provider
release without `google-genai`. The fix of #2831 detects a dependency the
base holds back and pins `tenacity` 9.1.4. It does not stop the next
transitive package from doing the same.

The Airflow project publishes, for each release, the set of packages it
tested together: `constraints-<version>/constraints-<python>.txt` in the
`apache/airflow` repository. `constraints-3.3.1/constraints-3.11.txt` pins
`tenacity==9.1.4`, the release #2831 settled on by hand.

The Airflow versions Dexaflow ships also live in pins that nothing ties
together:

| Where | Pin | Today |
| --- | --- | --- |
| `Makefile` | `AIRFLOW_UI_VERSION`, the embedded UI bundle | 3.3.2 |
| `runtime/Dockerfile` | `AIRFLOW_TASK_SDK_VERSION` (Airflow core 3.3.1) | 1.3.1 |
| `internal/cli/dev.go` | `taskSDKVersion`, the Lite venv | 1.3.1 |

`scripts/check-airflow-ui-pin.sh` checks the UI pin against its bundle and
the `runtime-authoring-contract` job checks the Lite pin against the
Dockerfile. Nothing relates the UI to the runtime, and nothing needs to:
the UI bundle talks only to the `/api/v2/` and `/ui/` routes the Go server
implements, guarded by the UI contract tests (`test/ui-contract/`, the
`ui-smoke` job), while the Task SDK meets compile time through the parser's
shim and the authoring contract. The two share only concepts the screens
show (task states, DAG fields), which are stable within an Airflow 3 line.

Two kinds of freedom matter. The project wants to move the UI on its own,
for a screen fix, without touching the runtime. A DAG author wants to take a
newer provider than the one the Airflow release was tested with. A single
version for everything, or constraints imposed on every DAG, would take one
of them away.

## Decision

1. **What Dexaflow ships is built from the constraints of its Airflow
   version.** `runtime/Dockerfile` declares the Airflow version of the
   runtime once (`ARG AIRFLOW_VERSION`). The Task SDK is installed with `-c`
   the official constraints file of that version for the image's Python,
   fetched from `apache/airflow` at the `constraints-<version>` tag and
   checked against a SHA-256 recorded per Python line in the repository. A
   pin the project needs above the constraints (a CA bundle floor, a pip or
   setuptools release without a known finding) is applied after it, with its
   reason, as certifi is today. The Lite venv installs under the same file.
   The data variant keeps its own lock, which repeats the base's pins.
2. **The UI bundle keeps its own pin.** `AIRFLOW_UI_VERSION` moves on its
   own, by patch or by line, whenever the server's `/api/v2/` and `/ui/`
   routes serve what the new bundle reads; the UI contract tests are the
   check, not the runtime's version. The runtime pins (`AIRFLOW_VERSION`,
   the Task SDK, the constraints tag and the Lite pin) move together, and one
   check script fails when they disagree. The two sides are not required to
   be on the same Airflow line, and the version notes of a release say which
   UI bundle and which runtime it ships.
3. **Moving the runtime to another Airflow version is one documented step.**
   A patch: raise `AIRFLOW_VERSION`, record the new constraints hashes,
   recompile the data lock, and resolve every connector of the catalog
   against the new base without a held back dependency (the check of
   #2831). A new line also moves the parser's shim and its compatibility
   tests, and ships in a minor release with a version note. The UI bundle
   follows its own pin and is not part of this step.
4. **A DAG's own dependencies stay free.** `dependencies:` and `connectors:`
   resolve without constraints, as today, so a project can take a newer
   provider than the tested set. The dependency layer refuses to build a
   dependency the base holds back (#2831), so freedom cannot silently mean an
   old release.
5. **A project may opt in to constraints.** `build.constraints` in
   `dexaflow.yaml` is unset by default; `airflow` resolves the project's
   dependencies under the same constraints file as the base, and a path
   names a file of the project. Both builders honor it the same way (`pip
   install -c` and `uv pip compile -c`), the dependency key covers its
   content, and a dependency the constraints pin to another version fails
   the compile with both versions named.

## Alternatives considered

- **Pin each transitive package by hand when it breaks something.** What
  #2831 did for `tenacity`. It fixes one package after an incident and
  leaves the next one to the date of the build.
- **One Airflow version, or one Airflow line, for the UI and the runtime.**
  Simple to check, but the two have no dependency that needs it: the UI's
  contract is the server API, the runtime's is the authoring contract. Tying
  them would make a UI fix wait for, or drag along, a runtime change.
- **Constraints on every DAG's dependencies by default.** Reproducible, but a
  project could not take a provider release newer than the Airflow release,
  and every upgrade of a provider would wait for a Dexaflow release.
- **Drop the parser's shim and install all of Airflow in the base.** The
  runtime already runs the real Task SDK and Airflow core; the shim only
  serves compile time (ADR 0024). A larger base pins more packages and gives
  the dependency layer more to hold back, not less.

## Consequences

- The base stops changing with the date it was built: two builds of the same
  commit install the same packages, and a new release of a transitive
  package reaches users only through a deliberate bump.
- The project depends on the Airflow project publishing constraints for each
  release and Python line it ships. A missing file fails the image build, not
  a task.
- Moving to a new Airflow line becomes a checklist instead of a search, at
  the cost of one more file to keep in step (the recorded hashes).
- The UI and the runtime can be on different Airflow patches, or lines,
  and a release says which of each it ships.
- Work: building the base and Lite from the constraints, the runtime pin
  check and the upgrade procedure (one issue), and `build.constraints` for a
  project's dependencies (another issue, later).
