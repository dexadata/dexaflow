---
title: "ADR 0126: Dexa Engine, a native runtime beside the Python runtime, runs stream and remote tasks with no interpreter"
linkTitle: "0126 · Dexa Engine, the native runtime"
weight: 1260
description: "ADR 0126: Dexaflow gains a second runtime. Dexa Engine is a native binary the agent starts for the task kinds stream and remote. It lives in this repository under engine/, ships with every release as one shared image, stays experimental and off by default, and changes nothing in the scheduler or the executor before 1.0."
---

**Status:** Accepted (2026-12-26)
**Date:** 2026-12-26
**Relates:** ADR 0001 (one Go control plane), ADR 0003 (a DAG is a `dag.json` and an image), ADR 0004 (thin agent), ADR 0016 (deferrable tasks), ADR 0043 (dbt groups expand at compile), ADR 0011 (tests first), ADR 0014 (supply chain), ADR 0048 (no user code in the control plane), ADR 0067 and ADR 0095 (source mode), ADR 0101 (mutation testing), ADR 0108 (findings between rc and GA), ADR 0124 (task state store), ADR 0127, ADR 0128, ADR 0129

## Context

Every task that runs code today runs through the Python runtime, or is a
plain `bash -c`. That is the right path for Airflow compatibility, which is
what 1.0 is about. It is the wrong path for the two jobs most pipelines
spend their time on:

- **Moving data.** Copying a table to a warehouse or a lake through Python
  holds the data in interpreter objects. Memory follows data size and a pod
  has to be sized for the worst day.
- **Waiting.** A task that submits a query to a warehouse and waits holds an
  interpreter and its imported providers for the whole wait.

A measurement on a prototype (Postgres to Parquet, 19 GB table, a hard
512 MiB memory limit) moved the table with a peak of 238 MiB resident and
CPU on par with DuckDB, while a Python DataFrame path was killed by the
limit. A probe that holds 100 waiting remote jobs in one native process
used 4.5 MiB. The numbers are from one machine and one table shape; they
justify the direction, not a published claim.

Three words are already taken and keep their meaning:

- **Executor** is where a task's pod runs: Kubernetes, or a subprocess in
  the Local edition.
- **Runtime** is what executes the task inside the pod.
- **Task kind** is what the task does.

## Decision

1. **A second runtime.** Dexaflow has two runtimes: the Python runtime
   (Airflow compatible, unchanged) and **Dexa Engine**, a native binary. The
   executor layer does not change. A DAG may mix tasks of both runtimes.
2. **Task kinds.** Dexa Engine runs two new task kinds:
   - `stream`: extract from a source, apply a light transform, load into a
     sink. Its correctness contract is ADR 0127 and ADR 0128; its connector
     contract is ADR 0129.
   - `remote`: submit work to an external system (SQL in a warehouse, an
     HTTP call, an external job) and follow it. It holds no pod while it
     waits: it stores the job handle in the task state store (ADR 0124),
     reports a reschedule, and reattaches on the next poke. Clearing the
     task wipes the handle, so a rerun submits again while the earlier
     job may still be running; a `remote` task therefore cancels its job
     on stop where the external system allows it, and the handle is bound
     by the store's size and retention limits. No long lived shared
     worker is introduced, so ADR 0016 stands.
3. **Launch.** The agent starts the engine as a child process, as it starts
   `bash` today. The child contract stays what it is: files, environment
   variables, exit codes, and the local socket the agent already serves
   for the task state store. The engine needs no gRPC client. The agent
   passes the task spec and typed connection fields, and reads back a
   result file.
4. **Never in the control plane.** Both kinds touch user influenced
   systems, so both run in a task pod under the tenant's ServiceAccount and
   NetworkPolicy (ADR 0048). The scheduler never submits a remote job
   itself.
5. **Kernel.** The engine is written in Rust on Apache Arrow, with
   DataFusion for expressions and SQL behind an internal interface. DuckDB
   is the standing benchmark bar. The kernel is revisited if a larger than
   memory deduplication under a fixed limit is clearly better on DuckDB.
6. **Repository.** The engine lives in this repository under `engine/` as a
   Cargo workspace, versioned and released with Dexaflow. The two
   pipelines are independent: a change under `engine/` runs only the Rust
   jobs, a change elsewhere runs none of them, and neither waits for the
   other. The contract ties them: a change to the contract files runs both
   sides plus a test that starts the real Go agent with the engine binary,
   including the engine of the previous release. Protobuf remains the
   contract for control messages; data moves as Arrow.
7. **Same bar as the Go code.** Experimental describes the feature, not
   the code quality. From the first commit under `engine/` the Rust
   pipeline has: formatting and `clippy` with warnings as errors; unit and
   integration tests with a coverage floor; a dependency audit against the
   advisory database on every change and on a schedule; a license and
   source policy for crates; a pinned toolchain; no `unsafe` outside
   modules that state why and are reviewed for it; and the engine image
   under the same scan, SBOM and signing gates as the other release
   images (ADR 0014, ADR 0108). One aggregate job reports the result, so
   it can be a required check that passes at once when nothing under
   `engine/` changed. The jobs stay inside the concurrent job budget.
   The working rules are the same too: tests are written first (ADR
   0011); mutation testing measures the tests of the core crates, the
   commit protocol and the decoders first (ADR 0101); and every pull
   request that adds or changes a data structure or an algorithm on a
   data path states its time and memory cost and gets a review of that
   choice before merge.
8. **One image.** The engine ships as one image per Dexaflow release. A DAG
   whose tasks are all engine tasks needs no image of its own; this extends
   source mode (ADR 0067, ADR 0095) and is decided in detail with the first
   implementation.
9. **Names.** Code, schema keys and wire values use neutral names:
   `engine/`, the binary `dexaflow-engine`, the task kinds `stream` and
   `remote`, the `dexaflow.yaml` key `streams`. "Dexa Engine" is the name
   used in documentation. A later change of that name touches no user file.
10. **Experimental and off.** Engine task kinds are refused at compile and
   at register unless the operator enables them. While experimental they
   may change without a deprecation period and are outside the 1.0
   compatibility criteria.
11. **Nothing changes before 1.0 in the scheduler, the executor or the
    default task path.** Contract changes before 1.0 are additive optional
    fields only. Parallelism for a stream is a fixed number of data tasks
    expanded at compile time, the way a dbt group is expanded (ADR 0043).
    Dynamic task mapping is a separate decision after 1.0.
12. **In the UI a stream is a task group.** The compiler emits one task
    group per stream, named after it, holding its plan, data and commit
    tasks. The existing graph and grid collapse it to one node with the
    aggregated state and expand it to the tasks. Splits are not task
    instances; they appear in the task's log and result.

## Consequences

- The engine can run one stream from the command line with no control
  plane, because its contract is files and environment variables. That
  mode exists for tests, the conformance kit and the Local edition. It
  also leaves room to ship the binary inside a Python or Go package
  later. Neither is a separate product today: scheduling, retries,
  stored connections, alerts, parallel pods and lineage come from
  Dexaflow.
- A second language and toolchain for a project with one maintainer, held
  to the same gates as the Go code. That cost is accepted; it is the reason
  the first deliveries are small.
- The task type is referenced across the API, the CLI, the scheduler and
  storage; adding two kinds is a wide but mechanical change, done behind
  the experimental switch.
- Usage, alerts, logs, retries, pools, lineage and callbacks apply to
  engine tasks without new mechanisms, because they are ordinary task
  instances. Rows, bytes, CPU seconds and peak memory are new optional
  fields on the task outcome.
- Documentation gains a glossary for executor, runtime and task kind, and
  the architecture diagram shows the two runtimes.
- The engine must never delay a release. An engine change that threatens a
  cut is removed from the cut.

## Alternatives considered

- **Embed the engine in the Go control plane or the Go agent.** A query
  kernel in Go means writing one or binding DuckDB through cgo, and it
  would put data processing in the agent's address space.
- **A separate repository.** It avoids CI weight, but a contract between
  the agent and the engine then spans two release trains. Path filtered CI
  answers the weight.
- **A long lived per tenant worker for remote tasks.** It is the cheapest
  way to wait. ADR 0016 rejected a shared triggerer and names a per tenant
  isolated design, backed by a measured workload, as the condition to
  revisit; that workload does not exist yet. Reschedule plus the state
  store gives most of the saving with mechanisms that exist.
- **Polars or DuckDB as the kernel now.** Polars materializes a database
  read in memory. DuckDB is a strong option and stays the bar; it is less
  open to a custom split protocol and memory accounting.
