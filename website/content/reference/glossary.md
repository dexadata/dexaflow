---
title: Glossary
linkTitle: Glossary
weight: 70
description: "The core Dexaflow vocabulary (DAG, Task, TaskInstance, DagRun, XCom, Executor, Runtime, Task kind, Agent), kept compatible with Airflow."
---

Dexaflow keeps Airflow's vocabulary so the UI and mental model are familiar. For how
these pieces fit together at runtime, see [Core concepts](/concepts/core-concepts/).

| Term | Meaning |
|---|---|
| **DAG** | Directed Acyclic Graph of tasks. An **immutable artifact**: a `dag.json` + a container image, versioned together (ADR 0003). |
| **Task** | A unit of work in a DAG: a `task_id`, a [task kind](/concepts/core-concepts/#executor-runtime-and-task-kind), and config. |
| **TaskInstance** | One execution of a Task within a DagRun. Has state. |
| **DagRun** | One execution of a DAG, identified by `dag_id` + `logical_date`. |
| **Logical date** | The "business" date of a run (Airflow 3's rename of `execution_date`). |
| **Trigger rule** | When a task runs based on upstream states (`all_success`, `one_failed`, …). |
| **XCom** | Small (≤256 KB) typed value passed between tasks. Stored in **Postgres** on Dexaflow Local (no Redis, see [ADR 0026](/project/adrs/0026-lite-datastore-no-redis/)) and in **Redis** on Cluster. Writes are **last-write-wins**: two parallel tasks pushing the same key produce the later write with no conflict detection ([#198](https://github.com/dexadata/dexaflow/issues/198)). |
| **Executor** | Where a task's pod runs. The Kubernetes executor creates one pod per task attempt through client-go (Cluster, and Local with `--executor k8s` on k3d); the subprocess executor starts the agent as a host process (Local with `--executor subprocess`). With warm pools on (Cluster), one pod is reused across many attempts of the same DAG version (ADR 0058). The executor never runs user code itself, and the `executor.*` settings and the `--executor` flag only choose and shape where the pod runs. See [the three layers](/concepts/core-concepts/#executor-runtime-and-task-kind). |
| **Runtime** | What executes the task inside the pod, started by the agent. Today there is one, the **Python runtime** (the `leoflow_runtime` package): it imports `dag.py`, calls the task callable or the captured operator, and hands the return value back to the agent. A plain `bash` task needs no runtime: the agent runs `bash -c` itself; a templated one goes through the Python runtime, which renders the command and then runs bash in its place. [ADR 0126](/project/adrs/0126-native-engine-runtime/) adds a second runtime, Dexa Engine, a native binary for the `stream` and `remote` task kinds, experimental and off by default. |
| **Runtime image** | The image that carries the agent and the Python runtime: `ghcr.io/dexadata/dexaflow-runtime`, the `FROM` of every compiled DAG image and the image a source mode version runs on ([Published images](/reference/published-images/)). It is a container image, not a runtime: say "runtime image" when the image is meant. |
| **Task kind** | What a task does, recorded as the task's `type` in `dag.json`: `python`, `bash` and `airflow_operator` run in a pod; `latest_only`, `time_branch`, `time_wait`, `external_wait` and `trigger_dag_run` are settled by the scheduler with no pod and no user code. Two more kinds never appear in a compiled `dag.json`: `dbt_group` is expanded by the compiler into one task per dbt node, and `dag_callback` is the attempt that runs a DAG's run-level callback, in a pod. The kind decides whether a pod is needed, and, when it is, which runtime the agent starts. See [Supported task types](/author-dags/dag-authoring/#supported-task-types). |
| **Agent** | Small Go binary (PID 1) inside the task container that talks gRPC to the control plane. It fetches the task spec, starts the runtime the task kind needs (or `bash`), streams logs, pushes XCom and reports state. It ships in the runtime image. |
