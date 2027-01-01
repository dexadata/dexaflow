---
# --- AUTO redirect aliases (build_redirects.py): do not edit by hand ---
aliases:
  - /why-leoflow.html
# --- end AUTO redirect aliases ---
  # The page was /why-leoflow/ before the rename.
  - /why-leoflow/
title: Why Dexaflow
weight: 5
description: "Where Dexaflow fits next to Apache Airflow, and what it keeps and changes."
type: docs
menu: { main: { weight: 5 } }
---

Apache Airflow defined how data teams describe workflows, and Dexaflow, an open
source project under the Apache License 2.0, builds on that work. It keeps what engineers know (the Apache Airflow UI, the vocabulary,
the TaskFlow authoring, the pod-per-task model) and changes how a DAG is
packaged and run: a **Go control plane** and **one container image per DAG**.

## Where Dexaflow fits

Dexaflow is for teams on Kubernetes that want the shape below as the default.
Airflow can reach much of it with the `KubernetesExecutor` and the
`KubernetesPodOperator`; if Airflow serves your team well, it remains a great
choice.

| You want | How Dexaflow does it |
|---|---|
| **Short gaps between tasks** | A **Go scheduler** (goroutines, no GIL) over pre-compiled specs: a tight state-machine loop. |
| **Many sensors on few resources** | A deferred sensor is a goroutine, not a worker slot. |
| **DAGs parsed once** | **DAGs are immutable artifacts** (`dag.json` + image). Parsed once, at compile. The control plane never parses Python. |
| **A fresh worker for every task** | **Pod-per-task**: each task is a fresh, ephemeral pod. |
| **Dependencies per DAG** | **One image per DAG**: each DAG carries its own dependencies. No shared `/dags`, no conflicts. |

## What you keep
- The **Apache Airflow 3.4.1 UI** (grid, graph, dashboard), with a few labels adapted. ([UI compatibility](/concepts/ui-compatibility/))
- The **vocabulary**: DAGs, tasks, runs, XCom, trigger rules. ([Concepts](/concepts/core-concepts/))
- The **TaskFlow** authoring you already know. ([DAG authoring](/author-dags/dag-authoring/))

## What you gain
- A **real dev loop** (`dexaflow local`: isolated cluster, hot reload). ([Operating modes](/concepts/editions/))
- **GitOps**: every DAG is a versioned, immutable artifact built in CI. ([Deploy](/operate/cicd-deploy/))
- A control plane that is simple to **operate**: one Go binary, observable, no GIL.

<a class="btn btn-lg btn-primary me-3 mb-3" href="/get-started/quickstart/">Get started</a> <a class="btn btn-lg btn-secondary me-3 mb-3" href="/concepts/architecture/">See the architecture</a>
