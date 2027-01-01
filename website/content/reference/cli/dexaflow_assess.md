---
aliases:
  - /cli/leoflow_assess.html
  - /reference/cli/leoflow_assess/
title: "dexaflow assess"
linkTitle: "assess"
weight: 13
---

Report which existing Airflow DAGs compile on Dexaflow, and what the others need.

### Synopsis

Assess the DAGs of an Airflow DAGs folder, or of one file, before a migration.

Each DAG is compiled the way dexaflow compile does, without a dexaflow.yaml and
without writing a project. The report says which DAGs compile as they are, which
need an edit (an Airflow 2 import or argument), which use something Dexaflow
does not support, and which tasks move data or wait on a warehouse.

Like Airflow, it runs the top level of every DAG file, on this host and with
this environment: assess only code you trust. Task code does not run. A DAG that
compiles has not been run: test it before you move it.

A module that is not installed here is assumed to work and named in the report.
Use --python-path for folders Airflow imports from, such as plugins. Files that
.airflowignore excludes are assessed too.

```
dexaflow assess [path] [flags]
```

### Options

```
  -h, --help                 help for assess
      --output string        output format: text, or json for one JSON document on stdout (default "text")
      --parser-cmd string    override the parser command (default from config)
      --python-path folder   folder DAG files import modules from, besides the DAGs folder (repeatable)
      --timeout duration     how long one DAG file may take to load (default 30s)
```

### Options inherited from parent commands

```
      --config string       config file path (default ~/.dexaflow/config.yaml)
      --log-level string    log level: debug, info, warn, error
      --server-url string   control plane API base URL
      --target name         name of the control plane to use (default: DEXAFLOW_TARGET, then the target selected for the workspace; see dexaflow target list)
```

### SEE ALSO

* [dexaflow](/reference/cli/dexaflow/)	 - Dexaflow is a GitOps-first, container-native workflow orchestrator.

