---
aliases:
  - /cli/leoflow_local_forget.html
  - /reference/cli/leoflow_local_forget/
  - /cli/leoflow_lite_forget.html
  - /reference/cli/leoflow_lite_forget/
  - /reference/cli/dexaflow_lite_forget/
title: "dexaflow local forget"
linkTitle: "local forget"
weight: 48
---

Remove a DAG (and all its history) from the Local registry without touching the source files.

### Synopsis

forget hard-deletes a DAG from the Local registry. The dag.py and dexaflow.yaml on disk are untouched: only the database rows go. FK cascade handles versions, runs, task instances, and XCom. The watcher will re-discover the project on the next tick if its files are still present, so use this when you want to deregister AND plan to delete the source files yourself, OR when you want a clean re-registration after a manual database edit.

Run it as the same user as `dexaflow local` (no sudo). The Local Postgres must be reachable.

```
dexaflow local forget [dag_id] [flags]
```

### Options

```
      --all       deregister every DAG in the Local registry
      --dry-run   print what would be deregistered without writing anything
  -h, --help      help for forget
```

### Options inherited from parent commands

```
      --config string       config file path (default ~/.dexaflow/config.yaml)
      --log-level string    log level: debug, info, warn, error
      --server-url string   control plane API base URL
      --target name         name of the control plane to use (default: DEXAFLOW_TARGET, then the target selected for the workspace; see dexaflow target list)
```

### SEE ALSO

* [dexaflow local](/reference/cli/dexaflow_local/)	 - Run Dexaflow Local with hot reload.

