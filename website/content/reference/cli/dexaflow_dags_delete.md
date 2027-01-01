---
aliases:
  - /cli/leoflow_dags_delete.html
  - /reference/cli/leoflow_dags_delete/
title: "dexaflow dags delete"
linkTitle: "dags delete"
weight: 39
---

Clear a DAG's run history, or fully deregister it with --deregister.

### Synopsis

By default this clears the DAG's run history (runs, task instances and XCom) but keeps the DAG and its versions registered, the same as the UI's "Clear Dag history" action (ADR 0020). The schedule then starts over: the latest slot runs again, or with catchup the whole history from start_date, unless the server sets dag_clear_keeps_schedule. --keep-schedule keeps the schedule's place, so it continues after the newest cleared run, and --reset-schedule starts it over, whatever the server's setting. With --deregister it removes the DAG artifact entirely.

Both refuse (409) while a task of the DAG is running: wait for it, or mark its run failed.

GitOps note: deregister is not permanent while the DAG's source still exists. In production the next deploy that includes it re-registers it as a new version; under `dexaflow local` the watcher re-registers it on the next reload. To remove a DAG, remove its source first: under `dexaflow local` deleting the project folder is enough; in a cluster pause it (`dexaflow sync <dir> --prune`), then deregister it.

```
dexaflow dags delete <dag_id> [flags]
```

### Options

```
      --deregister       remove the DAG artifact entirely, not just its run history
  -h, --help             help for delete
      --keep-schedule    keep the schedule's place: it continues after the newest cleared run instead of starting over
      --reset-schedule   start the schedule over, whatever the server's dag_clear_keeps_schedule
      --server string    control plane base URL, over --target (default: the target --target or DEXAFLOW_TARGET names, then DEXAFLOW_SERVER_URL, then the workspace's default target, then server_url from the config file)
      --token string     JWT bearer token (default: DEXAFLOW_TOKEN or LEOFLOW_TOKEN, then the session saved for the server)
```

### Options inherited from parent commands

```
      --config string       config file path (default ~/.dexaflow/config.yaml)
      --log-level string    log level: debug, info, warn, error
      --server-url string   control plane API base URL
      --target name         name of the control plane to use (default: DEXAFLOW_TARGET, then the target selected for the workspace; see dexaflow target list)
```

### SEE ALSO

* [dexaflow dags](/reference/cli/dexaflow_dags/)	 - Manage registered DAGs.

