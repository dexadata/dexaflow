---
aliases:
  - /cli/leoflow_runs_status.html
  - /reference/cli/leoflow_runs_status/
title: "dexaflow runs status"
linkTitle: "runs status"
weight: 64
---

Show the state of a DAG run (the latest by default).

```
dexaflow runs status <dag_id> [flags]
```

### Options

```
  -h, --help            help for status
      --run string      specific dag_run_id (default: the most recent run)
      --server string   control plane base URL, over --target (default: the target --target or DEXAFLOW_TARGET names, then DEXAFLOW_SERVER_URL, then the workspace's default target, then server_url from the config file)
      --token string    JWT bearer token (default: DEXAFLOW_TOKEN or LEOFLOW_TOKEN, then the session saved for the server)
```

### Options inherited from parent commands

```
      --config string       config file path (default ~/.dexaflow/config.yaml)
      --log-level string    log level: debug, info, warn, error
      --server-url string   control plane API base URL
      --target name         name of the control plane to use (default: DEXAFLOW_TARGET, then the target selected for the workspace; see dexaflow target list)
```

### SEE ALSO

* [dexaflow runs](/reference/cli/dexaflow_runs/)	 - Trigger and inspect DAG runs.

