---
aliases:
  - /cli/leoflow_admin_runs_list.html
  - /reference/cli/leoflow_admin_runs_list/
title: "dexaflow admin runs list"
linkTitle: "admin runs list"
weight: 10
---

List DAG runs, filtered by --state, --older-than, and/or --dag.

```
dexaflow admin runs list [flags]
```

### Options

```
      --dag string            limit to a single DAG id (default: all DAGs)
  -h, --help                  help for list
      --older-than duration   only runs whose start time is older than this (e.g. 2h)
      --server string         control plane base URL, over --target (default: the target --target or DEXAFLOW_TARGET names, then DEXAFLOW_SERVER_URL, then the workspace's default target, then server_url from the config file)
      --state string          filter by run state: queued, running, success, or failed
      --token string          JWT bearer token (default: DEXAFLOW_TOKEN or LEOFLOW_TOKEN, then the session saved for the server)
```

### Options inherited from parent commands

```
      --config string       config file path (default ~/.dexaflow/config.yaml)
      --log-level string    log level: debug, info, warn, error
      --server-url string   control plane API base URL
      --target name         name of the control plane to use (default: DEXAFLOW_TARGET, then the target selected for the workspace; see dexaflow target list)
```

### SEE ALSO

* [dexaflow admin runs](/reference/cli/dexaflow_admin_runs/)	 - Inspect DAG runs across the control plane.

