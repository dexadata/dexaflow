---
aliases:
  - /cli/leoflow_admin_dags_pause.html
  - /reference/cli/leoflow_admin_dags_pause/
title: "dexaflow admin dags pause"
linkTitle: "admin dags pause"
weight: 4
---

Pause a DAG (PATCH is_paused), or every DAG with --all.

```
dexaflow admin dags pause [dag_id] [flags]
```

### Options

```
      --all             pause every registered DAG
  -h, --help            help for pause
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

* [dexaflow admin dags](/reference/cli/dexaflow_admin_dags/)	 - Pause or unpause registered DAGs, or list the ones that declare no secrets.

