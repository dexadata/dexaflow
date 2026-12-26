---
aliases:
  - /cli/leoflow_dags_dbt-manifest.html
  - /reference/cli/leoflow_dags_dbt-manifest/
title: "dexaflow dags dbt-manifest"
linkTitle: "dags dbt-manifest"
weight: 36
---

Export the dbt manifest.json a DAG version was compiled from.

### Synopsis

Export the dbt manifest.json a version of a DAG was compiled from, the current version by default. It is the deployed state dbt's Slim CI compares against:

  dexaflow dags dbt-manifest shop -o prod-state/manifest.json
  dbt build --select state:modified+ --defer --state prod-state

A DAG that embeds several dbt_group projects has one manifest per group; name it with --group. The manifest is stored by push and deploy from 0.6.1 on; a version pushed before has none.

```
dexaflow dags dbt-manifest <dag_id> [flags]
```

### Options

```
      --group string     dbt_group whose manifest to export, when the DAG embeds several
      --gzip             write the manifest gzip-compressed, as stored
  -h, --help             help for dbt-manifest
  -o, --output string    file to write (default: stdout)
      --server string    control plane base URL, over --target (default: the target --target or DEXAFLOW_TARGET names, then DEXAFLOW_SERVER_URL, then the workspace's default target, then server_url from the config file)
      --token string     JWT bearer token (default: DEXAFLOW_TOKEN or LEOFLOW_TOKEN, then the session saved for the server)
      --version string   DAG version (default: the current one)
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

