---
aliases:
  - /cli/leoflow_admin_dags_undeclared-secrets.html
  - /reference/cli/leoflow_admin_dags_undeclared-secrets/
title: "dexaflow admin dags undeclared-secrets"
linkTitle: "admin dags undeclared-secrets"
weight: 5
---

List the tasks that receive no secrets under auth.secret_scoping: enforce because they declare none.

### Synopsis

Reads the current version of every DAG (or of the DAGs named) and lists, per DAG and secret kind, the tasks that declare no Variable or no Connection, on their own or through the DAG. Under auth.secret_scoping: permissive those tasks receive the whole tenant vault of that kind; under enforce, the cluster default since 0.7.0, they receive none of it. A task that reads no secret of a kind needs no declaration; the secret.scope_warning events of the audit log name the DAGs that did read the vault.

```
dexaflow admin dags undeclared-secrets [dag_id...] [flags]
```

### Options

```
  -h, --help            help for undeclared-secrets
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

