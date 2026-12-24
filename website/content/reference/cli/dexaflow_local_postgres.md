---
aliases:
  - /cli/leoflow_local_postgres.html
  - /reference/cli/leoflow_local_postgres/
  - /cli/leoflow_lite_postgres.html
  - /reference/cli/leoflow_lite_postgres/
  - /reference/cli/dexaflow_lite_postgres/
title: "dexaflow local postgres"
linkTitle: "local postgres"
weight: 50
---

Manage the PostgreSQL major of this Local install's datastore.

### Options

```
  -h, --help   help for postgres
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
* [dexaflow local postgres upgrade](/reference/cli/dexaflow_local_postgres_upgrade/)	 - Move this Local install's PostgreSQL 16 datastore to PostgreSQL 18.

