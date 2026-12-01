---
aliases:
  - /cli/leoflow_lite_postgres.html
  - /reference/cli/leoflow_lite_postgres/
title: "dexaflow lite postgres"
linkTitle: "lite postgres"
weight: 48
---

Manage the PostgreSQL major of this Lite install's datastore.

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

* [dexaflow lite](/reference/cli/dexaflow_lite/)	 - Run Dexaflow Lite locally with hot reload.
* [dexaflow lite postgres upgrade](/reference/cli/dexaflow_lite_postgres_upgrade/)	 - Move this Lite install's PostgreSQL 16 datastore to PostgreSQL 18.

