---
aliases:
  - /cli/leoflow_lite_postgres_upgrade.html
  - /reference/cli/leoflow_lite_postgres_upgrade/
title: "dexaflow lite postgres upgrade"
linkTitle: "lite postgres upgrade"
weight: 49
---

Move this Lite install's PostgreSQL 16 datastore to PostgreSQL 18.

### Synopsis

upgrade moves this Lite install's datastore from PostgreSQL 16 to 18. New installs start on 18;
an install from before 0.6.1 keeps 16 until you run this.

Stop `dexaflow lite` first: the command refuses while a Lite server runs. It dumps the Lite
database with the PostgreSQL 16 tools, restores it into a new 18 cluster (the managed Postgres)
or a new volume (the Docker Postgres), and checks that the schema version and the number of rows
in every table match. Only then does Lite switch to 18.

The 16 data is never deleted: the managed data dir is moved to ~/.dexaflow/pgdata-pg16 and the
Docker volume <project>_leoflow_pgdata is left in place. Remove them once Lite runs well on 18.
If the command is interrupted, run it again: before the switch the 16 data is untouched, and
after it the command finishes the switch.

```
dexaflow lite postgres upgrade [flags]
```

### Options

```
  -h, --help   help for upgrade
      --yes    skip the confirmation prompt
```

### Options inherited from parent commands

```
      --config string       config file path (default ~/.dexaflow/config.yaml)
      --log-level string    log level: debug, info, warn, error
      --server-url string   control plane API base URL
      --target name         name of the control plane to use (default: DEXAFLOW_TARGET, then the target selected for the workspace; see dexaflow target list)
```

### SEE ALSO

* [dexaflow lite postgres](/reference/cli/dexaflow_lite_postgres/)	 - Manage the PostgreSQL major of this Lite install's datastore.

