---
aliases:
  - /cli/leoflow_local_restore.html
  - /reference/cli/leoflow_local_restore/
  - /cli/leoflow_lite_restore.html
  - /reference/cli/leoflow_lite_restore/
  - /reference/cli/dexaflow_lite_restore/
title: "dexaflow local restore"
linkTitle: "local restore"
weight: 54
---

Restore a Local install from an archive produced by `dexaflow local backup`.

### Synopsis

restore reads a tar.gz produced by `dexaflow local backup`, validates the manifest against this binary (refuses an archive newer than what this binary knows about), provisions the managed Postgres the way `dexaflow local` does (so it works right after `dexaflow setup` on a new machine) and stops it again if it started it, then replays the datastore SQL and, only once that succeeded, restores config and workspace. The config.yaml it replaces is kept as ~/.dexaflow/config.yaml.pre-restore until a scan of every datastore finds every stored secret under the restored keys: the next `dexaflow local` when the install has one datastore, else `dexaflow local migrate-key`. The archive's config is restored as it is: an archive from before this install had a key of its own restores onto the published key, and `dexaflow local migrate-key` moves it.

The workspace is restored to the path the archive's config names when that path is under this home; a workspace that was under the home the backup was taken in moves to the same place under this one, and the restored config.yaml names the new path. Any other path outside this home is refused unless --workspace says where to restore it.

By default refuses to overwrite an install that already has a datastore (the managed ~/.dexaflow/pgdata, or a Docker datastore a Local run used); pass --force to confirm.

```
dexaflow local restore [flags]
```

### Options

```
      --force              overwrite an existing ~/.dexaflow install that has a datastore
  -h, --help               help for restore
  -i, --input string       path to the archive (required)
      --workspace string   directory to restore the workspace to (default: the archive's workspace, moved under this home)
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

