---
aliases:
  - /cli/leoflow_local_reset-password.html
  - /reference/cli/leoflow_local_reset-password/
  - /cli/leoflow_lite_reset-password.html
  - /reference/cli/leoflow_lite_reset-password/
  - /reference/cli/dexaflow_lite_reset-password/
title: "dexaflow local reset-password"
linkTitle: "local reset-password"
weight: 53
---

Reset the Dexaflow Local admin password.

### Synopsis

reset-password generates a new admin password, updates it in the Local database, and shows it once. It also rotates the per-install session secret in ~/.dexaflow/config.yaml, so every browser session signed before the reset ends: at once when Dexaflow Local is stopped, or when you restart `dexaflow local` if it is running (the command says which). Run it as the same user as `dexaflow local` (no sudo). The Local Postgres must be reachable (start `dexaflow local` if it is not).

```
dexaflow local reset-password [flags]
```

### Options

```
  -h, --help          help for reset-password
      --user string   admin email to reset (default: the admin from config)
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

