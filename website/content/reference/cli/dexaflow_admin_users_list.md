---
aliases:
  - /cli/leoflow_admin_users_list.html
  - /reference/cli/leoflow_admin_users_list/
title: "dexaflow admin users list"
linkTitle: "admin users list"
weight: 11
---

List accounts (email, roles, active, age), bounded by --limit/--offset.

```
dexaflow admin users list [flags]
```

### Options

```
  -h, --help            help for list
      --limit int       maximum number of accounts to return (default 100)
      --offset int      number of accounts to skip before returning results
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

* [dexaflow admin users](/reference/cli/dexaflow_admin_users/)	 - Inspect accounts on the running control plane.

