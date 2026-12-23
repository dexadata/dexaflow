---
aliases:
  - /cli/leoflow_connections_get.html
  - /reference/cli/leoflow_connections_get/
title: "dexaflow connections get"
linkTitle: "connections get"
weight: 32
---

Show a connection (password omitted, extra masked).

```
dexaflow connections get <connection_id> [flags]
```

### Options

```
  -h, --help            help for get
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

* [dexaflow connections](/reference/cli/dexaflow_connections/)	 - Manage control-plane connections.

