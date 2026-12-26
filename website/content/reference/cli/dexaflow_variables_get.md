---
aliases:
  - /cli/leoflow_variables_get.html
  - /reference/cli/leoflow_variables_get/
title: "dexaflow variables get"
linkTitle: "variables get"
weight: 79
---

Show a variable (value masked when the key looks sensitive).

```
dexaflow variables get <key> [flags]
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

* [dexaflow variables](/reference/cli/dexaflow_variables/)	 - Manage control-plane variables.

