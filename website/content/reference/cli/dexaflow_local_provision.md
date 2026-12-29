---
aliases:
  - /cli/leoflow_local_provision.html
  - /reference/cli/leoflow_local_provision/
  - /cli/leoflow_lite_provision.html
  - /reference/cli/leoflow_lite_provision/
  - /reference/cli/dexaflow_lite_provision/
title: "dexaflow local provision"
linkTitle: "local provision"
weight: 52
---

Check and provision the local deps the from-source `dexaflow local` loop needs.

### Synopsis

provision readies this machine for the from-source `dexaflow local` loop: it checks Docker/k3d/kubectl/python3 (installing the brew-installable ones with --install), ensures the task base image, and provisions the isolated local database (leoflow_dev). For end users, `dexaflow setup` (the installer) handles onboarding; this is the contributor's machine prep.

```
dexaflow local provision [flags]
```

### Options

```
  -h, --help      help for provision
      --install   brew-install missing dependencies (where possible)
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

