---
aliases:
  - /cli/leoflow_auth_update-user.html
  - /reference/cli/leoflow_auth_update-user/
title: "dexaflow auth update-user"
linkTitle: "auth update-user"
weight: 20
---

Change a user's roles, password or active state (admin only).

```
dexaflow auth update-user [flags]
```

### Options

```
      --activate           let the user sign in again
      --deactivate         stop the user's access: its sessions and API tokens end
      --email string       email of the user to change, instead of --id
  -h, --help               help for update-user
      --id string          id of the user to change
      --no-roles           remove every role of the user
      --password string    new password; ends the user's sessions
      --password-stdin     read the new password from stdin instead of --password (avoids ps/shell-history exposure)
      --role stringArray   role the user ends up with (repeatable); replaces every role it has
      --server string      control plane base URL, over --target (default: the target --target or DEXAFLOW_TARGET names, then DEXAFLOW_SERVER_URL, then the workspace's default target, then server_url from the config file)
      --token string       admin JWT bearer token (default: DEXAFLOW_TOKEN or LEOFLOW_TOKEN, then the session saved for the server)
```

### Options inherited from parent commands

```
      --config string       config file path (default ~/.dexaflow/config.yaml)
      --log-level string    log level: debug, info, warn, error
      --server-url string   control plane API base URL
      --target name         name of the control plane to use (default: DEXAFLOW_TARGET, then the target selected for the workspace; see dexaflow target list)
```

### SEE ALSO

* [dexaflow auth](/reference/cli/dexaflow_auth/)	 - Manage authentication tokens.

