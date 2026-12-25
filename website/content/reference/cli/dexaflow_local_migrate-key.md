---
aliases:
  - /cli/leoflow_local_migrate-key.html
  - /reference/cli/leoflow_local_migrate-key/
  - /cli/leoflow_lite_migrate-key.html
  - /reference/cli/leoflow_lite_migrate-key/
  - /reference/cli/dexaflow_lite_migrate-key/
title: "dexaflow local migrate-key"
linkTitle: "local migrate-key"
weight: 49
---

Move stored connection secrets off the key published in this repository, onto a key only this install has.

### Synopsis

migrate-key re-encrypts every stored connection secret of this Local install onto a key of its
own and records it in ~/.dexaflow/config.yaml. Run it when `dexaflow local` warns that your secrets
are under the published key, that a key migration has not finished, or that some secrets are under
the published key and cannot be read.

Stop `dexaflow local` first: the command refuses while a Local server runs against any datastore of
this install. It scans every datastore the install has (the managed Postgres and the Docker one),
records the new key next to every old one before touching a row, moves the rows in one verified
transaction per datastore, and drops the old keys only after re-checking every datastore.

If it is interrupted at any point, run it again: it resumes. Afterwards config.yaml is the only copy
of the key, so back it up (`dexaflow local backup`).

```
dexaflow local migrate-key [flags]
```

### Options

```
      --dry-run   scan and report what would be done; write nothing
  -h, --help      help for migrate-key
      --yes       skip the confirmation prompt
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

