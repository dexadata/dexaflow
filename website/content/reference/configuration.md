---
# --- AUTO redirect aliases (build_redirects.py): do not edit by hand ---
aliases:
  - /configuration.html
# --- end AUTO redirect aliases ---
title: Configuration
weight: 60
description: "The DEXAFLOW_* environment variables and config keys for the server."
---

Two surfaces: **`dexaflow.yaml`** (per-DAG, authoring) and **server environment**
(`DEXAFLOW_*`, the control plane). The canonical `dexaflow.yaml` schema is
[`docs/api/dexaflow-yaml-schema.json`](https://github.com/dexadata/dexaflow/blob/main/docs/api/dexaflow-yaml-schema.json).

{{% alert title="Deploying Cluster on Kubernetes?" color="info" %}}
These `DEXAFLOW_*` variables are what the Helm chart sets under the hood. For the
chart's own values (image, replicas, ingress, Postgres/Redis wiring), see the
[Helm chart](/operate/helm-chart/) page and its full values reference.
{{% /alert %}}

## dexaflow.yaml

<!-- BEGIN GENERATED configref project -->

| Key | Type | Default | Notes |
|---|---|---|---|
| `schema_version` | string | `1.0` | Version of the dexaflow.yaml format. Only `1.0` exists; leave it out. |
| `dag_id` _(required)_ | string | _(none)_ | Unique DAG id (`^[A-Za-z0-9_][A-Za-z0-9_-]{0,199}$`). With several DAGs in one file, the one to build. |
| `description` | string | _(none)_ | Shown in the UI and the API. |
| `owner` | string | _(none)_ | Shown in the UI and the API. |
| `tags` | list | _(none)_ | Shown in the UI and the API; the DAG's own `tags` are used when this is unset. |
| `python_version` | `3.11`, `3.12`, `3.13` | `3.11` | Base image Python. Lines past their upstream EOL are retired, see [Python version support](#python-version-support). |
| `base_image` | string | _(none)_ | Override the runtime base image the DAG is built from. A pinned base also freezes the interpreter and OS packages at what it carried that day (ADR 0003). |
| `dependencies` | list | _(none)_ | pip specifiers baked into the image. Version floors (`"setuptools>=80.9.0"`) and [PEP 508](https://peps.python.org/pep-0508/) environment markers both work; see the `dependencies` row under [Defaults](#defaults) for what the build does with them. |
| `connectors` | list | _(none)_ | Short connector names (`postgres`, `http`, and so on) expanded at compile to their `apache-airflow-providers-*` packages. Sugar over `dependencies`; see [Installing a connector's provider](/connections/#installing-a-connectors-provider). |
| `connections` | list | _(none)_ | Managed connection ids the DAG declares (ADR 0045, ADR 0055). A task receives a connection only if it is declared; `tasks.<task_id>` narrows it per task. |
| `variables` | list | _(none)_ | Airflow Variable names the DAG declares (ADR 0045, ADR 0055). A task receives a Variable only if it is declared; `tasks.<task_id>` narrows it per task. |
| `system_packages` | list | _(none)_ | apt packages, installed into the DAG image at compile. Resolved against the task base image's Debian suite, now **Debian 13 (trixie)**; it was Debian 12 (bookworm) through v0.4.5, so a package name or version pin that only existed in bookworm has to be re-pinned. |
| `dag_source` | string | `dag.py` | The DAG file, relative to dexaflow.yaml. |
| `include_paths` | list | `.` | Files and directories copied into the image, relative to dexaflow.yaml. Dexaflow Local gives a task the same files beside `dag.py`. An entry may be a pattern (`lib/*.sql`, `templates/*`): it is expanded against the project, and each file or directory it matches is copied to its own path, leaving out what `exclude_paths` and `.dockerignore` exclude. A pattern that matches nothing fails the compile, and so does `**`, which the build does not expand: list the directory instead. Modules beside `dag.py` are not copied unless listed: `dexaflow compile` warns when `dag.py` imports one that is not, naming the entry to add. |
| `exclude_paths` | list | `.git`, `__pycache__`, `*.pyc`, `.venv`, `venv` | Paths left out of what `include_paths` copies. |
| `allow_baked_files` | list | _(none)_ | Credential-shaped paths the image ships on purpose; the build stops warning about them. |
| `build` | object | _(none)_ | Image build settings. |
| `registry` | object | _(none)_ | Where the built image is pushed. |
| `defaults` | object | _(none)_ | DAG-level `retries`, `retry_delay_seconds`, `execution_timeout_seconds`, `size`, `resources`. A task's own value always wins (ADR 0023). |
| `min_idle_workers` | integer, 0 to 100 | _(none)_ | Idle warm workers kept for the DAG's current version, so its tasks skip the cold pod start. With warm pools on, an unpaused DAG that declares it is prewarmed as soon as a version becomes current ([Prewarm and drain on deploy](/operate/warm-pools/#prewarm-and-drain-on-deploy)). The server clamps it to `execution.max_pool_size`; with warm pools off it does nothing. Refused with `staging.enabled`. |
| `staging` | object | _(none)_ | Opt-in per-run RWX volume mounted at `/staging`: `enabled`, `size`, `storage_class` (ADR 0022). |
| `dbt` | object | _(none)_ | A dbt project as the DAG source, instead of `dag.py` (ADR 0042); see [dbt](/author-dags/dbt/). |
| `dbt_groups` | object | _(none)_ | dbt projects embedded as task groups in a `dag.py` (ADR 0043), each key the name passed to `dbt_group(name)`; see [dbt](/author-dags/dbt/). |
| `alerts` | object | _(none)_ | On-failure alerts the scheduler sends when a run fails, with no task pod; see [Alerting](/author-dags/alerting/). |
| `callbacks` | object | _(none)_ | The attempt that runs the DAG's on_failure_callback and on_success_callback once a run settles (ADR 0113): the secrets it may read and its deadlines. Without this block it gets the DAG-level connections and variables. |
| `streams` | object, keyed by stream name | _(none)_ | Experimental. Dexa Engine streams (ADR 0126): each has a `source`, an optional SQL `transform` and a `sink`, and compiles to a task group of its name with a plan, a data and a commit task. Refused unless `DEXAFLOW_EXPERIMENTAL_ENGINE` is set; see [Streams](/author-dags/streams/). |
| `dag` | object | _(none)_ | The DAG fields of a [streams-only](/author-dags/streams/#a-project-with-only-streams) project, which has no DAG file: `schedule`, `start_date` (`YYYY-MM-DD` or RFC 3339), `catchup` (default false) and `max_active_runs` (default 1). Refused next to a `dag.py` or a `dbt:` block, which declare their own. |
| `compat` | object | _(none)_ | Opt-ins that relax an Airflow compatibility refusal for the whole project (#2444). |
| `tasks` | object, keyed by task_id | _(none)_ | Per-task overrides (ADR 0023): `retries`, `retry_delay_seconds`, `execution_timeout_seconds`, `size`, `env`, `resources`, `execution`, `connections`, `variables`. An unknown task id fails the compile. `size` is the task's pool slots, 1 to 1024 (ADR 0066, see [Task size](/author-dags/dag-authoring/#task-size-size-adr-0066)). |

<!-- END GENERATED configref -->

See [DAG authoring](/author-dags/dag-authoring/) for the override layers.

### Python version support

Every value the schema accepts has a published, multi-arch, cosign-signed base
image at `ghcr.io/dexadata/dexaflow-runtime:py<version>`. Nothing else does:
if a version is not in the table above, no base image exists for it and the
build fails on the pull.

| Line | Status | Upstream EOL | Published until |
|---|---|---|---|
| `3.11` | Supported *(default)* | 2027-10-31 | - |
| `3.12` | Supported | 2028-10-31 | - |
| `3.13` | Supported | 2029-10-31 | - |

**Published until** is the last date on which a release publishes that leg; a
release cut after it ships no `py<line>` image. A `-` means the line is
supported with no removal date set. The Status and Published-until cells are
generated from nothing (they are written by hand) but
`scripts/check-python-runtime-matrix.sh` reconciles them against the
`x-dexaflow-python-deprecations` block in the authoring schema, so a deprecation
that moves in the schema and not here fails the build rather than leaving this
table quietly telling you the opposite.

`3.13` is the current ceiling, and it is set by the dbt adapters rather than by
Airflow: `dbt-core` and `dbt-postgres` publish for 3.14, but `dbt-snowflake`,
`dbt-bigquery`, `dbt-databricks` and `dbt-duckdb` stop at 3.13. A `py3.14` base
would give you an image where `dbt-postgres` installs and `dbt-snowflake` does
not (discovered inside your build, not ours) so it is not published.

**`3.10` is no longer published.** Python 3.10 reaches upstream end-of-life
in October 2026, after which `docker-library/python` stops rebuilding
`python:3.10-slim`, so a `py3.10` base would receive no OS security updates.
Releases cut after 2026-10-31 publish no `py3.10` image (#1447). The
`py3.10` tags already published stay pullable, so nothing that is running
breaks, but they never change again.

There are two ways a project can still be on it, and they have different fixes:

- **You set `python_version: "3.10"`.** `dexaflow validate`, `compile`,
  `deploy` and `lite` refuse the project and name the replacement. Set
  `python_version: "3.11"` (or later) and rebuild.
- **You pinned `base_image` to a published `py3.10` tag** (`…:py3.10`,
  `…:py3.10-v0.5.7`). The build still works, because the tag still pulls, and <!-- stale-version-ok: the last py3.10 tag -->
  `dexaflow compile` warns that the base gets no security updates. Repoint
  `base_image` to the matching `py3.11` tag and rebuild. Changing
  `python_version` here does nothing: when `base_image` is set it is used
  verbatim and `python_version` is not consulted for the `FROM`.

Existing images keep running either way; the rebuild is what moves you.

This matters more than for most images because it is inherited: a DAG image is
built `FROM` this base, so pinning `base_image` freezes your DAG on whatever the
base was on the day you pinned it.

#### Which base you get when you do not pin one

When `base_image` is unset, `dexaflow compile --build` writes the `FROM` itself,
and it chooses between two tag shapes based on the CLI you are running:

- a **released** `dexaflow` pins `dexaflow-runtime:py<ver>-v<X.Y.Z>`, which is
  immutable, so a compile from that release reproduces byte for byte (ADR 0003)
- a **development** build, from source or a dirty tree, falls back to
  `dexaflow-runtime:py<ver>`, a line every release republishes

So two people compiling the same project can end up on different bases if one
runs a released CLI and the other runs one built from source. The build says
which one it took, on a line such as
`note: base ghcr.io/dexadata/dexaflow-runtime:py3.11-{{< latest-version v >}} (pinned by this release)`
or `... (moving line; this is a development build)`. Setting
`base_image` explicitly overrides both rules and is used verbatim, and the
note then names the file it came from. A project that ships its own
Dockerfile gets no note, since its `FROM` is its own. The full tag
scheme for every published image is in
[Published images](/reference/published-images/).

#### Which interpreter reads your DAG

`python_version` is a statement about the interpreter your DAG runs on, and the
cluster honours it through the task base image. Every local tool that reads your
`dag.py` honours it too, because a tool that judges your code with a different
minor gives the wrong answer in the most confusing direction: `type Alias[T]` is
valid from 3.12 and a `SyntaxError` on 3.11, so a 3.11 checker rejects a DAG the
cluster runs correctly, and phrases it as a mistake in your code.

| Tool | What it does with the declared version |
|---|---|
| `dexaflow validate` | Lints `dag.py` under that minor. If it is not installed, it falls back to any interpreter **at least as new**, because a newer one accepts everything the declared minor accepts. If all that is installed is older, the lint is **skipped with a warning** naming the version rather than run under it. |
| `dexaflow local` | Builds the project's venv on it, and stops rather than substituting a different minor. The one minor it can supply itself is `3.11`: when no host interpreter reports it, `dexaflow local` downloads the pinned, checksum-verified managed CPython 3.11 into `~/.dexaflow/python` the first time it builds the venv (this needs outbound network once). It does the same when the host 3.11 cannot build a venv (on Debian and Ubuntu, a system Python without the `python3-venv` package), and says so. For any other declared minor, install `python3-venv` (or your distribution's equivalent) for that interpreter. |

Three things follow from this that are worth knowing:

- **Only an older interpreter is refused, not every different one.** Python's
  grammar grows, so a 3.11 checker rejects valid 3.13 code while a 3.13 checker
  accepts valid 3.11 code. Refusing every mismatch would have been the larger
  bug: `dexaflow init` writes `python_version` explicitly, so every scaffolded
  project takes this path, and most hosts carry a newer `python3` than the
  `3.11` it writes.
- **A skipped check is reported, never silent.** When only an older interpreter
  is around, `validate` would rather tell you it could not check than hand you
  an answer it does not trust. Install the named minor, or run `dexaflow setup`,
  to turn the check back on. Your `dexaflow.yaml` is validated either way.
- **The fallback is not as strict as the declared minor.** Checked under a newer
  interpreter, syntax that only the newer one accepts passes here and then fails
  on the task image. Installing the minor you declare is what makes the check
  exact; the fallback only guarantees that what it rejects is genuinely wrong.
- **`dexaflow compile` and `validate --parse` parse on it when the parser is
  older.** The parser *executes* your `dag.py`, so its own interpreter decides
  which syntax is legal, and that is whichever interpreter `dexaflow setup`
  baked into `parser_cmd`. When that interpreter is older than the minor you
  declare and the declared minor is installed, the parse runs on the declared
  minor instead
  ([#1095](https://github.com/dexadata/dexaflow/issues/1095)). Only a
  `parser_cmd` of the shape setup writes (`[env VAR=value ...] python3[.N] -m
  leoflow_parser`) is changed; any other runs as configured. Because the
  parser imports `dag.py`, a module installed only for the configured
  interpreter is missing on the declared one: the parse then runs once more on
  the configured parser and, when that succeeds, keeps its result with a
  warning naming the module and both interpreters. If the declared minor is not
  installed, the configured parser runs with a warning that newer syntax is
  reported as an error.
- **The three exemptions are the same everywhere.** A version you never wrote is
  not a statement (the default applies), a declared `base_image` makes the field
  inert because you chose the `FROM` by hand, and a deprecated version warns
  rather than demanding you install an interpreter we are asking you to leave.

#### Values that reach the generated Dockerfile

Every value the generated Dockerfile interpolates is checked, because the
Dockerfile format and Docker's own operand lexer give some characters a meaning
no quoting can take away. The refusal always names the field and the value, since
a stray control character in YAML is invisible in the source.

The check is part of validating `dexaflow.yaml`, so every command that reads the
file runs it: `dexaflow validate`, `dexaflow compile` with or without `--build`,
`dexaflow deploy` and `dexaflow local`. It used to run only while `--build` was
rendering the Dockerfile, so `validate` called such a project valid and the
refusal first appeared on the machine about to build the image.

**Refused everywhere: a line break, a vertical tab or a form feed.** These end a
Dockerfile instruction or split it into new words, so a value carrying one closes
the instruction it sits in and whatever follows becomes an instruction of its own.
Docker splits a line on `[\t\v\f\r ]+`, which is why the vertical tab and form
feed count alongside the newline. This covers `base_image` in the `FROM`;
`dbt.project`, `dbt_groups.*.project`, `dag_source` and `include_paths` in their
`COPY` lines; `exclude_paths` in the generated `.dockerignore`; and the
`dependencies` and `system_packages` entries that already had the guard.

**Refused in a `COPY` path: `'`, `"`, `\`, `$` and `<`.** After a Dockerfile is
parsed, every `COPY` operand goes through a second pass that strips quotes, eats
backslashes and expands `$VAR`. That pass runs whatever quoting the line used, so
`COPY ["d'a't.py", "..."]` copies `dat.py`, not the file you named. None of these can be quoted into safety, so they are refused
rather than silently copying the wrong path.

**Refused in a `COPY` path: `<`.** A different mechanism, not the operand lexer:
`COPY` is heredoc-capable, so `COPY <<EOF` opens a heredoc that swallows the rest
of the generated Dockerfile and then fails on the missing terminator.

**This is a breaking change if one of those characters is already in your
`dag_source`, `dbt.project`, `dbt_groups.*.project` or `include_paths`.** An
apostrophe in a directory name is not exotic. Such a project used to build, but
it was copying the wrong path into the image the whole time: `raw/$schema`
expanded to whatever the base image set, and `sql\queries` copied `sqlqueries`.
`dexaflow validate` and `dexaflow compile` now fail and name the field, which is
the point.

**Refused in `base_image`: any whitespace, and `'`, `"`, `\` and `$`.** An image
reference cannot contain any of them. `FROM` has no quoting, so whitespace makes
the rest of the line read as the `FROM <image> AS <stage>` form. And `FROM`'s
operand goes through the same lexer as a `COPY` path, so the other four rewrite
the reference: `runtime:v1$SUFFIX` pulls `runtime:v1` (with only a warning
about an undeclared build argument), `runtime:v'1'` and `runtime:v\1` pull
`runtime:v1` with no warning at all, and a stray `"` fails the build. The build
would run your tasks on a different image than the one `base_image` names.
Everything a reference can legally hold (a registry host and port, a path, a
tag, a `@sha256:` digest) is accepted unchanged.

**Refused in a `COPY` path: a leading `--`,** which Docker reads as one of
`COPY`'s own flags rather than as a path.

A path containing a space or a tab, or starting with `[`, is legal and is
**quoted** rather than refused. Paths without any of those keep rendering
exactly as before, so a project's generated Dockerfile does not change because
this guard exists.

`exclude_paths` is checked on the patterns that are actually emitted, not on the
field alone: a dbt project path reaches the same `.dockerignore` through the
build-artifact exclusions Dexaflow adds for it, so checking only the field left
the class reachable through `dbt.project` and `dbt_groups`.

The same guards apply to the Dockerfile `dexaflow local --executor=k8s` generates
when a project ships none. That one writes `<project>/Dockerfile` and leaves it
there, and a project-supplied Dockerfile is afterwards used verbatim, so a
value that slipped through there would outlive the command that wrote it.

### Rotating the encryption key

`DEXAFLOW_SECRET_KEY` takes a comma-separated list. **The first entry encrypts
and decrypts; every later entry only decrypts**, and nothing is ever written
under one. It is the same rule as Airflow's `fernet_key`.

```bash
DEXAFLOW_SECRET_KEY="<new key>,<old key>"
```

The control plane re-encrypts the stored connection secrets onto the first key
at startup and logs how many it moved. Only when that pass moved every row it
found, with none changed underneath it by a concurrent write and none that no
key opens, does it log the rotation as complete:

```
secret key rotation complete for the stored connections re_encrypted=7
```

Remove the old entry once every replica has started with the list. Until then
it is still required, because a replica that has not restarted is still reading
rows only the old key opens.

A row that **no** configured key can open is left untouched and reported at
`ERROR`. Its ciphertext is the only copy of that credential, so the rotation
never overwrites or deletes it; put the missing key in the list and restart.
Until then the server logs a warning naming the connection, and:

- the connections list (`GET /api/v2/connections`) still returns every
  connection of the tenant, and shows this one with `extra` set to `null` and
  `extra_unreadable: true`, so the Admin Connections page still opens it;
- reading it alone (`GET /api/v2/connections/<connection_id>`), or updating
  it (saving it from the Admin page included), answers `500` with a message
  that names the connection, and its stored `extra` is left as it is;
- delivery to a task pod skips it with a warning, so only the tasks that use
  it fail.

If the old key is lost, delete the connection and set it again.

Trying keys in order is safe because AES-256-GCM is authenticated: a wrong key
fails to open rather than returning plausible garbage.

{{% alert title="A raw key can no longer contain a comma" color="warning" %}}
The value is split on commas and each entry is trimmed, so a **raw 32-character
passphrase** containing a comma, or with a leading or trailing space, no longer
parses. The server then refuses connection writes and cannot read existing rows.

Hex and base64 keys are unaffected, as is any raw key without those characters.
If yours has one, re-key with `openssl rand -hex 32` and rotate using the list
above, which is the safe way to change it.
{{% /alert %}}

{{% alert title="Dexaflow Local: moving an existing install to its own key" color="warning" %}}
`dexaflow setup` generates a per-install key and keeps it in
`~/.dexaflow/config.yaml`.

An install created before per-install keys existed has no `secret_key`. Its
connection secrets are encrypted with the key that used to be compiled into
this repository, which every Local install shares, so anyone who obtains that
datastore can read them, and `dexaflow local` warns on every start. Stop Dexaflow Local
and run:

```bash
dexaflow local migrate-key --dry-run   # what it found and what it would do; writes nothing
dexaflow local migrate-key             # asks before it changes anything
```

It records a new key next to the old one in `config.yaml` before it touches a
row, re-encrypts every stored secret in one verified transaction per
datastore (the managed Postgres and the Docker one, when the install has
both), re-checks them under the new key alone, and only then drops the old key
from the file. If it is interrupted at any point, run the same command again;
until it finishes, `dexaflow local` starts normally with both keys and warns
that a key migration has not finished.

The Local server never re-encrypts at startup (it runs with
`DEXAFLOW_SECRET_KEY_REENCRYPT_ON_BOOT=false`), and Dexaflow Local takes its keys from
`config.yaml` only: a `DEXAFLOW_SECRET_KEY` or `LEOFLOW_SECRET_KEY` exported in
your shell is ignored, and `dexaflow local` says so when it differs.

Downgrading after a migration: v0.5.0 is the oldest release that reads
`secret_key`, so its `dexaflow` and `dexaflow-server` still open every
migrated secret (downgrade both binaries together: this `dexaflow local` refuses
a v0.5.0 `dexaflow-server`). v0.5.0 does not take the key-migration lock, takes
an exported `DEXAFLOW_SECRET_KEY` or `LEOFLOW_SECRET_KEY` over the file, and,
on an install whose migration has not finished, re-encrypts at startup onto
`secret_key`, which is safe because both keys are recorded. A release older than
v0.5.0 ignores `secret_key` and cannot read migrated secrets.

**`config.yaml` holds the only copy of the key that decrypts your stored
connections.** `dexaflow local backup` includes it, which also means the backup
archive holds the key and the ciphertext together. If you roll your own backup
of the datastore, back up `config.yaml` with it, and `dexaflow uninstall` warns
before it removes the only copy.
{{% /alert %}}

### Secrets bound to their row

Since 0.6.4 every encrypted connection secret and Variable value is written in
the `v2` format: the ciphertext starts with `v2:` and carries its table, column,
tenant and row (the `conn_id`, or the Variable key) as AES-GCM additional data.
A value copied in the database to another connection, another column or another
tenant no longer decrypts there, so someone who can write to the database but
holds no key cannot move a credential to where another tenant's tasks read it.
Such a value reads like one no configured key opens: the listing marks it, and
delivery to a task pod skips it.

Values written by earlier releases (`v1`, bound to nothing) keep working. With
`secret_key_reencrypt_on_boot` (the default outside Lite) the startup sweep
rewrites them as `v2` once, in the same pass as a key rotation; otherwise each
is rewritten the next time it is saved. `dexaflow lite migrate-key` keeps the
format of each value it moves.

A release before 0.6.4 cannot read `v2` values. To roll back, set
`DEXAFLOW_SECRET_CIPHERTEXT_FORMAT=v1` and start every replica once: the startup
sweep rewrites the stored values as `v1` and logs how many it converted. Then
roll the binary back. The same setting keeps 0.6.3 replicas reading every value
during a rolling upgrade, until all replicas run 0.6.4 (see the
[version notes](/operate/upgrades/version-notes/#upgrading-to-064-secrets-are-bound-to-their-row)).

What the binding does not cover: a `v1` value still opens in any row until the
sweep has rewritten it, an older ciphertext put back in its own row still
opens, and the fields stored in clear (host, login, port) are not bound.

### Encrypting Variables

Connection secrets are always encrypted at rest. Variables are stored in
plaintext by default, and masked in API responses only when the key name looks
secret (`password`, `token`, `api_key`, ...). A Variable that holds a DSN, a
webhook URL or an API key under another name is therefore readable in the
database and in every backup of it.

Set `DEXAFLOW_VARIABLE_ENCRYPTION=on` (or `LEOFLOW_VARIABLE_ENCRYPTION`, or
`variable_encryption: on` in `dexaflow.yaml`/`leoflow.yaml`) to encrypt them
with the same key and cipher as connections:

- every write stores the value encrypted;
- at startup the server encrypts the Variables already stored in plaintext and
  logs how many it changed;
- reads, the API and delivery to task pods return the plaintext, so DAGs see no
  difference. The API reports `is_encrypted: true` for an encrypted Variable;
  masking still follows the key name;
- a key rotation and `dexaflow local migrate-key` move encrypted Variables onto
  the new key together with the connection secrets.

`on` needs a usable `DEXAFLOW_SECRET_KEY`: without one the server refuses to
start rather than keep storing plaintext. With the default `off`, an install
without a key works as before. A Variable that no configured key opens (after a
rotation that dropped the old key, for example) is left as it is, and the
server logs a warning naming it:

- the Variables list (`GET /api/v2/variables`) still returns the tenant's other
  Variables, and shows this one with its value masked (`***`) and
  `value_unreadable: true`;
- reading it alone (`GET /api/v2/variables/<key>`) answers `500` with a message
  that names the Variable;
- delivery to a task pod skips it with a warning, as it does for a connection.

To recover, add the key it was encrypted with back as a later
`DEXAFLOW_SECRET_KEY` entry, or delete the Variable and set it again.

A value cannot start with `dexaflow:enc:v1:`, the tag that marks an encrypted
value, in any mode.

{{% alert title="Turn it on after every replica runs 0.5.4" color="warning" %}}
A release older than 0.5.4 reads an encrypted Variable as its ciphertext and
hands that to the task. Turn encryption on only once no older replica is
running, and see [Upgrading to 0.5.4](/operate/upgrades/version-notes/#upgrading-to-054)
before rolling back.
{{% /alert %}}

### Defaults

Every field in `dexaflow.yaml` is optional. Zero-valued fields are filled by
`DexaflowConfig.ApplyDefaults()` (`internal/domain/config.go`) from the values
declared in [`dexaflow-yaml-schema.json`](https://github.com/dexadata/dexaflow/blob/main/docs/api/dexaflow-yaml-schema.json).
Defaults are hardcoded for v1; making them workspace-configurable is a v2
roadmap item.

| Field | Default | Notes |
|---|---|---|
| `schema_version` | `"1.0"` | Stamps every artifact for forward-compat. |
| `dag_id` | *subdir basename* | If `dexaflow.yaml` is absent, the parent directory name is used. Two subdirs resolving to the same `dag_id` is a hard error: see [Discovery rules](/author-dags/dag-authoring/#discovery-rules). |
| `python_version` | `"3.11"` | Pick `3.11`, `3.12`, or `3.13`. It selects the task base image **and**, when you declare it explicitly, the interpreter every local tool judges the project with; see [Which interpreter reads your DAG](#which-interpreter-reads-your-dag). `dexaflow local` builds that project's venv on it, so the dev loop and the cluster run the same minor. If no interpreter on the host reports that version, `dexaflow local` stops and says so rather than substituting a different one, except for `3.11`, which it fetches as the managed CPython on first use; a venv already built on another minor is rebuilt, which reinstalls the runtime and your dependencies. Leaving the field out keeps the previous behavior (any host Python 3.11+, managed build preferred), because then the image is `3.11` by the same default and the two already agree. A declared `build.base_image` makes this field inert on both sides, and a deprecated version warns and falls back instead of blocking. |
| `dag_source` | `"dag.py"` | DAG file relative to the project. |
| `dependencies` | `[]` | pip specifiers baked into the image. Any [PEP 508](https://peps.python.org/pep-0508/) form works, including version floors (`"setuptools>=80.9.0"`) and environment markers (`'requests; python_version < "3.12"'`), each entry is passed to pip as one literal argument, so shell characters in a specifier are never interpreted. A line break inside an entry is refused, since it would end the generated `RUN` instruction, and every entry is passed after a `--` so an entry beginning with a dash is treated as a package name rather than as an option to pip. |
| `connectors` | `[]` | Short connector names expanded to provider packages at compile (ADR 0038). |
| `system_packages` | `[]` | apt packages. `apt-get install`ed into the DAG image at compile, resolving against the task base image's Debian suite: see the `system_packages` row under [dexaflow.yaml](#dexaflowyaml) for which suite that is and what moved. |
| `include_paths` | `["."]` | Extra paths copied into the image **alongside** `dag_source`: a helper module, a config file, a fixtures directory. Entries are relative to the project directory; an absolute one, or one escaping the context (`../x`), is refused at compile with the entry named, because Docker cannot `COPY` it and failing at build time would name a Docker error instead. The default `["."]` means *no extra paths*, not "everything": it is what every existing project carries, so it must not change what their images contain. Entries already copied (the DAG source, a dbt group directory) are skipped rather than duplicated. Only the **generated** Dockerfile honours it: a project-supplied Dockerfile copies whatever its own `COPY` lines say. Included paths are scanned by the credential warning like everything else that ships. |
| `exclude_paths` | `[".git", "__pycache__", "*.pyc", ".venv", "venv"]` | Kept out of the image. On `--build` these become a `.dockerignore` in the build context for the duration of the build: merged with yours if you have one, and removed afterwards. Each entry is expanded to the forms Docker actually honours, because a bare name in a `.dockerignore` matches only at the context root: a plain directory name becomes four patterns (`p`, `**/p`, `p/**`, `**/p/**`) so that both the directory and its contents are pruned at any depth; an entry whose last segment contains a glob becomes `p` and `**/p` only, since a glob names files rather than a directory to descend into; and an entry containing a `/` is already anchored, so it becomes `p` and `p/**`. An entry starting with `!` or `#` contributes nothing: it is dropped rather than expanded, so a negation belongs in your own `.dockerignore` (which is merged, never rewritten) and not here. A dropped `!` is **reported by name** at build time: leoflow's block is appended after your own lines, so a negation emitted there could resurrect a path one of your earlier lines excluded. Add anything holding credentials: the image is pushed to a registry and pulled by every pod that runs the DAG. **Not** used by workspace discovery, which has its own hardcoded skip list. |
| `build.context` | `"."` | **Ignored.** Declared and defaulted, but the build always uses the DAG directory; `validate`, `compile` and `deploy` warn when it is set to anything other than `.`. Tracked in [#1062](https://github.com/dexadata/dexaflow/issues/1062). |
| `build.dockerfile` | *unset* | A Dockerfile the project ships, used as-is instead of the generated one when the file exists (a missing file falls back to the generated Dockerfile). It is relative to the directory holding `dexaflow.yaml` and must stay inside it: an absolute path, or one escaping the project (`../x`), is refused by `dexaflow validate` and `compile`, and `compile --build` refuses one that a symlink leads out of the project. A Dockerfile outside the project is not reviewed with it, and it skips every check described in [Values that reach the generated Dockerfile](#values-that-reach-the-generated-dockerfile). A project Dockerfile (this one, or a `Dockerfile` in the project) replaces the generated one, so `base_image`, `dependencies`, `connectors`, `system_packages` and `include_paths` do not reach the image; `compile --build` and `deploy` print a warning naming those the project's own file sets (a `base_image` filled from the workspace, a target or the cluster is not named) ([ADR 0003](/project/adrs/0003-dag-as-image/)). The `--dockerfile` flag is not confined: it is the operator's own choice on the command line, and it wins over this field. |
| `build.platforms` | `["linux/amd64"]` | The platforms the image is built for, `os/arch[/variant]`. `--platform` on `compile`, `build` and `deploy` overrides it, and a target or the workspace defaults fill it when the project sets none. A malformed value is refused before the build, with its source named. Several platforms need a tool that pushes one image per platform under one manifest list, such as docker with buildx or the containerd image store, or podman; the manifest the registry holds for the push, read at the digest the tool reported, is checked to list every platform, and when the tool cannot build it or the check cannot confirm it, the build fails with a hint (see [Builders](/operate/builders/#choosing-the-platform)). |
| `build.labels` | *unset* | **Ignored.** Accepted, with a warning from `validate`, `compile` and `deploy`: no label is set on the image, whichever builder runs. The map is still part of the `dexaflow.yaml` the content label hashes, so changing it gives the DAG a new version label. |
| `build.args` | *unset* | Build arguments (`--build-arg`) for the `ARG` lines of your own Dockerfile; the generated Dockerfile declares none. Plain values that stay in the image history and are part of the content label. Every builder passes them. See [Builders](/operate/builders/#build-arguments-secrets-and-a-private-package-index). |
| `build.secrets` | *unset* | Build secrets, each `{id, env}`: a `RUN --mount=type=secret,id=<id>` line of your own Dockerfile reads the value of the environment variable `env` of the machine that builds. The value never reaches the command line, the build log, `dag.json` or a layer. A variable that is not set fails the build. The build runs on your machine, never on a remote builder. |
| `build.package_index.url` | *unset* | A Python package index that replaces PyPI, such as `https://pypi.example.com/simple`: `https` (plain `http` on the loopback), with no credentials, query or fragment. uv installs from it on the daemonless path, and the generated Dockerfile's `pip install` reads it from the build secret `dexaflow_index_url`. Part of the content label. The build runs on your machine, never on a remote builder. |
| `build.package_index.username_env`, `build.package_index.password_env` | *unset* | The environment variables holding the index user name and password or token. Set both or neither. |
| `build.remote_builder.cloud_build.project` | *unset* | Builds no daemonless path covers (a package without wheels, `system_packages`, a project `Dockerfile`, the dependency image of a split build the wheels cannot build) run on Google Cloud Build in this project, through the `gcloud` CLI signed in on your machine, instead of a local container daemon. `linux/amd64` only. A target's or the workspace's `remote_builder` fills it when the project sets none. Not part of the content label. See [Builders](/operate/builders/#building-on-cloud-build). |
| `build.remote_builder.cloud_build.region` | *unset* | Cloud Build region, such as `us-central1`; gcloud's `builds/region`, else global, when unset. |
| `build.remote_builder.cloud_build.worker_pool` | *unset* | A private pool, `projects/<project>/locations/<region>/workerPools/<name>`. |
| `build.remote_builder.cloud_build.service_account` | *unset* | The account the build runs as, `projects/<project>/serviceAccounts/<email>`; the build then logs to Cloud Logging only. The project's Cloud Build service account when unset. |
| `build.remote_builder.buildkit.namespace` | *unset* | The same builds run on the [in-cluster builder](/operate/builders/#building-on-the-in-cluster-builder) the Helm chart runs in this namespace (`builder.namespace`), with `buildctl` over `kubectl exec` as you: you need both on `PATH` and a binding in the chart's `builder.subjects`. One platform, the builder node's. Set this or `cloud_build`, not both. Over the target's and the workspace's `remote_builder`, and the one the cluster advertises. |
| `build.remote_builder.buildkit.pod_selector` | `app.kubernetes.io/component=builder` | Label selector of the builder pod, `key=value` pairs separated by commas. |
| `build.remote_builder.buildkit.context` | *unset* | The kubeconfig context that reaches the builder's cluster; kubectl's current context when unset. |
| `registry.auth_method` | `"auto"` | Where the CLI reads the registry credential for `deploy`, `compile --push` and every registry read. `auto`: the docker config and its credential helpers, then, for an Artifact Registry, GCR, ECR or ACR host, the session of the `gcloud`, `aws` or `az` CLI, so no separate `docker login` is needed. `docker_config`: the docker config and its credential helpers only. `cloud`: the cloud CLI's session only for a registry a cloud owns (for a docker config entry that has expired), the docker config for any other registry. `env` and `iam` are deprecated and still load, with a warning, and read as `auto`. Changing the value among `auto`, `docker_config` and `cloud` does not change the content label, and a project that sets `env` or `iam` keeps the label it had. See [Registry credentials](/operate/builders/#registry-credentials). |
| `registry.tag_strategy` | `"version"` | How the image tag is picked. `version` and `custom`: the DAG version label, the `--dag-version` you pass or else the default `c-<content hash>` (see [the version label](/operate/deploy-prerequisites/#8-the-version-label-and-its-409)). `git_sha`: the short commit of the project directory. `git_tag`: the git tag on the project's `HEAD`. `git_sha` and `git_tag` fall back to the version label, with a warning, when there is no commit or no tag on `HEAD`. Characters an image tag cannot carry become `-`. |
| `staging.enabled` | `false` | Opt-in per-run RWX volume: ADR 0022. |
| `min_idle_workers` | `0` | No warm workers are kept for the DAG beyond the operator's `execution.min_idle_workers` floor, and the DAG is not prewarmed. |
| `defaults.*` | *unset* | DAG-level task defaults; layered under task overrides: ADR 0023. |
| `compat.deferrable` | `"refuse"` | What `dexaflow compile` does with a task that sets `deferrable=True`. `refuse`: the compile fails, naming the task. `synchronous`: the task compiles with `deferrable=False`, and a sensor also with `mode="reschedule"`, so it waits in its pod (a sensor frees the pod between pokes) instead of in a triggerer; `compile` prints one line per task it changed ([#2444](https://github.com/dexadata/dexaflow/issues/2444)). The result matches Airflow's; only where the wait happens differs. |
| `tasks.<id>` | *unset* | Per-task overrides; must reference a `task_id` present in the compiled DAG. |

## Server environment (`DEXAFLOW_*`)

<!-- The tables between BEGIN/END GENERATED markers are written by
`make gen-config-reference` (internal/tools/configref) from internal/config:
edit settings.yaml there or the Go doc comments, not the rows. The prose around
them is hand-written. A test fails when the tables are stale. -->

The tables in this section are generated from the server's configuration
struct and default map in
[`internal/config/server.go`](https://github.com/dexadata/dexaflow/blob/main/internal/config/server.go),
so they list every key the server reads, with its real default. Every `DEXAFLOW_*` variable maps to a
config key by upper-casing it and replacing `.` (and `-`) with `_`: e.g.
`auth.oidc.client_id` → `DEXAFLOW_AUTH_OIDC_CLIENT_ID`. The same keys can be set in
a YAML config file. The Helm chart models many of them as values, but not all: a
key with no chart value has to go through `extraEnv`. The two OIDC maps below are
the exception in both directions: no env var can carry them, so `extraEnv` is not
a route, and the chart delivers them by writing a partial config file into a
mounted ConfigMap (`auth.oidc.tenantClaims`, `auth.oidc.roleMappings`).

Values resolve in increasing order of precedence: a later source overrides an
earlier one:

```mermaid
flowchart LR
  D["Built-in defaults<br/>(serverDefaults)"] --> C["Config file<br/>(YAML)"]
  C --> E["DEXAFLOW_* env vars"]
  E --> F["CLI flags"]
```

The **Edition** column reads `both` (Local and Cluster), `Cluster` (Cluster / Kubernetes
topologies only), or `dev-only`. `dexaflow local` sets the dev-appropriate values
automatically (isolated DB, port 8088, admin login on, no Redis).

**List**-valued keys (CORS origins, OIDC scopes, allowed email domains,
break-glass emails, trusted proxies) DO come from a single env var: viper's
decode hook splits a comma-separated value into a list, so
`DEXAFLOW_AUTH_OIDC_SCOPES=openid,email` works. That is how the Helm chart sets
them, since it ships no server config file. In a config file they are ordinary
YAML lists.

**Map**-valued keys do not. `auth.oidc.role_mappings` and `auth.oidc.tenant_claims`
are read only from a YAML config file, because their keys may contain dots (an IdP
group name, a Google Workspace domain) and a dotted key is ambiguous in both env
and viper's own key space. The chart sets them through `auth.oidc.tenantClaims`
and `auth.oidc.roleMappings`, which it renders into a ConfigMap mounted as the
server's `DEXAFLOW_CONFIG` file, with the keys quoted so a dotted domain survives
([#1143](https://github.com/dexadata/dexaflow/issues/1143)). That file is
deliberately partial: it carries only these two keys, so it can never override a
setting the chart delivers as an env var.

In the tables below, the Variable column tells you which of these two groups a
key is in: a row with a `DEXAFLOW_*` variable binds from that variable (and so
from `extraEnv` or a chart value that sets it); a row that reads _(config file
only)_ (e.g. `auth.oidc.role_mappings`) can only be set in the config file. The
Key column is the same setting's path in that file.

### Server (`server.*`)

<!-- BEGIN GENERATED configref settings server. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_SERVER_ROLE` | `server.role` | string | _(empty)_, means `all` | Cluster | Which components this process runs ([ADR 0049](/project/adrs/0049-split-api-and-scheduler-roles/)): `all` (default: the Local monolith; every component in one process), `api` (HTTP + UI only, restricted identity), or `scheduler` (reconciler + dispatch + agent gRPC, privileged). Empty defaults to `all`, which is behavior-identical to the pre-split monolith; splitting is a Cluster-only topology. |
| `DEXAFLOW_SERVER_HTTP_ADDR` | `server.http_addr` | string | `0.0.0.0:8080` | both | HTTP/UI listener. |
| `DEXAFLOW_SERVER_METRICS_ADDR` | `server.metrics_addr` | string | `0.0.0.0:9090` | both | Prometheus metrics. |
| `DEXAFLOW_SERVER_GRPC_ADDR` | `server.grpc_addr` | string | `0.0.0.0:9091` | both | Agent gRPC listener. |
| `DEXAFLOW_SERVER_CORS_ALLOWED_ORIGINS` | `server.cors.allowed_origins` | list | `http://localhost:8080` | both | Browser origins allowed to call the API cross-origin (`server.cors.allowed_origins`, a list). The UI is served same-origin with the API, so most deployments need no entry and should leave the server default alone. Comma-separated via the env var; in the chart set `config.cors.allowedOrigins` (a YAML list) and it is rendered comma-joined for you. The chart rejects `"*"` at render time (#1144). |
| `DEXAFLOW_SERVER_PUBLIC_URL` | `server.public_url` | string | _(empty)_, builds no links | both | The address a browser reaches the UI at, such as `https://dexaflow.example.com` (a path prefix is kept), without a query or fragment. Each task attempt gets its log page URL from it, which a failure callback reads as `ti.log_url` to link its alert to the log ([#2565](https://github.com/dexadata/dexaflow/issues/2565)); empty gives an empty `ti.log_url`. An invalid URL fails boot. Helm: `config.publicUrl`. |
| `DEXAFLOW_SERVER_BASE_PATH` | `server.base_path` | string | _(empty)_ | both | Path prefix the UI and the API are served under, such as `/dexaflow`, for a host shared by path (#1145). A leading slash, no trailing one. Every redirect, cookie path and page link the server writes follows it; `/healthz` and `/readyz` also answer at the root, for the probes. The reverse proxy must forward the prefix unchanged (no rewrite), and `server.public_url`, `auth.oidc.redirect_url` and the redirect URL registered at the identity provider must include it. Empty (default) serves at the root. Helm: `config.basePath`. |
| `DEXAFLOW_SERVER_TRUSTED_PROXIES` | `server.trusted_proxies` | list | _(empty)_, trusts no proxy | both | Proxy IPs/CIDRs whose `X-Forwarded-For` is honored for the client IP (`server.trusted_proxies`, a list). See note below. |
| `DEXAFLOW_SERVER_GRPC_TLS_CERT` | `server.grpc_tls_cert` | string | _(empty)_ | Cluster | PEM cert enabling TLS on the agent gRPC listener (#58). Set with `_KEY`; empty means plaintext (dev). The Helm chart requires both (see [Cluster TLS](/operate/cluster-tls/)). |
| `DEXAFLOW_SERVER_GRPC_TLS_KEY` | `server.grpc_tls_key` | string | _(empty)_ | Cluster | PEM private key paired with `DEXAFLOW_SERVER_GRPC_TLS_CERT`. Both must be set together to encrypt the agent channel. |
| `DEXAFLOW_SERVER_GZIP_RESPONSES` | `server.gzip_responses` | bool | `false` | both | Gzip JSON and NDJSON responses of 1 KB or more on `/api/v2/*` and `/ui/*` for clients that send `Accept-Encoding: gzip`. Log routes and any response that streams (flushes before 1 KB, such as a live log tail) are never compressed. Clients that list `gzip;q=0` get identity. Only full `200` and `201` bodies are compressed, and every response of an eligible route carries `Vary: Accept-Encoding`. Routes that return secrets, tokens or code (`/api/v2/variables`, `/api/v2/connections`, XCom routes, `/api/v2/auth/`, `/ui/auth/`, `/api/v2/ide/`, `/api/v2/dagSources`, a DAG's `/spec` and a single task's detail, and a single task instance with its rendered fields) are never compressed, because compressing a secret next to attacker-reflected input lets the response length leak it (BREACH). Other JSON may still reflect request input next to private data, so weigh the bandwidth saved against that before turning it on behind a TLS terminator that does not already compress. Off sends every body uncompressed. Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_MAX_PAGE_LIMIT` | `server.max_page_limit` | int | `0` | both | Largest `limit` a list endpoint (`/api/v2/*`, `/ui/*`) serves, and the largest `dag_runs_limit` of `/ui/dags`; a larger request is served this many rows, like Airflow's `[api] maximum_page_limit`. `0` means no cap; a negative value fails boot. Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_MAX_REQUEST_BODY_BYTES` | `server.max_request_body_bytes` | int | `0` | both | Largest request body, in bytes, the API and UI listener accepts; a larger one is refused with `413` and an RFC 7807 problem. The routes that take a DAG's code or spec (registering a version, its dry run, writing an IDE file) use `server.max_upload_body_bytes` instead. `0` means no limit; a negative value fails boot. Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_MAX_UPLOAD_BODY_BYTES` | `server.max_upload_body_bytes` | int | `0` | both | Largest request body, in bytes, of the routes that take a DAG's code or spec (`POST /api/v2/dags/{dag_id}/versions`, its `dry_run`, `PUT` or `POST /api/v2/ide/file`, and `PUT /api/v2/dags/{dag_id}/versions/{version}/dbtManifest`, which also has a fixed cap of 64 MiB of its own); a larger one is refused with `413`. `0` leaves those routes unlimited even when `server.max_request_body_bytes` is set, so a limit sized for JSON calls never refuses a deploy, except the register and its dry run, which read at most 32 MiB then (a compiled spec is far smaller); a negative value fails boot. Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_READ_TIMEOUT` | `server.read_timeout` | duration | `0s` | both | Longest time the API and metrics listeners spend reading one request, headers and body (a Go duration such as `60s`). Protects against clients that trickle a body to hold connections. Set it above your slowest legitimate upload. It never limits a response, so live log tails keep streaming. Headers must always arrive within 10 seconds, or within this timeout when it is shorter. `0s` means no limit. Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_IDLE_TIMEOUT` | `server.idle_timeout` | duration | `0s` | both | Closes a keep-alive connection idle this long (a Go duration such as `120s`). `0s` keeps idle connections open, also when `DEXAFLOW_SERVER_READ_TIMEOUT` is set (the read timeout is never used as an idle timeout). Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_PROBE_BUDGET` | `server.probe_budget` | duration | `2s` | both | How long `/readyz` may spend checking its dependencies, all checks sharing one deadline; past it the probe answers `503` naming the slow dependency. It must stay under the kubelet's readiness timeout, so the Helm chart sets it to `probes.readiness.timeoutSeconds` minus one second: raise that value to give a slow metadatabase more room. `0` means `2s`; a negative value fails boot. |
| `DEXAFLOW_SERVER_LIVENESS_SCHEDULER_STALL` | `server.liveness_scheduler_stall` | duration | `0s` | both | Fails `/healthz` with `503`, so the kubelet restarts the pod and another replica takes the scheduler lease, while this process leads the scheduler and its loop has not started an iteration for this long (a Go duration such as `2m`). A database outage does not trip it: the loop keeps iterating and failing fast, and `/readyz` reports the database. An api role process never fails it for a scheduler in another process. `0s` keeps `/healthz` unconditional. A value under twice the scheduler step timeout (30 s, or 30 loop intervals when that is longer), so `60s` at the default interval, fails boot, as does a negative one. Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_HTTP_TLS_CERT` | `server.http_tls_cert` | string | _(empty)_ | both | Path to a PEM certificate (chain) that makes the API and UI listener (`server.http_tls_cert`, on `DEXAFLOW_SERVER_HTTP_ADDR`) serve HTTPS instead of plain HTTP, so a load balancer can re-encrypt to the pod (#638). Set with `_KEY`; setting only one of the two fails boot. Empty (the default) keeps plain HTTP. The files are re-read when they change on disk, so a rotated certificate is served without a restart. TLS 1.2 is the minimum. The metrics listener stays plain HTTP. In the chart set `httpTLS.enabled` and `httpTLS.secretName`. See [In-transit encryption](/operate/in-transit-encryption/). |
| `DEXAFLOW_SERVER_HTTP_TLS_KEY` | `server.http_tls_key` | string | _(empty)_ | both | Path to the PEM private key paired with `DEXAFLOW_SERVER_HTTP_TLS_CERT` (`server.http_tls_key`). Both must be set together. |
| `DEXAFLOW_SERVER_POOLS_READ_ONLY` | `server.pools_read_only` | bool | `false` | Cluster | Makes the tenant-facing pool API (`/api/v2/pools`) read-only (`server.pools_read_only`). Create, resize and delete answer `403` with the detail `pools are read-only on this server: their slots are managed by the platform operator` for every role, tenant `admin` included, while list and get keep working. Turn it on when one engine serves many tenants and the platform operator sizes each tenant's pools: a tenant `operator` holds `write:pool`, and a tenant `admin` can grant itself anything, so a lock that spared admins would not hold a slot budget. The platform then changes pools out of band, not through this API. With the option on, a task that names a pool its tenant has not defined is also admitted against that tenant's `default_pool` instead of running unlimited, and the Pools screen counts it there; existing DAGs using such pool names start sharing `default_pool`. A tenant with no `default_pool` row stays unlimited (the gate never deadlocks). Set it on every role: with split API and scheduler roles, the API enforces the lock and the scheduler the `default_pool` fallback (the chart sets both). The platform sizes `default_pool` through the service API (`default_pool_slots`); other named pools have no platform API yet. Default `false` keeps pools writable under `write:pool`. In the chart set `config.poolsReadOnly`. |
| `DEXAFLOW_SERVER_RATE_LIMIT_PER_TENANT_RATE` | `server.rate_limit.per_tenant.rate` | float | `0` | both | Requests a second, on average, that one tenant may make to the API and the UI data routes, whoever makes them (#2739). `0` (the default) sets no limit; any other value must be at least `0.001`. A request over it gets `429` with `Retry-After`. Sign-in routes keep their own per-address limits, and `/healthz`, `/readyz` and `/api/v2/monitor/health` are never limited. With Redis configured every replica spends one shared budget (one Lua call per request spends every bucket the request counts against, all or none, so a refused request spends nothing); without it each replica enforces `1/server.rate_limit.replicas` of it, with no database write per request. If Redis fails, each replica falls back to its own share for a few seconds at a time. Refusals are counted in `dexaflow_api_requests_limited_total`. Helm: set it through `extraEnv`. |
| `DEXAFLOW_SERVER_RATE_LIMIT_PER_TENANT_BURST` | `server.rate_limit.per_tenant.burst` | int | `0` | both | Requests one tenant may make at once before `server.rate_limit.per_tenant.rate` applies (#2739). `0` means the rate rounded up. |
| `DEXAFLOW_SERVER_RATE_LIMIT_PER_TOKEN_RATE` | `server.rate_limit.per_token.rate` | float | `0` | both | Requests a second, on average, of one credential: an API token, a bearer or a browser session, so one script cannot take its whole tenant's budget (#2739). It is the credential that signed the request in, keyed by a hash and never stored; a renewed bearer or session starts a fresh bucket. `0` (the default) sets no limit. Same rules as `server.rate_limit.per_tenant.rate`. |
| `DEXAFLOW_SERVER_RATE_LIMIT_PER_TOKEN_BURST` | `server.rate_limit.per_token.burst` | int | `0` | both | Requests one credential may make at once before `server.rate_limit.per_token.rate` applies (#2739). `0` means the rate rounded up. |
| `DEXAFLOW_SERVER_RATE_LIMIT_WRITES_RATE` | `server.rate_limit.writes.rate` | float | `0` | both | Requests a second, on average, that change something (any method but GET, HEAD and OPTIONS: a trigger, a clear, a mark state), per tenant, on top of the tenant budget (#2739). Set it below `server.rate_limit.per_tenant.rate` to keep writes from crowding out reads. `0` (the default) sets no limit. The rule is the method, not the route: a read made with POST counts as a write. |
| `DEXAFLOW_SERVER_RATE_LIMIT_WRITES_BURST` | `server.rate_limit.writes.burst` | int | `0` | both | Writes one tenant may make at once before `server.rate_limit.writes.rate` applies (#2739). `0` means the rate rounded up. |
| `DEXAFLOW_SERVER_RATE_LIMIT_REPLICAS` | `server.rate_limit.replicas` | int | `1` | both | How many API replicas share the request budgets when they are not shared through Redis (#2739): with no Redis, and with Redis while it fails, each replica enforces `1/replicas` of every budget, so the replicas together allow about the configured rate. Set it to the API replica count (with an HPA, to its usual count), with Redis too, or an outage multiplies the budgets by the replica count. `1` by default; `0` also means one replica and a negative value fails boot. |

<!-- END GENERATED configref -->

### Tenancy (`tenancy.*`)

<!-- BEGIN GENERATED configref settings tenancy. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_TENANCY_MODE` | `tenancy.mode` | string | `single` | both | How many tenants the install may hold (#2762). `single`: the one tenant is `default`, and the [operator service API](#operator-service-api) answers `403` to the creation of another. `multi`: it creates any number. A database that already holds several tenants keeps them and keeps creating them under either value, so upgrading such an install needs no change. Any other value fails boot. Helm: `tenancy.mode`. See [Multitenancy](/operate/multitenancy/). |

<!-- END GENERATED configref -->

### Database (`database.*`)

<!-- BEGIN GENERATED configref settings database. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_DATABASE_URL` | `database.url` | string | `postgres://dexaflow:dexaflow@localhost:5432/dexaflow?sslmode=disable` | both | Postgres DSN. On Dexaflow Local, `dexaflow local` sets it for the server to Dexaflow Local's own database and ignores one exported in the shell: Dexaflow Local does not run on another database, and `dexaflow db reset` refuses while it names one. |
| `DEXAFLOW_DATABASE_READ_URL` | `database.read_url` | string | _(empty)_ | Cluster | DSN of a read replica of `database.url` (#2331). The API serves its list pages and the dashboard from it: the DAG list and its latest runs, the run and task instance lists, the grid, the audit log and the dashboard counts. Every write, the reads of a request that writes or of a browser that wrote in the last 5 seconds, and every read of one resource stay on the primary. A replica lags, so those pages can show another user's change a little later. A replica that cannot be reached, at boot or later, does not stop the API: the reads go to the primary and `dexaflow_db_replica_fallbacks_total` counts them. The replica gets a pool of its own of up to `database.max_open_conns` connections, opened on demand, on the processes that serve the API. Empty (the default) reads everything from the primary. Helm: `database.readUrl`, or the `databaseReadUrl` key of `database.existingSecret`. |
| `DEXAFLOW_DATABASE_MAX_OPEN_CONNS` | `database.max_open_conns` | int | `25` | both | Max open connections in the Postgres pool. |
| `DEXAFLOW_DATABASE_MAX_IDLE_CONNS` | `database.max_idle_conns` | int | `5` | both | Max idle connections retained in the pool. |
| `DEXAFLOW_DATABASE_SCHEDULER_MAX_CONNS` | `database.scheduler_max_conns` | int | `0` | both | Size of a dedicated pool for the scheduler loop, its reapers and its janitors (`database.scheduler_max_conns`; Helm `database.schedulerMaxConns`), so API traffic that holds every main pool connection cannot stall a scheduler tick. It is opened in addition to the main pool, only by a process that runs the scheduler (`DEXAFLOW_SCHEDULER_ENABLED`). `0` keeps them on the main pool. |
| `DEXAFLOW_DATABASE_AGENT_MAX_CONNS` | `database.agent_max_conns` | int | `0` | both | Size of a dedicated pool for the agent handlers: the writes that prove a running task alive (heartbeats, state reports and reschedules) and, since 0.6.5, the task's XCom pushes and reads (`database.agent_max_conns`; Helm `database.agentMaxConns`), so API traffic that holds every main pool connection cannot block a heartbeat while the reapers, on the scheduler pool, judge agents silent ([#1624](https://github.com/dexadata/dexaflow/issues/1624)), nor a task's XCom. Set it together with `DEXAFLOW_DATABASE_SCHEDULER_MAX_CONNS`; `4` serves a few hundred running tasks, `8` when they push XCom on the Postgres datastore. It is opened in addition to the main pool, only by a process that runs the scheduler. `0` keeps them on the main pool. |
| `DEXAFLOW_DATABASE_STATEMENT_TIMEOUT_MS` | `database.statement_timeout_ms` | int | `0` | both | `statement_timeout`, in milliseconds, for every connection of the main pool, which serves the API (`database.statement_timeout_ms`; Helm `database.statementTimeoutMs`). About `30000` bounds a runaway API query without cutting legitimate ones. Never applied to the leader election connection (its session holds the scheduler advisory lock), the health checks, the scheduler pool or migrations. Deleting a DAG, clearing its history and the XCom janitor lift it with `SET LOCAL statement_timeout = 0` for their own transaction, since their cost grows with the data they cascade over. Without `DEXAFLOW_DATABASE_SCHEDULER_MAX_CONNS` or `DEXAFLOW_SCHEDULER_LEASE_FENCING` (whose fenced pool is the scheduler's own) the scheduler shares the main pool, and with it this timeout: boot warns, so set one of them too. The server applies it with `SET` as each connection opens, not as a startup parameter, so it also works through PgBouncer in session mode (no `ignore_startup_parameters` entry needed); in transaction mode a session `SET` does not stay on one server connection, so set it on the role instead (`ALTER ROLE ... SET statement_timeout`) and leave this at `0`. `0` sets none. |
| `DEXAFLOW_DATABASE_CONN_MAX_LIFETIME_JITTER_MS` | `database.conn_max_lifetime_jitter_ms` | int | `0` | both | Up to this many milliseconds of random extra lifetime per pooled connection (`database.conn_max_lifetime_jitter_ms`; Helm `database.connMaxLifetimeJitterMs`), so replicas started together do not all reconnect at the same moment. Applies to the main, scheduler and health pools, never to the leader election connection. `0` adds none. |
| `DEXAFLOW_DATABASE_INSTALLATION_ID` | `database.installation_id` | string | _(empty)_ | **Cluster only** | The installation id of the database this release was installed on ([ADR 0090](/project/adrs/0090-database-replaced-under-a-running-release/), decision 3). The Helm chart sets it from the `<fullname>-installation` ConfigMap that the migration Job keeps; do not set it by hand. When set, the server serves only a database that carries this id: one with another id, none, or no schema is reported as `database replaced`, boot waits not ready on it, and a running server exits with code 3 when its database changes under it. Empty checks nothing. |
| `DEXAFLOW_DATABASE_MIGRATE_ON_BOOT` | `database.migrate_on_boot` | bool | `false` | **Cluster only** | Apply the embedded migrations at boot when the schema is absent or behind (Helm `migrations.onBoot`, [ADR 0090](/project/adrs/0090-database-replaced-under-a-running-release/), decision 4), while the probes already answer. Never when the schema is ahead or dirty, or when the database is reported as `database replaced`. It needs a `database.url` that may run DDL; golang-migrate's advisory lock serializes it with the migration Job and other replicas. Refused on the `api` role, which never migrates. `false` leaves migrations to the chart's Job. |
| `DEXAFLOW_DATABASE_ROW_LEVEL_SECURITY` | `database.row_level_security` | bool | `false` | both | Binds each main pool connection an API request uses to the request's tenant, so the row level security policies hide every other tenant's rows from it ([ADR 0104](/project/adrs/0104-row-level-security/)). Turn the policies on first with `dexaflow-migrate rls on`: boot fails unless every tenant table enforces its policy, and when the server connects as a superuser or a `BYPASSRLS` role. Not with PgBouncer in transaction mode. See [Row level security](/operate/multitenancy/#row-level-security). |

<!-- END GENERATED configref -->

### Helm release (`helm.*`)

The chart sets these on every control plane pod. They only fill in the
recovery command a pod waiting for its schema names; see
[a control plane that is up but not ready](/operate/troubleshooting/#a-control-plane-that-is-up-but-not-ready).

<!-- BEGIN GENERATED configref settings helm. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_HELM_RELEASE` | `helm.release` | string | _(empty)_ | **Cluster only** | The Helm release name. The chart sets it, with the four settings below, so that a control plane waiting for its schema names the exact command that migrates this release on `/readyz` and in its log ([ADR 0090](/project/adrs/0090-database-replaced-under-a-running-release/), decision 2). Nothing else reads it; do not set it by hand. Empty keeps the hint with `<release>`, `<namespace>` and `<chart version>` placeholders. |
| `DEXAFLOW_HELM_NAMESPACE` | `helm.namespace` | string | _(empty)_ | **Cluster only** | The release namespace, set by the chart for the recovery hint. |
| `DEXAFLOW_HELM_CHART_VERSION` | `helm.chart_version` | string | _(empty)_ | **Cluster only** | The version of the chart that rendered the pod, set by the chart, so the hint's `helm upgrade --version` reruns the same chart. |
| `DEXAFLOW_HELM_MIGRATIONS_ENABLED` | `helm.migrations_enabled` | bool | `true` | **Cluster only** | The chart's `migrations.enabled`, set by the chart. When `false` there is no migration Job to run again, and the hint names your own migration step and the migrate image instead of `helm upgrade`. |
| `DEXAFLOW_HELM_MIGRATE_IMAGE` | `helm.migrate_image` | string | _(empty)_ | **Cluster only** | The `dexaflow-migrate` image and tag of this release (`migrations.image`), set by the chart and named by the hint when `migrations.enabled` is false. |

<!-- END GENERATED configref -->

### Datastore (`datastore`)

Which store holds XCom, the live log tail and the shared counters of a
Cluster install. See [Datastore profiles](/operate/datastore/).

<!-- BEGIN GENERATED configref settings datastore -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_DATASTORE` | `datastore` | string | _(empty)_ | Cluster | Where XCom, the live log tail, the sign-in rate limits and the dashboard cache live ([ADR 0117](/project/adrs/0117-redis-optional-in-the-cluster-edition/), [Datastore profiles](/operate/datastore/)): `redis`, `postgres`, or unset, which means `redis` when `redis.*` is configured and `postgres` otherwise. `postgres` with `redis.*` still set is the move off Redis: XCom is read from Postgres first and from Redis for the values pushed before, and nothing else uses Redis; remove `redis.*` once one XCom TTL (7 days) has passed. `redis` without a Redis configured fails at boot. |

<!-- END GENERATED configref -->

### Redis (`redis.*`)

<!-- BEGIN GENERATED configref settings redis. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_REDIS_URL` | `redis.url` | string | _(empty)_ | **Cluster only** | Redis URL (XCom values and the live log tail, see [Redis requirements](/operate/redis/)). Empty, with `datastore` unset, selects the Postgres datastore: XCom on Postgres, and in Dexaflow Local an in-process log tailer ([ADR 0026](/project/adrs/0026-lite-datastore-no-redis/), [ADR 0117](/project/adrs/0117-redis-optional-in-the-cluster-edition/)). Cluster sets it via the Helm chart. |
| `DEXAFLOW_REDIS_CA_FILE` | `redis.ca_file` | string | _(empty)_ | Cluster | Absolute path to a PEM CA bundle trusted when negotiating TLS to a `rediss://` URL (#312). Needed for managed Redis (Memorystore, ElastiCache in-transit encryption, Azure Cache) whose server cert is signed by a provider/per-instance CA not in the container's system roots. Empty falls back to system roots only. The Helm chart sets it when `redis.caConfigMap` is configured. |
| `DEXAFLOW_REDIS_REQUIRE_NOEVICTION` | `redis.require_noeviction` | bool | `false` | Cluster | Refuse to boot unless Redis runs `maxmemory-policy noeviction`, or when the policy cannot be read from `INFO memory` (#2354). XCom values carry a TTL, so a `volatile-*` policy (the default of several managed services) evicts them first under memory pressure and the downstream task fails with "not found". Off (the default), an unsafe policy logs a warning at boot and sets `dexaflow_redis_eviction_policy_safe` to 0. Helm: `redis.requireNoEviction`. |
| `DEXAFLOW_REDIS_SENTINEL_MASTER` | `redis.sentinel.master` | string | _(empty)_ | Cluster | Name of the master a Redis Sentinel monitors. Set it with `redis.sentinel.addrs` to reach Redis through Sentinel, which follows a failover to the new master ([#2358](https://github.com/dexadata/dexaflow/issues/2358)). The URL, when set, then only gives the master's password, the database and TLS. Helm: `redis.sentinel.master`. |
| `DEXAFLOW_REDIS_SENTINEL_ADDRS` | `redis.sentinel.addrs` | list | _(empty)_ | Cluster | The sentinels' `host:port` addresses, comma separated in the environment. Helm: `redis.sentinel.addrs`. |
| `DEXAFLOW_REDIS_SENTINEL_PASSWORD` | `redis.sentinel.password` | string | _(empty)_ | Cluster | Password of the sentinels themselves, when they require one; the master's password comes from the URL. Helm: `redis.sentinel.existingSecret`. |
| `DEXAFLOW_REDIS_CLUSTER_ADDRS` | `redis.cluster.addrs` | list | _(empty)_ | Cluster | Seed nodes of a Redis Cluster, `host:port`, comma separated in the environment; one configuration endpoint (ElastiCache) is enough. The client discovers the other nodes and follows slot moves. The URL, when set, then only gives the password and TLS; a Cluster has database 0 only. XCom reads of several keys go as one pipelined batch per node instead of an MGET, which a Cluster refuses across slots, so keys keep their format. Helm: `redis.cluster.addrs`. |
| `DEXAFLOW_REDIS_DIAL_TIMEOUT` | `redis.dial_timeout` | duration | `0s` | Cluster | Bound on one connection attempt, a Go duration such as `2s`. `0s` keeps the client's default, 5 s. Helm: `redis.dialTimeout`. |
| `DEXAFLOW_REDIS_READ_TIMEOUT` | `redis.read_timeout` | duration | `0s` | Cluster | Bound on reading one command's reply. `0s` keeps the client's default, 3 s. A shorter one fails a read faster on a dead node, so the retry reaches the new master sooner after a failover; keep it above the slowest XCom read (a 256 KB value). Helm: `redis.readTimeout`. |
| `DEXAFLOW_REDIS_WRITE_TIMEOUT` | `redis.write_timeout` | duration | `0s` | Cluster | Bound on writing one command. `0s` keeps the client's default, the read timeout. Helm: `redis.writeTimeout`. |
| `DEXAFLOW_REDIS_POOL_SIZE` | `redis.pool_size` | int | `0` | Cluster | Connections per Redis node in the client's pool. `0` keeps the client's default, 10 per CPU. Helm: `redis.poolSize`. |
| `DEXAFLOW_REDIS_XCOM_FORMAT` | `redis.xcom_format` | string | `json` | Cluster | How new XCom values are stored. `json` keeps the envelope every release reads, with the value base64 encoded. `binary` stores the value as is in a compact envelope, up to a quarter less Redis memory and no encode on push and fetch. Values in either format are always read. Switch to `binary` once no replica runs a release older than 0.6.1 and you will not roll back past it; values pushed while it is on are unreadable to an older release until their TTL ends. Helm: `redis.xcomFormat`. |

<!-- END GENERATED configref -->

**A store of your own.** A program that runs the control plane with
[`pkg/server`](/reference/go/pkg-server/) can keep XCom values elsewhere with
`server.WithXComBackend`, which takes a
[`pkg/xcomstore`](/reference/go/pkg-xcomstore/) `Backend`. It replaces the
Redis store, or the embedded Postgres store when `redis.url` is empty, and
boot logs `xcom: backend from options`. Redis, when configured, still serves
the live log tail. The server keeps checking the size and schema of each value
and recording its metadata in Postgres.

### Auth (`auth.*`)

<!-- BEGIN GENERATED configref settings auth. !auth.oidc. !auth.iap. secret_key secret_key_reencrypt_on_boot secret_ciphertext_format secret_key_migration_lock variable_encryption -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_AUTH_PROVIDER` | `auth.provider` | string | `jwt` | both | Credential authenticator: `jwt` (default: username/password issues an HS256 token), `oidc` (adds the OIDC/SSO login flow on top) or `iap` (signs in the person Google Identity-Aware Proxy authenticated, see [Identity-Aware Proxy](#identity-aware-proxy-authiap)); the JWT authenticator stays the request-path verifier in every mode. `oidc` and `iap` are Cluster-gated and fail boot closed unless their prerequisites are met (see [OIDC / SSO](#oidc--sso-authoidc)). |
| `DEXAFLOW_AUTH_JWT_SECRET` | `auth.jwt.secret` | string | _(empty)_, required | both | Signs API/agent tokens. Required for both `jwt` and `oidc` (both mint the app's own HS256 token). Every server except Dexaflow Local refuses a secret under 32 bytes, and every server except a loopback Dexaflow Local refuses an example value printed in this repository; generate one with `openssl rand -hex 32`. |
| `DEXAFLOW_AUTH_JWT_TOKEN_TTL_SECONDS` | `auth.jwt.token_ttl_seconds` | int | `3600` | both | Lifetime, in seconds, of an issued API token. The web UI renews its session every 15 minutes and when its tab is shown again, so a browser session with the UI open lasts up to `auth.jwt.max_lifetime_seconds`. |
| `DEXAFLOW_AUTH_JWT_MAX_LIFETIME_SECONDS` | `auth.jwt.max_lifetime_seconds` | int | `86400` | both | Ceiling, in seconds, on the **total** age of a transparently renewed session, measured from first login and preserved across every renewal. Past it, `POST /api/v2/auth/token/renew` refuses and the user must log in again; the short `TOKEN_TTL_SECONDS` is what bounds a stolen token, this only caps how long a live session may keep refreshing. A non-positive value disables the ceiling. Renewal also re-checks that the account is still active, so a deactivated user stops being issued tokens as well as being refused on use. The renew endpoint is rate-limited to 60 requests a minute per client IP, on a budget separate from login's. Helm: `auth.sessionMaxLifetimeSeconds`. |
| `DEXAFLOW_AUTH_JWT_SSO_MAX_LIFETIME_SECONDS` | `auth.jwt.sso_max_lifetime_seconds` | int | `28800` | both | Ceiling, in seconds, on the total age of a renewed session that began with single sign-on (OIDC, IAP, the CLI device sign-in or a trusted issuer), measured from that sign-in like `auth.jwt.max_lifetime_seconds`. The identity provider is asked only at sign-in, so a user it disables keeps renewing until a ceiling ends the session: this one is shorter by default (8 hours). The shorter of the two ceilings applies; a non-positive value leaves these sessions to `auth.jwt.max_lifetime_seconds`. Helm: `auth.ssoSessionMaxLifetimeSeconds`. |
| `DEXAFLOW_AUTH_JWT_PREVIOUS_SECRETS` | `auth.jwt.previous_secrets` | list | _(empty)_ | both | Secrets that signed tokens before a rotation of `auth.jwt.secret`, comma-separated in the environment. They verify user sessions, task agent tokens and CI sessions and never sign one: a renewal re-signs with the current secret, so sessions and running tasks carry over. At most four; boot fails on an empty or space-padded entry, one equal to the current secret, or one `auth.jwt.secret` itself would be refused as (an example value, or under 32 bytes on a server that is not Local). Empty outside a rotation. See [rotating the JWT secret](/operate/users-roles-tokens/#rotating-the-jwt-secret). Helm: `auth.jwtPreviousSecrets`, or the `jwtPreviousSecrets` key of `auth.existingSecret`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_NAME` | `auth.trusted_issuer.name` | string | _(empty)_ | both | Name of the trusted issuer, 1-40 lowercase letters, digits or `-`. Users the issuer may sign in are linked under `issuer:<name>`, so keep it stable once users exist. Helm: `auth.trustedIssuer.name`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_ISSUER` | `auth.trusted_issuer.issuer` | string | _(empty)_ | both | Turns on the [trusted-issuer handoff](#trusted-issuer-handoff): a platform that already authenticates its users opens a UI session for them by posting a token its own issuer signed. The exact `iss` of those tokens. Empty disables it and the endpoint does not exist. Helm: `auth.trustedIssuer.issuer`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_JWKS_URL` | `auth.trusted_issuer.jwks_url` | string | _(empty)_ | both | Where the issuer publishes its public signing keys (RS256, ES256 or PS256). `https`, or `http` on a loopback host. Fetched on first use and refreshed when a token names an unknown key (at most once every 30 seconds), so key rotation needs no restart and an outage of the issuer does not block boot. Helm: `auth.trustedIssuer.jwksUrl`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_AUDIENCE` | `auth.trusted_issuer.audience` | string | _(empty)_ | both | The `aud` the issuer's tokens must carry for this Dexaflow. Helm: `auth.trustedIssuer.audience`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_TENANT_CLAIM` | `auth.trusted_issuer.tenant_claim` | string | `tenant_id` | both | The string claim that names the Dexaflow tenant. Helm: `auth.trustedIssuer.tenantClaim`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_ALLOWED_TENANTS` | `auth.trusted_issuer.allowed_tenants` | list | _(empty)_ | both | Comma-separated tenants the issuer may sign in to; `*` allows every tenant, for an operator that serves many. Required when the issuer is set. Helm: `auth.trustedIssuer.allowedTenants`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_MAX_LIFETIME_SECONDS` | `auth.trusted_issuer.max_lifetime_seconds` | int | `0` | both | Longest `exp - iat` a handoff token may have, its replay window. `0` uses 120 seconds; at most 600. Helm: `auth.trustedIssuer.maxLifetimeSeconds`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_ALLOWED_ORIGINS` | `auth.trusted_issuer.allowed_origins` | list | _(empty)_ | both | Comma-separated origins (`scheme://host[:port]`, no path) whose pages may post a handoff, typically your portal. A post with any other `Origin`, or none, is refused with `403`, so another site cannot sign a visitor in as someone else. Required when the issuer is set. Helm: `auth.trustedIssuer.allowedOrigins`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_BEARER_AUDIENCES` | `auth.trusted_issuer.bearer_audiences` | list | _(empty)_ | both | Comma-separated audiences whose tokens from the trusted issuer are accepted as the bearer of any `/api/v2` request, reused until they expire: the [bearer mode](#trusted-issuer-bearer-tokens), for remote MCP clients behind your platform (`leoflow-mcp` is the conventional audience). Each must differ from `DEXAFLOW_AUTH_TRUSTED_ISSUER_AUDIENCE`. Empty leaves the mode off. Helm: `auth.trustedIssuer.bearerAudiences`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_BEARER_MAX_LIFETIME_SECONDS` | `auth.trusted_issuer.bearer_max_lifetime_seconds` | int | `0` | both | Longest `exp - iat` a bearer token may have. `0` uses 900 seconds; at most 3600. Helm: `auth.trustedIssuer.bearerMaxLifetimeSeconds`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_DEPLOY_AUDIENCE` | `auth.trusted_issuer.deploy_audience` | string | _(empty)_ | both | Makes the trusted issuer the only way to deploy: registering a DAG version, its dry run, setting the current version and deleting a DAG then take only a bearer the issuer minted for this audience alone with the `dexaflow:deploy` scope. See [Deploys through the issuer only](#deploys-through-the-issuer-only). Must differ from `DEXAFLOW_AUTH_TRUSTED_ISSUER_AUDIENCE` and every bearer audience; boot fails otherwise, or when the issuer is not set. Empty changes nothing. Helm: `auth.trustedIssuer.deployAudience`. |
| `DEXAFLOW_AUTH_TRUSTED_ISSUER_HOST_PATTERN` | `auth.trusted_issuer.host_pattern` | string | _(empty)_ | both | Binds every browser session to its tenant's host, for an operator that serves each tenant on its own host in front of one Dexaflow, for example `{tenant}.example.com`. A handoff for a tenant is accepted only on that tenant's host, and a session cookie only on the host of the session's tenant. See [Binding sessions to tenant hosts](#binding-sessions-to-tenant-hosts). A host and optional port with exactly one `{tenant}`; boot fails otherwise, or when the issuer is not set. Empty binds nothing. Helm: `auth.trustedIssuer.hostPattern`. |
| `DEXAFLOW_AUTH_CI_OIDC_SESSION_TTL_SECONDS` | `auth.ci_oidc.session_ttl_seconds` | int | `3600` | both | How long the session a CI token is exchanged for lives, 300 to 43200 seconds. It is not renewed: a later job exchanges again. Read only when an issuer is configured. Helm: `auth.ciOidc.sessionTtlSeconds`. |
| `DEXAFLOW_AUTH_CI_OIDC_ISSUERS` | `auth.ci_oidc.issuers` | list | _(empty)_ | both | The CI OIDC issuers whose job tokens a pipeline exchanges for a deploy session, so it stores no deploy token ([ADR 0092](/project/adrs/0092-ci-deploys-with-oidc-tokens/)). Each entry has a `name`, a `provider` (`github`, `gitlab`, `cloudbuild` or `other`), the exact `issuer`, an optional `jwks_url` (discovered otherwise), the `audience` its tokens carry, the one `tenant` it deploys to, an optional `max_lifetime_seconds` (0 means 3600, at most 86400) and ordered `rules`, each mapping `claims` patterns to a `role`, optional `scopes` and optional `dag_ids` (the DAGs its sessions may deploy). The tenant never comes from a claim. In the configuration file, or as a JSON array of the same objects in this variable, which wins over the file. Empty (the default) leaves the exchange off. See [CI OIDC](/operate/cicd-deploy/credentials/#deploying-without-a-stored-token-ci-oidc). Helm: `auth.ciOidc.issuers`. |
| `DEXAFLOW_AUTH_API_TOKENS_DISABLED` | `auth.api_tokens.disabled` | bool | `false` | both | `true` stops serving the [API tokens](/operate/users-roles-tokens/#api-tokens) a signed-in user mints for CI and scripts: `/api/v2/apiTokens` and the tokens screen are not served, and every API token is refused as an unknown bearer, including one minted before (it works again if they are served again before it expires). Turn it on when a platform in front of Dexaflow decides at each sign-in who may reach it, so no Dexaflow credential outlives that decision. `false` (the default) serves them. Helm: `auth.apiTokens.disabled`. |
| `DEXAFLOW_AUTH_API_TOKENS_MAX_TTL` | `auth.api_tokens.max_ttl` | duration | `2160h` | both | Longest lifetime a new [API token](/operate/users-roles-tokens/#api-tokens) may ask for, as a duration such as `720h`. A create above it answers `400`, and a create that asks for no lifetime gets the shorter of 90 days and this value. From `1h` to `8760h` (365 days); the default is `2160h` (90 days). Tokens minted before a change keep their expiry. Helm: `auth.apiTokens.maxTtl`. |
| `DEXAFLOW_AUTH_SERVICE_TOKEN` | `auth.service_token` | string | _(empty)_ | both | Turns on the [operator service API](#operator-service-api) under `/api/v2/service/` and is its bearer credential. At least 32 characters; boot fails on a shorter one. Keep it in a Secret. Empty leaves the API off and its routes absent. Helm: `auth.serviceToken`, or `auth.serviceTokenExistingSecret` naming a Secret with key `serviceToken`. |
| `DEXAFLOW_AUTH_EXTERNAL_SIGNIN_URL` | `auth.external_signin_url` | string | _(empty)_ | both | Sends UI visitors without a session to your own sign-in instead of Dexaflow's page, for a Dexaflow served from a larger platform. The page they asked for travels in a `next` query parameter (a same-origin path, `/` when the request carried anything else), added to whatever query your URL already has; your flow is expected to return them with a Dexaflow session. A refused [trusted-issuer handoff](#trusted-issuer-handoff) is also sent back here, with an `error` code. API calls without a session still get `401`. `/api/v2/auth/login?local=1` and a refused single sign-on still render Dexaflow's page, so break-glass access survives an outage of your sign-in. Absolute `http(s)` URL; boot fails otherwise. Helm: `auth.externalSigninUrl`. |
| `DEXAFLOW_AUTH_EXTERNAL_SIGNOUT_URL` | `auth.external_signout_url` | string | _(empty)_ | both | Where `/api/v2/auth/logout` lands after clearing the session cookie, so your platform can end its own session too. Empty returns to Dexaflow's sign-in page. Absolute `http(s)` URL; boot fails otherwise. Helm: `auth.externalSignoutUrl`. |
| `DEXAFLOW_AUTH_DEV_NO_AUTH` | `auth.dev_no_auth` | bool | `false` | dev-only | Legacy escape hatch: bypasses auth entirely, treating every request as admin. Permitted only on a loopback `http_addr` (boot fails otherwise), and answers only requests whose `Host` is `localhost` or a loopback address, refusing a state-changing request from another site. Modern Local uses a real admin login generated by `dexaflow setup`; set this only for ephemeral test scaffolds. |
| `DEXAFLOW_AUTH_LOGIN_RATE_LIMIT_PER_MINUTE` | `auth.login_rate_limit_per_minute` | int | `5` | both | Cap on **failed** `/auth/token` attempts per client IP per minute (anti-brute-force). A successful login consumes no budget. `dexaflow local` raises this well above the default (local single-user tool). With Redis configured, the count is shared by every API replica through Redis, so the cap holds for the whole install and not once per replica; the other sign-in routes' limits (renewal, SSO, CLI device sign-in, CI token exchange) are shared the same way. If Redis fails, each replica falls back to counting on its own. Without Redis (Local) the count is per process. |
| `DEXAFLOW_AUTH_SECRET_SCOPING` | `auth.secret_scoping` | string | _(empty)_ | both | Scope-by-declaration policy ([ADR 0055](/project/adrs/0055-secret-scoping-and-token-liveness/)): `permissive` (delivers the whole tenant vault of a kind, Variables or Connections, with a warning, to a task that declares none of that kind, and only the declared names to one that declares some), `enforce` (delivers only the declared subset: empty declaration ⇒ nothing), or `off` (no scoping). Operator-scoped, never author-settable. Unset (the default), a cluster server takes the install default its database recorded when it was upgraded to 0.6.2: `enforce` for an install that had registered no DAG yet, `permissive` for one that had; Dexaflow Local takes `permissive`. Under `permissive` and `enforce`, registering a version or rolling one back without `use:variable` / `use:connection` may not give the DAG's tasks a secret its current version does not receive. Helm: `auth.secretScoping`. |
| `DEXAFLOW_AUTH_SECRET_LIVENESS_MODE` | `auth.secret_liveness_mode` | string | `enforce` | both | Gates secret delivery and XCom pushes on task-instance liveness ([ADR 0055](/project/adrs/0055-secret-scoping-and-token-liveness/)): `enforce` (the default: denies secrets and XCom pushes to a task instance that is no longer live) or `observe` (logs + audits a would-have-denied, but still serves the call). Liveness renewal is always on regardless of mode; this only chooses whether a not-live token is refused. Required to be `enforce` when warm pools are on. Helm: `auth.secretLivenessMode`. |
| `DEXAFLOW_AUTH_MAX_ATTEMPT_CREDENTIAL_LIFETIME` | `auth.max_attempt_credential_lifetime` | duration | `24h` | both | Duration ceiling on how long one attempt's agent credential may be kept alive by heartbeat renewal ([ADR 0055](/project/adrs/0055-secret-scoping-and-token-liveness/)). A runaway-task backstop; the short per-attempt TTL is what bounds a stolen token. An attempt still running past it fails as a task failure with `credential_ceiling` (subject to its retries) instead of being re-placed as `agent_lost` ([#1461](https://github.com/dexadata/dexaflow/issues/1461)); in Dexaflow Local the reaper also stops its task at the ceiling ([#1511](https://github.com/dexadata/dexaflow/issues/1511)). A non-positive value disables the ceiling. Helm: `auth.maxAttemptCredentialLifetime`. |
| `DEXAFLOW_AUTH_AGENT_TOKEN_TRANSPORT` | `auth.agent_token_transport` | string | `envvar` | Cluster (K8s) | How the in-pod agent obtains its control-plane bearer credential ([ADR 0055](/project/adrs/0055-secret-scoping-and-token-liveness/)): `envvar` (plaintext `DEXAFLOW_AGENT_TOKEN` on the pod spec: today's behavior, byte-identical) or `exchange` (projected ServiceAccount token exchanged once via a control-plane `TokenReview` for a task-scoped JWT: nothing secret on the pod object; requires cluster-scoped `create` on `authentication.k8s.io/tokenreviews`). Operator-scoped. Prerequisite for warm pools. Ignored by the subprocess (Local) executor. See [Agent credential transport](/operate/agent-credential-transport/). Helm: `auth.agentTokenTransport`. |
| `DEXAFLOW_AUTH_SESSION_COOKIE_INSECURE` | `auth.session_cookie_insecure` | bool | `false` | both | Drops the `Secure` attribute from the browser session cookie (`_token`) and the OIDC state cookie. Leave it off. Both login paths set the session cookie server-side, `HttpOnly`, `SameSite=Lax`, `Secure`, so the session token is never readable by a script. There is one reason to turn it on: a deployment served over **plain http to something that is not a loopback address**, where the browser refuses a `Secure` cookie outright and the sign-in page would post valid credentials, get a `200`, and land back on itself with no error anywhere. A loopback deployment (`localhost`, `127.0.0.1`) needs nothing: browsers treat it as trustworthy and accept the cookie over http. It cannot be derived from the request (behind a TLS-terminating ingress the server sees plain http while the browser sees https), so it is a setting, and boot logs a `WARN` while it is on. Operator-scoped. No Helm value on purpose: a chart install terminates TLS at the ingress, where this must stay off. `extraEnv` if a deployment genuinely needs it. **Set this before upgrading a plain-http deployment on a non-loopback name.** The browser refuses a `Secure` cookie there and refuses the `Secure` deletion too, so a new login is discarded and sign-out cannot clear the session the previous build left behind until it expires on its own. |
| `DEXAFLOW_AUTH_SESSION_COOKIE_NAME` | `auth.session_cookie_name` | string | `_token` | both | Name of the browser session cookie. Set it to a name starting with `__Host-` (for example `__Host-dexaflow`) on any deployment that serves several hosts under one parent domain, such as one host per tenant (`<tenant>.example.com`): a browser then accepts the cookie only when it is `Secure`, has `Path=/` and no `Domain`, so a page on a sibling host can no longer plant a session on this one (session fixation). The session cookie is always set that way, so the prefix needs nothing else. Boot fails on a name a browser would not accept, and on a `__Host-` or `__Secure-` name together with `DEXAFLOW_AUTH_SESSION_COOKIE_INSECURE`. Changing the name signs every browser out once: sessions under the old name are no longer read, and that cookie expires on its own. The bundled UI never reads the cookie from a script, so it works under any name. Helm: `auth.sessionCookieName`. |
| `DEXAFLOW_SECRET_KEY` | `secret_key` | string | _(empty)_ | both | Key encrypting connection secrets at rest ([ADR 0019](/project/adrs/0019-secret-encryption-at-rest/)), and Variable values when `DEXAFLOW_VARIABLE_ENCRYPTION=on`. Raw 32 chars, 64-char hex, or base64. Empty disables connection writes. Accepts a **comma-separated list to rotate**: the first entry encrypts and decrypts, later entries only decrypt, and nothing is ever written under them. Same rule as Airflow's `fernet_key`. See [Rotating the encryption key](#rotating-the-encryption-key). |
| `DEXAFLOW_SECRET_KEY_REENCRYPT_ON_BOOT` | `secret_key_reencrypt_on_boot` | bool | `true` | both | Re-encrypt stored connection secrets onto the first `DEXAFLOW_SECRET_KEY` entry at startup ([Rotating the encryption key](#rotating-the-encryption-key)). `dexaflow local` sets it to `false`: Local moves keys only through [`dexaflow local migrate-key`](/reference/cli/dexaflow_local_migrate-key/). |
| `DEXAFLOW_SECRET_CIPHERTEXT_FORMAT` | `secret_ciphertext_format` | string | `v2` | both | The format secrets are written in. `v2` (the default) binds each encrypted connection secret and Variable value to its table, column, tenant and row as AES-GCM additional data, so a value copied to another row or tenant does not decrypt there. `v1` binds nothing, as releases before 0.6.4 wrote. Both are read. With `secret_key_reencrypt_on_boot` the startup sweep rewrites stored values into this format: set `v1` and start once before rolling back below 0.6.4, which cannot read `v2`. |
| `DEXAFLOW_SECRET_KEY_MIGRATION_LOCK` | `secret_key_migration_lock` | bool | `false` | both | Hold the key-migration advisory lock for the server's lifetime: refuse to start while `dexaflow local migrate-key` runs, and exit if the lock's database session is lost. `dexaflow local` sets it to `true`; there is no reason to set it elsewhere. |
| `DEXAFLOW_VARIABLE_ENCRYPTION` | `variable_encryption` | string | `off` | both | How Variable values are stored. `off` writes plaintext, as every earlier release did. `on` encrypts every Variable value with `DEXAFLOW_SECRET_KEY` (AES-256-GCM, the cipher connections use) and encrypts the stored plaintext rows at startup. `decrypt` writes plaintext and turns every encrypted row back into plaintext at startup, the step before rolling back to a release older than 0.5.4. `on` and `decrypt` refuse to start without a usable key. Every mode reads both forms. Config key `variable_encryption`. See [Encrypting Variables](#encrypting-variables). |

<!-- END GENERATED configref -->

### Sign-in from your own Go program

A program that runs the control plane with
[`pkg/server`](/reference/go/pkg-server/) can replace two sign-in seams with
types from [`pkg/authn`](/reference/go/pkg-authn/):

- **`server.WithAuthenticator`** takes password sign-in
  (`POST /api/v2/auth/token`) and checks the request tokens Dexaflow does not
  recognize as its own. The sessions Dexaflow mints itself (SSO, the
  trusted-issuer handoff, renewal), API tokens, CI sessions and agent tokens
  keep working as before. The server authorizes the returned user by its roles
  and permissions and clears `Scoped`, `Scopes` and `DeployAudience`, which
  only Dexaflow grants. Boot logs `auth: authenticator from options`.
- **`server.WithTrustedIssuer`** verifies the handoff described below with an
  issuer of your own, posted from the origins the option lists. The server
  refuses to start without a valid origin, or when `auth.trusted_issuer` is
  configured too. The bearer mode, `deploy_audience` and `host_pattern` need
  the built-in verifier and stay off.

### OIDC / SSO (`auth.oidc.*`)

Read only when `DEXAFLOW_AUTH_PROVIDER=oidc`, which is Cluster-gated (`ui.edition:
cluster`) and fails boot closed unless `issuer`, `client_id`, `redirect_url` **and
the tenant pin (`tenant_claim` + `tenant_claims`)** are all set. The pin is in
that set because every login resolves a tenant from it and an absent or unmapped
claim value fails the login closed, never falling back to `default`, so a
deployment without it boots green and rejects 100% of logins ([#1143](https://github.com/dexadata/dexaflow/issues/1143)).
`tenant_claims` is a map, so it loads only from the YAML config file named by
`DEXAFLOW_CONFIG`; no env var can carry it. A blank name on either side of an
entry in `tenant_claims` or `role_mappings` fails boot: `corp.example:` with
nothing after it is valid YAML that binds to the empty string, and it would deny
every login it governs while looking like a key you had filled in. Verification is keyless (the ID
token is validated against the issuer's public JWKS), so no secret is stored for
the verify path.

Every key in this section has a modeled Helm value under `auth.oidc.*`, off by
default (`auth.oidc.enabled: false`, which renders nothing at all). The chart
sends the scalars and lists as `DEXAFLOW_AUTH_OIDC_*` env vars, the two maps as a
mounted config file, and the client secret through the chart-managed Secret or
`auth.oidc.existingSecret`. It refuses to render an `enabled: true` block that
lacks the tenant pin. See the chart README's SSO section and
`helm/dexaflow/examples/values-oidc-google.yaml`.

<!-- BEGIN GENERATED configref settings auth.oidc. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_AUTH_OIDC_ISSUER` | `auth.oidc.issuer` | string | _(empty)_ | Cluster | The org's single-tenant issuer URL (must be `https://`). Pinned: any ID token whose `iss` differs is rejected. |
| `DEXAFLOW_AUTH_OIDC_CLIENT_ID` | `auth.oidc.client_id` | string | _(empty)_ | Cluster | Registered application (client) id; the expected audience of every ID token. |
| `DEXAFLOW_AUTH_OIDC_CLIENT_SECRET` | `auth.oidc.client_secret` | string | _(empty)_ | Cluster | Used only for the authorization-code exchange. Inject via env; never persist it in a config file, never logged. |
| `DEXAFLOW_AUTH_OIDC_REDIRECT_URL` | `auth.oidc.redirect_url` | string | _(empty)_ | Cluster | This server's callback URL registered with the IdP (`…/api/v2/auth/oidc/callback`). Must be `https://` (http allowed only for loopback hosts). |
| `DEXAFLOW_AUTH_OIDC_SCOPES` | `auth.oidc.scopes` | list | `openid,email,profile` | Cluster | OAuth scopes requested. A list, set as a comma-separated env var. Add the IdP's groups scope when group→role mapping is used. |
| `DEXAFLOW_AUTH_OIDC_GROUPS_CLAIM` | `auth.oidc.groups_claim` | string | `groups` | Cluster | The ID-token claim carrying the user's IdP groups; its values drive `role_mappings`. |
| _(config file only)_ | `auth.oidc.role_mappings` | map | _(empty)_ | Cluster | Maps an IdP group value → an existing Dexaflow role name. **Default-DENY**: an unmapped group grants no role. YAML config file only (a map does not bind from an env var). Helm: `auth.oidc.roleMappings`, rendered into the mounted config file. Reconciliation is IdP-authoritative, so an EMPTY resolved set CLEARS the user's existing grants on every login: configure this or `default_role`. |
| `DEXAFLOW_AUTH_OIDC_DEFAULT_ROLE` | `auth.oidc.default_role` | string | _(empty)_ | Cluster | When an authenticated user resolves to zero mapped roles and this is set, grants this single role (advised: a read-only role such as `viewer`). Empty keeps strict default-deny. Must name an existing DB role for the resolved tenant. |
| `DEXAFLOW_AUTH_OIDC_TENANT_CLAIM` | `auth.oidc.tenant_claim` | string | _(empty)_ | Cluster | **Required with `provider: oidc`** (boot fails otherwise). Which IdP claim identifies the tenant: `tid` (Entra) or `hd` (Google Workspace). Set it to `hd` with exactly one entry in `tenant_claims` and the login redirect also carries Google's `hd` parameter, so the account chooser offers only accounts in that domain. That is a convenience: the pin is still the verified claim on the returned token. |
| _(config file only)_ | `auth.oidc.tenant_claims` | map | _(empty)_ | Cluster | **Required with `provider: oidc`, with at least one entry** (boot fails otherwise). Maps a `tenant_claim` value → a Dexaflow tenant name. A value not present is rejected and the login never falls back to `default`. The claim may be a string or an array of strings (some IdPs emit `aud` as an array); an array naming two accepted tenants is rejected as ambiguous rather than resolved to either, and a claim that is neither shape is rejected with its own audit reason. Config file only (a map does not bind from an env var), read from the path in `DEXAFLOW_CONFIG`. Helm: `auth.oidc.tenantClaim` + `auth.oidc.tenantClaims`, which the chart requires together before it will render an SSO install. **The value must name a tenant that already exists**: the only tenant anything in Dexaflow creates is `default`, from the first migration, so map to `default` unless you created one yourself. The server checks this at boot and warns. |
| `DEXAFLOW_AUTH_OIDC_ALLOWED_EMAIL_DOMAINS` | `auth.oidc.allowed_email_domains` | list | _(empty)_ | Cluster | Login-level allowlist layered on TOP of the `tid`/`hd` tenant pin (not the pin itself). Empty imposes no domain restriction. Non-empty admits a login only when the verified email's domain is in the list. A list, set as a comma-separated env var. |
| `DEXAFLOW_AUTH_OIDC_BREAK_GLASS_EMAILS` | `auth.oidc.break_glass_emails` | list | _(empty)_ | Cluster | Allowlist of local password logins permitted while provider is `oidc`; every other password login is rejected (SSO-only). A list, set as a comma-separated env var. **Empty means an IdP outage or a wrong tenant pin locks everyone out**, including whoever has to fix it; the server warns at boot. It also warns when none of the listed addresses has a **local password account**, which is the worse case: the allowlist admits the address and the credential store then rejects it exactly like a wrong password, so the hatch does not open while you believe it will. A user provisioned through SSO does not count, it has no password. Create the local account before you need it, while an admin session still exists. An entry `tenant/address` admits the address in that tenant only; a bare address admits it in every tenant that holds it, and on a `tenancy.mode: multi` install the server warns at boot about each bare one. |
| `DEXAFLOW_AUTH_OIDC_JIT_PROVISIONING` | `auth.oidc.jit_provisioning` | bool | `false` | Cluster | Create a user row on first OIDC login when none matches; the new row is granted the roles from `role_mappings` (or `default_role`). **Off means no first SSO login can succeed unless `link_by_email` is on**: a login is matched by `(oidc_provider, oidc_subject)` and only JIT or the link write those columns, so every other first login is denied (audited `no_user_jit_off`). The Helm chart therefore defaults `auth.oidc.jitProvisioning` to `true`. An address that another account of the same tenant already holds, compared without case, is not provisioned a second time (audited `email_in_use`) unless `link_by_email` is on. The server logs a WARN at boot when both are off, so the cause is visible before the first login is attempted. |
| `DEXAFLOW_AUTH_OIDC_LINK_BY_EMAIL` | `auth.oidc.link_by_email` | bool | `false` | Cluster | Bind a first SSO login to the account of the tenant that already holds its verified address, compared without case, instead of refusing it as `email_in_use` or provisioning a second one. **Off by default**: with it on, whoever controls an address at the identity provider takes over the Dexaflow account that holds it, so turn it on only for an IdP whose addresses you trust. Only an active account with no SSO identity yet is linked, and never one with administrative permissions or an address in `break_glass_emails`: those stay local (audited `link_refused_privileged` and `link_refused_break_glass`). The link removes the account's local password, so the identity provider becomes its only sign-in, ends the sessions and revokes the API tokens the account had, and the login's role reconciliation replaces the roles it was created with by the mapped ones. Each link is audited as `oidc.link`. With it on, `jit_provisioning` may stay off: create the users beforehand and their first login binds to them. Helm: `auth.oidc.linkByEmail`. |
| `DEXAFLOW_AUTH_OIDC_AUTO_REDIRECT` | `auth.oidc.auto_redirect` | bool | `false` | Cluster | Start the login flow on the sign-in page instead of rendering it, for a deployment where that page is a screen to acknowledge for nothing (an edge proxy already authenticated the session, or SSO is the only way in). **Suppressed on a refused sign-on**, so a denial lands on the page that explains it rather than bouncing back to the IdP forever, and suppressed by `?local=1`, so a break-glass account can always reach the password form without a values edit. Helm: `auth.oidc.autoRedirect`. |
| `DEXAFLOW_AUTH_OIDC_LOGOUT` | `auth.oidc.logout` | string | `idp` | Cluster | What sign-out ends. `idp` (the default) also ends the session at the identity provider through its discovered `end_session_endpoint` (OpenID Connect RP-Initiated Logout), so the sign-in button does not sign the user straight back in. `local` ends only this server's session, for deployments where several applications share the IdP session. An issuer that publishes no `end_session_endpoint` (Google) gets the local sign-out either way, with a WARN at boot, and so does a session that did not come from SSO (a break-glass password login). `auth.external_signout_url`, when set, wins. See ADR 0110. Helm: `auth.oidc.logout`. |
| `DEXAFLOW_AUTH_OIDC_POST_LOGOUT_REDIRECT_URL` | `auth.oidc.post_logout_redirect_url` | string | _(empty)_ | Cluster | Where the identity provider returns the browser after it ended its session (`post_logout_redirect_uri`), typically this server's sign-in page (`https://<host>/api/v2/auth/login?local=1`). It must be registered with the IdP, like `redirect_url`, or the IdP refuses the sign-out. Empty sends none, and the IdP shows its own signed-out page. Helm: `auth.oidc.postLogoutRedirectUrl`. |
| `DEXAFLOW_AUTH_OIDC_CLOCK_SKEW_SECONDS` | `auth.oidc.clock_skew_seconds` | int | `60` | Cluster | Tolerance (seconds) on the ID token's `exp`/`iat`/`nbf` checks to absorb clock differences between the IdP and this server. |

<!-- END GENERATED configref -->

### Identity-Aware Proxy (`auth.iap.*`)

Read only when `DEXAFLOW_AUTH_PROVIDER=iap`, which is Cluster-gated and fails boot
closed unless `audience` is set and exactly one of `tenant` or the
`tenant_claim` + `tenant_claims` pin is. Google Identity-Aware Proxy authenticates
every request at the load balancer and adds `x-goog-iap-jwt-assertion`, a JWT
Google signs with ES256. The server verifies only that signed assertion (issuer,
audience, signature, `exp`, `iat`), never the unsigned
`x-goog-authenticated-user-*` headers, and signs the person in as the user it
names. No client secret is stored. See
[Run on GKE behind Identity-Aware Proxy](/operate/gke-iap/) and [ADR 0120](/project/adrs/0120-sign-in-behind-identity-aware-proxy/).

<!-- BEGIN GENERATED configref settings auth.iap. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_AUTH_IAP_AUDIENCE` | `auth.iap.audience` | string | _(empty)_ | Cluster | **Required with `provider: iap`** (boot fails otherwise). The `aud` Identity-Aware Proxy signs for this deployment's backend service, `/projects/PROJECT_NUMBER/global/backendServices/SERVICE_ID` (shown by `gcloud compute backend-services describe`). An assertion signed for any other backend is refused, so a token issued for another application behind IAP in the same project cannot sign in here. Helm: `auth.iap.audience`. |
| `DEXAFLOW_AUTH_IAP_JWKS_URL` | `auth.iap.jwks_url` | string | _(empty)_ | Cluster | Where the assertion's signing keys are fetched. Empty is Google's published key set, `https://www.gstatic.com/iap/verify/public_key-jwk`. Must be `https`. Only ES256 keys are accepted. |
| `DEXAFLOW_AUTH_IAP_TENANT` | `auth.iap.tenant` | string | _(empty)_ | Cluster | The tenant every person IAP admits signs in to, so IAM on the backend service alone decides who gets in. Set exactly one of this or the `tenant_claim` pin. It is the setting for Google accounts outside a Workspace domain (Gmail), whose assertion carries no `hd` claim. Must name a tenant that exists. |
| `DEXAFLOW_AUTH_IAP_TENANT_CLAIM` | `auth.iap.tenant_claim` | string | _(empty)_ | Cluster | The assertion claim pinned against `tenant_claims` when `tenant` is empty: `hd`, the Google Workspace domain. A missing or unmapped value is refused and never falls back to `default`. |
| _(config file only)_ | `auth.iap.tenant_claims` | map | _(empty)_ | Cluster | Maps a `tenant_claim` value (a Workspace domain) to a tenant name. Required with `tenant_claim`, with at least one entry. Config file only (a map does not bind from an env var). Helm: `auth.iap.tenantClaims`. |
| `DEXAFLOW_AUTH_IAP_ALLOWED_EMAIL_DOMAINS` | `auth.iap.allowed_email_domains` | list | _(empty)_ | Cluster | When not empty, only an assertion whose email is in one of these domains signs in, on top of the tenant decision. A list, set as a comma-separated env var. |
| `DEXAFLOW_AUTH_IAP_DEFAULT_ROLE` | `auth.iap.default_role` | string | _(empty)_ | Cluster | The role a person gets when the user is created at the first sign-in. The assertion carries no groups, so this is the only role sign-in grants; an administrator assigns others, and later sign-ins leave a user's roles as they are. Empty grants none, and the server warns at boot. Must name an existing role of the resolved tenant. |
| `DEXAFLOW_AUTH_IAP_BREAK_GLASS_EMAILS` | `auth.iap.break_glass_emails` | list | _(empty)_ | Cluster | Local password logins that stay on while provider is `iap`; every other password login is refused. **Empty means an IAP or Google outage, or a wrong audience, locks everyone out**; the server warns at boot. A break-glass account never signs in through IAP, and with `require_assertion` its session in tenant `default` is accepted without an assertion, so it still works when IAP is what is broken. A list, set as a comma-separated env var. An entry `tenant/address` admits the address in that tenant only, and its session there needs no assertion either. |
| `DEXAFLOW_AUTH_IAP_JIT_PROVISIONING` | `auth.iap.jit_provisioning` | bool | `true` | Cluster | Create the user on the first visit. The user is keyed like a Google OIDC sign-in (`https://accounts.google.com` plus the Google account id), so a deployment that moves from `provider: oidc` with Google keeps the same users. Only Google accounts sign in. Off refuses every person without a user row (audited `no_user_jit_off`). |
| `DEXAFLOW_AUTH_IAP_CLOCK_SKEW_SECONDS` | `auth.iap.clock_skew_seconds` | int | `30` | Cluster | Tolerance (seconds, up to 300) on the assertion's `exp` and `iat`. 0 means the default, 30. |
| `DEXAFLOW_AUTH_IAP_REQUIRE_ASSERTION` | `auth.iap.require_assertion` | bool | `true` | Cluster | Refuse every authenticated request that does not carry a valid assertion, except a break-glass account's session, and refuse a session token (cookie or bearer) whose user is not the person the assertion names (a cookie is then cleared). Token renewal needs a request that came through IAP. It closes the paths that reach the server without passing through IAP (a port-forward, a Service exposed by mistake) and ends a session within a request once IAP stops admitting its owner. An API token or CI session needs a valid assertion but not the same person, so CI can call through IAP as a service account. The operator service API (`/api/v2/service/`, `auth.service_token`) is outside it. Leave it on; the server warns at boot when it is off. |

<!-- END GENERATED configref -->

{{% alert title="Set `default_role`, not only `role_mappings`" color="warning" %}}
Roles are IdP-authoritative: each login resolves a role set and the user's grants
are reconciled to **exactly** that set, so a login that resolves to zero roles
**clears every grant the user already had**. That happens in two configurations,
and the server logs a WARN at boot for both:

- **neither key set** - every login resolves to zero roles;
- **`role_mappings` set, `default_role` empty** - a login whose group claim
  matches no entry resolves to zero roles. Google Workspace emits no `groups`
  claim at all unless Directory API group sync is configured, so on that IdP
  every login takes this path.

Setting `default_role` to a read-only role such as `viewer` gives resolution a
floor and makes the clear impossible. It is not free: that role is granted to
every login the tenant pin admits, so on an IdP that does emit the groups claim,
`role_mappings` alone is the stricter posture and the WARN is one to dismiss
deliberately rather than configure away.
{{% /alert %}}

{{% alert title="`client_secret` is required by every confidential client" color="warning" %}}
`client_secret` is optional at boot because a public client (PKCE only, no
secret) is a valid registration. It is not optional for Google Workspace or
Entra, which always register a server-side application as confidential, nor for
Okta or Keycloak unless the client is explicitly public. Without it the
authorization-code exchange is rejected with `invalid_client`, and the callback
answers the same generic 403 it answers for every other failure. The server logs
a WARN at boot when the secret is empty.
{{% /alert %}}

### Bootstrap admin (`bootstrap.*`)

The admin user the server creates in tenant `default` at boot, or reconciles
when a password hash is set. Nothing happens while both credentials are
empty. The credentials are never logged.

<!-- BEGIN GENERATED configref settings bootstrap. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_BOOTSTRAP_EMAIL` | `bootstrap.email` | string | _(empty)_, means `admin@dexaflow.local` | both | Email of the admin user created at boot from `DEXAFLOW_BOOTSTRAP_PASSWORD` or `DEXAFLOW_BOOTSTRAP_PASSWORD_HASH`, in tenant `default`. Left empty, an install whose admin is the pre-rename `admin@leoflow.local` keeps that address. With a credential set, boot fails on an address with a space or a control character. |
| `DEXAFLOW_BOOTSTRAP_PASSWORD` | `bootstrap.password` | string | _(empty)_ | both | Plaintext password of the bootstrap admin, used when `DEXAFLOW_BOOTSTRAP_PASSWORD_HASH` is empty. Unset, no admin is created. Like the hash it reconciles on every boot: an existing admin with that email gets this password and the admin role. A changed password ends the admin's existing sessions; the same password ends nothing. Prefer the hash. Boot fails on a password longer than the 72 bytes bcrypt accepts, and warns on one shorter than the eight characters the users API requires. Never logged. Helm: `bootstrap.password` or `bootstrap.existingSecret`. |
| `DEXAFLOW_BOOTSTRAP_PASSWORD_HASH` | `bootstrap.password_hash` | string | _(empty)_ | both | Bcrypt hash of the bootstrap admin's password, so the plaintext never reaches the server. Takes precedence over `DEXAFLOW_BOOTSTRAP_PASSWORD` and reconciles: an existing admin with that email gets this password on every boot, and a different hash ends the admin's existing sessions. Boot fails on a value that is not a bcrypt hash. Never logged. `dexaflow local` sets it from its config file. |

<!-- END GENERATED configref -->

### Agent channel (`agent.*`)

<!-- BEGIN GENERATED configref settings agent. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_AGENT_ALLOW_INSECURE_SECRETS` | `agent.allow_insecure_secrets` | bool | `false` | dev-only | `true` lets the server deliver secrets to agents over a plaintext gRPC channel. Dev only: `dexaflow local` sets it for its loopback agents, and the cluster edition refuses to boot with it. As in earlier releases, only the exact value `true` turns it on: any other value from the environment (`1`, `TRUE`, `yes`) reads as `false`, with a warning at boot. No Helm value on purpose. |

<!-- END GENERATED configref -->

### DAG registration

<!-- BEGIN GENERATED configref settings dags_are_paused_at_creation dag_clear_keeps_schedule deploy.require_digest -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_DEPLOY_REQUIRE_DIGEST` | `deploy.require_digest` | string | `off` | both | What the control plane does with an image that is not pinned by a full sha256 digest (`<repository>@sha256:<64 hex>`), when a version is registered and when one is made current again (`dexaflow rollback`). `off` accepts any image, as before. `warn` accepts it with a warning in the answer (printed by `dexaflow push`, `dexaflow deploy` and `dexaflow rollback`), logs it, counts it in `dexaflow_unpinned_image_total{stage,outcome="warned"}` and records `require_digest` and `image_pinned` in the `dag.version.register` or `dag.version.set_current` audit entry. `enforce` refuses it with a 400 that names this setting and the way out, counted with `outcome="refused"`. The dry run of a register gives the same answer and records nothing. `dexaflow deploy`, and `dexaflow compile --build --push` followed by `dexaflow push`, register the image by digest (#1703); a CLI from before that registers a tag on the second path, so start with `warn` to find those pipelines. Any other value fails boot; in a config file a YAML `false` means `off`. Config key `deploy.require_digest`. Helm: `deploy.requireDigest`. See [Require images pinned by digest](/operate/cicd-deploy/workflows/#require-images-pinned-by-digest). |
| `DEXAFLOW_DAGS_ARE_PAUSED_AT_CREATION` | `dags_are_paused_at_creation` | bool | `true` | both | Start a DAG paused when it is registered for the first time, so its schedule creates no run until someone unpauses it. Airflow's setting of the same name. A DAG's own `is_paused_upon_creation` wins over it. Applies only on creation: a redeploy never pauses or unpauses an existing DAG. `false` registers new DAGs active, as releases before 0.5.4 did. `dexaflow local` sets it to `false`. Config key `dags_are_paused_at_creation`. Helm: set the chart value `config.dagsArePausedAtCreation` (not `extraEnv`); the chart always renders this variable. A DAG deleted and deployed again comes back paused. See [New DAGs start paused](/concepts/core-concepts/#new-dags-start-paused). |
| `DEXAFLOW_DAG_CLEAR_KEEPS_SCHEDULE` | `dag_clear_keeps_schedule` | bool | `false` | both | Keep a DAG's place in its schedule when its history is cleared (the UI's **Clear Dag history**, `dexaflow dags delete`, `DELETE /api/v2/dags/{dag_id}`): the scheduler continues after the newest cleared run. `false`, the default, starts the schedule over, as Airflow does: the latest slot runs again, with `catchup` the whole history from `start_date`, and an `@once` DAG runs again. A request's `reset_schedule` (`--keep-schedule`, `--reset-schedule`) wins over it. A deregister always starts over. See [Removing a DAG](/author-dags/examples/#removing-a-dag-clear-vs-deregister). |

<!-- END GENERATED configref -->

### Cluster deploy defaults (`deploy.defaults.*`)

What `dexaflow deploy` uses on this cluster for whatever the project, its
workspace, its target and the person's CLI config leave unset. The server
serves them on `GET /api/v2/deployDefaults`; unset, it advertises nothing and
every deploy resolves as before. They are not secrets: never put registry
credentials here. The task service account and the warm pools are the
server's own settings, advertised when their switch is on. The server refuses to start with a value no deploy could use.
See [Cluster deploy defaults](/operate/workspaces-and-targets/#cluster-deploy-defaults).

<!-- BEGIN GENERATED configref settings deploy.defaults. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_DEPLOY_DEFAULTS_REGISTRY` | `deploy.defaults.registry` | string | _(empty)_ | Cluster | Image prefix a deploy pushes to, such as `ghcr.io/acme`: a host, an optional port and a path, lowercase, with no scheme, credentials, tag or trailing `/`. The image name defaults to the `dag_id`. Helm: `deploy.defaults.registry`. |
| `DEXAFLOW_DEPLOY_DEFAULTS_PLATFORMS` | `deploy.defaults.platforms` | list | _(empty)_ | Cluster | Platforms a deploy builds for, comma separated (`linux/amd64,linux/arm64`), each `os/arch` or `os/arch/variant`. Unset, the built-in `linux/amd64` applies. Helm: `deploy.defaults.platforms` (a list). |
| `DEXAFLOW_DEPLOY_DEFAULTS_BASE_IMAGE` | `deploy.defaults.base_image` | string | _(empty)_ | Cluster | Base image of the generated Dockerfile for projects that set no `base_image`. Helm: `deploy.defaults.baseImage`. |
| `DEXAFLOW_DEPLOY_DEFAULTS_SOURCE_MODE` | `deploy.defaults.source_mode` | bool | `false` | Cluster | Advertise the source mode runtime image (`execution.source_mode.image`) as `source_mode_image`, so a deploy that names no runtime image of its own registers the DAG's `dag.py` on it with no build or push, and refuses a DAG that needs a build. The server serves its own runtime image, so nothing is copied by hand. Requires `execution.source_mode.enabled`; the server refuses to start otherwise. There is no `deploy.defaults.source_mode_image` key: the server refuses to start when one is set (in the file or as `DEXAFLOW_DEPLOY_DEFAULTS_SOURCE_MODE_IMAGE`). Helm: `deploy.defaults.sourceMode`. See [Deploying in source mode](/operate/source-mode/#deploying-in-source-mode). |
| `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_PROJECT` | `deploy.defaults.remote_builder.cloud_build.project` | string | _(empty)_ | Cluster | Google Cloud project of the remote builder (Cloud Build, ADR 0083) a deploy uses for builds no daemonless path covers, when the project's `build.remote_builder`, its target and its workspace name none. Required when any other `remote_builder` value is set. Served as `remote_builder.cloud_build`. Helm: `deploy.defaults.remoteBuilder.cloudBuild.project`. See [Builders](/operate/builders/). |
| `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_REGION` | `deploy.defaults.remote_builder.cloud_build.region` | string | _(empty)_ | Cluster | Cloud Build region of that remote builder, such as `us-central1`; required with a worker pool. Helm: `deploy.defaults.remoteBuilder.cloudBuild.region`. |
| `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_WORKER_POOL` | `deploy.defaults.remote_builder.cloud_build.worker_pool` | string | _(empty)_ | Cluster | Private pool of that remote builder, `projects/<project>/locations/<region>/workerPools/<name>`, in its region. Helm: `deploy.defaults.remoteBuilder.cloudBuild.workerPool`. |
| `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_SERVICE_ACCOUNT` | `deploy.defaults.remote_builder.cloud_build.service_account` | string | _(empty)_ | Cluster | Account the remote build runs as, `projects/<project>/serviceAccounts/<email>`. Helm: `deploy.defaults.remoteBuilder.cloudBuild.serviceAccount`. |
| `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_BUILDKIT_NAMESPACE` | `deploy.defaults.remote_builder.buildkit.namespace` | string | _(empty)_ | Cluster | Namespace of the in-cluster builder (rootless BuildKit, #1883) a deploy uses for builds no daemonless path covers, when the project's `build.remote_builder`, its target and its workspace name none. The person deploying needs `buildctl` and `kubectl`, and the builder Role through `builder.subjects`; one who has not is passed over for the local daemon. Required when `pod_selector` is set; refused with any `cloud_build` value. Served as `remote_builder.buildkit`. The chart sets it to `builder.namespace` when `builder.enabled` and `builder.advertise` are on. See [Builders](/operate/builders/#building-on-the-in-cluster-builder). |
| `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_BUILDKIT_POD_SELECTOR` | `deploy.defaults.remote_builder.buildkit.pod_selector` | string | _(empty)_ | Cluster | Label selector of the builder pod, `key=value` pairs separated by commas; `app.kubernetes.io/component=builder` when unset. The chart sets it to the builder's instance and component labels. |
| `DEXAFLOW_DEPLOY_DEFAULTS_TASK_SERVICE_ACCOUNT` | `deploy.defaults.task_service_account` | bool | `false` | Cluster | Advertise `executor.task_service_account` as `task_service_account`, so a deploy says which ServiceAccount its tasks run as when they set no `execution.service_account`. The deploy only reports it: nothing is written into `dag.json`. Requires `executor.task_service_account`; the server refuses to start otherwise. Helm: `deploy.defaults.taskServiceAccount`. |
| `DEXAFLOW_DEPLOY_DEFAULTS_WARM_POOLS` | `deploy.defaults.warm_pools` | bool | `false` | Cluster | Advertise `execution.warm_pools_enabled`, `execution.min_idle_workers` and `execution.max_pool_size` as `warm_pools`, so a deploy says whether warm pools are on and how many idle workers its DAG gets: its own `min_idle_workers`, else the cluster's, capped at the pool size. The deploy only reports it. Helm: `deploy.defaults.warmPools`. |

<!-- END GENERATED configref -->

### Scheduler (`scheduler.*`)

<!-- BEGIN GENERATED configref settings scheduler. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_SCHEDULER_LOOP_INTERVAL_MS` | `scheduler.loop_interval_ms` | int | `1000` | both | Scheduler tick interval, in milliseconds. |
| `DEXAFLOW_SCHEDULER_ENABLED` | `scheduler.enabled` | bool | `true` | both | Whether this process runs the scheduler loop. |
| `DEXAFLOW_SCHEDULER_EAGER_PROMOTION` | `scheduler.eager_promotion` | bool | `false` | both | Dispatches downstream tasks sooner after their upstreams settle. Within one tick, a task that becomes ready is queued at once instead of on the next tick, and skips or upstream failures cascade down the DAG (bounded passes per run, the rest continues next tick). A task's final state report also triggers an early tick on the replica that receives it, started at least 100 ms, and at least twice the previous tick's duration, after the previous tick began; the loop interval stays the upper bound. `dexaflow_scheduler_woken_ticks_total` (also exported as `leoflow_scheduler_woken_ticks_total`) counts those early ticks. Max active tasks and pool limits apply across the extra passes. Off by default. |
| `DEXAFLOW_SCHEDULER_LEASE_FENCING` | `scheduler.lease_fencing` | bool | `false` | Cluster | Fences the scheduler leader's writes by its lease term ([ADR 0106](/project/adrs/0106-leader-writes-fenced-by-a-lease-term/), [#2329](https://github.com/dexadata/dexaflow/issues/2329)). Every acquisition of leadership takes a new term; with this on, the scheduler's writers run on a dedicated pool (`database.scheduler_max_conns`, or 8 connections when unset) whose sessions carry that term, a new leader ends the sessions of older terms, and the database refuses a write to runs or task instances from a session of an older term, so a deposed leader cannot change them after a failover. Off by default; the chart's `cluster` profile turns it on. Helm: `config.scheduler.leaseFencing`. |
| `DEXAFLOW_SCHEDULER_INCREMENTAL_TICK` | `scheduler.incremental_tick` | string | `off` | Cluster | The scheduler tick of [ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/): `off` reads every active run each tick, as before; `shadow` and `on` are to keep the leader's view of active runs between ticks and read only the runs a change feed or a due timer names, `shadow` comparing that with the full tick and applying the full tick's decisions. Any value but `off` requires `scheduler.lease_fencing`, and boot fails without it. In `shadow` the leader reads through the feed and its view next to the full read, counts every run the two plan differently in `dexaflow_scheduler_shadow_drift_total`, and applies the full tick's decisions; turn `on` only after shadow has run with that counter at zero. In `on` the leader plans from its view and the feed, with a full resync every `scheduler.resync_interval`. A leader that finds the database failed over or the feed not yet readable runs the full tick. |
| `DEXAFLOW_SCHEDULER_RESYNC_INTERVAL` | `scheduler.resync_interval` | duration | `60s` | Cluster | How often a leader in `scheduler.incremental_tick: on` re-reads every active run and compares it with its kept view ([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)). A difference on a run the change feed did not name is drift: it is logged, counted in `dexaflow_scheduler_resync_drift_total` by field, and the fresh value replaces the kept one, so drift lasts at most one interval. `0` reads as the default; a negative value or one under `1s` fails boot. `shadow` re-reads every run each tick and `off` keeps no view, so neither uses it. |
| `DEXAFLOW_SCHEDULER_MAX_RUNS_PER_TENANT_PER_TICK` | `scheduler.max_runs_per_tenant_per_tick` | int | `0` | both | Most active runs of one tenant the scheduler advances in one tick. A tenant with thousands of active runs otherwise has all of them planned, written and dispatched every tick before the other tenants' runs; with a cap its runs are taken in turns across ticks, each reached within `runs / cap` ticks, and the other tenants are advanced every tick. A run whose tasks have all finished is advanced anyway, so it ends on time. The tick still reads every active run, so the cap bounds the work done per tick, not the read. `0` means no cap; negative fails boot. With a cap, `dexaflow_scheduler_tenant_plan_seconds_total` shows the tick time each tenant takes. |
| `DEXAFLOW_SCHEDULER_DISPATCH_BUFFER_SIZE` | `scheduler.dispatch.buffer_size` | int | `0` | both | Depth of the queued-dispatches channel ([ADR 0031](/project/adrs/0031-scheduler-architecture/), #127). `0` keeps dispatch synchronous with the tick (right for Dexaflow Local); `>0` enables the worker pool (right for Cluster, where K8s API calls add latency): the tick only enqueues, and a full buffer leaves the task scheduled for the next tick. The task is recorded `queued` when the buffer accepts it, so time in the buffer counts toward the 3 minute dispatch-lost threshold: a request that waited more than half of it (90 s) is not dispatched, and its task is offered again on a later tick with no dispatch attempt charged and a fresh `queued_at`. Size the buffer to what the Kubernetes client creates in well under 90 s (`executor.kube_client.qps`, shared with maintenance unless `executor.kube_client.maintenance_qps` is set): at the default QPS of 5, 512 requests take over 100 s. Recommended for a busy cluster: `512` with 16 workers, with the client QPS raised to match (for example `50`). Helm: `config.scheduler.dispatch.bufferSize`. |
| `DEXAFLOW_SCHEDULER_DISPATCH_WORKERS` | `scheduler.dispatch.workers` | int | `0` | both | Goroutines draining the dispatch queue. Ignored when buffer size ≤ 0; otherwise floored to 1. Helm: `config.scheduler.dispatch.workers`. |
| `DEXAFLOW_SCHEDULER_DISPATCH_TICK_BUDGET` | `scheduler.dispatch.tick_budget` | duration | `5s` | both | Wall time one scheduler tick may spend dispatching. Once it is spent the tick stops dispatching: the remaining ready tasks stay `scheduled` with no dispatch attempt charged, and the next tick starts at the run after the one that was cut, so one wide fan-out (for example under the Kubernetes client limit of `EXECUTOR_KUBE_CLIENT_QPS`) cannot hold every other run of every tenant for minutes. Due cron runs are created before the tick dispatches. `0s` dispatches every ready task in the tick however long it takes (the behavior before 0.5.4); negative fails boot. |
| `DEXAFLOW_SCHEDULER_DISPATCH_MAX_PER_TENANT_PER_TICK` | `scheduler.dispatch.max_per_tenant_per_tick` | int | `0` | both | Most tasks one tenant may dispatch in one tick, so a tenant with a wide fan-out or many runs leaves dispatch room for the others; the rest wait for the next tick with no attempt charged. `0` means no cap; negative fails boot. |
| `DEXAFLOW_SCHEDULER_ALERTS_BLOCK_PRIVATE_DESTINATIONS` | `scheduler.alerts.block_private_destinations` | bool | `false` | both | Refuse on-failure alert requests to loopback, private, link-local (including the `169.254.169.254` metadata address), shared, unspecified, multicast and broadcast addresses. See [Alert destinations](#alert-destinations). |
| `DEXAFLOW_SCHEDULER_ALERTS_ALLOWED_CIDRS` | `scheduler.alerts.allowed_cidrs` | list | _(empty)_ | both | CIDRs or single addresses exempted from that block (`scheduler.alerts.allowed_cidrs`, a list; comma-separated via the env var). Applied only while the block is on, but validated at startup either way: an invalid entry fails startup. |
| `DEXAFLOW_SCHEDULER_POOLS_ENABLED` | `scheduler.pools.enabled` | bool | _(empty)_, which follows the edition: on for `cluster`, off otherwise | both | Turns named pools on ([ADR 0053](/project/adrs/0053-admission-and-placement/)): the cross-DAG slot gate of the scheduler tick and the pools API behind the Pools screen. Unset, it follows `ui.edition`, so an install that does not set it behaves as before the key existed. Set it to `false` to run the cluster edition without pools, or to `true` to use pools on another edition. With pools off, `server.pools_read_only` and `scheduler.pool_starvation_threshold` have no effect. See [Pools](/operate/pools/). |
| `DEXAFLOW_SCHEDULER_POOL_STARVATION_THRESHOLD` | `scheduler.pool_starvation_threshold` | duration | `60s` | Cluster | How long a scheduled task of more than one slot that does not fit its pool (its dispatch backoff elapsed, its DAG under `max_active_tasks`) waits before the pool is reserved for it ([ADR 0066](/project/adrs/0066-weighted-pool-slots-and-resource-unit/)). While reserved the pool admits no other task, so tasks of fewer slots cannot keep a larger one out forever; the oldest waiter wins, one per pool; a task of size 1 never reserves, so an install that sets no `size` admits exactly as before; a tick in which something other than the pool holds the waiter keeps its waiting time; and a task larger than its whole pool is never reserved for (it is logged once instead). The state lives in the leader's memory. `0s` disables it; negative fails boot. Helm: `config.scheduler.poolStarvationThreshold`. |

<!-- END GENERATED configref -->

### Executor (`executor.*`)

These settings belong to the executor layer: where a task's pod runs and how
it is built (namespace, ServiceAccount, resources, placement, the Kubernetes
client). None of them changes the runtime that executes the task inside the
pod or the task kind; see
[Executor, runtime and task kind](/concepts/core-concepts/#executor-runtime-and-task-kind).

<!-- BEGIN GENERATED configref settings executor. !executor.defaults. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_EXECUTOR_HTTP_USER_AGENT` | `executor.http.user_agent` | string | `dexaflow/dev`, where `dev` is the server's version | both | Default `User-Agent` header for HTTP requests a task image may make on the platform's behalf. |
| _(config file only)_ | `executor.policy` | object | _(empty)_ | Cluster | **Pod fields forced on every task pod**, whatever the DAG or an [admission hook](/operate/admission-hooks/) set ([ADR 0063](/project/adrs/0063-executor-policy/)): `force.runtime_class_name` and `force.service_account` replace the task's value, `force.node_selector` is merged over the task's (the policy's keys win) and `force.tolerations` are appended. Read only from a YAML or JSON config file, because node label keys carry dots; a policy in a file of another format, an unknown key or an invalid value fails boot, and so does a policy together with `execution.warm_pools_enabled`. A forced service account must be in `execution_allowlist.service_accounts` when that list is set. Ignored by Local. What a DAG may set at all is the execution allowlist below. See [Forcing pod fields](/operate/placement-allowlist/#forcing-pod-fields). |
| `DEXAFLOW_EXECUTOR_TASK_NAMESPACE` | `executor.task_namespace` | string | `dexaflow` | Cluster | Kubernetes namespace the server creates task pods and per-run staging PVCs in. MUST match the namespace the Helm chart grants the executor Role in (chart `taskNamespace`); a mismatch 403s every dispatch (#480). The Helm chart always sets it (to the release namespace by default, #1682), so the `dexaflow` default (`leoflow` before 0.6.0, #2155) applies only to installs that do not use the chart. |
| `DEXAFLOW_EXECUTOR_TYPE` | `executor.type` | string | `kubernetes` | both | Pod-path executor: `kubernetes` (default, pod-per-task) or `subprocess` (dev only, runs the agent on the host without isolation; `dexaflow local` sets it). With `kubernetes`, a scheduler that finds no in-cluster config or kubeconfig refuses to start. |
| `DEXAFLOW_EXECUTOR_AGENT_PATH` | `executor.agent_path` | string | `dexaflow-agent` | dev-only | The agent binary the subprocess executor runs. Left at the default on a host that has `leoflow-agent` on `PATH` and no `dexaflow-agent`, the server runs `leoflow-agent` and logs a warning (#2155). |
| `DEXAFLOW_EXECUTOR_SUBPROCESS_WORKDIR` | `executor.subprocess_workdir` | string | _(empty)_ | dev-only | Working directory the subprocess executor runs the agent in (so it can import the project's `dag.py`). Empty keeps the server's working directory. |
| `DEXAFLOW_EXECUTOR_AGENT_CONTROL_PLANE_ADDR` | `executor.agent_control_plane_addr` | string | _(empty)_, uses `server.grpc_addr` | both | gRPC address task pods dial back to. In a local k3d/kind cluster set it to a host-reachable address such as `host.k3d.internal:9091`. |
| `DEXAFLOW_EXECUTOR_AGENT_TLS_CA_CONFIGMAP` | `executor.agent_tls_ca_configmap` | string | _(empty)_ | Cluster | Names a ConfigMap (key `ca.crt`) mounted into task pods so the agent verifies the control plane's gRPC TLS cert (#58). Empty = agents use the insecure channel (dev). |
| `DEXAFLOW_EXECUTOR_TASK_SERVICE_ACCOUNT` | `executor.task_service_account` | string | _(empty)_ | Cluster | ServiceAccount task pods run as when a DAG does not set `execution.service_account`. The Helm chart wires this from `taskServiceAccount.name` when `taskServiceAccount.create: true`, so creating the task SA is enough for keyless secret access: no per-DAG opt-in. An explicit per-task `execution.service_account` still wins; empty leaves pods on the namespace default SA. |
| `DEXAFLOW_EXECUTOR_TASK_SECRET_NAME` | `executor.task_secret_name` | string | _(empty)_ | Cluster | Names a Kubernetes Secret mounted read-only into every task pod, so a task can read a cluster-stored credential (e.g. a GCP SA key) referenced by a connection's `key_path` ([ADR 0035](/project/adrs/0035-cloud-connector-auth-keyless-first/)). Empty = no secret mounted. |
| `DEXAFLOW_EXECUTOR_TASK_SECRET_MOUNT_PATH` | `executor.task_secret_mount_path` | string | `/etc/dexaflow/secrets` | Cluster | Where `DEXAFLOW_EXECUTOR_TASK_SECRET_NAME` is mounted in the task pod. At the default, the Secret is also mounted at `/etc/leoflow/secrets`, the default before 0.6.0, so a DAG that reads that path keeps working (#2155). |
| `DEXAFLOW_EXECUTOR_COLLECT_SETTLED_RUN_PODS` | `executor.collect_settled_run_pods` | bool | `true` | Cluster | Collect a settled run's finished task pods as soon as the reconciler has recorded every outcome, in one `DeleteCollection` by the run's and tenant's labels limited to finished phases and served from the apiserver's watch cache, instead of one delete per pod after the 10 minute grace period. A run is settled when it is `success` or `failed` and none of its task instances is outside `success`, `failed`, `skipped` and `upstream_failed`; a sweep collects at most 50 runs. On by default ([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)), so a failed pod of a settled run is deleted on the next sweep; its logs and outcome stay in Dexaflow. `false` keeps finished pods inspectable with `kubectl` for the grace period. Needs the `deletecollection` verb on pods, which the chart's executor Role grants while `executor.collectSettledRunPods` is on; without it the server falls back to per-pod deletes, which count against the sweep's budget (`executor.pod_gc_share`). Helm: `executor.collectSettledRunPods`. |
| `DEXAFLOW_EXECUTOR_POD_GC_SHARE` | `executor.pod_gc_share` | float | `0.6` | Cluster | Share of the maintenance client's token bucket that the reconciler's finished pod deletes may spend in one 30 second sweep ([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)): the budget is this share times the bucket's QPS times 30, which is 1800 deletes at the default 100 QPS and 90 on a client shared with dispatch at 5 QPS. The age based deletes go oldest first and the per-pod deletes of the settled-run fallback count too; what is left waits for the next sweep, and `dexaflow_executor_finished_pods` shows the backlog. At most `1`; `0` takes the default. |
| `DEXAFLOW_EXECUTOR_POD_GC_WORKERS` | `executor.pod_gc_workers` | int | `4` | Cluster | Workers that make the age based finished pod deletes of one sweep concurrently. `0` takes the default. |
| `DEXAFLOW_EXECUTOR_POD_EVENT_SETTLE` | `executor.pod_event_settle` | bool | `true` | Cluster | Settle a task pod that failed (an `OOMKilled` container, an eviction, a pod the cluster stopped) as soon as the leader's pod watch sees it, instead of at the pod reconciler's next 30 second sweep. It reads the watch's cache, so it adds no request to the Kubernetes API, and the sweep keeps running as the resync. `false` leaves failed pods to the sweep, as before 0.6.0. |
| `DEXAFLOW_EXECUTOR_PENDING_TIMEOUT_SECONDS` | `executor.pending_timeout_seconds` | int | `0` | Cluster | Seconds a task pod may stay unschedulable (`PodScheduled=False`, reason `Unschedulable`: a `node_selector` no node matches, a missing toleration, a request larger than any node, a volume that never binds) before the reconciler deletes it and fails the task with `unschedulable:` and the scheduler's message, a task failure under its retries ([#1609](https://github.com/dexadata/dexaflow/issues/1609)). Counted from when the pod became unschedulable, so leave room for a cluster autoscaler to add a node, and no earlier than when the leader first saw the pod unschedulable, so time behind scheduling gates (Kueue) is not counted and a leader change or restart may start it over. It applies under the `exchange` agent credential transport: under `envvar` the `start_expired` bound re-places a Pending pod after 8 minutes first. `0` (the default) leaves such a pod waiting, holding its pool slot. Helm: `executor.pendingTimeoutSeconds`, which the `cluster` profile sets to `900`. |
| `DEXAFLOW_EXECUTOR_KUBE_CLIENT_QPS` | `executor.kube_client.qps` | float | `5` | Cluster | Client-side request rate (queries per second) of the Kubernetes client that creates task pods. The agent token exchange builds its own client with the same limits. `5` is client-go's default; a 1,000-task fan out at 5 QPS takes over three minutes just to create pods, so a large deployment raises it (for example `50`). Non-positive falls back to `5`. Helm: `executor.kubeClient.qps`. |
| `DEXAFLOW_EXECUTOR_KUBE_CLIENT_BURST` | `executor.kube_client.burst` | int | `10` | Cluster | Burst of the same client's token bucket. Non-positive falls back to `10`. Helm: `executor.kubeClient.burst`. |
| `DEXAFLOW_EXECUTOR_KUBE_CLIENT_MAINTENANCE_QPS` | `executor.kube_client.maintenance_qps` | float | `100` | Cluster | When above `0`, the default, maintenance work (pod informer, reconciler, reapers, staging GC, warm pool reconciler) gets its own Kubernetes client and rate limiter at this QPS, so a maintenance burst, such as the sweep's finished pod deletes, cannot starve pod creation ([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)). `0` keeps maintenance on the dispatch client, one shared budget, and the server warns at start that the finished pod deletes then come out of dispatch's tokens. Helm: `executor.kubeClient.maintenanceQps`. |
| `DEXAFLOW_EXECUTOR_KUBE_CLIENT_MAINTENANCE_BURST` | `executor.kube_client.maintenance_burst` | int | `200` | Cluster | Burst of the separate maintenance client. Ignored while `KUBE_CLIENT_MAINTENANCE_QPS` is `0`; non-positive falls back to `10`. Helm: `executor.kubeClient.maintenanceBurst`. |
| `DEXAFLOW_EXECUTOR_KUBE_CLIENT_EXCHANGE_QPS` | `executor.kube_client.exchange_qps` | float | `0` | Cluster | Request rate of the agent token exchange's own Kubernetes client, which makes one TokenReview per pod bootstrap under `auth.agent_token_transport=exchange` (the pod itself is read from the pod informers when they hold it). When above `0` it replaces the dispatch limits for that client, so a mass restart of warm workers bootstraps at its own pace without touching pod creation's budget. `0` (default) gives it the dispatch client's QPS and burst. Helm: `executor.kubeClient.exchangeQps`. |
| `DEXAFLOW_EXECUTOR_KUBE_CLIENT_EXCHANGE_BURST` | `executor.kube_client.exchange_burst` | int | `0` | Cluster | Burst of the token exchange's client. Ignored while `KUBE_CLIENT_EXCHANGE_QPS` is `0`; non-positive takes the dispatch client's burst. Helm: `executor.kubeClient.exchangeBurst`. |
| `DEXAFLOW_EXECUTOR_UNIT_CPU` | `executor.unit.cpu` | string | _(empty)_ | Cluster | CPU of one pool slot, the resource unit ([ADR 0066](/project/adrs/0066-weighted-pool-slots-and-resource-unit/)), as a Kubernetes quantity (e.g. `250m`). Set together with `DEXAFLOW_EXECUTOR_UNIT_MEMORY`; one without the other fails boot. With a unit, a task that declares no cpu or memory gets `pool_slots x unit` as requests and limits (this replaces `executor.defaults.resources`); a task that declares some keeps its values, a missing request follows the declared limit, and a missing limit is `pool_slots x unit` (or the request, when that is larger), so requests are never above limits, and a task that declares more than `pool_slots x unit` is refused at registration (400 naming the `size` it needs) and at dispatch (the task fails once, spending neither dispatch retries nor its own `retries`). With warm pools on, a warm pod is one unit and only takes tasks of size 1 that declare no resources; the rest get a dedicated pod. Empty (default) changes nothing. Helm: `executor.unit.cpu`. |
| `DEXAFLOW_EXECUTOR_UNIT_MEMORY` | `executor.unit.memory` | string | _(empty)_ | Cluster | Memory of one pool slot (e.g. `512Mi`). See `DEXAFLOW_EXECUTOR_UNIT_CPU`. Helm: `executor.unit.memory`. |
| `DEXAFLOW_EXECUTOR_UNIT_ENFORCE` | `executor.unit.enforce` | string | `refuse` | Cluster | What happens to a task larger than its size while a unit is set. `refuse` fails it at registration and at dispatch; `warn` accepts it, runs it with its own resources, logs it and counts it in `dexaflow_unit_misfit_total{stage}`. Turn a unit on with `warn`, fix the DAGs the log names, then switch to `refuse`. Any other value fails boot. Helm: `executor.unit.enforce`. |
| `DEXAFLOW_EXECUTOR_UNIT_MAX_SIZE` | `executor.unit.max_size` | int | `64` | Cluster | Largest `pool_slots` a task may have while a unit is set, whatever its pool: a larger task is refused at registration and at dispatch, under `warn` too, since a pool without a budget would otherwise let one task ask for any multiple of the unit. Must be positive. Helm: `executor.unit.maxSize`. |

<!-- END GENERATED configref -->

### Executor task defaults (`executor.defaults.*`)

Lowest-precedence (L0) per-cluster task defaults, applied at dispatch to fill
gaps the DAG artifact left empty ([ADR 0023](/project/adrs/0023-dag-authoring-config-binding/)).
They never override a value baked into `dag.json`, keeping the artifact portable
across clusters.

<!-- BEGIN GENERATED configref settings executor.defaults. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_EXECUTOR_DEFAULTS_STAGING_SIZE` | `executor.defaults.staging_size` | string | _(empty)_ | Cluster | Default size of the per-run staging volume when the DAG enabled staging without pinning it (a Kubernetes quantity, e.g. `10Gi`). Empty leaves the size unset. Helm: `executor.defaults.staging.size`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_STAGING_STORAGE_CLASS` | `executor.defaults.staging_storage_class` | string | _(empty)_ | Cluster | Default StorageClass for the staging volume (e.g. the cluster's RWX class). Empty falls back to the cluster's default StorageClass. Helm: `executor.defaults.staging.storageClass`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_STAGING_ACCESS_MODE` | `executor.defaults.staging_access_mode` | string | `ReadWriteMany` | Cluster | PVC access mode for the per-run staging volume. Default `ReadWriteMany` (multi-node prod); single-node dev (k3d local-path, no RWX) sets `ReadWriteOnce`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_RESOURCES_CPU` | `executor.defaults.resources_cpu` | string | _(empty)_ | Cluster | Default CPU for a task that sets no CPU request or limit of its own (a Kubernetes quantity, e.g. `250m`). Applied as **both request and limit**. Guaranteed QoS needs the **memory** default set too: cpu alone leaves the task Burstable with no memory bound at all, and the control plane WARNs at boot naming the missing key; empty leaves it BestEffort unless the DAG sets its own. Helm: `executor.defaults.resources.cpu`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_RESOURCES_MEMORY` | `executor.defaults.resources_memory` | string | _(empty)_ | Cluster | Default memory for a task that sets no memory request or limit of its own (e.g. `256Mi`). Applied as **both request and limit**. Set it together with the CPU default: either one alone is Burstable, not Guaranteed. Helm: `executor.defaults.resources.memory`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_LIMITS_CPU` | `executor.defaults.limits_cpu` | string | _(empty)_ | Cluster | Default CPU **limit** for every task pod whose resources leave the CPU limit empty, including a task that declares requests only (a Kubernetes quantity, e.g. `2`). A declared limit is never changed, and a request above this value raises the filled limit to the request. Where the CPU request is also empty, Kubernetes sets the request to this limit, as it does for a `LimitRange` default, so a task declaring only a memory request also requests this CPU. Without `executor.unit`, the default limits also size every warm worker pod, and a task whose own limit would be larger skips warm placement and takes a dedicated pod. Empty (the default) sets no limit. Not applied with `executor.unit`, which always sets both limits. Helm: `executor.defaults.limits.cpu`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_LIMITS_MEMORY` | `executor.defaults.limits_memory` | string | _(empty)_ | Cluster | Default memory **limit** for every task pod whose resources leave the memory limit empty (e.g. `4Gi`). Same rules as the CPU limit above (a task declaring only a CPU request also requests this memory, and warm worker pods carry it too); either may be set alone. Empty (the default) sets no limit. Helm: `executor.defaults.limits.memory`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_REQUESTS_CPU` | `executor.defaults.requests_cpu` | string | _(empty)_ | Cluster | Default CPU **request** below the default CPU limit (e.g. `250m`). A task whose resources leave the CPU request and limit empty reserves this request and may burst up to `executor.defaults.limits_cpu` (Burstable QoS), instead of Kubernetes setting the request to the limit. Needs the default CPU limit, at least as large. A task's own request or limit wins. Empty (the default) keeps request = limit. Not applied with `executor.unit`. Helm: `executor.defaults.requests.cpu`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_REQUESTS_MEMORY` | `executor.defaults.requests_memory` | string | _(empty)_ | Cluster | Default memory **request** below the default memory limit (e.g. `512Mi`). Same rules as the CPU request above; it needs `executor.defaults.limits_memory`. Empty (the default) keeps request = limit. Helm: `executor.defaults.requests.memory`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_RUN_TASKS_AS_NON_ROOT` | `executor.defaults.run_tasks_as_non_root` | bool | `true` | Cluster | **Refuses to start a task container whose image resolves to UID 0**, completing Pod Security Admission's `restricted` set. On by default: the images this repo ships carry a numeric non-root UID (`USER 65532:65532`) and the executor pairs it with a pod-level `fsGroup` so the staging PVC stays writable. Turn it off only for a cluster whose task images legitimately run as root. Operator-scoped (never a DAG field). |
| `DEXAFLOW_EXECUTOR_DEFAULTS_READ_ONLY_TASK_ROOT_FILESYSTEM` | `executor.defaults.read_only_task_root_filesystem` | bool | `false` | Cluster | Mounts every task container's root filesystem read-only. Off by default (`restricted` does not require it and it breaks ordinary Python tasks: pip cache, `/tmp`, matplotlib config). Turn on for a fleet of tasks known not to write outside their volumes. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_FIELDS` | `executor.defaults.execution_allowlist.fields` | list | `*` | Cluster | **Which task `execution` fields a DAG may set** (comma-separated `dag.json` names): `node_selector`, `tolerations`, `affinity`, `topology_spread_constraints`, `priority_class_name`, `runtime_class_name`, `resource_claims`, `termination_grace_period_seconds`, `labels`, `annotations`. `*` (default) allows all of them, `none` allows none (so does an explicitly empty list, `fields: []`, in a server config file or in Helm; an empty environment variable counts as unset). A DAG that sets a field outside the list is refused at registration (400 naming the task and the field), and a DAG registered before the list changed fails that task at dispatch (once, no retries). `service_account` and `image_pull_policy` are not governed. An unknown name fails boot. Operator-scoped (never a DAG field). See [Placement allowlist](/operate/placement-allowlist/). Helm: `executor.defaults.executionAllowlist.fields`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_PRIORITY_CLASSES` | `executor.defaults.execution_allowlist.priority_classes` | list | _(empty)_ | Cluster | When set (comma-separated), the only `execution.priority_class_name` values a DAG may use; refused like a disallowed field. Empty (default) allows any priority class. Helm: `executor.defaults.executionAllowlist.priorityClasses`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_SERVICE_ACCOUNTS` | `executor.defaults.execution_allowlist.service_accounts` | list | _(empty)_ | Cluster | When set (comma-separated), the only `execution.service_account` values a DAG may name. A task that names none runs as `DEXAFLOW_EXECUTOR_TASK_SERVICE_ACCOUNT`, which is not checked. Refused at registration and at dispatch like a disallowed field. Empty (default) allows any. Helm: `executor.defaults.executionAllowlist.serviceAccounts`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_IMAGES` | `executor.defaults.execution_allowlist.images` | list | _(empty)_ | Cluster | When set (comma-separated), the only DAG images that may run: an exact reference (`busybox:1.36`) or a prefix ending in `*` (`registry.example.com/team-a/*`); `*` is allowed only at the end. A DAG with another image is refused at registration (400 naming the image) and at dispatch, and gets no warm workers. Empty (default) allows any. Helm: `executor.defaults.executionAllowlist.images`. |
| `DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_DENIED_SERVICE_ACCOUNTS` | `executor.defaults.execution_allowlist.denied_service_accounts` | list | _(empty)_ | both | DeniedServiceAccounts lists execution.service_account values no DAG may name, even when ServiceAccounts allows them: the control plane's own accounts when task pods share its namespace (the chart stamps them). |
| `DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_DENIED_LABELS` | `executor.defaults.execution_allowlist.denied_labels` | list | _(empty)_ | both | DeniedLabels lists "key=value" pod labels no DAG may declare: the control plane's selector labels (the chart stamps them). |
| _(config file only)_ | `executor.defaults.execution_allowlist.tenants` | map | _(empty)_ | both | Tenants narrows ServiceAccounts and Images per tenant, keyed by tenant name, with "*" for every tenant without an entry (issue #2686). Read only from a YAML or JSON config file, verbatim: viper would lowercase a tenant name and split one with a dot. |

<!-- END GENERATED configref -->

### Warm worker pools (`execution.*`)

Cluster-gated N:1 pod reuse ([ADR 0058](/project/adrs/0058-warm-worker-pools/)), part of the
executor layer: it changes which pod a task attempt runs in, not what runs
inside it. Every field is operator-set. The default is a byte-for-byte no-op: warm pools OFF means a
dedicated pod per task attempt.

<!-- BEGIN GENERATED configref settings execution. !execution.source_mode. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_EXECUTION_WARM_POOLS_ENABLED` | `execution.warm_pools_enabled` | bool | `false` | Cluster | Reuse one task pod across many attempts of the same DAG version. Off = dedicated pod-per-task. Validated fail-closed at boot: requires `agent_token_transport=exchange` **and** `secret_liveness_mode=enforce`. Helm: `execution.warmPoolsEnabled`. |
| `DEXAFLOW_EXECUTION_ADMISSION_TIMEOUT` | `execution.admission.timeout` | duration | `500ms` | both | How long the dispatcher waits for each admission hook, at most `5s`. A hook that does not answer in time holds the attempt like an error does. Helm: `execution.admission.timeout`. |
| `DEXAFLOW_EXECUTION_ADMISSION_FAIL_OPEN` | `execution.admission.fail_open` | bool | `false` | both | Admit an attempt unchanged when an admission hook errors, times out or is skipped after repeated failures, instead of holding it until the hook is back (and failing it after 15 minutes). A hook's own hold or refusal is always applied. Logged at boot. Helm: `execution.admission.failOpen`. |
| `DEXAFLOW_EXECUTION_ADMISSION_WEBHOOK_URL` | `execution.admission.webhook.url` | string | _(empty)_ | both | Ask this endpoint about every task attempt before it gets a credential or a pod ([ADR 0100](/project/adrs/0100-dispatch-admission-hook/)). It answers admit (optionally changing placement and pod metadata), hold or refuse. The request carries the attempt's tenant, DAG, image, resources and execution fields, never its environment, source, secrets or token. Must be `https` unless the host is loopback. Empty (the default) installs no hook. See [Admission hooks](/operate/admission-hooks/). Helm: `execution.admission.webhook.url`. |
| `DEXAFLOW_EXECUTION_ADMISSION_WEBHOOK_CA_FILE` | `execution.admission.webhook.ca_file` | string | _(empty)_ | both | PEM bundle the admission webhook's certificate must chain to, instead of the system roots. Read at boot, so a changed bundle takes a restart. Helm: `execution.admission.webhook.caConfigMap`. |
| `DEXAFLOW_EXECUTION_ADMISSION_WEBHOOK_TOKEN_FILE` | `execution.admission.webhook.token_file` | string | _(empty)_ | both | File holding a bearer token sent to the admission webhook as `Authorization: Bearer`. Read on every call, so a rotated token is picked up without a restart. Helm: `execution.admission.webhook.tokenSecret`. |
| `DEXAFLOW_EXECUTION_MAX_ATTEMPTS_PER_WORKER` | `execution.max_attempts_per_worker` | int | `50` | Cluster | Attempts a warm worker serves before it drains and recycles (D9). |
| `DEXAFLOW_EXECUTION_MAX_WORKER_LIFETIME` | `execution.max_worker_lifetime` | duration | `1h` | Cluster | Wall-clock lifetime of a warm worker before it drains and recycles, independent of the attempt count (D9). A duration string. |
| `DEXAFLOW_EXECUTION_MIN_IDLE_WORKERS` | `execution.min_idle_workers` | int | `0` | Cluster | Warm workers kept ready per DAG version when the DAG declares no warmth of its own (D6). `0` is scale-to-zero. Read only while warm pools are on. |
| `DEXAFLOW_EXECUTION_WORKER_IDLE_TTL` | `execution.worker_idle_ttl` | duration | `5m` | Cluster | How long an idle warm worker is kept before it is recycled (D6). A duration string. |
| `DEXAFLOW_EXECUTION_MAX_POOL_SIZE` | `execution.max_pool_size` | int | `8` | Cluster | Cap on the warm workers one DAG version may hold, and the ceiling a DAG author's warmth request is clamped to (D6). |
| `DEXAFLOW_EXECUTION_MAX_WARM_PODS_PER_TENANT` | `execution.max_warm_pods_per_tenant` | int | `100` | Cluster | Cap on the total warm pods one tenant may hold across all its DAG versions (M4), so one team cannot pin idle pods and starve neighbours on a shared cluster. |
| `DEXAFLOW_EXECUTION_WARM_READ_ONLY_ROOT_FILESYSTEM` | `execution.warm_read_only_root_filesystem` | bool | `false` | Cluster | Mount every warm worker's root filesystem read only, give each attempt its own `HOME` and XDG dirs inside the scratch the worker wipes between attempts, and empty the `/tmp` emptyDir and `/dev/shm` before each attempt and again as soon as it ends, so nothing one attempt writes reaches the next one on the same worker. A task that writes outside `$HOME`, `$TMPDIR`, `/tmp` and `/dev/shm` fails with it on. Takes effect on warm pods created after it is turned on; running warm pods keep their spec until they recycle. Dedicated task pods are not affected. Helm: `execution.warmReadOnlyRootFilesystem`. |
| `DEXAFLOW_EXECUTION_WARM_REQUIRE_ATTEMPT_HOME_SWEEP` | `execution.warm_require_attempt_home_sweep` | bool | `false` | Cluster | With `DEXAFLOW_EXECUTION_WARM_READ_ONLY_ROOT_FILESYSTEM` on, refuse a warm worker whose agent does not confirm, when it registers, that it empties `/tmp` and `/dev/shm` between attempts, so that DAG version's attempts run on dedicated pods. Off, such a worker is logged with `reason=attempt_home_sweep_unconfirmed`, counted in `dexaflow_scheduler_decisions_total{decision_type="warm_worker_sweep_unconfirmed"}` and kept, because task images built on runtimes from v0.5.1 sweep but only newer ones confirm it. Helm: `execution.warmRequireAttemptHomeSweep`. |
| `DEXAFLOW_EXECUTION_WARM_POOL_EVENT_REFILL` | `execution.warm_pool_event_refill` | bool | `false` | Cluster | Refill warm pools on events instead of every 30s: the reconciler reads the warm fleet from a dedicated pod informer instead of a LIST per tick, reacts at once when a warm worker is deleted, fails or is claimed by an attempt, and creates replacements concurrently (up to 4 at a time). The periodic tick stays as a backstop. Helm: `execution.warmPoolEventRefill`. |

<!-- END GENERATED configref -->

### Source mode (`execution.source_mode.*`)

Cluster runs a DAG version straight from the `dag.py` it was registered with, with
no image build ([ADR 0067](/project/adrs/0067-mcp-run-control-scopes-source-mode/)).
A version runs in source mode when the mode is on, its `image` is exactly the
runtime image below, and it carries a source. Every other version runs as
before. See [Source mode](/operate/source-mode/) for what a source-mode DAG can
and cannot do.

<!-- BEGIN GENERATED configref settings execution.source_mode. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_EXECUTION_SOURCE_MODE_ENABLED` | `execution.source_mode.enabled` | bool | `false` | Cluster | Turn source mode on. Off, Cluster ignores a version's source, as before. Helm: `execution.sourceMode.enabled`. |
| `DEXAFLOW_EXECUTION_SOURCE_MODE_IMAGE` | `execution.source_mode.image` | string | _(empty)_ | Cluster | The runtime image source-mode versions name as their `image`, pinned by a full digest (`image@sha256:` and 64 hex characters). Required when source mode is on; the server refuses to start with a tag alone or a short digest. Helm: `execution.sourceMode.image`; the chart refuses to render the same values the server refuses. |
| `DEXAFLOW_EXECUTION_SOURCE_MODE_PREVIOUS_IMAGES` | `execution.source_mode.previous_images` | list | _(empty)_ | Cluster | Runtime images, each pinned by a full digest, that versions registered before `execution.source_mode.image` changed still run on in source mode. List the old image when an upgrade moves the runtime image, so DAGs deployed on it keep receiving their `dag.py` until they are deployed again; new deploys name the new image. Comma separated in the environment. Empty by default. See [Moving the runtime image](/operate/source-mode/#moving-the-runtime-image). Helm: `execution.sourceMode.previousImages`. |
| `DEXAFLOW_EXECUTION_SOURCE_MODE_WARM_POOLS` | `execution.source_mode.warm_pools` | bool | `false` | Cluster | Let source-mode versions run on warm workers: the control plane sends the version's `dag.py` with each warm assignment and the worker runs the attempt from it ([ADR 0095](/project/adrs/0095-source-mode-on-warm-workers/)). Needs `DEXAFLOW_EXECUTION_WARM_POOLS_ENABLED` and a runtime image whose agent is from 0.5.7 or later; a worker on an older agent never gets a source-mode attempt, which then takes a dedicated pod, and is counted in `dexaflow_scheduler_decisions_total{decision_type="warm_worker_no_source_delivery"}`. Ignored while source mode is off. See [Source mode](/operate/source-mode/#warm-workers). Helm: `execution.sourceMode.warmPools`. |
| `DEXAFLOW_EXECUTION_SOURCE_MODE_PACKAGES` | `execution.source_mode.packages` | bool | `false` | Cluster | Let a source-mode version carry a source package: the DAG source with the `include_paths` entries a build would copy, which the agent of the task pod checks and extracts before the task starts ([ADR 0125](/project/adrs/0125-source-mode-packages/)). Off by default: the server refuses a version with a package. Turn it on only when `execution.source_mode.image` carries an agent from 0.6.4 or later; an older agent would run the task without the package's files. `GET /api/v2/deployDefaults` advertises it as `source_mode_packages`, and `dexaflow deploy` sends a package only to a server that does. Package versions always run on dedicated pods. Ignored while source mode is off, and by the subprocess executor of a local install. See [Source mode](/operate/source-mode/#projects-of-several-files). Helm: `execution.sourceMode.packages`. |

<!-- END GENERATED configref -->

### Logs (`logs.*`)

<!-- BEGIN GENERATED configref settings logs. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_LOGS_DIR` | `logs.dir` | string | `/var/log/dexaflow` | both | Task-log sink directory (used by the default `disk` backend). Left at the default on a host where only `/var/log/leoflow` exists (the default before 0.6.0), the server keeps writing there and logs a warning (#2155). |
| `DEXAFLOW_LOGS_BACKEND` | `logs.backend` | string | `disk` | Cluster | Durable task-log store: `disk` (default: the on-disk sink, unchanged; the only backend Dexaflow Local uses), `s3` (AWS S3, MinIO, Ceph RGW), or `gcs` (Google Cloud Storage, native SDK). See [ADR 0056](/project/adrs/0056-task-log-object-sink/). |
| `DEXAFLOW_LOGS_PERSISTENCE_ENABLED` | `logs.persistence_enabled` | bool | `true` | both | Whether task-log storage is backed by durable persistence (a PVC or host disk). When false with backend `disk`, task logs reside on an ephemeral emptyDir volume and do not survive a pod restart or upgrade. |
| `DEXAFLOW_LOGS_SINK_BUCKET` | `logs.sink.bucket` | string | _(empty)_ | Cluster | Target bucket. Required when the backend is `s3` or `gcs` (boot fails otherwise). |
| `DEXAFLOW_LOGS_SINK_PREFIX` | `logs.sink.prefix` | string | _(empty)_ | Cluster | Optional key prefix; objects are laid out at `{prefix}/{tenant}/{dag}/{run}/{task}/{try}.e{epoch}.log`, one object per execution of the try (an infra re-place or a reschedule poke runs the try again under a new epoch). Logs written before 0.5.1 keep `{try}.log`. The log endpoint serves all of a try's executions in order. |
| `DEXAFLOW_LOGS_SINK_REGION` | `logs.sink.region` | string | _(empty)_ | Cluster | **s3-only.** Store region (e.g. `us-east-1`). Required by AWS S3; ignored by some S3-compatible stores. |
| `DEXAFLOW_LOGS_SINK_ENDPOINT` | `logs.sink.endpoint` | string | _(empty)_ | Cluster | **s3-only.** Endpoint override for S3-compatible stores (MinIO, Ceph RGW). Empty uses the AWS default. Not a path to GCS: use `gcs`. |
| `DEXAFLOW_LOGS_SINK_FORCE_PATH_STYLE` | `logs.sink.force_path_style` | bool | `false` | Cluster | **s3-only.** Use path-style addressing (bucket in the path, not the host). Required by MinIO and some S3-compatible stores. |
| `DEXAFLOW_LOGS_SINK_ACCESS_KEY_ID` | `logs.sink.access_key_id` | string | _(empty)_ | Cluster | **s3-only.** Static credentials: **discouraged**. Leave empty (recommended) to use the keyless chain (IRSA / instance profile), per [ADR 0035](/project/adrs/0035-cloud-connector-auth-keyless-first/). |
| `DEXAFLOW_LOGS_SINK_SECRET_ACCESS_KEY` | `logs.sink.secret_access_key` | string | _(empty)_ | Cluster | **s3-only.** Static credentials: **discouraged**. Leave empty (recommended) to use the keyless chain (IRSA / instance profile), per [ADR 0035](/project/adrs/0035-cloud-connector-auth-keyless-first/). |
| `DEXAFLOW_LOGS_SINK_CREDENTIALS_FILE` | `logs.sink.credentials_file` | string | _(empty)_ | Cluster | **gcs-only.** Path to a service-account JSON key: **discouraged**. Leave empty (recommended) to use Application Default Credentials (GKE Workload Identity). |
| `DEXAFLOW_LOGS_SINK_LAYOUT` | `logs.sink.layout` | string | `single` | Cluster | How new attempts are written. `single` keeps one object per attempt at `{try}.log`, rewritten on every flush. `segmented` writes numbered segments under `{try}.log.d/` (`{try}.e{epoch}.log.d/` for a later execution of the try) so each flush uploads only the open segment (up to 4 MiB) and the control plane holds one segment per attempt instead of the whole log. Both layouts are always readable, but a server older than this setting reads only `{try}.log`: enable `segmented` once every replica is upgraded. Before downgrading to an older version, switch back to `single`; attempts already written as segments stay unreadable by older versions. On S3, `segmented` needs `s3:ListBucket` on the bucket so a missing segment answers not-found; the server checks this at startup and refuses to start when a missing key is not answered with not-found. |
| `DEXAFLOW_LOGS_TAIL_PUBLISH` | `logs.tail.publish` | string | _(empty)_ | both | When the control plane publishes received task-log lines for live followers. `always` publishes every line as it arrives. `on_demand` publishes only while someone follows the attempt: each log stream checks for followers at most once a second (one Redis `ZCOUNT` of the attempt's follower set; on Postgres the `log_tail_followers` table; Local counts its own subscribers), or once per 512 lines or 512 KiB of output when the task logs faster than that, and replays to a new follower every line received since the last check that found none (a single line over 1 MiB is not replayed). A new follower of a quiet task sees the replay when the task next logs, at most a second after that. Unset, the default from 0.6.1 (#2356), means `on_demand` on a server with Redis or a Cluster server without it (the Postgres tail, #2733) and `always` in Dexaflow Local, where publishing costs next to nothing; the default until 0.6.0 was `always`. A Cluster server without Redis refuses `always`: every Postgres `NOTIFY` takes the database's commit lock. Every version since 0.5.1 skips replayed lines, so `on_demand` is safe during a rolling upgrade from any of them. |
| `DEXAFLOW_LOGS_TAIL_REPLAY_BUDGET_BYTES` | `logs.tail.replay_budget_bytes` | int | `67108864` | both | With `logs.tail.publish: on_demand`, the most bytes the log streams of one control-plane process (each API replica) hold together for a follower who may subscribe. Each stream holds at most 1 MiB, so a thousand streams that went quiet after a burst can hold about 500 MiB; over the budget the held lines of the stream silent the longest are dropped first. A follower that subscribes after the drop reads them from the stored log; one that had already subscribed and waits for the replay sees them only when it reloads the log. `dexaflow_log_tail_replay_bytes` reports what is held and `dexaflow_log_tail_replay_evictions_total` the drops, whether or not anyone was following. The default is 64 MiB from 0.6.1 (#2356); `0` means no budget, the default until 0.6.0; a negative value fails boot. Helm: set it through `extraEnv`. |

<!-- END GENERATED configref -->

**A sink of your own.** A program that runs the control plane with
[`pkg/server`](/reference/go/pkg-server/) can store task logs anywhere with
`server.WithLogSink`, which takes a [`pkg/logsink`](/reference/go/pkg-logsink/)
`Sink`. The `logs.backend` and `logs.sink.*` keys are then ignored, and boot
logs `task logs: sink from options`. The sink serves the reads of the API, the
UI and the CLI too, so it must return what it stored, and an error wrapping
`fs.ErrNotExist` for a log it does not have. The server never closes it.

### External secrets (`secrets.*`)

Operator-only ([ADR 0060](/project/adrs/0060-external-secrets-resolution/)):
delivered to the task pod as `DEXAFLOW_SECRETS_*`, which an author's task env can
never set. Empty `backend` keeps the Dexaflow vault as the only source:
byte-identical to having no external secrets at all. See
[External secrets](/operate/external-secrets/) and run the
[cluster validation runbook](/operate/external-secrets-cluster-validation/)
before enabling it in production.

<!-- BEGIN GENERATED configref settings secrets. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_SECRETS_BACKEND` | `secrets.backend` | string | _(empty)_, disabled | Cluster (K8s) | Provider secrets-backend class the in-pod resolver drives (e.g. `airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend`). When set, a Connection/Variable a DAG declares can be resolved pod-side from the provider store under the pod's keyless identity. Helm: `secrets.backend`. |
| `DEXAFLOW_SECRETS_BACKEND_KWARGS` | `secrets.backend_kwargs` | string | _(empty)_, treated as `{}` | Cluster (K8s) | Provider kwargs as a JSON **object string** (`connections_prefix`, `variables_prefix`, `region_name`, …), delivered to the pod verbatim. A kind is served only if its `*_prefix` kwarg is present. A JSON string rather than a map so a single env var sets it, matching the env-only control-plane chart. Keyless auth (IRSA / Workload Identity) uses the task pod's ServiceAccount: set `executor.task_service_account` accordingly. Helm: `secrets.backendKwargs`. |

<!-- END GENERATED configref -->

### Retention (`retention.*`)

The retention janitor deletes metadata rows past an age you choose, per data
class; [Data retention](/operate/data-retention/) walks through turning it on.
Every class is off by default (`0` days): a default install never
deletes a row. It runs on the scheduler leader only and rechecks leadership
before every batch. A run is eligible once it settled (`success` or `failed`)
more than `dag_runs_days` ago, every task instance of it is settled
(`success`, `failed`, `skipped` or `upstream_failed`; a task in `none` is
waiting to be scheduled, for example after a clear, so its run is kept), no
staging volume of it is still live, and it is not the newest run of its DAG.
The newest run (by logical date) is always kept, however old: the scheduler
reads a DAG's last logical date from it, and without it a scheduled DAG would
run its latest slot again, or its whole history with `catchup`. An eligible
run goes with its task instances, attempt history and XCom index rows,
children first. Every batch is
one short transaction of at most `batch_size` rows, run rows included; a run
with more rows than that is finished by later batches, each of which checks
again that the run is still eligible. A run's task instances are deleted all
together or not at all, so a clear between two batches never re-opens a run
missing some of its tasks (a run whose task instances are all gone re-runs
from scratch); a run with more task instances than `batch_size` has them
removed alone in one batch, which is the only time a batch exceeds it.
Before deleting, a batch locks the task instances of its runs and checks them
again, so a run a clear touched after it was selected is kept whole; a run a clear is writing at that moment is skipped
until a later cycle instead of waited on. Active and recent runs are never
touched. The janitor sleeps `batch_pause` between batches and a cycle stops
once it deleted `max_rows_per_cycle` rows; the rest waits for the next cycle.
Each tenant's runs and each tenant's audit rows take turns, one batch each,
so no tenant and neither class waits behind another's backlog. Every cycle
that deletes audit rows writes a `retention.purge` audit entry in the same
scope with the row count and the cutoff. Turn on `dry_run` first to see what
a cycle would delete: it only counts (summed across all tenants, at most
10000 runs and 10000 audit rows per tenant, so its cost stays bounded; the
log says `lower_bound=true` when a tenant reached that cap), logs the counts
and sets `dexaflow_retention_rows_eligible`, which a deleting cycle
resets to zero. Metrics: `dexaflow_retention_rows_deleted_total{table}`,
`dexaflow_retention_rows_eligible{table}` and
`dexaflow_retention_cycle_duration_seconds`. What the janitor does not delete:
task logs, which the `disk` log backend prunes after 30 days and an object
store keeps by its bucket lifecycle policy, and the bookkeeping rows of
staging volumes already marked deleted. The chart has no values for these
keys; set them through `extraEnv`.

<!-- BEGIN GENERATED configref settings retention. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_RETENTION_DAG_RUNS_DAYS` | `retention.dag_runs_days` | int | `0`, off | both | Delete settled runs, with their task instances and history, that ended more than this many days ago. The newest run of each DAG is always kept. `0` keeps every run. |
| `DEXAFLOW_RETENTION_AUDIT_LOG_DAYS` | `retention.audit_log_days` | int | `0`, off | both | Delete audit log entries older than this many days, per tenant and for the tenant-less system entries. `0` keeps the whole audit log. See [Audit log](/operate/audit-log/). |
| `DEXAFLOW_RETENTION_USAGE_EVENTS_DAYS` | `retention.usage_events_days` | int | `30` | both | Delete usage events ([ADR 0096](/project/adrs/0096-task-attempt-usage-events/)) recorded more than this many days ago, oldest first in the order the service API serves them, so a consumer that is down can catch up for this long. The janitor starts for it only while `usage.events.enabled` is on. `0` keeps every event. |
| `DEXAFLOW_RETENTION_TASK_STATE_STORE_DAYS` | `retention.task_state_store_days` | int | `30` | both | Default retention of a key in the task state store ([ADR 0124](/project/adrs/0124-task-state-store/)), Airflow's `[state_store] default_retention_days`: a key a task sets without its own `retention` expires this many days after it was written, and the hourly cleanup deletes it. `0` never expires a key. A clear of the task instance wipes its keys whatever their retention. |
| `DEXAFLOW_RETENTION_DRY_RUN` | `retention.dry_run` | bool | `false` | both | Only count what a cycle would delete; delete nothing. |
| `DEXAFLOW_RETENTION_INTERVAL` | `retention.interval` | duration | `1h` | both | How often a cycle runs. Must be greater than zero when a class is on. |
| `DEXAFLOW_RETENTION_BATCH_SIZE` | `retention.batch_size` | int | `1000` | both | Most rows one DELETE statement removes (1 to 50000), except the task instances of a single run larger than that, which go together. Also caps the runs per batch at 100. |
| `DEXAFLOW_RETENTION_BATCH_PAUSE` | `retention.batch_pause` | duration | `100ms` | both | Sleep between two batches, so the janitor never keeps the database busy. |
| `DEXAFLOW_RETENTION_MAX_ROWS_PER_CYCLE` | `retention.max_rows_per_cycle` | int | `100000` | both | A cycle starts no new batch once it deleted this many rows, children included. |

<!-- END GENERATED configref -->

### Usage events (`usage.*`)

With `usage.events.enabled` on, every write that finishes a task attempt also
writes one row to `usage_events`, in the same transaction
([ADR 0096](/project/adrs/0096-task-attempt-usage-events/)): the tenant, the
run, the task, the try, the attempt epoch, a revision for a later re-mark,
the state, the size (`pool_slots`) and the times. The scheduler leader writes
the setting to the database within 10 seconds of taking leadership and keeps
it there, so every replica records the same way. Turning it off stops the recording; the rows already
written stay. The chart has no value for this key; set it through `extraEnv`.

<!-- BEGIN GENERATED configref settings usage. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_USAGE_EVENTS_ENABLED` | `usage.events.enabled` | bool | `false` | both | Record one usage event per finished task attempt, in the transaction that finishes it ([ADR 0096](/project/adrs/0096-task-attempt-usage-events/)). The scheduler leader writes this value to the database within 10 seconds of taking leadership and keeps it there, so the leader's setting wins when replicas disagree; its log says which value it wrote. Off by default. |

<!-- END GENERATED configref -->

### Observability (`observability.*`)

<!-- BEGIN GENERATED configref settings observability. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_OBSERVABILITY_OTEL_ENABLED` | `observability.otel.enabled` | bool | `false` | both | Enable OpenTelemetry trace export. |
| `DEXAFLOW_OBSERVABILITY_OTEL_ENDPOINT` | `observability.otel.endpoint` | string | `localhost:4317` | both | OTLP/gRPC collector endpoint (when OTel is enabled). The exporter speaks plaintext gRPC, so this is a collector inside the cluster. An empty environment variable does not override the default, so with tracing on and no endpoint set spans go to `localhost:4317` and boot logs a warning. Helm: `observability.otel.endpoint`. |
| `DEXAFLOW_OBSERVABILITY_OTEL_SAMPLE_RATIO` | `observability.otel.sample_ratio` | float | `1` | both | Share of request traces kept, from `0` to `1`. An incoming `traceparent` header is not propagated, so every request starts its own trace and is sampled at this ratio; spans within a request follow its decision. `1` traces every request; other values outside the range fail boot. The scheduler leader also starts a `scheduler.tick` trace for each tick that has active runs, sampled at the same ratio. With the buffered dispatcher, each task's dispatch is a `scheduler.dispatch` span under it; on Dexaflow Local the dispatch runs inside the tick span. Helm: `observability.otel.sampleRatio`. |
| `DEXAFLOW_OBSERVABILITY_OTEL_SKIP_PROBE_SPANS` | `observability.otel.skip_probe_spans` | bool | `false` | both | When `true`, no spans are recorded for `/healthz`, `/readyz` and `/static/*`. Their HTTP metrics are still recorded. Helm: `observability.otel.skipProbeSpans`. |
| `DEXAFLOW_OBSERVABILITY_LOG_LEVEL` | `observability.log_level` | string | `info` | both | Control-plane log verbosity: `debug`, `info`, `warn` (alias `warning`), or `error`. Unknown values fall back to `info`. |
| `DEXAFLOW_OBSERVABILITY_LOG_FORMAT` | `observability.log_format` | string | `json` | both | Control-plane log format: `json` (default) or `text`. |
| `DEXAFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES` | `observability.metrics.drop_legacy_names` | bool | `false` | both | Stop publishing every `dexaflow_*` metric a second time under its pre-rename `leoflow_*` name. The default keeps both, so dashboards and alerts on either name work. An opt-in for operators who do not need the `leoflow_*` names; it halves the scrape. Helm: `metrics.dropLegacyNames`. |
| `DEXAFLOW_OBSERVABILITY_USAGE_METRICS` | `observability.usage_metrics` | bool | `false` | both | Advance `dexaflow_task_attempts_total{tenant,state}` and `dexaflow_task_slot_seconds_total{tenant}` from the usage events ([ADR 0096](/project/adrs/0096-task-attempt-usage-events/)). The scheduler leader counts each attempt once, by the state it first ended in, from the moment it took the lead, so a failover resets them. One series per tenant, so off by default. Needs `usage.events.enabled`. |

<!-- END GENERATED configref -->

### OpenLineage (`lineage.*`)

The control plane posts an OpenLineage `RunEvent` for each DAG run it starts
and settles, and for each task instance of a settled run that ran. Off by
default. See [OpenLineage](/operate/openlineage/).

<!-- BEGIN GENERATED configref settings lineage. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_LINEAGE_ENABLED` | `lineage.enabled` | bool | `false` | both | Post OpenLineage events (ADR 0059) to `lineage.url`: a `START` when the scheduler starts a DAG run, a `COMPLETE` or `FAIL` when it settles it, and a `COMPLETE` or `FAIL` for each task instance of that run that ran. Events are sent from a queue off the scheduler's tick; when the endpoint is down or slow and the queue is full, events are dropped and counted in `dexaflow_lineage_events_total{result="dropped"}`. Off by default. |
| `DEXAFLOW_LINEAGE_URL` | `lineage.url` | string | _(empty)_ | both | The OpenLineage HTTP endpoint each event is POSTed to, for example `http://openmetadata:8585/api/v1/openlineage/lineage` or Marquez's `http://marquez:5000/api/v1/lineage`. Required when `lineage.enabled` is true; an absolute `http` or `https` URL without credentials, or boot fails. |
| `DEXAFLOW_LINEAGE_API_KEY` | `lineage.api_key` | string | _(empty)_ | both | Sent as `Authorization: Bearer` with each event when set. For OpenMetadata, a bot token whose policy grants `EditLineage`. |
| `DEXAFLOW_LINEAGE_NAMESPACE` | `lineage.namespace` | string | `dexaflow` | both | The OpenLineage job namespace of every event. A DAG is the job `dag_id` and a task the job `dag_id.task_id` in it. |
| `DEXAFLOW_LINEAGE_TIMEOUT` | `lineage.timeout` | duration | `5s` | both | Bound on one POST, from `1ms` to `1m`. Emission never holds the scheduler. |

<!-- END GENERATED configref -->

### Experimental (`experimental.*`)

Switches for features that may change without a deprecation period and sit
outside the compatibility promises. Each is off by default.

<!-- BEGIN GENERATED configref settings experimental. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_EXPERIMENTAL_ENGINE` | `experimental.engine` | bool | `false` | both | Admit the task kinds of Dexa Engine, the native runtime ([ADR 0126](/project/adrs/0126-native-engine-runtime/)): while it is off, registering a DAG version with a `stream` task, or making one current, answers 400 naming this setting. Experimental: the task kinds may change without a deprecation period and are outside the compatibility promises. Off by default. |

<!-- END GENERATED configref -->

### UI (`ui.*`)

<!-- BEGIN GENERATED configref settings ui. -->

| Variable | Key | Type | Default | Edition | Purpose |
|---|---|---|---|---|---|
| `DEXAFLOW_UI_INSTANCE_NAME` | `ui.instance_name` | string | `Dexaflow` | both | UI navbar label (`dexaflow local` sets it to mark the environment). |
| `DEXAFLOW_UI_AUTO_REFRESH_INTERVAL_SECONDS` | `ui.auto_refresh_interval_seconds` | int | `0` | both | SPA polling cadence for DAG / DagRun / task-instance state. `0` falls back to the 5s default (30s before v0.5.9); `dexaflow local` sets 1s for a snappy inner loop. Helm: `ui.autoRefreshIntervalSeconds`, which the chart omits entirely when unset so the server default decides. |
| `DEXAFLOW_UI_EDITION` | `ui.edition` | string | _(empty)_ | both | The edition the server runs as ([ADR 0027](/project/adrs/0027-product-editions-executors-delivery/)): `cluster` for the Helm chart on Kubernetes, `local` for the installable binary. `pro` and `lite` are the earlier names of `cluster` and `local` and are still accepted; the Helm chart currently sets `pro`. `cluster` turns on named pools unless `scheduler.pools.enabled` says otherwise, allows `auth.provider: oidc`, enforces TLS on the agent channel and shows the gold CLUSTER badge; `local` shows the silver LOCAL badge. Empty or any other value shows no badge. |
| `DEXAFLOW_UI_WORKSPACE` | `ui.workspace` | string | _(empty)_ | both | DAG project directory the Local web editor edits ([ADR 0025](/project/adrs/0025-lite-embedded-web-editor/)). Empty disables the editor. |
| `DEXAFLOW_UI_MONACO_DIR` | `ui.monaco_dir` | string | _(empty)_ | both | Where the pinned Monaco bundle was fetched by `dexaflow setup`; the editor page is served Monaco from it. Empty shows a setup hint. |
| `DEXAFLOW_UI_HOME_LINK_LABEL` | `ui.home_link.label` | string | _(empty)_ | both | Text of an optional link from the UI back to the platform you serve it from, shown on every page at the bottom-left and opened in the same tab. Set it together with `DEXAFLOW_UI_HOME_LINK_URL`. Helm: `ui.homeLink.label`. |
| `DEXAFLOW_UI_HOME_LINK_URL` | `ui.home_link.url` | string | _(empty)_ | both | Absolute `http://` or `https://` URL of the home link. Empty shows no link. Boot fails on another scheme, a missing host, or a URL without a label. Helm: `ui.homeLink.url`. |
| `DEXAFLOW_UI_THEME` | `ui.theme` | string | _(empty)_ | both | Theme for the UI as a JSON object, the same shape as Airflow's `[api] theme`: `tokens` (Chakra design tokens such as `colors.brand` and `fonts`), `globalCss`, `icon`, `icon_dark_mode`. Served in `/ui/config`, so the UI applies it through its own theming. Boot fails on invalid JSON, an unknown top-level key, or an icon that is not http(s) or root-relative. Helm: `ui.theme` (YAML, rendered as JSON). See [Branding the UI](#branding-the-ui). |
| `DEXAFLOW_UI_FAVICON_URL` | `ui.favicon_url` | string | _(empty)_ | both | Favicon for the UI, http(s) or root-relative. Empty keeps the stock icon. Helm: `ui.faviconUrl`. |
| `DEXAFLOW_UI_STYLESHEET_URLS` | `ui.stylesheet_urls` | list | _(empty)_ | both | Comma-separated stylesheets every UI page loads in `<head>`, typically the web fonts a theme names. Each must be http(s) or root-relative and contain no comma. Helm: `ui.stylesheetUrls`. |
| `DEXAFLOW_UI_ETAG_REVALIDATION` | `ui.etag_revalidation` | bool | `false` | both | Lets the browser revalidate the grid's task summaries (`/ui/grid/ti_summaries/*`), the one UI route that computes an `ETag`: that route answers `Cache-Control: private, no-cache` with `Vary: Authorization, Cookie` instead of `no-store`, so an unchanged poll gets `304 Not Modified` and no body. Every revalidation still runs authentication and authorization. With it on, the browser keeps the last grid body in its private cache after logout (on a shared machine it stays on disk until evicted); it is never shown without a revalidation, so a signed-out user gets `401`, not the cached grid. Off keeps `no-store` on every UI route. Helm: set it through `extraEnv`. |
| `DEXAFLOW_UI_DASHBOARD_CACHE_TTL` | `ui.dashboard_cache_ttl` | duration | `2s` | both | How long the home dashboard's aggregates (the DAG counters and the run and task instance state counts) are shared before the database is read again (#2359). On a large install they are the slowest read the API makes, and every open UI tab polls them on the same primary the scheduler uses. In the cluster edition the value is kept in Redis, so all API replicas share it; Dexaflow Local keeps it in process. Within a replica, polls that arrive while a value is being read wait for that read instead of starting their own. The counters are at most this old, and the state counts' window moves in steps of this length. Keep it below the UI's refresh interval (`ui.auto_refresh_interval_seconds`). A Redis that fails is skipped: the database answers. `0` reads the database on every poll; a negative value fails boot. Helm: set it through `extraEnv`. Hits and misses are counted in `dexaflow_aggregate_cache_lookups_total`. |
| `DEXAFLOW_UI_GRID_CACHE_TTL` | `ui.grid_cache_ttl` | duration | `1s` | both | How long the grid's task summaries of one DAG and set of runs (`/ui/grid/ti_summaries`) are shared by every open grid before the database is read again (#2737), in the same store as `ui.dashboard_cache_ttl`: Redis when the server has it, process memory otherwise. Each poll of each open tab otherwise runs its own queries, so fifty tabs on one DAG cost fifty reads a second; with the cache they cost one per key per TTL on each replica (one in all with Redis). The auth chain still runs on every request, and the key names the tenant, so a user only ever gets the summaries of what they may read. A browser that just wrote (a mark-state, a clear) reads past the cache for a few seconds, so it sees its own change at once; other viewers see it about one TTL later. `0` reads the database on every poll; a negative value fails boot. Helm: set it through `extraEnv`. Hits and misses are counted in `dexaflow_aggregate_cache_lookups_total` with `kind="grid_summaries"`. |
| `DEXAFLOW_UI_PLUGINS_DIR` | `ui.plugins_dir` | string | _(empty)_ | both | Directory of UI plugins: one subdirectory per plugin, each with a `plugin.yaml` that declares `react_apps` and `external_views`, and the files they load. The server lists them at `/api/v2/plugins`, where the UI discovers them, and serves their files at `/ui/plugins/<plugin>/` to signed-in users. Read once at boot. Boot fails when the directory cannot be read; a plugin that does not validate is skipped and listed at `/api/v2/plugins/importErrors`. Empty serves only the built-in plugin. Helm: `ui.plugins.volume`. See [UI plugins](/operate/ui-plugins/). |
| `DEXAFLOW_UI_HIDE_PAUSED_DAGS_BY_DEFAULT` | `ui.hide_paused_dags_by_default` | bool | `false` | both | Hides paused DAGs in the DAG list until the user shows them, as Airflow's setting of the same name (#1930). Helm: `ui.hidePausedDagsByDefault`. |
| `DEXAFLOW_UI_REQUIRE_CONFIRMATION_DAG_CHANGE` | `ui.require_confirmation_dag_change` | bool | `false` | both | Makes the UI ask for confirmation before it pauses, unpauses or triggers a DAG (#1930). Helm: `ui.requireConfirmationDagChange`. |
| `DEXAFLOW_UI_DEFAULT_WRAP` | `ui.default_wrap` | bool | `false` | both | Wraps long log lines by default in the log view (#1930). Helm: `ui.defaultWrap`. |
| `DEXAFLOW_UI_DASHBOARD_ALERT` | `ui.dashboard_alert` | string | _(empty)_ | both | Banners on the UI home page, as a JSON array of objects with `text` and `category` (`info`, `warning` or `error`), the shape of Airflow's `dashboard_alert` (#1930). Boot fails on another key, an empty text or another category. Empty shows none. Helm: `ui.dashboardAlerts`, a list rendered as JSON. |
| `DEXAFLOW_UI_RERUN_WITH_LATEST_VERSION` | `ui.rerun_with_latest_version` | string | _(empty)_ | both | Default of the "run on the latest version" switch in the clear and backfill dialogs: `true` or `false` (#1930). Empty keeps each dialog's own default. Helm: `ui.rerunWithLatestVersion`. |
| `DEXAFLOW_UI_EXTERNAL_LOG_URL` | `ui.external_log_url` | string | _(empty)_ | both | URL template of an attempt's logs in another system, such as Kibana, Grafana or Datadog (#1930): the log view then shows a button that opens it, through `GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}`. The placeholders `{dag_id}`, `{run_id}`, `{task_id}`, `{try_number}` and `{map_index}` are replaced, each escaped as one URL value. Must be an absolute http(s) URL; boot fails on another scheme or an unknown placeholder. Empty shows no button. Helm: `ui.externalLog.url`. |
| `DEXAFLOW_UI_EXTERNAL_LOG_NAME` | `ui.external_log_name` | string | _(empty)_ | both | Label of the external log button, such as `Kibana`. Needs `ui.external_log_url`. Helm: `ui.externalLog.name`. |

<!-- END GENERATED configref -->

### Branding the UI

The bundled UI reads its look from `theme` in `/ui/config`, so a theme changes
colors, fonts and the navigation icon without touching the bundle. This example
uses a blue brand palette and the Outfit and JetBrains Mono fonts, and loads the
fonts from Google Fonts:

```yaml
ui:
  theme:
    tokens:
      colors:
        brand:
          "50":  { value: "#eff6ff" }
          "100": { value: "#dbeafe" }
          "200": { value: "#bfdbfe" }
          "300": { value: "#93c5fd" }
          "400": { value: "#60a5fa" }
          "500": { value: "#3b82f6" }
          "600": { value: "#2563eb" }
          "700": { value: "#1d4ed8" }
          "800": { value: "#1e40af" }
          "900": { value: "#1e3a8a" }
          "950": { value: "#172554" }
      fonts:
        heading: { value: "Outfit, system-ui, sans-serif" }
        body:    { value: "Outfit, system-ui, sans-serif" }
        mono:    { value: "'JetBrains Mono', ui-monospace, monospace" }
  stylesheetUrls:
    - "https://fonts.googleapis.com/css2?family=Outfit:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap"
```

Set all eleven `brand` shades: the UI uses different shades for buttons,
selections and the navigation highlight, on the light and the dark theme. The UI only
exposes part of its styling through the theme; anything else is a `globalCss`
rule, and holds only as long as the bundle keeps the selector it targets.

### UI behavior and an external log link

From 0.6.3 ([#1930](https://github.com/dexadata/dexaflow/issues/1930)) a few
`/ui/config` switches of the UI are settings: hiding paused DAGs by default,
confirming a pause or a trigger, wrapping log lines, the default of "run on the
latest version", banners on the home page, and a button in the log view that
opens the attempt's logs in another system. In the Helm chart:

```yaml
ui:
  hidePausedDagsByDefault: true
  requireConfirmationDagChange: true
  dashboardAlerts:
    - text: "Maintenance window on Sunday 02:00 to 04:00 UTC"
      category: warning
  externalLog:
    name: Kibana
    url: "https://logs.example.com/search?dag={dag_id}&run={run_id}&task={task_id}&try={try_number}"
```

The server fills the placeholders of `externalLog.url` when the user clicks the
button, escaping each value, so a run id with `+` or `:` reaches the other
system intact. It only builds the address: Dexaflow does not ship the logs
there, so point it at the system your log collector already feeds.

### A UI of your own

A program that runs the control plane with
[`pkg/server`](/reference/go/pkg-server/) can serve a web UI of its own with
`server.WithUIServer` in place of the embedded one. The server mounts the UI's
static handler under `/static/` and serves its index page for every other GET
that matches no API route, only once the visitor has a valid session: a
visitor without one is sent to the server's sign-in page first. The `ui.*`
keys that brand the embedded UI do not apply to it, and boot logs
`ui: server from options`.

### Trusted-issuer handoff

When Dexaflow is part of a larger platform that already signs its users in,
the platform can open a Dexaflow UI session for them without Dexaflow storing a
password and without the platform holding Dexaflow's signing secret:

1. The platform's issuer signs a short-lived JWT with its own key, carrying
   `iss`, `aud`, `sub`, `iat`, `exp`, a unique `jti`, the tenant claim and,
   optionally, `email`. It publishes the public key as a JWKS.
2. The browser posts that token to `POST /api/v2/auth/session` as the form
   field `token`, with the page to open as `next` (a same-origin path), from a
   page on one of `allowed_origins`. An auto-submitting form is the usual way,
   because a token in a URL ends up in logs and history.
3. Dexaflow verifies the token, finds the active user linked to
   (`issuer:<name>`, `sub`) in the token's tenant, sets the same session cookie
   a password or SSO login sets, and redirects to `next` with `303`.

The token never creates a user and never grants roles: the user must already
exist and be linked to the issuer, and its roles are the ones Dexaflow holds.
Refusals set no cookie and answer `400` (no token), `401` (token rejected),
`403` (origin not allowed, or no active linked user in that tenant), `429`
(more than 30 posts a minute from one address) or `500`, with the reason in
the server log and the audit trail (`issuer.login.success` /
`issuer.login.failure`), never in the response body. With an external sign-in
URL set, only a stable code reaches the browser, as described next.

With `DEXAFLOW_AUTH_EXTERNAL_SIGNIN_URL` set, a refusal
sends the browser back to that URL with `303 See Other` instead of leaving it
on a JSON error page, with a stable `error` code appended to the URL's own
query (`https://portal.example.com/sign-in?lang=pt-BR&error=user_not_linked`).
Your page can show a message for the code; it must not post a new token on its
own when `error` is present, or a lasting refusal becomes a redirect loop. The
parameter is not authenticated: anyone can link to your page with any
`?error=` value, so map the known codes below to fixed messages and never print
the value back. An `error` parameter already in the configured URL is replaced,
not duplicated. Request metrics and traces count a redirected refusal under the
status it stands for (`dexaflow.refusal_status` on the span), not as a `303`.

| Refusal | Without the URL | `error` with the URL |
|---|---|---|
| Too many posts from one address | `429` | `rate_limited` |
| `Origin` missing or not in `allowed_origins` | `403` | `origin_not_allowed` |
| No `token` field | `400` | `token_missing` |
| Token already used (or the server could not record its `jti`) | `401` | `token_replayed` |
| Token without `iat`, issued in the future, or living longer than `max_lifetime_seconds` | `401` | `token_lifetime` |
| Tenant claim missing or not in `allowed_tenants` | `401` | `tenant_not_allowed` |
| Any other bad token (signature, issuer, audience, expired, no `sub` or `jti`) | `401` | `invalid_token` |
| Subject not linked to the issuer | `403` | `user_not_linked` |
| Linked user deactivated | `403` | `user_inactive` |
| User linked in another tenant than the token names | `403` | `tenant_mismatch` |
| Token for a tenant posted on another tenant's host ([host binding](#binding-sessions-to-tenant-hosts)) | `403` | `host_tenant_mismatch` |
| Dexaflow could not look up the user or open the session | `500` | `server_error` |
| The issuer's JWKS could not be downloaded, so the token was not checked | `503` (with `Retry-After` when answered as a problem) | `server_error` |

A JWKS outage writes no `issuer.login.failure` audit row: the token was never
checked, so it is not a failed sign-in. It is logged at error level instead.

The code is the only thing added to the URL: never the token, the subject,
the email, the tenant or the origin. The redirect always goes to the
configured URL and nowhere a request names. The audit event and the server log
are the same either way, and the request's log line keeps the refusal's status
as `refusal_status` and its level. A caller whose `Accept` asks for
`application/json` or `application/problem+json` and not `text/html` is a
script rather than a browser, and keeps the problem response with the status
above even with the URL set.

Only pages on `allowed_origins` can post a handoff: browsers send `Origin` on
every cross-site form post, and Dexaflow refuses any other, so a page elsewhere
cannot sign a visitor in as someone else. A token must also have been issued
no later than a minute from now and live no longer than
`max_lifetime_seconds` (120 seconds unless set, at most 600). Each token opens
one session: a second post of the same `jti` is refused until the token
expires. That memory is per server process, so with several replicas a token
could be accepted once by each; the short lifetime is what bounds that
window. Mint each token right before posting it, and never put one in a URL.

### Binding sessions to tenant hosts

When you serve each tenant on its own host (`acme.example.com`,
`globex.example.com`) in front of one Dexaflow, set `host_pattern` so a
session works only on its own tenant's host:

```yaml
auth:
  trusted_issuer:
    # ... the handoff keys above ...
    host_pattern: "{tenant}.example.com"
```

With it set:

- A handoff is accepted only when the request's host is the pattern with the
  token's tenant in place of `{tenant}`. On any other host it answers `403`
  (or redirects to the external sign-in with `error=host_tenant_mismatch` when
  one is set), sets no cookie, and records `issuer.login.failure` with reason
  `host_tenant_mismatch`.
- A request that authenticates with the session cookie is accepted only on the
  host of the session's tenant, however the session was opened (handoff,
  password or single sign-on). On any other host the API answers `401` and the
  UI sends the browser to sign in, and both clear the cookie. A password or
  single sign-on login for the `default` tenant then works only on
  `default.example.com` (with the pattern above).
- A token in the `Authorization` header (the CLI, API clients, a
  [trusted-issuer bearer](#trusted-issuer-bearer-tokens)) is not bound to a
  host: it never travels on its own the way a cookie does.

The host is the request's `Host` header, compared without the port unless the
pattern names one, and ignoring case. Behind an ingress that rewrites `Host`,
list the ingress in `server.trusted_proxies`: the `X-Forwarded-Host` it sets is
then used, and only from those peers. This also stops a session that a page
on one tenant's host plants for its own tenant from being used on another
tenant's host.

### Trusted-issuer bearer tokens

A client that calls the API itself, such as a remote MCP client
([ADR 0050](/project/adrs/0050-mcp-server/) D9), sends a token on every request
and cannot use the one-use browser handoff. With `bearer_audiences` set, the
same trusted issuer can mint tokens for it:

```yaml
auth:
  trusted_issuer:
    # ... the handoff keys above ...
    bearer_audiences: [leoflow-mcp]
    bearer_max_lifetime_seconds: 300   # 0 uses 900
```

A request whose `Authorization: Bearer` token is not one Dexaflow signed is
checked against the issuer's JWKS: signature, `iss`, an `aud` listed in
`bearer_audiences` and not the handoff `audience`, `exp`, an `iat` no later
than a minute from now, `exp - iat` within `bearer_max_lifetime_seconds`, a
`sub`, and an allowed tenant. There is no `jti` rule: the token is reused until
it expires. On every request Dexaflow then reloads the active user linked to
(`issuer:<name>`, `sub`) in the token's tenant, with the roles Dexaflow holds,
so deactivating or unlinking the user ends its access on the next request,
whatever the token's expiry.

Anything wrong answers `401`, the same as a bad Dexaflow token; the reason
stays in the server log. A token that does not name the issuer and a bearer
audience is refused before any signature check. When the token could not be
checked at all, because the issuer's JWKS or Dexaflow's user store is
unreachable, the answer is `503` with `Retry-After`, so the client waits and
retries instead of signing in again. A token that verified but names no active linked user in its tenant is
also recorded in the audit trail as `issuer.bearer.failure`. The bearer is read
from the `Authorization` header only, never from the session cookie, and a
handoff token is never accepted as a bearer, nor a bearer as a handoff.

Dexaflow caches the issuer's keys and downloads the JWKS again only when a
token names a key it does not hold, at most once every 30 seconds, for the
handoff and the bearer together. A forged token therefore cannot make
Dexaflow call your issuer on every request. After you rotate keys, tokens
signed with the new key can be refused for up to 30 seconds; publish the new
key in the JWKS before you sign with it.

Keep bearer tokens short-lived. Dexaflow cannot revoke one before it expires,
only the user behind it; an MCP gateway that mints one per client for a few
minutes and caches it is the intended shape.

#### Scopes

A bearer token's `scope` claim, a space-separated string as in RFC 9068,
narrows what it may do ([ADR 0067](/project/adrs/0067-mcp-run-control-scopes-source-mode/)),
so a user can grant a client less than their own rights:

| Scope | Grants |
|---|---|
| `dexaflow:read` | Every route that needs a `read` permission, plus the control-plane health and version (`/api/v2/monitor/health`, `/api/v2/monitor/executor`, `/api/v2/version`) and the import errors feed. |
| `dexaflow:run` | Triggering a run, setting a run's state, clearing or marking task instances, and pausing or unpausing a DAG. |
| `dexaflow:deploy` | Registering a DAG version (`POST /api/v2/dags/{id}/versions`) and setting the current version (`PUT /api/v2/dags/{id}/currentVersion`), plus the reads a deploy makes: the DAG list, a DAG, its details and its versions ([ADR 0074](/project/adrs/0074-scoped-api-tokens/)). |

- The scope check runs after the role check, and both must pass. A viewer's
  token with `dexaflow:run` still cannot trigger.
- No scope implies another, with one exception: `dexaflow:deploy` opens the
  reads a deploy makes (listed above). A client that runs and reads needs both.
- A token **without** a `scope` claim may only read. A claim that is not a
  string is refused with `401`.
- Every other write (connections, variables, pools, users, deleting a DAG or
  a run, the IDE) is refused to a bearer token whatever its scopes. Use the UI
  or a Dexaflow token for those.
- Routes that check no permission of their own (the UI's dashboard and
  menus, `/ui/auth/me`, and the screens Dexaflow only stubs) are refused to a
  bearer token whatever its scopes, so a route added without a permission
  check never ignores a token's scopes.
- A refusal is `403` with a detail that names the missing scope.
- The same scopes narrow Dexaflow's own API tokens (`dexaflow auth create-token
  --scope deploy`, [ADR 0074](/project/adrs/0074-scoped-api-tokens/)): a deploy
  token carries `dexaflow:deploy` alone. See
  [credentials for the control plane](/operate/cicd-deploy/credentials/#credentials-for-the-control-plane).
- Pausing and unpausing is `PATCH /api/v2/dags/{id}` with
  `{"is_paused": true}` or `false`. A body without `is_paused` is refused
  with `400` rather than read as an unpause.

Dexaflow tokens and the sessions the browser handoff opens carry no scopes;
only their roles decide.

#### Deploys through the issuer only

An operator whose deployments belong to a platform (a CD system, a
review-and-approve service) can make that platform the only way to deploy, so
nobody skips its checks and audit by calling the API directly. Set a deploy
audience, minted by the issuer for that platform only:

```yaml
auth:
  trusted_issuer:
    # ... the handoff keys above ...
    deploy_audience: dexaflow-deploy
```

Then `POST /api/v2/dags/{id}/versions`, its dry run
(`POST /api/v2/dags/{id}/versions/dry_run`),
`PUT /api/v2/dags/{id}/currentVersion` (rollback) and
`DELETE /api/v2/dags/{id}` (an undeploy) accept only a bearer of the trusted
issuer whose `aud` is `deploy_audience` alone and that carries
`dexaflow:deploy`, and the linked user's roles must still allow it (`deploy`
or `write` on dags; `write` on dags to delete). Every other credential is refused with `403`,
a detail saying that deploys go through the trusted issuer and the header
`Dexaflow-Deploy-Via: trusted-issuer`, whatever its roles and scopes: a UI
session, a password login token, an API token (`dexaflow auth create-token
--scope deploy` included), a bearer of one of the `bearer_audiences`, a token
whose `aud` names the deploy audience next to another audience, the session a
handoff opens, and the `auth.dev_no_auth` principal. `dexaflow deploy` turns
that `403` into a message that says so. Reads, run control and every other
route are unchanged. Pausing and unpausing a DAG (`PATCH /api/v2/dags/{id}`)
stays under roles and the `dexaflow:run` scope on purpose: it is run control,
not a deploy, so an operator can still stop a DAG without the platform.

- The deploy audience is a bearer audience of its own: it turns the bearer
  checks above on even with no `bearer_audiences`, and its tokens follow the
  same rules (lifetime, linked user, tenant, no `jti` rule).
- A deploy-audience token gets the scopes it carries, like any bearer. Mint
  it with `dexaflow:deploy` alone, so it reaches only the deploy routes and
  the reads a deploy makes; with more scopes it can do more, as any bearer can.
- A deploy token's `aud` is the deploy audience alone (a string, or an array
  of that one entry). A token minted for the deploy audience and another
  bearer audience, such as `[leoflow-mcp, dexaflow-deploy]`, is an ordinary
  bearer of that other audience and is refused on these routes, so the
  client it was minted for cannot deploy with it. Audiences are compared
  exactly, case included.
- `deploy_audience` must differ from `audience` and from every
  `bearer_audiences` entry, so neither a handoff token nor another client's
  bearer is ever a deploy token, and has no surrounding spaces. The server
  refuses to start otherwise, and when the trusted issuer itself is not
  configured. The Helm chart refuses to render `deployAudience` without
  `issuer`.
- Nothing else registers a version or changes the current version: the UI's
  version screens only read, and the MCP server has no deploy tool (it reads
  and controls runs through the same API with its client's token).

### Operator service API

An operator that serves several organizations from one Dexaflow (a hosting
provider, an internal platform team) creates tenants and their users from its
own automation instead of writing to the database. Creating a tenant besides
`default` needs `tenancy.mode: multi` ([Multitenancy](/operate/multitenancy/)). With `auth.service_token`
set, the endpoints below accept `Authorization: Bearer <service token>`; a
user session never reaches them. Each is idempotent.

`PUT /api/v2/service/tenants/{tenant}` with an optional
`{"display_name": "Acme Corp"}` creates the tenant (1-63 lowercase letters,
digits or `-`) with the same built-in roles, role permissions and default pool
as the `default` tenant, copied from it so every tenant's ladder stays equal.
It answers `201` when the tenant is new and `200` when it already existed; a
second call fills in anything missing and, apart from `default_pool_slots`
below, changes nothing else. On a single-tenant install, a name that does not
exist yet is refused with `403`.

The same body may carry `"default_pool_slots": 8` to size the tenant's
`default_pool`, the slot cap every task without an explicit pool shares within
the tenant. Without it a new tenant gets the `default` tenant's size (128
unless an operator changed it), which on an engine shared by many tenants lets
each of them run that many tasks at once. Given on a later call, it re-sizes
the existing pool, including a size a tenant admin set through the pools API,
so an automation that re-applies its tenants should send the size it wants to
keep; left out, the pool is not touched. It must be a whole number from 1 to
2147483647 (`400` otherwise), and the audit entry records it. It sets the pool's size,
not a ceiling on the tenant: a tenant role that may write pools (`operator`,
`admin`) can still resize it or create other pools. Pools apply to the cluster
edition only; Dexaflow Local ignores the value.

The same body may also carry tenant limits, each a whole number from 0 to
2147483647 (`400` otherwise), where `0` means unlimited:

| Field | Limit | Enforced when |
|---|---|---|
| `max_dags` | DAGs the tenant may register | a DAG version is registered (`POST /api/v2/dags/{dag_id}/versions`) for a DAG the tenant does not have yet; new versions of its existing DAGs are always accepted |
| `max_runs_per_day` | DAG runs, manual and scheduled together, the tenant may create in one UTC calendar day (00:00 to 24:00 UTC) | a run is triggered (`POST /api/v2/dags/{dag_id}/dagRuns`) or the scheduler creates a scheduled run |
| `min_schedule_interval_seconds` | shortest gap a DAG's schedule may leave between two consecutive runs | a DAG version is registered |
| `max_task_pool_slots` | largest `pool_slots` (the task's `size` in `dexaflow.yaml`, [ADR 0066](/project/adrs/0066-weighted-pool-slots-and-resource-unit/)) any task of a DAG may have | a DAG version is registered; the detail names the task, its size and the limit |

A tenant created without limits has none, and a later call changes only the
limits it carries: one left out keeps its value, so existing automation that
sends only `display_name` or `default_pool_slots` is unaffected. The audit
entry records each limit given.

A request a limit refuses answers `403` with a detail that names the limit,
for example `the tenant reached its limit max_runs_per_day of 50 for today
(UTC)`. A scheduled run the daily limit refuses is skipped, not failed: the
scheduler logs one warning per tenant and day and counts it in
`dexaflow_scheduler_decisions_total{decision_type="tenant_daily_run_cap"}`, and the slot
is created on a later tick once the UTC day turns (with `catchup`, the slots
missed in between are created too, and count against the new day; without it,
they show as failed missed runs, which count against no day: see
[missed schedule slots](/concepts/core-concepts/#late-runs-and-missed-schedule-slots)).

How each limit is measured:

- The daily run count is kept on the tenant and charged in the same
  transaction that creates the run, so concurrent triggers can never take the
  tenant past the limit, and deleting a DAG or a run does not give runs back.
  Counting starts when the limit is set; runs created earlier that day do not
  count.
- The schedule gap is computed from the cron expression: the shortest gap
  between consecutive fire times inside a day and across days, including the
  days it skips (`0 9 * * 1-5` is 24 hours, `0,59 0,23 * * *` is one minute,
  across midnight). `@every <duration>` is its duration. Manual DAGs, `@once`
  and `@continuous` are not limited. Times are UTC; with `CRON_TZ`, the two
  days a year the clocks change differ: a gap that spans the change is an hour
  shorter or longer, a time inside the repeated hour fires twice, one hour
  apart (`30 1 * * *` in `Europe/London` fires at 00:30 and 01:30 UTC on the
  last Sunday of October), and a time inside the skipped hour does not fire
  that day.
- `max_task_pool_slots` compares each task's `pool_slots` (1 when unset). A
  platform that sizes each tenant's `default_pool_slots` sets it to the same
  number, so a task that could never fit the pool is refused when it is pushed
  instead of waiting forever.
- `max_dags` counts the tenant's DAGs. Two different new DAGs registered at
  the same moment while the tenant is one below the limit can both be
  accepted; it is checked, not locked, like `max_active_runs`.

Lowering a limit never removes anything: a tenant above a new `max_dags`
keeps its DAGs (and can update them) but cannot add more, and a DAG whose
schedule is now too frequent, or whose task is now larger than
`max_task_pool_slots`, keeps running until its next registration.

`PUT /api/v2/service/tenants/{tenant}/users/{subject}` with
`{"email": "ana@acme.com", "roles": ["operator"]}` makes sure a user with no
password exists in the tenant, linked to the [trusted
issuer](#trusted-issuer-handoff) under that subject, with exactly those roles.
It answers `201` for a new user and `200` for an existing one, whose roles it
sets to the list given. It needs `auth.trusted_issuer` (`409` otherwise),
answers `404` for an unknown tenant, `422` for a role the tenant does not have,
and `409` for a subject already linked in another tenant or an email already
used by another user of the tenant, such as a password account. A tenant the
trusted issuer may not sign in to (`auth.trusted_issuer.allowed_tenants`) is
`403`. The user signs in only through the trusted issuer's handoff.

`PUT /api/v2/service/tenants/{tenant}/suspension` with
`{"mode": "hold", "reason": "contract ended"}` suspends the tenant (`mode` is
`hold`, `drain` or `stop`, below). From then
on it gets no new run: a triggered run answers `409` with the reason, for
example `the tenant is suspended: contract ended`, and the scheduler leaves
the tenant's DAGs out of its list. Work already queued or running finishes.
The tenant's DAGs keep their own paused flag, so nothing about them changes
and lifting the suspension restores exactly what the tenant had. Its users
still sign in and read; DAG versions can still be registered.

The mode says how much of the tenant's work stops, each one adding to the
one before:

| Mode | New runs | Ready tasks | Queued and running task instances |
| --- | --- | --- | --- |
| `hold` | none | dispatched | finish |
| `drain` | none | stay scheduled; a queued run is not started | the attempts already dispatched finish |
| `stop` | none | stay scheduled; a queued run is not started | failed, as a mark failed does |

Under `stop` the call fails the tenant's queued and running task instances
with `stopped: the tenant was suspended in stop mode`, and the scheduler
repeats it on every tick while the tenant is stopped, so a task dispatched
while the call ran is stopped too. Each attempt learns it on its next
heartbeat (15 seconds by default): the control plane answers that it must
terminate and the agent kills the task's processes, as after a mark failed. A
task with retries left goes to `up_for_retry` and, like every ready task of a
drained or stopped tenant, waits scheduled until the tenant is resumed; one
without retries stays failed, and its run fails like any other. Lifting the
suspension dispatches the scheduled tasks and starts the queued runs on the
next tick. A tick counts each stop it applies in
`dexaflow_scheduler_decisions_total{decision_type="tenant_stopped"}`, and a
stop it could not write in `decision_type="tenant_stop_error"`, retried on the
next tick.

Any other mode answers `400`. The reason is optional, at most 500 bytes, and
is shown to the tenant's users in the refusal, so it should say what they can
do, not why internally. A second call changes the mode or the reason and keeps
the time the suspension started. The answer, and
`GET` on the same path, is
`{"tenant": "acme", "suspended": true, "mode": "hold", "reason": "...", "suspended_at": "..."}`,
or `{"tenant": "acme", "suspended": false}`. `DELETE` on the same path lifts
the suspension and answers `204`, also when the tenant was not suspended; each
DAG's due slot is created on the next scheduler tick, and with `catchup` the
slots missed while suspended are created too. An unknown tenant is `404`.

A suspension that lands while the scheduler is creating runs for the tenant is
caught when the run is created: the run is not created, the scheduler logs one
warning for the tenant and counts it in
`dexaflow_scheduler_decisions_total{decision_type="tenant_suspended"}`.

`GET /api/v2/service/usage?after=<cursor>&limit=<n>` reads the usage events
of every tenant ([ADR 0096](/project/adrs/0096-task-attempt-usage-events/)):
one event each time a task attempt reaches an attempt-ending state
(`success`, `failed`, `skipped`, `upstream_failed`, `removed`,
`up_for_reschedule`), written by the database in the transaction that made
the change ([how to use them](/operate/usage-events/)). It answers `404`
while `usage.events.enabled` is off. The answer
is `{"events": [...], "next_cursor": "...", "has_more": true}`, at most
`limit` events (default 500, at most 5000); each event carries `cursor`,
`tenant`, `dag_id` and `run_id` (empty once the tenant or the run is
deleted), `task_instance_id`, `task_id`, `map_index`, `try_number`,
`attempt_epoch`, `revision`, `state`, `previous_state`, `pool_slots` (the
task's size), `started_at` and `ended_at` (both null when the task never
started; `ended_at` is the time of the change that ended the attempt when
the task has no end time of its own, as for a reschedule poke),
`last_failure_kind` (`infra` when an infrastructure fault, not the task,
failed it; left out otherwise), and `recorded_at`. The duration is
`ended_at` minus `started_at` when both are set. An attempt whose process
ran also carries `cpu_seconds` and `peak_memory_bytes`, which the agent
measures, and an attempt whose process reports its volume
([ADR 0126](/project/adrs/0126-native-engine-runtime/)) carries
`rows_read`, `rows_written`, `bytes_read` and `bytes_written`; each is left
out when it was not measured, which is not the same as `0`.

How to consume it:

- Start without `after`, then pass the `next_cursor` of each answer, also of
  an empty one: it is the same cursor, so it can be stored every time. The
  cursor is opaque.
- Delivery is at least once. The key of an event is `task_instance_id`,
  `try_number`, `attempt_epoch` and `revision`: dedupe on it, and keep the
  highest revision of an attempt as its state, since a user marking a task
  `success` or `failed` after it ended writes the next revision. To bill per
  try rather than per execution, group on `task_instance_id` and
  `try_number`. Each poke of a sensor in reschedule mode is its own attempt.
- An event is served only once every transaction older than it has
  finished, so a later page never brings an event that sorts before a cursor
  already returned. A long transaction anywhere in the database delays
  events, never loses them; `dexaflow_usage_events_lag_seconds` shows by how
  much.
- Events are deleted after `retention.usage_events_days` (default 30). A
  cursor older than what is kept answers `410` with `oldest_cursor`: the
  events between the two are lost, and the consumer resumes from there.

Every call that reaches the database is recorded in the audit trail, as
`service.tenant.ensure` (with whether the tenant was created),
`service.user.ensure` (with the subject, email, roles and whether the user was
created), `service.tenant.suspend` (with the mode and reason) and
`service.tenant.resume`, each with outcome `success` or `failure`.

The service token is a root-level credential: whoever holds it can create
tenants and grant any role, `admin` included, in every tenant the trusted
issuer covers. Keep it in a Secret, give it only to the automation that
provisions tenants, and rotate it by changing the Secret and restarting. It
also reads the usage of every tenant; the usage route is a read and is not
audited.

### Alert destinations

An on-failure alert ([alerting](/author-dags/alerting/)) is posted by the control
plane to the URL, with the headers, of a connection the DAG's tenant manages.
When tenants that do not trust each other share one engine, that URL is
untrusted input: it can name the control plane's own loopback, a private
service in the cluster, or the cloud metadata endpoint.

Set `scheduler.alerts.block_private_destinations: true` (env
`DEXAFLOW_SCHEDULER_ALERTS_BLOCK_PRIVATE_DESTINATIONS`, chart
`config.alerts.blockPrivateDestinations`) to refuse those destinations. The
check runs on the address the control plane is about to connect to, after DNS
resolution, so a host name that resolves to an internal address is refused even
if it resolved to a public one earlier (DNS rebinding), and every redirect hop
is checked the same way (at most three redirects are followed). A NAT64
(`64:ff9b::/96`) or 6to4 address is checked as the IPv4 address it carries, so
an IPv6-only cluster behind DNS64 still reaches a public IPv4-only endpoint.
The block also covers the Azure host endpoint `168.63.129.16`, which looks
public but is node-local. With the block on, alert requests are dialed directly
and do not use the `HTTP_PROXY` / `HTTPS_PROXY` environment, since through a
proxy the real destination could not be checked. A refused alert is logged and
counted as a failed delivery, like any other send error.

The Helm chart turns the block on under the `cluster` install profile, which a
fresh install gets, and leaves it to the server default (off) under `legacy`.
A value set in `config.alerts.blockPrivateDestinations` wins over the profile.

If an alert endpoint legitimately lives on a private network (an on-premises
chat server, for example), list its range in `scheduler.alerts.allowed_cidrs`
(chart `config.alerts.allowedCIDRs`). A range broad enough to include loopback
or a metadata endpoint is accepted but logged as a warning at startup.

### Trusted proxies and the client IP

By default Dexaflow trusts **no** proxy: `X-Forwarded-For` is ignored and the
client IP (used by the login rate-limiter and the audit log) is the direct peer.
This is the safe default: it stops a spoofed `X-Forwarded-For` from forging the
client IP, and is correct for Dexaflow Local (exposed directly) and for any deployment
reached without a reverse proxy.

When the API runs **behind a reverse proxy or ingress**, set
`server.trusted_proxies` (env `DEXAFLOW_SERVER_TRUSTED_PROXIES`) to the proxy's
IP or CIDR: e.g. your ingress controller's pod CIDR. Only then is the left-most
`X-Forwarded-For` entry honored, so rate-limiting and audit see the real client
instead of the proxy. **Do not** set this to a broad private range (e.g. all of
`10.0.0.0/8`) in a cluster where task pods run: a task pod inside that range
could then spoof the client IP. Scope it to the ingress. An invalid value fails
secure (trust none) with a logged error.

The value is a list. Via the env var (the Helm chart's only override path: it
ships no server config file) set it **comma-separated**, e.g.
`DEXAFLOW_SERVER_TRUSTED_PROXIES=10.0.0.0/8,192.168.1.1`; viper splits it back
into a list. In the chart set the `config.trustedProxies` value (a YAML list) and
it is rendered comma-joined for you. In a config file it is an ordinary YAML list.

## Other environment variables

The variables below are read directly by one binary instead of through the
config file, so they have no config key. Like every other variable, each also
works with the `LEOFLOW_` prefix.

### Server process (`dexaflow-server`)

<!-- BEGIN GENERATED configref env server -->

| Variable | Default | Purpose |
|---|---|---|
| `DEXAFLOW_CONFIG` | _(empty)_ | Path of the YAML config file `dexaflow-server` reads before the environment. Unset, the server runs on built-in defaults and environment variables alone. The Helm chart points it at a mounted ConfigMap when it has map-valued keys to deliver (`auth.oidc.tenant_claims`, `auth.oidc.role_mappings`). |
| `DEXAFLOW_LITE_VENVS_ROOT` | _(empty)_ | Dexaflow Local only, set by `dexaflow local`: the directory holding one virtual environment per DAG (`<root>/<dag_id>/bin/python`). The subprocess executor runs each task with its DAG's interpreter. |
| `DEXAFLOW_RELEASE_VERSION` | _(empty)_ | Not set by you: the release images of a GA promoted from its last rc carry it in their image configuration, and a binary built as that rc (`v0.6.0-rc.2`) then reports the release it names (`v0.6.0`), with "built as" the rc in `--version`. A binary that is not an rc of exactly that release ignores it ([ADR 0109](/project/adrs/0109-ga-promotes-the-rc-images/)). |

<!-- END GENERATED configref -->

### MCP server (`dexaflow-mcp`)

Each variable is the default of the flag named in its row; see the
[MCP server](/reference/mcp/) page.

<!-- BEGIN GENERATED configref env mcp -->

| Variable | Default | Purpose |
|---|---|---|
| `DEXAFLOW_SERVER_URL` | `http://localhost:8080` | Control plane base URL (`--server`). The CLI reads the same variable for `server_url`. |
| `DEXAFLOW_TOKEN` | _(empty)_ | Bearer token for the stdio transport. The http transport ignores it and uses each request's own bearer. The CLI reads the same variable for `token`. |
| `DEXAFLOW_MCP_TRANSPORT` | `stdio` | `stdio` or `http` (`--transport`). |
| `DEXAFLOW_MCP_LISTEN` | `:9099` | Listen address of the http transport (`--listen`). |
| `DEXAFLOW_MCP_UI_BASE_URL` | _(empty)_ | URL of the Dexaflow UI; when set, results carry links into it (`--ui-base-url`). |
| `DEXAFLOW_MCP_RUN_CONTROL` | `false` | Registers the run control tools (`--run-control`). Takes `true`/`false`, `1`/`0` or `t`/`f`; any other value stops the server. |
| `DEXAFLOW_MCP_PLAN_KEY_FILE` | _(empty)_ | File holding the key (at least 32 bytes) that signs run control plans (`--plan-key-file`). Required by `--run-control` on the http transport, the same file on every replica. |
| `DEXAFLOW_MCP_RESOURCE` | _(empty)_ | http transport: this endpoint's URL as clients reach it (`--resource`). |
| `DEXAFLOW_MCP_AUTHORIZATION_SERVERS` | _(empty)_ | http transport: comma-separated issuer URLs of the OAuth authorization servers for `--resource` (`--authorization-servers`). |
| `DEXAFLOW_MCP_SCOPES` | _(empty)_ | http transport: comma-separated scopes advertised in the protected resource metadata (`--scopes`). |

<!-- END GENERATED configref -->

### CLI (`dexaflow`)

The CLI reads `~/.dexaflow/config.yaml` (written by `dexaflow auth login` and
`dexaflow setup`). Keys with a variable can also be set from the environment,
which overrides the file; flags override both.

<!-- BEGIN GENERATED configref cli -->

| Key | Variable | Type | Default | Purpose |
|---|---|---|---|---|
| `server_url` | `DEXAFLOW_SERVER_URL` | string | `http://localhost:8080` | The control plane base URL used by push and auth create-token. |
| `token` | `DEXAFLOW_TOKEN` | string | _(empty)_ | The JWT bearer token persisted by `dexaflow auth login` and used by push and deploy when no --token flag or DEXAFLOW_TOKEN env is set. |
| `log_level` | `DEXAFLOW_LOG_LEVEL` | string | `info` | Reserved for CLI log verbosity (not yet wired). |
| `registry` | `DEXAFLOW_REGISTRY` | string | _(empty)_ | Reserved for the image registry used by image build (ADR 0003). |
| `parser_cmd` | `DEXAFLOW_PARSER_CMD` | string | `python3 -m leoflow_parser` | The command used to invoke the Python parser from compile. |
| `workspace` | _(config file only)_ | string | _(empty)_ | The default directory holding the user's DAG projects. |
| `lite_executor` | _(config file only)_ | string | _(empty)_ | The earlier name of local_executor, still read; local_executor wins when both are set. |
| `lite_port` | _(config file only)_ | int | _(empty)_ | The earlier name of local_port, still read; local_port wins when both are set. |
| `local_executor` | _(config file only)_ | string | _(empty)_ | The chosen executor: "subprocess" (local) or "k8s" (mini-cluster). |
| `local_port` | _(config file only)_ | int | _(empty)_ | The UI/API port for the Local control plane. |
| `admin_email` | _(config file only)_ | string | _(empty)_ | The Lite admin login created at bootstrap. |
| `admin_password_hash` | _(config file only)_ | string | _(empty)_ | The bcrypt hash of the generated admin password; the plaintext is shown once at setup and never stored (Lite only). |
| `jwt_secret` | _(config file only)_ | string | _(empty)_ | The per-install Lite JWT signing secret, generated by `dexaflow setup` (random, 64 hex chars) and persisted alongside the admin hash. |
| `secret_key` | _(config file only)_ | string | _(empty)_ | The per-install key encrypting connection passwords and extra at rest, generated by `dexaflow setup` (random, 64 hex chars). Lite reads it from this file only: an exported DEXAFLOW_SECRET_KEY does not replace it. |
| `secret_key_previous` | _(config file only)_ | string | _(empty)_ | A comma-separated list of decrypt-only predecessors. `dexaflow lite migrate-key` writes it while a migration is unfinished and removes it once every stored secret was moved and re-checked; an operator may also set it by hand. |

<!-- END GENERATED configref -->

The CLI also reads these variables, which have no config key:

<!-- BEGIN GENERATED configref env cli -->

| Variable | Default | Purpose |
|---|---|---|
| `DEXAFLOW_SOURCE_PACKAGE_COMPILE` | _(empty)_ | Set to `1` by `dexaflow deploy` on the parser it runs for a source mode deploy that sends the project as a source package, never by hand: the parser then does not warn about local imports a build would leave out, since the package carries them. |
| `DEXAFLOW_USERNAME` | _(empty)_ | Default of `--username` for `dexaflow auth create-token`. |
| `DEXAFLOW_PASSWORD` | _(empty)_ | Default of `--password` for `dexaflow auth create-token` and `dexaflow auth create-user`. Prefer `--password-stdin`. |
| `DEXAFLOW_IAP_TOKEN` | _(empty)_ | A Google ID token for a control plane behind Identity-Aware Proxy, sent as `Proxy-Authorization` over `https` only, so IAP lets the request through and `Authorization` keeps carrying the Dexaflow token (ADR 0120). For a service account: `gcloud auth print-identity-token --audiences=OAUTH_CLIENT_ID --include-email`. See [Run on GKE behind Identity-Aware Proxy](/operate/gke-iap/). |
| `DEXAFLOW_EXPERIMENTAL_ENGINE` | _(empty)_ | Set to `1` to compile `streams:` in dexaflow.yaml, which run on Dexa Engine, an experimental runtime (ADR 0126). Unset, `compile`, `validate` and `deploy` refuse a project with streams. The server needs the same setting to accept them. See [Streams](/author-dags/streams/). |
| `DEXAFLOW_TARGET` | _(empty)_ | Named control plane a command uses when `--target` is not given; it beats the target selected for the workspace, and `--server` or `--server-url` beat it. See [Workspaces and targets](/operate/workspaces-and-targets/). |
| `DEXAFLOW_OIDC_TOKEN` | _(empty)_ | The OIDC token a CI provider minted for the job, which `dexaflow auth ci-token` exchanges for a short-lived deploy session. Pipelines written by `dexaflow ci init` set it when the control plane offers a CI OIDC issuer. See [Deploying without a stored token (CI OIDC)](/operate/cicd-deploy/credentials/#deploying-without-a-stored-token-ci-oidc). |
| `DEXAFLOW_TRUSTED_WORKSPACES` | _(empty)_ | Workspace roots whose `dexaflow.workspace.yaml` is read even when another user owns it, separated by the OS path-list separator (`:` on Linux and macOS), or `*` for every workspace. A CI container that runs as root over a checkout the runner owns typically sets `*`. See [Workspaces and targets](/operate/workspaces-and-targets/). |
| `DEXAFLOW_BUILD_INDEX_URL` | _(empty)_ | Not read from your environment: a build by `dexaflow deploy` or `dexaflow compile --build` sets it on the container tool's process only, to the package index URL with its credentials, and the build reads it as the `dexaflow_index_url` build secret ([ADR 0088](/project/adrs/0088-build-args-secrets-and-package-index/)). See [Builders](/operate/builders/). |

<!-- END GENERATED configref -->

### Set by Dexaflow on task processes

The control plane sets these on every task pod (or, in Dexaflow Local, on every agent
process) from the settings above. They are listed so you can recognize them
when debugging a task; do not set them yourself.

<!-- BEGIN GENERATED configref env task -->

| Variable | Default | Purpose |
|---|---|---|
| `DEXAFLOW_PYTHON` | `python` | Interpreter the agent runs Python tasks with. The Local subprocess executor sets it to the DAG's virtual environment; task images leave it unset. Not passed on to the task. |
| `DEXAFLOW_ENGINE_BASH` | _(empty)_ | Experimental, off by default. Read by the agent: a true value runs each `bash` task through the Dexa Engine binary, which renders the common template syntax natively and falls back to the Python runtime for the rest (#2943). The task base image ships the binary on `PATH` (#3046); without it the task runs as before and the agent logs why. Only `DEXAFLOW_ENGINE_BASH` is read. |
| `DEXAFLOW_ENGINE_BINARY` | `dexaflow-engine` | Experimental. The Dexa Engine program the agent starts for a `stream` task ([ADR 0126](/project/adrs/0126-native-engine-runtime/)) and, when `DEXAFLOW_ENGINE_BASH` is on, for a bash task: a path, or a name looked up on `PATH`. Only `DEXAFLOW_ENGINE_BINARY` is read. |
| `DEXAFLOW_TASK_STATE_SOCKET` | _(empty)_ | Set by the agent on every task it runs, never by an operator: the Unix socket the Python runtime sends `context["task_state_store"]` requests to. The agent forwards each with the attempt's credential, which the task never sees ([ADR 0124](/project/adrs/0124-task-state-store/)). |
| `DEXAFLOW_LOG_EVENTS` | _(empty)_ | Set to `1` by the agent on every task it runs, never by an operator: the Python runtime then writes each logging record and the task's error as one structured line, which the control plane stores with its level, logger, source and traceback for the log viewer. |
| `DEXAFLOW_BASH_OUTPUT_MARKER` | _(empty)_ | Set to `1` by the agent, never by an operator, on a BashOperator or `@task.bash` task when the Python runtime or the Dexa Engine runs the command: each writes a marker line right before bash replaces it, so their own lines are not taken for the command's last line, and a failure before the command is not taken for its exit code (#2996). |
| `DEXAFLOW_BASH_SPEC` | _(empty)_ | Set by the agent, never by an operator, on a BashOperator or `@task.bash` task the Python runtime runs: the operator's `env`, `append_env` and `cwd` as JSON, which the runtime renders and applies before it runs bash (#2996). |
| `DEXAFLOW_BASH_OUTPUT_PATH` | _(empty)_ | Set by the agent, never by an operator, on the Python runtime step that runs a bash task's `output_processor` after its command succeeded: the file holding the command's last line of output (#2996). |
| `DEXAFLOW_SOURCE_PACKAGE` | _(empty)_ | Set by the Kubernetes executor on a source-mode task pod whose version carries a source package, never by an operator: the projected file holding the package, base64 encoded. The agent checks it against `DEXAFLOW_SOURCE_PACKAGE_SHA256`, extracts it under `$TMPDIR` and runs the task from there ([ADR 0125](/project/adrs/0125-source-mode-packages/)). |
| `DEXAFLOW_SOURCE_PACKAGE_SHA256` | _(empty)_ | Set by the Kubernetes executor beside `DEXAFLOW_SOURCE_PACKAGE`, never by an operator: the hex SHA-256 the decoded package must have. It lives in the container's environment so a later patch of the pod's annotation cannot change it. |
| `DEXAFLOW_ATTEMPT_EPOCH` | _(empty)_ | Set by the agent on every task it runs, never by an operator: which execution of the try this attempt is (0 for a credential minted before epochs existed). With `LEOFLOW_TRY_NUMBER` it names the attempt, which scopes a stream's staging files ([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)). |
| `DEXAFLOW_TASK_METRICS_PATH` | _(empty)_ | Set by the agent on every task it runs, never by an operator: the file a task process may write one JSON object of outcome metrics to (`rows_read`, `rows_written`, `bytes_read`, `bytes_written`). The agent reads it after the process exits and sends it with the attempt's last report, with the CPU time and peak memory it measured itself, and the attempt's usage event carries them ([usage events](/operate/usage-events/#what-an-event-is)). Python and Bash tasks write none. |
| `DEXAFLOW_TASK_STOP_GRACE_SECONDS` | `10` | Read by the agent: the seconds a task it stops (pod deletion or preemption, `execution_timeout`, mark failed, a clear) gets between SIGTERM and the SIGKILL of its process group, so an operator's `on_kill` can cancel its external job. The executor sets it on a task pod, and the Local subprocess executor on its agent, when the task declares `termination_grace_period_seconds`, to that value less 20 s; `0` kills at once; capped at 40 ([ADR 0123](/project/adrs/0123-a-stopped-task-gets-sigterm-and-a-grace/)). |
| `DEXAFLOW_STREAM_TASK_FILE` | _(empty)_ | Set by the agent on a `stream` task, never by an operator: the path of the file with the attempt's identity and the stream spec the engine reads. Removed when the engine exits. |
| `DEXAFLOW_STREAM_CONNECTIONS_FILE` | _(empty)_ | Set by the agent on a `stream` task, never by an operator: the path of a file only the task's user can read, with the typed fields (host, port, database, user, secret, extras) of the connections the task declares ([ADR 0129](/project/adrs/0129-connector-contract-and-conformance/)). The engine starts from an allow list of variables, so it gets no `AIRFLOW_CONN_*`, `AIRFLOW_VAR_*`, agent token or other secret of the agent's environment. Removed when the engine exits. |
| `DEXAFLOW_STREAM_RESULT_FILE` | _(empty)_ | Set by the agent on a `stream` task, never by an operator: where the engine writes its result, which the agent pushes as the task's return value. |
| `DEXAFLOW_STREAM_SKIP_FILE` | _(empty)_ | Set by the agent on a `stream` task, never by an operator: where a data task the plan left without a split writes its reason before it exits with code 99; the agent then reports the attempt skipped (the static fan out of `data_tasks`, [ADR 0126](/project/adrs/0126-native-engine-runtime/)). Exit 99 with no file is an ordinary failure. |
| `DEXAFLOW_ENGINE_SCRATCH_DIR` | _(empty)_ | Set by the Local edition on the agent, never by an operator: a private directory for the contract files of a `stream` task, which the server removes once the agent process exits, however it exits. |
| `DEXAFLOW_CONTROL_PLANE_ADDR` | _(empty)_ | gRPC address of the control plane the agent dials, from `executor.agent_control_plane_addr` (or `server.grpc_addr`). |
| `DEXAFLOW_AGENT_TOKEN` | _(empty)_ | The agent's bearer token under the `envvar` agent token transport. |
| `DEXAFLOW_AGENT_TOKEN_TRANSPORT` | _(empty)_ | `exchange` when `auth.agent_token_transport` is `exchange`: the agent then reads a projected ServiceAccount token from `DEXAFLOW_AGENT_TOKEN_PATH` and exchanges it for its bearer. |
| `DEXAFLOW_AGENT_TOKEN_PATH` | _(empty)_ | Path of the projected ServiceAccount token under the `exchange` transport. |
| `DEXAFLOW_AGENT_INSECURE` | _(empty)_ | `false` makes the agent dial the control plane over TLS. Any other value, or unset, dials in plaintext. Set to `false` when the server has a gRPC certificate. The Kubernetes executor sets `false` and Dexaflow Local's subprocess executor sets `true`; an agent started with it unset logs a warning, because the unset default becomes TLS in v1.0.0. |
| `DEXAFLOW_AGENT_PARENT_PID` | _(empty)_ | Set by Dexaflow Local's subprocess executor to the server's process id. An agent whose parent is no longer that process stops retrying its reports once no server has answered for ten minutes, instead of until its credential expires. Unset in a pod. |
| `DEXAFLOW_AGENT_TLS_CA` | _(empty)_ | Path of the PEM CA bundle the agent verifies the control plane's certificate with, mounted from `executor.agent_tls_ca_configmap`. |
| `DEXAFLOW_TERMINATION_LOG_PATH` | _(empty)_ | File the agent writes its classified outcome to, the container termination message the reconciler reads when the agent could not report. |
| `DEXAFLOW_TASK_INSTANCE_ID` | _(empty)_ | Id of the task instance the pod runs. Visible to task code. |
| `DEXAFLOW_STAGING_DIR` | _(empty)_ | Mount path of the run's staging volume when the DAG enables `staging` ([ADR 0022](/project/adrs/0022-ephemeral-per-run-staging-volume/)). Visible to task code. |
| `DEXAFLOW_DBT_RESUME_DIR` | _(empty)_ | Dexaflow Local only, set by the subprocess executor: the directory a fused dbt group keeps the results of its attempt in, so a retry resumes it with `dbt retry` ([Retrying a fused group](/author-dags/dbt/#retrying-a-fused-group-resumes-it)). In a cluster the run's staging volume holds them instead. Visible to task code. |
| `DEXAFLOW_TASK_PGID_FILE` | _(empty)_ | Dexaflow Local only: file the agent records its task's process group in, so the server can stop a task its agent left behind. |
| `DEXAFLOW_WARM_WORKER` | _(empty)_ | `1` runs the agent as a warm worker that serves attempt after attempt ([ADR 0058](/project/adrs/0058-warm-worker-pools/)). |
| `DEXAFLOW_DAG_VERSION_ID` | _(empty)_ | DAG version a warm worker serves. Required with `DEXAFLOW_WARM_WORKER`. |
| `DEXAFLOW_POD_NAME` | _(empty)_ | The warm worker's own pod name, from the downward API. |
| `DEXAFLOW_MAX_ATTEMPTS_PER_WORKER` | _(empty)_ | Warm worker cap from `execution.max_attempts_per_worker`. `0` disables the bound. |
| `DEXAFLOW_MAX_WORKER_LIFETIME_SECONDS` | _(empty)_ | Warm worker lifetime cap from `execution.max_worker_lifetime`, in seconds. `0` disables the bound. |
| `DEXAFLOW_WORKER_IDLE_TTL_SECONDS` | _(empty)_ | Idle time after which a warm worker exits, from `execution.worker_idle_ttl`, in seconds. `0` disables the bound. |
| `DEXAFLOW_ATTEMPT_WATCHDOG_SECONDS` | _(empty)_ | Longest one attempt may run on a warm worker before the worker exits, from `auth.max_attempt_credential_lifetime`, in seconds. |
| `DEXAFLOW_WARM_ATTEMPT_HOME` | _(empty)_ | `1` gives every attempt on a warm worker its own `HOME` under the scratch directory, set when `execution.warm_read_only_root_filesystem` is on. |
| `DEXAFLOW_UPSTREAM_XCOM` | _(empty)_ | JSON map of ancestor task id to return value (the upstreams and the tasks they depend on), read by the runtime's `ti.xcom_pull`. Set for provider operators and Python tasks. |
| `DEXAFLOW_UPSTREAM_TASK_IDS` | _(empty)_ | JSON array of the task's ancestors (its upstreams and the tasks they depend on); with it, `ti.xcom_pull` raises for a task that is not one of them. |
| `DEXAFLOW_UPSTREAM_XCOM_OMITTED` | _(empty)_ | JSON array of upstreams whose value was too large for `DEXAFLOW_UPSTREAM_XCOM`; `ti.xcom_pull` raises for them unless `DEXAFLOW_UPSTREAM_XCOM_FILE` is set. |
| `DEXAFLOW_UPSTREAM_XCOM_FILE` | _(empty)_ | Path of a file in the attempt's scratch holding the whole upstream map, set when it does not fit in `DEXAFLOW_UPSTREAM_XCOM` (#2455). |
| `DEXAFLOW_XCOM_<NAME>` | _(empty)_ | One XCom input bound to the operator parameter `<name>`, as JSON. |
| `DEXAFLOW_XCOMFILE_<NAME>` | _(empty)_ | Path of a file in the attempt's scratch holding the XCom input bound to `<name>`, set instead of `DEXAFLOW_XCOM_<NAME>` when the value is over 96 KiB (#2455). |
| `DEXAFLOW_PROJECT_CONFIG_JSON` | _(empty)_ | The project's `dexaflow.yaml`, as JSON, passed by `dexaflow compile` to the DAG parser. |

<!-- END GENERATED configref -->

## Names from before the rename

Dexaflow was called Leoflow. Every name from that time keeps working, and none
is scheduled for removal. When both the current and the old name are present,
the current one wins.

| Current | Also accepted | When both exist |
|---|---|---|
| `dexaflow.yaml` | `leoflow.yaml` | `dexaflow.yaml` is used and a note is printed; `leoflow.yaml` is ignored. |
| `DEXAFLOW_*` variables | `LEOFLOW_*` variables | The `DEXAFLOW_*` value is used; a conflict is logged. Every binary mirrors one prefix onto the other at startup, so processes it starts see both. |
| `~/.dexaflow` | `~/.leoflow` | An existing `~/.leoflow` is kept in place and `~/.dexaflow` becomes a link to it, so nothing is moved. |
| `~/dexaflow` (default workspace) | `~/leoflow` | `~/dexaflow` is used. With only `~/leoflow`, that stays the default, so its DAG projects are found. A workspace recorded by `dexaflow setup` is always used as is. |
| `dexaflow`, `dexaflow-server`, `dexaflow-agent`, `dexaflow-mcp` | `leoflow`, `leoflow-server`, `leoflow-agent`, `leoflow-mcp` | The installer and `make build` add the old names as links to the new binaries. |
| `from dexaflow import ...` in a `dag.py` | `from leoflow import ...` | `leoflow` is a re-export of `dexaflow`; both names refer to the same objects. |
| `dexaflow_*` metrics | `leoflow_*` metrics | The `/metrics` endpoint publishes every family under both names with the same values, so existing dashboards, alerts and recording rules keep working. Each family therefore appears twice in a scrape. |

A few internal names keep the old spelling on purpose, because renaming them
would break running installations: the Postgres database names (`leoflow`,
`leoflow_dev`), the Local cluster (`leoflow-dev`), the `leoflow.io/*` labels and
annotations on task pods, the `LEOFLOW_*` variables the control plane passes
to task pods (agents built before the rename only read those), and the
OpenTelemetry service name `leoflow-server` (traces stay continuous across the
upgrade), and the internal Python modules `leoflow_runtime` and `leoflow_parser`
(task images built before the rename run the former, and existing `config.yaml`
files name the latter in `parser_cmd`). Also kept, for the same reason:

- the protobuf package `leoflow.agent.v1`, which is part of every gRPC method
  name between the server and its agents, so a renamed server would refuse
  agents of earlier releases;
- the `leoflow.io/` key prefix that a DAG may not use in `execution.labels` and
  `execution.annotations`, because it is the prefix of the labels Dexaflow sets
  on its own pods;
- the Local datastore's Docker Compose project and volume (`leoflow-<hash>`),
  which is how `dexaflow local` finds the database it created before.

Some files a release writes were renamed in 0.6.5, and the old names keep
working:

| Current | Before 0.6.5 | What happens to the old one |
|---|---|---|
| `dexaflow-backup-<time>.tar.gz`, manifest key `dexaflow_version` | `leoflow-backup-<time>.tar.gz`, `leoflow_version` | `dexaflow local restore` reads archives of either name and either key. |
| `dexaflow_local.duckdb` (the zero-config dbt warehouse in the project) | `leoflow_local.duckdb` | A project that has the old file keeps using it, so its tables stay where dbt reads them. |
| `dexaflow.local` (the friendly host the Local banner offers) | `leoflow.local` | When only `leoflow.local` resolves on the machine, the banner offers it. |
| `docs/api/dexaflow-yaml-schema.json` | `docs/api/leoflow-yaml-schema.json` | Kept as an identical copy, so editor settings that point at it keep resolving. |
| `x-dexaflow-python-retired` and `x-dexaflow-python-deprecations` in that schema | `x-leoflow-python-*` | Not kept: only Dexaflow's own tools read them. |
