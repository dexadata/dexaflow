---
# --- AUTO redirect aliases (build_redirects.py): do not edit by hand ---
aliases:
  - /variables-connections.html
# --- end AUTO redirect aliases ---
title: "Variables & Connections"
weight: 40
description: Expose Variables and Connections to your task pods.
---

Dexaflow stores **Variables** and **Connections** in the control plane (connection
secrets encrypted at rest, AES-256-GCM, ADR 0019; Variables too when the operator
sets [`variable_encryption: on`](/reference/configuration/#encrypting-variables); on Dexaflow Local read
[what that protects](#encryption-at-rest-on-dexaflow-local)) and delivers them to task pods
at runtime as environment variables, so your task reads them with the **native
Airflow APIs** *and* as plain env (ADR 0021).

{{% alert title="Tenancy" color="info" %}}
An install runs one tenant by default, and can serve
[several](/operate/multitenancy/) when the operator turns that on. The agent
injects the current tenant's Variables/Connections per
[ADR 0019](/project/adrs/0019-secret-encryption-at-rest/).
{{% /alert %}}

## Encryption at rest on Dexaflow Local

On Cluster the key is `DEXAFLOW_SECRET_KEY`, which you provision and keep apart
from the database. On Dexaflow Local it is narrower, and worth knowing before you store a
production credential (#486):

- **The key sits next to the data.** `dexaflow setup` writes a per-install key
  to `~/.dexaflow/config.yaml`, in the same home directory as the datastore. The
  encryption protects a copy of the datastore on its own. It does not protect a
  copy of your whole `~/.dexaflow`, and a `dexaflow local backup` archive holds
  the key and the ciphertext together.
- **An install created before 0.5.0 uses a published key.** Until you run
  [`dexaflow local migrate-key`](/reference/cli/dexaflow_local_migrate-key/)
  (0.5.1 and later), its connection secrets are encrypted with a key compiled
  into this repository, the same on every such install, so anyone who obtains
  the datastore can read them. `dexaflow local` warns about this on every start.

See [Rotating the encryption key](/reference/configuration/#rotating-the-encryption-key)
for the migration and for key rotation on Cluster.

## Manage them
Via the Airflow-compatible UI (Admin → Variables / Connections) or the API:

```bash
# Variable
curl -X POST "$DEXAFLOW_SERVER/api/v2/variables" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"key":"greeting","value":"hello"}'

# Connection (password + extra are encrypted at rest)
curl -X POST "$DEXAFLOW_SERVER/api/v2/connections" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"connection_id":"warehouse","conn_type":"postgres","host":"db","login":"u","password":"p","schema":"analytics"}'
```

## In the UI: connection types & editing

The Admin → Connections form offers a catalog of common connection types
(borrowed from Airflow's providers: Postgres, MySQL, HTTP, AWS, Google Cloud,
Snowflake, Redis, SSH, …); pick one and edit the fields it needs.

![Add Connection: the connection-type catalog](/assets/screenshots/conn-types.png)

The form renders the standard fields for the chosen type (host, login, password,
port, schema, description) plus an Extra JSON block, and an existing connection
opens pre-filled (the password is write-only and never returned):

![Edit Connection pre-filled (dark mode)](/assets/screenshots/conn-edit.png)

## Test a connection

The **Test** button (`POST /api/v2/connections/test`) checks the endpoint's
reachability **from the control plane**: an HTTP(S) request, or a TCP dial to
`host:port` (the type's well-known port when none is set), and returns
`{status, message}`. Note this tests from the control plane, not the task pod, so
a host only resolvable inside the cluster (e.g. `host.k3d.internal` in dev) reads
as unreachable there even though pods can reach it. Full per-provider credential
validation needs the provider hooks (a later addition).

## Declare what a task consumes

A task doesn't automatically get the value just because it exists on the
control plane: the DAG that consumes a Variable or Connection should
**declare** it in `dexaflow.yaml`, the same consumption-declared model
[declared secrets](/project/adrs/0045-declared-secret-delivery/) use:

```yaml
# dexaflow.yaml
dag_id: sales_report
variables:
  - greeting
connections:
  - warehouse
```

The three-step flow is: **create** the Variable/Connection (UI or API, above) →
**declare** it in `dexaflow.yaml` → **read** it in the task (below).

{{% alert title="What declaring actually controls today" color="warning" %}}
The control plane's secret-delivery policy (`auth.secret_scoping`, [ADR
0055](/project/adrs/0055-secret-scoping-and-token-liveness/)) has two modes:

- **`enforce`** (the default of a cluster server since 0.7.0) delivers
  **only** the declared subset: an undeclared name is not delivered, and
  `Variable.get`/`BaseHook.get_connection` for it comes back empty/missing, so
  a DAG that declares nothing receives nothing.
- **`permissive`** (the default in Dexaflow Local, and a cluster setting an
  operator may choose) scopes each kind apart. A task whose
  DAG declares at least one Variable receives **only** its declared Variables,
  and likewise for Connections: `Variable.get` or `BaseHook.get_connection` for
  a name of that kind it did not declare comes back empty or missing. A task
  that declares **nothing** of a kind still receives the **whole tenant vault**
  of that kind, and the server logs a warning and records a
  `secret.scope_warning` audit event with `declared=0`, because under `enforce`
  it would receive nothing. That warning is written once per DAG version and
  kind on each control plane replica, not on every attempt. Count distinct DAGs
  with `declared=0` to size the migration backlog
  ([#800](https://github.com/dexadata/dexaflow/issues/800)).

**Declare even under `permissive`.** It documents your DAG's real
dependencies, matches how a deploy already warns you about missing
*connections* (see [Deploy your first Cluster DAG](/operate/first-cluster-dag/#when-it-doesnt-work)),
and is what makes the DAG portable to a tenant running `enforce`: the
direction least-privilege delivery is headed (tracked in
[#59](https://github.com/dexadata/dexaflow/issues/59)). An operator sets the
policy cluster-wide; it is never a DAG-author setting.
{{% /alert %}}

## Read them in a task
The agent injects each tenant's Variables/Connections before running your code:

- `AIRFLOW_VAR_<KEY>` (uppercased) → `Variable.get("key")`
- `AIRFLOW_CONN_<ID>` (a connection URI, with `extra` carried under `__extra__`) → `BaseHook.get_connection("id")`

```python
from airflow.sdk import task

@task
def use_secrets():
    import os
    from airflow.sdk import Variable          # native Airflow API
    print(Variable.get("greeting"))           # "hello"
    print(os.environ["AIRFLOW_VAR_GREETING"]) # also a plain env var
```

In a `bash` task, reference the same names as shell variables
(`"$AIRFLOW_VAR_GREETING"`) rather than rendering a secret with
`{{ var.value.x }}` or `{{ conn.x }}`: a rendered value becomes part of the
process command line, which `ps` and logs can expose. See
[Bash templating](/author-dags/dag-authoring/) and
[ADR 0070](/project/adrs/0070-secrets-by-env-reference/).

Scope is global (per tenant). Delivery requires a secure agent channel (TLS, #58)
or, in dev, the explicit `DEXAFLOW_AGENT_ALLOW_INSECURE_SECRETS=true` (config
key `agent.allow_insecure_secrets`, set by `dexaflow local`). Cluster on Kubernetes
(including GKE) **requires** TLS: the chart
ships `agentTLS.enabled: true` by default and the server refuses the insecure
bypass; the plaintext escape hatch is Local-only, for local iteration. See
[ADR 0021](/project/adrs/0021-exposing-variables-connections-to-pods/).
