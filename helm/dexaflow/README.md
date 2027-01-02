# dexaflow

![Version: 0.6.5](https://img.shields.io/badge/Version-0.6.5-informational?style=flat-square) ![Type: application](https://img.shields.io/badge/Type-application-informational?style=flat-square) ![AppVersion: 0.6.5](https://img.shields.io/badge/AppVersion-0.6.5-informational?style=flat-square)

Dexaflow control plane, a GitOps-first, container-native workflow orchestrator compatible with the Apache Airflow 3.2 UI and REST API.

Deploys the Dexaflow **control plane** (`dexaflow-server`) into Kubernetes for a
production-like install: distinct from the host-run `test/e2e/e2e.sh` smoke.

**Homepage:** <https://github.com/dexadata/dexaflow>

## What it installs

| Resource | Purpose |
|---|---|
| Deployment | `dexaflow-server` (HTTP `8080`, metrics `9090`, agent gRPC `9091`) |
| Service | ClusterIP exposing http / metrics / grpc |
| ServiceAccount + Role/RoleBinding | lets the control plane create/watch/delete **task pods** and read their logs in `taskNamespace` |
| ClusterRole + ClusterRoleBinding | **only** when `auth.agentTokenTransport: exchange`, `create` on `tokenreviews` (cluster-scoped API). See [Agent credential transport](#agent-credential-transport-and-warm-worker-pools) |
| Secret | holds inline DB/Redis/JWT/bootstrap credentials (skipped when you bring your own) |
| ConfigMap | **only** when `auth.oidc.enabled`, the two OIDC settings that are maps and therefore have no env-var route (`tenantClaims`, `roleMappings`), mounted as the server's `DEXAFLOW_CONFIG`. See [SSO with OIDC](#sso-with-oidc) |
| Job (hook) | runs `golang-migrate` before install/upgrade |
| Ingress | optional |

## Quick start

Every release tag publishes this chart as a signed **OCI artifact** to
`oci://ghcr.io/dexadata/charts/dexaflow` (ADR 0028), so you can install a
pinned version without cloning the repo:

```bash
kubectl create namespace dexaflow
helm install lf oci://ghcr.io/dexadata/charts/dexaflow --version <x.y.z> -n dexaflow \
  --set database.url='postgres://user:pass@postgres:5432/dexaflow?sslmode=disable' \
  --set auth.jwtSecret="$(openssl rand -hex 32)" \
  --set bootstrap.password='admin'
```

Use the release tag **without** the leading `v` as `--version` (tag `vX.Y.Z` →
`--version X.Y.Z`); the chart `version`/`appVersion` move in lockstep with the
tag. The chart is cosign-signed by digest: verify it with
`cosign verify ghcr.io/dexadata/charts/dexaflow --certificate-identity-regexp '…' --certificate-oidc-issuer https://token.actions.githubusercontent.com`.

To install from a source checkout instead (e.g. an unreleased branch), point
Helm at the chart directory:

```bash
helm install lf ./helm/dexaflow -n dexaflow \
  --set database.url='postgres://user:pass@postgres:5432/dexaflow?sslmode=disable' \
  --set auth.jwtSecret="$(openssl rand -hex 32)" \
  --set bootstrap.password='admin'
```

With no `redis.*` set the install runs on the Postgres datastore, the
[production profile](https://dexaflow.dexadata.ai/operate/production-profile/):
XCom, the live log tail and the sign-in limits live in the same Postgres.
Redis is optional; add `redis.url` when one of the
[reasons on the datastore page](https://dexaflow.dexadata.ai/operate/datastore/#which-one-to-choose)
is measured.

Task pods are created in `taskNamespace`, which defaults to the release namespace
(`-n`). The chart grants the executor Role there and tells the server the same
namespace, so the two always match. Agents dial the control plane gRPC at the
in-cluster Service DNS automatically (override with
`config.agentControlPlaneAddr`).

## Task namespace on upgrade (0.5.4)

Charts before 0.5.4 defaulted `taskNamespace` to the literal `leoflow`, whatever
the release namespace was (#1682). From 0.5.4 an unset value means the release
namespace on a fresh install. On `helm upgrade` an unset value keeps the
namespace the release's running control plane already uses, read from its
Deployment, so an upgrade never moves task pods, their staging PVCs, the
executor Role or the agent CA ConfigMap on its own. `NOTES` says so when it
happens.

- **Installed with `-n leoflow`, or with `taskNamespace` set:** nothing changes.
- **Installed in another namespace and relying on the old default:** the upgrade
  keeps `leoflow`. Pin it with `--set taskNamespace=leoflow` to make that
  explicit.
- **Rendering with `helm template`, ArgoCD or Flux:** the renderer cannot read
  the live release, so an unset value renders the release namespace. Set
  `taskNamespace: leoflow` in your values before upgrading if your task pods run
  there today.

To move task pods to the release namespace, let running tasks finish (or pause
the DAGs), then upgrade with `--set taskNamespace=<release namespace>`. Helm
removes the old Role, RoleBinding and CA ConfigMap from `leoflow`, and the
control plane stops watching that namespace, so it no longer cleans it up. List
what is left with `kubectl -n leoflow get pods,pvc,configmaps -l leoflow.io/run-id`
(warm-pool anchors carry `leoflow.io/warm-anchor=true` instead) and delete it
once it has finished.

## Upgrading a release installed before the rename

This chart was published as `leoflow` before the project was renamed. It is
still published under that name, from the same templates, at
`oci://ghcr.io/dexadata/charts/leoflow`. Upgrade an existing release with it:

```bash
helm upgrade lf oci://ghcr.io/dexadata/charts/leoflow --version <x.y.z> -n leoflow \
  --reset-then-reuse-values
```

The chart name feeds the selector labels and every resource name, and a
Deployment's selector cannot change in place, so the release has to keep the
name it was installed with. Upgrading it with the `dexaflow` chart instead
needs `--set nameOverride=leoflow`, which renders exactly the same resources.

## Bringing your own secrets

Instead of inline values, reference existing Secrets:

```bash
--set database.existingSecret=my-db     # key: databaseUrl
--set redis.existingSecret=my-redis     # key: redisUrl (only with Redis)
--set auth.existingSecret=my-jwt        # key: jwtSecret
--set bootstrap.existingSecret=my-boot  # key: bootstrapPassword
```

When all credentials come from existing Secrets, the chart creates no Secret of
its own.

> **Upgrades + secret rotation.** The pod template carries a `checksum/secret`
> annotation hashed over the **chart-rendered** Secret (#316), so `helm upgrade`
> rolls the pod whenever an **inline** value backing it changes
> (`database.url`, `redis.url`, `auth.jwtSecret`, `secretKey`,
> `bootstrap.password`). Credentials wired via `*.existingSecret` are **outside
> the chart's visibility**: rotating them requires a manual
> `kubectl rollout restart deployment/<release>` for the change to take effect.

## High availability

A single control-plane replica is evicted as **routine** cluster housekeeping:
autoscaler consolidation / bin-packing (Karpenter on EKS, GKE Autopilot), node
drains, node auto-upgrades, and every eviction costs a full restart (image pull
+ boot + leadership: tens of seconds during which nothing dispatches). Running
`replicaCount: 2` turns that into seconds of failover with no image pull: the
scheduler leader-elects (active-passive), the API serves from both replicas
(active-active).

The chart keeps `replicaCount: 1` as the shipped default because HA needs a log
store **every replica can write**, and the default install puts task logs on a
ReadWriteOnce PVC (one node). It therefore guards the unsafe combination instead
of defaulting into it:

| Setting | Behavior |
|---|---|
| `replicaCount > 1` (or an HPA / split with more than one mounter) with a `ReadWriteOnce` / `ReadWriteOncePod` logs PVC | **render fails**: the extra pods would hang in `ContainerCreating` on a Multi-Attach error while the install reports success |
| `split.enabled` with `logs.persistence.enabled: false` and the `disk` sink | **render fails**, the scheduler pod would write every task log into its own emptyDir and each api pod read from its own, so no log is ever readable |
| `podDisruptionBudget.enabled` unset (auto) | PDB renders **iff** the guaranteed replica floor is `> 1` (`replicaCount`, the HPA `minReplicas`, or `split.api.replicaCount`). A `minAvailable: 1` budget over a **single** replica blocks every voluntary eviction (node drains hang, auto-upgrades stall) so it is only safe-by-default for HA. Explicit `true`/`false` always wins. **On upgrade** this means every `split.enabled` install (api default 2) and every `autoscaling.enabled` install (`minReplicas` default 2) gains a PDB; NOTES say so |
| `podDisruptionBudget.unhealthyPodEvictionPolicy` | `AlwaysAllow` by default, so both replicas being unready (bad DB credentials, image-pull failure, wedged rollout) does not leave a drain hanging on an already-down control plane |
| `topologySpreadConstraints` | empty by default; the HA profile spreads the replicas across nodes (`kubernetes.io/hostname`, `ScheduleAnyway`): two replicas bin-packed onto one node are one replica, and the PDB then blocks that node's drain. A constraint without `labelSelector` gets the Deployment's own selector |
| `terminationGracePeriodSeconds` | unset by default (Kubernetes' 30s); the HA profile sets `60`. An explicit `0` or `null` means the same as unset: the field is omitted and Kubernetes' 30s applies; the chart never renders a literal `0`, which would be SIGKILL with nothing drained. It buys headroom for the HTTP shutdown (10s) and the dispatch-pool drain; it does **not** decide leadership handoff (the lease is released within a tick of SIGTERM and frees anyway when the connection drops); with tasks running, open agent log streams are closed and flushed at SIGTERM and the gRPC stop is bounded, so the shutdown completes within the grace instead of being SIGKILLed |
| `podAnnotations: {karpenter.sh/do-not-disrupt: "true"}` | **EKS/Karpenter-only opt-in**, not set by default: exempts the node from voluntary disruption, trading maintenance friction for eviction protection |

The one-switch HA profile is
[`examples/values-ha.yaml`](https://github.com/dexadata/dexaflow/blob/main/helm/dexaflow/examples/values-ha.yaml):
two replicas spread across nodes, task logs in object storage
(`logs.persistence.enabled: false` + `logs.sink.provider: s3|gcs`, the
recommended HA log path; a `ReadWriteMany` PVC is the alternative), auto PDB,
memory sized for the object sink's per-attempt buffer, and the longer drain grace:

```bash
helm install dexaflow oci://ghcr.io/dexadata/charts/dexaflow --version <x.y.z> -n dexaflow \
  -f helm/dexaflow/examples/values-ha.yaml
```

Involuntary disruptions (node failure, spot reclamation, a kernel panic) are
stopped by **no** PDB or annotation, which is why the second replica is the
posture that matters. With the api/scheduler **split**, set
`split.scheduler.replicaCount: 2` as well: its scheduler runs one replica with
no standby and no PDB by default, and the second replica is the standby that
fails dispatch over (ADR 0105). The full reasoning,
per-platform PDB behavior, and the upgrade path from a single replica are in the
[Control-plane HA and disruption posture](https://dexaflow.dexadata.ai/operate/control-plane-ha/)
page.

## Verified TLS to managed Postgres (#315)

Managed Postgres (Cloud SQL, RDS, Azure DB) presents a server cert signed by
a provider / per-instance CA that is **not** in the container's system roots.
Without the CA bundle mounted, the strongest TLS posture you can pin is
`sslmode=require`: encrypted but the server cert is **not verified**
(MITM-vulnerable). To upgrade to `sslmode=verify-full`:

1. Create a ConfigMap holding the CA bundle as `ca.crt`:

   ```bash
   kubectl create configmap managed-pg-ca \
     -n dexaflow --from-file=ca.crt=server-ca.pem
   ```

2. Reference it from `database.caConfigMap` and point the DSN at the mounted
   path:

   ```bash
   helm upgrade --install dexaflow ./helm/dexaflow -n dexaflow \
     --set database.caConfigMap=managed-pg-ca \
     --set database.url='postgres://user:pass@cloudsql-private-ip:5432/dexaflow?sslmode=verify-full&sslrootcert=/etc/dexaflow/db-ca/ca.crt'
   ```

The chart mounts the ConfigMap readonly at `/etc/dexaflow/db-ca/ca.crt`, and
also at `/etc/leoflow/db-ca/ca.crt`, the path from before the rename, so a DSN
pinned there keeps verifying. pgx reads `sslrootcert` from the DSN natively, so
no extra Go-side configuration is required.

> **Rotation note.** Kubernetes auto-updates the mounted file when the
> ConfigMap changes, but the pgx pool keeps its existing connections until
> they cycle. Cert rotation that invalidates the old chain may break in-flight
> connections; rolling the pod (`kubectl rollout restart deploy/<release>`)
> guarantees a clean cutover.

> **Redis.** An install on the Redis datastore pins its CA the same way with
> `redis.caConfigMap`; see [Verified TLS to managed Redis](#verified-tls-to-managed-redis-312).

## Migrations

The pre-install/pre-upgrade Job runs `dexaflow-migrate -path <path> -database <url> up`
using the default image **`ghcr.io/dexadata/dexaflow-migrate`** (built from
`deploy/Dockerfile.migrate`, published by `.github/workflows/release.yaml` on
every tag), which bundles the Dexaflow `migrations/` at `migrations.path`. The
binary is Dexaflow's own wrapper over the golang-migrate library (#1020),
compiled onto distroless static and running as UID 65532; it takes the
golang-migrate CLI's `up`, `version`, `force N` and `goto N`, so the recovery
steps of the [upgrade guide](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#an-interrupted-migration)
run in it unchanged.
Override `migrations.image` to use your own, or set `migrations.enabled=false`
to migrate out of band.

When the Job fails, its log names the cause and the value to change, for
example `database "dexaflow" does not exist on postgres:5432. Dexaflow does
not create the database ...`. A failure a retry cannot fix (a missing
database, a refused password, an unusable `database.url`, a missing
`sslrootcert` file, a dirty schema) exits with a code of its own, and the
Job's `podFailurePolicy` fails it on the first pod instead of retrying it
`backoffLimit` times. Read the log with
`kubectl -n <namespace> logs -l app.kubernetes.io/component=migrate --tail=50`;
each message is listed in
[troubleshooting](https://dexaflow.dexadata.ai/operate/troubleshooting/#the-migration-job).

## Datastore compatibility

The chart talks to an external Postgres you provision, and to Redis only
when you add one. Dexaflow does
not create the Postgres database: create it first (`CREATE DATABASE dexaflow;`,
as a role allowed to) and name it in `database.url`; the migration Job creates
the tables inside it. The versions tested in CI and the ones supported are
listed once, on the [compatibility page](https://dexaflow.dexadata.ai/reference/compatibility/).
What the chart needs from each:

| Datastore | Needs |
|---|---|
| **PostgreSQL** | Uses JSONB, `ON CONFLICT`, advisory locks, generated columns. |
| **Redis** (optional) | ACL is used for the per-tenant auth model; Redis 5 and below lack ACL. The live log tail uses Streams. |

The PoC recipe ([`examples/poc.yaml`](https://github.com/dexadata/dexaflow/tree/main/helm/dexaflow/examples/poc.yaml)) runs the official
Postgres image at a tested version, with no Redis. When pointing at managed
cloud datastores (RDS, Cloud SQL, ElastiCache, Memorystore), check that the
engine version is a supported one.

If you need to run against an older engine, please file an issue with
the version + symptoms: we don't bench-test older majors but will
investigate specific incompatibilities.

## Verified TLS to managed Redis (#312)

Managed Redis offerings: Memorystore SERVER_AUTHENTICATION, ElastiCache
in-transit encryption, Azure Cache for Redis: sign their TLS server cert
with a provider or per-instance CA that is **not** in the container's
system roots. Without telling the client which CA to trust, the only
working postures are "plaintext `redis://`" (unacceptable across the
internet) or "skip verification" (we don't expose that knob; it strips
TLS to a noise channel).

Set `redis.caConfigMap` to a ConfigMap holding the provider CA as
`ca.crt`:

```bash
kubectl create configmap dexaflow-redis-ca \
  --from-file=ca.crt=./memorystore-server-ca.pem -n dexaflow
```

```yaml
redis:
  url: rediss://10.0.0.5:6378/0
  caConfigMap: dexaflow-redis-ca
```

The chart then:

1. Mounts the ConfigMap read-only at `/etc/dexaflow/redis-ca/ca.crt`.
2. Sets `DEXAFLOW_REDIS_CA_FILE=/etc/dexaflow/redis-ca/ca.crt` so the
   server overrides `tls.Config.RootCAs` instead of falling back to
   system roots.
3. Refuses to boot if the file is missing or malformed (clear error
   instead of a confusing "x509: certificate signed by unknown
   authority" at first Ping).

Leave `caConfigMap` empty for plaintext `redis://` or for managed
TLS that uses a public CA (rare).

## Agent credential transport, and warm worker pools

Two independent settings, coupled in one direction. Both are operator-scoped: a
DAG author cannot reach either.

### `auth.agentTokenTransport`

How the agent inside a task pod obtains its control-plane credential:

| Value | What the task pod carries | RBAC |
|---|---|---|
| `envvar` *(default)* | the task-scoped JWT, in a plaintext `LEOFLOW_AGENT_TOKEN` env var on the Pod object | the namespaced executor Role only |
| `exchange` | a projected ServiceAccount token, traded once (via a control-plane TokenReview) for the task-scoped JWT, so no bearer sits in plaintext on the pod spec | **plus** a ClusterRole granting `create` on `authentication.k8s.io/tokenreviews` |

TokenReview is a **cluster-scoped** API, so the namespaced Role cannot carry it.
The chart renders the ClusterRole + ClusterRoleBinding **only** on
`exchange`: `create` on `tokenreviews` lets its holder ask the apiserver to
validate any token it can get hold of, which is not a standing permission every
install should carry. Setting the transport through the chart is therefore
sufficient on its own:

```bash
--set auth.agentTokenTransport=exchange
```

> **Do not flip this outside the chart.** The transport is **server-wide**: with
> `exchange` selected but no TokenReview grant, the control plane logs
> `tokenreviews.authentication.k8s.io is forbidden ... at the cluster scope` and
> **every** task pod fails on an invalid projected token: the ordinary dedicated
> pod-per-task path included, not just warm pools.

The cluster-scoped objects are named `<fullname>-<namespace>-tokenreview` so two
Dexaflow releases in one cluster never collide on them.

### `execution.warmPoolsEnabled`

Warm worker pools ([ADR 0058](https://github.com/dexadata/dexaflow/blob/main/docs/adr/0058-warm-worker-pools.md))
reuse one pod across many attempts of the **same DAG version**, instead of one pod
per attempt. Off by default: every attempt gets a dedicated pod, which is today's
behavior.

Enabling is a security decision first. A reused pod holds one live credential
across attempts, so per-attempt identity is the only thing stopping a superseded
attempt from still resolving secrets: hence ADR 0058 D2:

```bash
--set execution.warmPoolsEnabled=true \
--set auth.agentTokenTransport=exchange \
--set auth.secretLivenessMode=enforce
```

The chart **refuses to render** if the flag is on without both prerequisites; the
server enforces the same coupling at boot, so the alternative would be a
`CrashLoopBackOff` explained only in container logs.

The remaining knobs (`minIdleWorkers`, `maxPoolSize`, `maxAttemptsPerWorker`,
`maxWorkerLifetime`, `workerIdleTtl`, `maxWarmPodsPerTenant`) default to exactly
the server's own defaults and are sent only while the flag is on: see the values
table below. Before enabling on a shared production cluster, read ADR 0058's
*Measurement & enable readiness*: the go/no-go bar is stated in rates measured on
a real cluster, and unit tests do not clear it.

## Settings the chart does not model

`extraEnv` appends raw env entries to the control-plane container, for any
`DEXAFLOW_*` setting without a first-class value (the full surface is in
[`docs/configuration.md`](https://github.com/dexadata/dexaflow/blob/main/docs/configuration.md)):

```yaml
extraEnv:
  - name: DEXAFLOW_SCHEDULER_DISPATCH_WORKERS
    value: "4"
```

The chart renders every variable under its `DEXAFLOW_*` name since 0.6.0
(#2156). An `extraEnv` entry under the name before the rename (`LEOFLOW_*`) is
rendered under its `DEXAFLOW_*` name, after the chart's own entries, so it still
wins over them; with both names listed, the `DEXAFLOW_*` entry is the one
rendered, as the server would read it.

It is an escape hatch, not an override: an entry redefining
`DEXAFLOW_EXECUTION_WARM_POOLS_ENABLED`, `DEXAFLOW_AUTH_AGENT_TOKEN_TRANSPORT` or
`DEXAFLOW_AUTH_SECRET_LIVENESS_MODE` (or their `LEOFLOW_*` names) fails the
render, because those three are the values the guard above validates against
each other.

## SSO with OIDC

The server has had a complete OIDC implementation for several releases; this
chart could not reach it until now, and the reason is worth knowing because it
shapes how the values are laid out.

Two of the server's OIDC settings are **maps** (`auth.oidc.tenant_claims` and
`auth.oidc.role_mappings`), and a map has no environment-variable route at all.
Viper binds env only for the scalar leaves the server registers, and those two are
deliberately unregistered: a Google Workspace `hd` key is a domain, always dotted,
and viper's `.` key delimiter would split it into nested maps and fail to decode
(#826). The server reads them out-of-band from the YAML file named by
`DEXAFLOW_CONFIG`. The chart shipped no such file and no volume to put one in, so
`auth.provider: oidc` could only ever fail boot closed on the missing tenant pin
(#1143).

So the chart splits the delivery:

| What | How |
|---|---|
| `issuer`, `clientId`, `redirectUrl`, `tenantClaim`, `scopes`, `groupsClaim`, `defaultRole`, `allowedEmailDomains`, `breakGlassEmails`, `jitProvisioning`, `linkByEmail`, `clockSkewSeconds` | `DEXAFLOW_AUTH_OIDC_*` env vars, the way the rest of this chart delivers server settings |
| `tenantClaims`, `roleMappings` | a ConfigMap mounted read-only at `/etc/dexaflow/oidc`, with `DEXAFLOW_CONFIG` pointing at it |
| `clientSecret` | the chart-managed Secret (or `auth.oidc.existingSecret`), by `secretKeyRef`: never the ConfigMap |

The mounted file is **partial on purpose**. Viper ranks env above a config file,
and a key a file omits keeps the value it already had, so a file holding only the
two maps can neither override nor blank anything the Deployment's env delivers.
That is what makes mixing the two routes safe, and why nothing else is written
there.

```yaml
auth:
  jwtSecret: "…"          # still required: OIDC is the login flow, not the token signer
  oidc:
    enabled: true
    issuer: "https://accounts.google.com"
    clientId: "…apps.googleusercontent.com"
    existingSecret: dexaflow-idp          # key: oidcClientSecret
    redirectUrl: "https://dexaflow.example.com/api/v2/auth/oidc/callback"
    tenantClaim: "hd"                    # `tid` on Entra
    tenantClaims:
      "example.com": "default"
    defaultRole: "viewer"
    breakGlassEmails: ["admin@example.com"]
```

A full worked example is in
[`examples/values-oidc-google.yaml`](https://github.com/dexadata/dexaflow/blob/main/helm/dexaflow/examples/values-oidc-google.yaml).

Three things the chart refuses at render time rather than letting them become a
CrashLoopBackOff whose cause is visible only in container logs: the one channel a
GitOps sync never shows, since Argo CD does not render `NOTES.txt`:

- `enabled: true` without `issuer`, `clientId`, `redirectUrl`, `tenantClaim` **and**
  a non-empty `tenantClaims`. All missing keys are named in one error, because each
  boot failure on Kubernetes costs a values edit, an upgrade and a rollout to learn
  the next one.
- a non-`https://` `issuer`.
- an `extraEnv` entry setting `DEXAFLOW_CONFIG` (or `LEOFLOW_CONFIG`) while SSO is on, which would repoint
  the server away from the mounted file and take the tenant pin with it.

`auth.oidc.jitProvisioning` defaults to `true` here, unlike the server's own
default, because `false` means no SSO login can succeed at all unless
`linkByEmail` is on: a login is matched to a user by `(oidc_provider,
oidc_subject)`, and only just-in-time provisioning or the link by email write
those two columns, so there is nothing to match and every first login is denied
(audited `no_user_jit_off`) behind a generic 403.
It is not a widening of who may log in: the tenant pin, `email_verified` and
`allowedEmailDomains` decide that, and a JIT-created row carries only the roles
`roleMappings`/`defaultRole` resolve, which is none by default. One address it
cannot serve either way is one that already has a LOCAL password account in the
same tenant (compared without case): provisioning refuses to create a second
account for it and the login is denied `email_in_use`, so keep
`breakGlassEmails` off the domain your users sign in with. `linkByEmail: true`
(off by default) binds such a login to the existing account instead, removing
its password; it never links an administrator or a `breakGlassEmails` address.

Two more it only warns about, in `NOTES.txt`, because both are legitimate
configurations that are almost always mistakes: `jitProvisioning: false` with
`linkByEmail: false` (no login can succeed), an empty `breakGlassEmails` (SSO
becomes the only way in, so an IdP outage or one wrong `tenantClaims` key locks out
everybody, including whoever has to fix it), and neither `roleMappings` nor
`defaultRole` set (role resolution is default-deny, so logins succeed into a UI
that shows nothing).

`auth.oidc.existingSecret` is separate from `auth.existingSecret` on purpose: the
JWT signing key and the IdP client secret rotate on different schedules and usually
have different owners. Like every `existingSecret` in this chart it sits outside
the `checksum/secret` annotation's visibility, so rotating it needs a manual
`kubectl rollout restart`. The maps do not: they carry their own
`checksum/oidc-config` annotation, because `LoadServer` parses the file once at
boot and would otherwise leave an edited tenant map sitting on disk unread.

## Evaluating without a managed Postgres

For a one-cluster evaluation (kind, minikube, k3d, scratch namespace), the
chart deliberately won't fall back to an embedded database, that's Dexaflow
Local's job, not Cluster's. The supported PoC path runs a plain Postgres pod
alongside Dexaflow, and no Redis:

- Recipe: [`helm/dexaflow/examples/README.md`](https://github.com/dexadata/dexaflow/tree/main/helm/dexaflow/examples/README.md)
- Matching values file: [`helm/dexaflow/examples/poc.yaml`](https://github.com/dexadata/dexaflow/tree/main/helm/dexaflow/examples/poc.yaml)

One `kubectl apply` and one `helm install`. **Not for production**: see the
recipe for the production-shaped command.

## Validate

```bash
helm lint ./helm/dexaflow
helm template lf ./helm/dexaflow -n dexaflow \
  --set database.url=postgres://x \
  --set auth.jwtSecret=s \
  --set "secretKey=$(openssl rand -hex 32)"
bash scripts/helm-template-checks.sh   # contract assertions (env wiring, Job hardening, fixture lengths)
```

## Maintainers

| Name | Email | Url |
| ---- | ------ | --- |
| Dexaflow |  |  |

## Source Code

* <https://github.com/dexadata/dexaflow>

## Requirements

Kubernetes: `>=1.33.0-0`

## Values

The table below is auto-generated by [`helm-docs`](https://github.com/norwoodj/helm-docs) from `values.yaml`. To
update: edit `values.yaml` (use `# -- <description>` comments above each key
that warrants documentation), then run `helm-docs -c helm/dexaflow` from the
repo root. CI fails (helm-ci.yaml lint job) if the regenerated README would
differ from what's committed.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| affinity | object | `{}` | Pod affinity rules (standard K8s, co-locate or anti-affinity). |
| agentTLS.autoGenerate | bool | `true` | Auto-generate a stable self-signed CA + gRPC server cert when neither `serverCertSecret` nor `caConfigMap` is supplied (#690), so `helm install` needs no cert-manager and no pre-created Secret. The material is minted once and reused on every `helm upgrade` (via `lookup`) so the CA never rotates and running agents keep trusting it. Fine for quickstart / simple clusters. Set `false` (and supply nothing) to force the old fail-fast when no cert is provided. **Not for GitOps** (ArgoCD/Flux): a cluster-less render can't `lookup` the live Secret and would rotate the CA every sync, use BYO/cert-manager there. For production, prefer BYO below (rotation, real chain of trust). |
| agentTLS.caConfigMap | string | `""` | Name of a ConfigMap with key `ca.crt`. Mounted into task pods so the agent verifies the server cert. Set this **and** `serverCertSecret` for BYO (typically a cert-manager trust-bundle). Leave empty to let `autoGenerate` mint one. |
| agentTLS.enabled | bool | `true` | Enable TLS on the agent ↔ control plane gRPC channel (#58). Keep this `true`: the chart marks every deployment as the cluster edition (`DEXAFLOW_UI_EDITION=pro`, the earlier name of `cluster`, which the server still accepts), and that edition refuses to boot without a gRPC cert/key: setting this to `false` yields a crash-looping control plane ("the cluster edition requires TLS on the agent gRPC channel"), not a plaintext deployment. The same edition marker also rejects `DEXAFLOW_AGENT_ALLOW_INSECURE_SECRETS=true`, so secrets cannot accidentally travel a plaintext channel. For a plaintext local loop use the Local dev server, not this chart. |
| agentTLS.serverCertSecret | string | `""` | Name of a `kubernetes.io/tls` Secret (with `tls.crt`/`tls.key`) for the gRPC server. Set this **and** `caConfigMap` to bring your own (BYO), typically a cert-manager `Certificate`, the chart then uses them verbatim and skips auto-generation. Leave empty to let `autoGenerate` mint one. |
| auth.agentTokenTransport | string | `"envvar"` | Agent credential transport: `envvar` (default) puts the task-scoped bearer in a plaintext `LEOFLOW_AGENT_TOKEN` env var on the Pod object; `exchange` mounts a projected ServiceAccount token that the agent trades once, via a control-plane TokenReview, for the task-scoped JWT, so no bearer sits in plaintext on the pod spec. `exchange` needs the cluster-scoped TokenReview grant the chart renders with it (`rbac.create`), and is a hard prerequisite of `execution.warmPoolsEnabled` (ADR 0058 D2). Server-wide: switching it changes how EVERY task pod authenticates, warm or dedicated. |
| auth.apiTokens.disabled | bool | `false` | Stop serving the long-lived API tokens (ADR 0074) a signed-in user mints for CI and scripts (`auth.api_tokens.disabled`). `true` leaves `/api/v2/apiTokens` and the API tokens screen unserved and refuses every `dxf_` token with 401, one created before included. Turn it on when a platform in front of Dexaflow decides at each sign-in who may reach it, so no credential outlives that decision. `false` (the default) renders nothing. |
| auth.apiTokens.maxTtl | string | `""` | Longest lifetime a new API token may ask for, as a Go duration such as `720h` (`auth.api_tokens.max_ttl`). From `1h` to `8760h`; a create above it answers `400`. Empty (the default) renders nothing and keeps the server default of `2160h` (90 days). |
| auth.ciOidc.issuers | list | `[]` | Trusted CI issuers, one entry per provider and tenant, rendered as JSON into `DEXAFLOW_AUTH_CI_OIDC_ISSUERS` (`auth.ci_oidc.issuers`). Each entry has `name`, `provider` (`github`, `gitlab`, `cloudbuild` or `other`), `issuer` (the exact `iss`), `audience`, `tenant` (fixed here, never read from a claim), optional `jwks_url` and `max_lifetime_seconds`, and `rules`: `claims` (exact values or `path.Match` patterns, including one identity claim of the provider) mapped to a non-admin `role` of the tenant and optional `scopes`. See the operator guide, /operate/cicd-deploy/credentials/#deploying-without-a-stored-token-ci-oidc. Empty (the default) leaves the exchange off. |
| auth.ciOidc.sessionTtlSeconds | int | `3600` | Lifetime, in seconds, of the session a CI token is exchanged for, 300 to 43200 (`auth.ci_oidc.session_ttl_seconds`). |
| auth.existingSecret | string | `""` | Name of a Secret with key `jwtSecret` (takes precedence over `jwtSecret`). |
| auth.externalSigninUrl | string | `""` | Send UI visitors without a session to your own sign-in instead of Dexaflow's page (#1288), for deployments served from a larger platform. The requested page travels in a `next` query parameter, and your flow is expected to return the user with a Dexaflow session. Absolute `http(s)` URL; empty (the default) keeps Dexaflow's page. `/api/v2/auth/login?local=1` still reaches Dexaflow's page, so break-glass access survives an outage of your sign-in. |
| auth.externalSignoutUrl | string | `""` | Where sign-out lands after clearing the Dexaflow session (#1288), so your platform can end its own session too. Absolute `http(s)` URL; empty (the default) returns to Dexaflow's sign-in page. |
| auth.iap.allowedEmailDomains | list | `[]` | When not empty, only these email domains sign in, on top of the tenant decision. Rendered comma-joined, omitted when empty. |
| auth.iap.audience | string | `""` | The `aud` IAP signs for this deployment's backend service: `/projects/PROJECT_NUMBER/global/backendServices/SERVICE_ID` (`gcloud compute backend-services describe`). REQUIRED with `enabled: true`. The backend service exists only after the first install, so the usual flow is install with IAP at the load balancer, read the id, then set this and upgrade. |
| auth.iap.backendConfig.create | bool | `true` | Under `enabled` or `loadBalancerOnly`, render a GKE `BackendConfig` with IAP on and a `/readyz` health check, and point the control-plane Service's `http` port at it (`cloud.google.com/backend-config`). Turn off when IAP is configured on a Gateway (`GCPBackendPolicy`) or by hand. |
| auth.iap.backendConfig.oauthClientCredentialsSecret | string | `""` | Name of a Secret with keys `client_id` and `client_secret` of your own OAuth client. Empty uses the Google-managed OAuth client, which is enough for people in your organization. |
| auth.iap.breakGlassEmails | list | `[]` | Local password logins that stay on while IAP is the sign-in, for when IAP or Google is what is broken. Put at least one admin address with a LOCAL PASSWORD account here. Rendered comma-joined, omitted when empty. |
| auth.iap.clockSkewSeconds | int | `30` | Tolerance in seconds on the assertion's `exp` and `iat` (1 to 300; 0 means the default, 30). |
| auth.iap.defaultRole | string | `"viewer"` | The role a person gets when the user is created at the first sign-in. The assertion carries no groups, so this is the only role sign-in grants; an administrator assigns others, and later sign-ins leave them as they are. Must name a role that exists. |
| auth.iap.enabled | bool | `false` | Turn on sign-in through Identity-Aware Proxy (sets `auth.provider: iap`). Needs a GKE Ingress (`gce` class) or Gateway in front of the server with IAP on its backend service. Put the load balancer's address in `config.trustedProxies` so the audit log records the client rather than the load balancer. While both this and `loadBalancerOnly` are off, none of the keys below render. See the "Run on GKE behind Identity-Aware Proxy" page. |
| auth.iap.jitProvisioning | bool | `true` | Create the user on the first visit. |
| auth.iap.loadBalancerOnly | bool | `false` | Turn IAP on at the load balancer only (the `BackendConfig` and the `gce` Ingress class below), without the server sign-in. For the first install: the audience names the backend service the GKE Ingress creates, which exists only after it, so install with this, read the audience, then set `enabled` and `audience`. The server keeps its password sign-in meanwhile. |
| auth.iap.requireAssertion | bool | `true` | Refuse every authenticated request without a valid assertion (break-glass accounts excepted) and any session cookie whose user is not the person IAP names. Closes the paths around the load balancer (port-forward, a Service exposed by mistake). Leave it on. |
| auth.iap.tenant | string | `""` | The tenant every person IAP admits signs in to, so IAM on the backend service alone decides who gets in. Set this OR `tenantClaim` + `tenantClaims`, not both. The setting for Google accounts outside a Workspace domain (Gmail), whose assertion has no `hd` claim. |
| auth.iap.tenantClaim | string | `""` | The assertion claim pinned against `tenantClaims` when `tenant` is empty: `hd`, the Google Workspace domain. |
| auth.iap.tenantClaims | object | `{}` | Maps each accepted `tenantClaim` value (a Workspace domain) to a tenant name. Written into the mounted `config.yaml` with its keys quoted, because no env var can carry a map. Example: `{"example.com": "default"}`. |
| auth.jwtPreviousSecrets | list | `[]` | Verify-only secrets of a JWT secret rotation (`auth.jwt.previous_secrets`, #2689): tokens they signed still verify, and every new or renewed token is signed with `jwtSecret`. At most four. With `existingSecret`, put them in that Secret's optional `jwtPreviousSecrets` key instead, comma-separated. Empty (the default) outside a rotation. See the rotation steps on the users, roles and tokens page. |
| auth.jwtSecret | string | `""` | HMAC secret signing API + agent JWTs. Set inline OR reference an existing Secret via `existingSecret`. Generate with `openssl rand -base64 64`. The server refuses one under 32 bytes. |
| auth.maxAttemptCredentialLifetime | string | `"24h"` | Ceiling on how long one attempt's agent credential may be renewed by heartbeats (ADR 0055), as a Go duration such as `24h` or `90m`. It is also the `activeDeadlineSeconds` floor of a task pod with no `execution_timeout` and the per-attempt watchdog of a warm worker. An attempt still running past it fails with `credential_ceiling`, subject to its retries. A non-positive value such as `0s` disables all three, leaves a wedged task with no wall-clock bound of its own, and logs a `WARN` at boot. Always stamped; an `extraEnv` entry for the same variable still wins. Sets `auth.max_attempt_credential_lifetime`. |
| auth.oidc.allowedEmailDomains | list | `[]` | Login-level email-domain allowlist layered ON TOP of the tenant pin, not a replacement for it. Checked only after the pin and `email_verified` have passed, so the domain is trustworthy by then. Empty (the default) imposes no extra restriction. It gates EVERY OIDC login, not only JIT-provisioned ones. Rendered comma-joined, omitted when empty. |
| auth.oidc.autoRedirect | bool | `false` | Start the login flow on the sign-in page instead of rendering it. OFF by default, because turning it on removes the sign-in page from a deployment that relies on it. Turn it on where that page is a screen to acknowledge for nothing: an edge proxy has already authenticated the session, or SSO is the only way in and the click adds nothing. It is SUPPRESSED in two cases, and both matter. A refused sign-on returns to this page carrying `sso_error`, and redirecting that would bounce the denial straight back to the IdP: an infinite loop with no surface left to read the error on. And `?local=1` always renders the form, so a `breakGlassEmails` account can reach it when the IdP is the thing that is broken, without an operator having to edit values and roll out to get back in. |
| auth.oidc.breakGlassEmails | list | `[]` | Local password logins still accepted while SSO is on; every other password login is rejected. This is the lock-out escape hatch: with the list empty, an IdP outage or a wrong `tenantClaims` entry leaves nobody able to reach the UI, including the operator who has to fix it. Put at least one break-glass admin here before enabling SSO, and make sure it is an address with a LOCAL PASSWORD account: listing an address that has no password row (or only an SSO-provisioned one, which has no password at all) produces a hatch that does not open, because the allowlist admits it and the credential store then rejects it like a wrong password. The server checks this at boot and warns. Rendered comma-joined, omitted when empty. |
| auth.oidc.clientId | string | `""` | The registered application (client) id. It is also the expected `aud` of every ID token, so it must be the client the redirect URL below is registered against. |
| auth.oidc.clientSecret | string | `""` | The client secret, used ONLY for the authorization-code exchange (ID-token verification is keyless, against the issuer's published JWKS). Set inline OR reference an existing Secret via `oidc.existingSecret`. Never goes into the ConfigMap. |
| auth.oidc.clockSkewSeconds | int | `60` | Tolerance in seconds applied to the ID token's `exp`/`iat`/`nbf` checks, to absorb clock drift between the IdP and this server. The shipped 60 is the server's own default; raise it only if boot-time clock sync is genuinely unreliable, since it widens the window a replayed token stays valid. |
| auth.oidc.defaultRole | string | `""` | Single role granted to an authenticated user who resolves to ZERO mapped roles. Empty (the default) keeps strict default-deny, which with an empty `roleMappings` means a successful SSO login that can see nothing, correct, and a confusing first experience. Set a read-only role such as `viewer` while you work the group mapping out. It must name a role that already exists for the resolved tenant; an unknown name fails the login closed. |
| auth.oidc.enabled | bool | `false` | Turn on the OIDC/SSO login flow (sets `auth.provider: oidc`). While off, none of the keys below render at all (no env vars, no ConfigMap, no volume) so a non-SSO install is unaffected by this block existing. Turning it on makes SSO the login path for everyone except `breakGlassEmails`, so configure those before you flip it or an IdP misconfiguration locks every operator out of the UI. |
| auth.oidc.existingSecret | string | `""` | Name of a Secret with key `oidcClientSecret` (takes precedence over `clientSecret`). Separate from `auth.existingSecret` on purpose: the JWT signing key and the IdP client secret rotate on different schedules and are usually owned by different people. Like every `existingSecret` in this chart it is outside the `checksum/secret` annotation's visibility, so rotating it needs a manual `kubectl rollout restart`. |
| auth.oidc.groupsClaim | string | `"groups"` | ID-token claim carrying the user's IdP groups; its values are what `roleMappings` matches on. Entra emits `groups` (object ids unless the app registration is configured to emit names); Okta emits whatever the groups claim is named in the authorization server. |
| auth.oidc.issuer | string | `""` | The IdP's issuer URL, `https://` only (the ID token's `iss` is pinned to it, a token from any other issuer is rejected). Entra: `https://login.microsoftonline.com/<tenant-id>/v2.0`. Google Workspace: `https://accounts.google.com`. Okta: `https://<org>.okta.com`. |
| auth.oidc.jitProvisioning | bool | `true` | Create the Dexaflow user row on first successful OIDC login. ON here, unlike the server default, because OFF means no SSO login can succeed at all: a login resolves its user by `(provider, subject)` alone and the only code path that ever writes those two columns is this one, so there is no supported way to pre-provision an account an SSO login will match, and every first login is denied with a generic 403 whose reason (`no_user_jit_off`) reaches only the audit log. Turning it on is not a widening of who may log in: the tenant pin, `email_verified` and `allowedEmailDomains` decide that, and the created row carries only the roles `roleMappings`/`defaultRole` resolve, which is none by default. One case it cannot serve either way: an address that another account of the same tenant already holds (a LOCAL password account, for example), compared without case, is not provisioned a second time and the login is denied `email_in_use`, so do not create local accounts for the addresses your users sign in with, or turn on `linkByEmail`. |
| auth.oidc.linkByEmail | bool | `false` | Bind a first SSO login to the existing account of the tenant that holds its verified address, compared without case, instead of refusing it as `email_in_use` (`auth.oidc.link_by_email`). OFF by default: with it on, whoever controls an address at the IdP takes over the Dexaflow account that holds it, so turn it on only for an IdP whose addresses you trust. Only an active account with no SSO identity yet is linked, never one with administrative permissions or an address in `breakGlassEmails`. The link removes the account's local password, ends its sessions and revokes its API tokens, and the login replaces its roles with the ones `roleMappings`/`defaultRole` resolve. Every link is audited as `oidc.link`. With it on, `jitProvisioning` may be off: create the users beforehand with `dexaflow auth create-user` and their first SSO login binds to them. |
| auth.oidc.logout | string | `"idp"` | What "Sign out" does with the session at the IdP (`auth.oidc.logout`, ADR 0110). `idp` (the default) ends it too: the browser is sent to the IdP's `end_session_endpoint` with the ID token as `id_token_hint`, so the next sign-in asks for credentials again. `local` only clears the Dexaflow session and leaves the IdP signed in, so the next sign-in goes straight through. An IdP that publishes no `end_session_endpoint` (Google, Cognito) falls back to `local` and the server logs a WARN at boot. |
| auth.oidc.postLogoutRedirectUrl | string | `""` | Where the IdP sends the browser after it ended its session (`auth.oidc.post_logout_redirect_url`), sent as `post_logout_redirect_uri`. Most IdPs only honour a URL registered with the client, so register it there too. Empty (the default) sends none and the IdP shows its own signed-out page. Used only with `logout: idp`. |
| auth.oidc.redirectUrl | string | `""` | This server's callback URL as registered with the IdP; it must end in `/api/v2/auth/oidc/callback` and be reachable from the browser, not from inside the cluster. `https://` is required except on loopback hosts, so this is the ingress hostname, never the Service name. |
| auth.oidc.roleMappings | object | `{}` | Maps an IdP group value → an existing Dexaflow role name. Default-DENY: a group with no entry here grants nothing. This is one of the two keys that CANNOT travel as an env var, so the chart writes it into the mounted `config.yaml`. Keys are quoted on render, which is what lets a dotted group name (`app.admins`) survive (#826). Optional, leave empty and every user falls back to `defaultRole`. |
| auth.oidc.scopes | list | `["openid","email","profile"]` | OAuth scopes requested at login. The shipped three are what the flow needs; add the IdP's groups scope (Okta `groups`, Entra exposes groups without one) when `roleMappings` is used, or the `groupsClaim` arrives empty and every user resolves to zero roles. Rendered comma-joined into one env var, viper's decode hook splits it back into a list, the same mechanism `config.trustedProxies` uses. |
| auth.oidc.tenantClaim | string | `""` | Which claim identifies the tenant: `tid` on Entra, `hd` on Google Workspace. REQUIRED with `enabled: true`, together with `tenantClaims` it is the tenant pin, and the chart refuses to render without both. |
| auth.oidc.tenantClaims | object | `{}` | Maps each accepted `tenantClaim` VALUE → a Dexaflow tenant name. REQUIRED and non-empty with `enabled: true`. A claim value that is not a key here is rejected with a generic 403 whose cause reaches only the audit log (which, in an SSO-only deployment, nobody can log in to read (#1143)) and it never falls back to the `default` tenant. This is the second key that cannot travel as an env var, so it too is written into the mounted `config.yaml` with its keys quoted: a Google `hd` value is always a dotted domain. Example: `{"example.com": "default"}`. The VALUE must name a tenant that already exists: the first migration creates `default`, and any other must be created through the service API (`PUT /api/v2/service/tenants/<name>`, enabled by `auth.serviceToken`, with `tenancy.mode: multi`) before it can be mapped. The server checks this at boot and warns. |
| auth.secretLivenessMode | string | `"enforce"` | Liveness gate on secret delivery and XCom pushes: `enforce` (default) denies secrets and XCom pushes to a task instance that is no longer live, so the token of a finished or superseded attempt reads and writes nothing; `observe` logs and audits a would-have-denied but still serves the call. Required at `enforce` by `execution.warmPoolsEnabled` (ADR 0058 D2), a reused pod's superseded attempt would otherwise still resolve secrets. |
| auth.secretScoping | string | `""` | Scope-by-declaration policy for secret delivery: `permissive` delivers the WHOLE tenant vault to a task whose `leoflow.yaml` declares nothing of a kind, with a logged and audited warning, and only the declared names to a task that declares some; `enforce` delivers only the declared subset; `off` disables scoping and its warning entirely. Empty (the default) renders nothing and the server takes `enforce` since 0.7.0 (#3070), an install that had DAGs when it reached 0.6.2 included. `enforce` denies secrets to a DAG that declares NONE: before upgrading such an install, list those DAGs with `dexaflow admin dags undeclared-secrets` and declare what they use, or set `permissive` to keep delivering what it delivered; under `permissive` the scope-warning trail records each DAG that declares nothing of a kind, with `declared=0` (#800). Under `permissive` and `enforce`, a register or rollback by a principal without `use:variable` / `use:connection` (the `deployer` role) may not give a DAG's tasks a secret its current version does not receive. Operator-scoped, never DAG-author-settable. |
| auth.serviceToken | string | `""` | Bearer token for the operator service API under `/api/v2/service/` (#1283), which creates tenants (with the built-in roles and default pool, and only with `tenancy.mode: multi`) and links passwordless users to `trustedIssuer`. At least 32 characters; generate with `openssl rand -base64 48`. Stored in the chart Secret. It is a root-level credential: whoever holds it can create tenants and grant any role, admin included, in every tenant `trustedIssuer.allowedTenants` covers. Rotate it by changing the Secret and restarting. Empty (the default) leaves the service API off. |
| auth.serviceTokenExistingSecret | string | `""` | Name of an existing Secret with key `serviceToken`, used instead of `serviceToken`. |
| auth.sessionCookieName | string | `""` | Name of the browser session cookie (#1405). Empty (the default) lets the server choose: `__Host-_token` when the cookie is Secure and `config.basePath` is empty, `_token` otherwise (since 0.7.0), still reading a `_token` session from before the upgrade. A `__Host-` name makes the browser refuse a session cookie planted from a sibling host under the same parent domain. A set name is used as is, and changing it signs every browser out once. |
| auth.sessionMaxLifetimeSeconds | int | `86400` | Ceiling, in seconds, on the total age of a renewed user session, measured from first login and kept across every `POST /api/v2/auth/token/renew` (#801). Past it, renewal is refused and the user logs in again. `tokenTtlSeconds` is what bounds a stolen token; this only caps how long a live session may keep refreshing. `0` disables the ceiling. Sets `auth.jwt.max_lifetime_seconds`. |
| auth.ssoSessionMaxLifetimeSeconds | int | `28800` | `sessionMaxLifetimeSeconds` for a session that began with single sign-on (OIDC, IAP, the CLI device sign-in or a trusted issuer), #2687. The identity provider is asked only at sign-in, so a user disabled there keeps renewing until a ceiling ends the session; this one is shorter by default (8h). The shorter of the two applies; `0` leaves these sessions to `sessionMaxLifetimeSeconds`. Sets `auth.jwt.sso_max_lifetime_seconds`. |
| auth.tokenTtlSeconds | int | `3600` | Lifetime, in seconds, of a user session token (UI, API and CLI). Default 1h. The UI and the CLI renew it while in use, up to `sessionMaxLifetimeSeconds`. Task agent tokens have their own short per-attempt lifetime and do not use this value. Sets `auth.jwt.token_ttl_seconds`. |
| auth.trustedIssuer.allowedOrigins | list | `[]` | Origins (`scheme://host[:port]`, no path) whose pages may post a handoff, typically your portal. Any other `Origin`, or none, is refused, so another site cannot sign a visitor in as someone else. Required when `issuer` is set. |
| auth.trustedIssuer.allowedTenants | list | `[]` | Tenants the issuer may sign in to; `["*"]` allows every tenant. Required when `issuer` is set. A single-tenant install lists `default` only: under `tenancy.mode: single` another name finds no tenant, and the NOTES and the boot log say so. |
| auth.trustedIssuer.audience | string | `""` | The `aud` the tokens must carry for this Dexaflow. |
| auth.trustedIssuer.bearerAudiences | list | `[]` | Audiences whose tokens from the issuer are accepted as the `Authorization: Bearer` of any `/api/v2` request, reused until they expire (#1468), for remote MCP clients behind your platform (`leoflow-mcp` by convention). Each must differ from `audience`. Empty (the default) leaves the bearer mode off. |
| auth.trustedIssuer.bearerMaxLifetimeSeconds | int | `0` | Longest `exp - iat` a bearer token may have. `0` uses 900 seconds; at most 3600. |
| auth.trustedIssuer.deployAudience | string | `""` | Makes the issuer the only way to deploy (#1773): registering a DAG version, its dry run, setting the current version and deleting a DAG then take only a bearer the issuer minted for this audience alone with the `dexaflow:deploy` scope, and a UI session, a password login, an API token or a bearer of another audience is refused with 403. Must differ from `audience` and every `bearerAudiences` entry, and needs `issuer` (the chart fails to render otherwise). Empty (the default) changes nothing. |
| auth.trustedIssuer.hostPattern | string | `""` | Multi-tenant installs only. Binds every browser session to its tenant's host when each tenant is served on its own host, for example `{tenant}.example.com` (#1463). A handoff is then accepted only on the host of the token's tenant, and a session cookie only on the host of the session's tenant; the `Authorization` header is not bound. Behind an ingress that rewrites `Host`, list it in `config.trustedProxies` so its `X-Forwarded-Host` is used. Empty (the default) binds nothing. |
| auth.trustedIssuer.issuer | string | `""` | The exact `iss` of the issuer's tokens. Empty (the default) disables the handoff and renders none of these keys. |
| auth.trustedIssuer.jwksUrl | string | `""` | Where the issuer publishes its public signing keys. `https`, or `http` on a loopback host. |
| auth.trustedIssuer.maxLifetimeSeconds | int | `0` | Longest `exp - iat` a handoff token may have. `0` uses 120 seconds; at most 600. |
| auth.trustedIssuer.name | string | `""` | Name of the issuer, 1-40 lowercase letters, digits or `-`. Users are linked under `issuer:<name>`, so keep it stable once users exist. |
| auth.trustedIssuer.tenantClaim | string | `"tenant_id"` | The string claim naming the Dexaflow tenant. |
| autoscaling.behavior | object | `{}` | HPA scaling behavior (scale-up/scale-down policies). See K8s docs for autoscaling/v2 `behavior` schema. |
| autoscaling.enabled | bool | `false` | Enable HPA for the Dexaflow server Deployment. Requires metrics-server. |
| autoscaling.maxReplicas | int | `6` | Maximum replicas. HPA never scales above this. Must be at or above `minReplicas`, and the render is refused otherwise, these are independent values with independent defaults, so overriding only this one used to produce a HorizontalPodAutoscaler the apiserver rejects at install (#947). |
| autoscaling.minReplicas | int | `2` | Minimum replicas. HPA never scales below this. Must be at least 1: the apiserver rejects a lower minimum unless the HPAScaleToZero feature gate is on, which this chart does not assume. |
| autoscaling.targetCPUUtilizationPercentage | int | `70` | Target average CPU utilization across replicas (percent). HPA scales out when exceeded. |
| autoscaling.targetMemoryUtilizationPercentage | string | `""` | Target average memory utilization (percent). Empty = not used. Add only if your workload is memory-bound (rare for a control plane). |
| bootstrap.existingSecret | string | `""` | Name of a Secret with key `bootstrapPassword` (takes precedence over `password`). |
| bootstrap.password | string | `""` | Bootstrap admin password. Not first install only: while it is set, every start of the control plane gives the admin (`bootstrap.email`) this password and the admin role of tenant `default`. A changed value ends the admin's existing sessions; the same value ends nothing. Leave empty to skip the bootstrap; the operator then creates the first admin out-of-band, and an admin created before keeps its password. |
| builder.advertise | bool | `true` | Advertise the builder on `/api/v2/deployDefaults` as the cluster's remote builder (`deploy.defaults.remote_builder.buildkit`, rendered as `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_BUILDKIT_NAMESPACE` and `_POD_SELECTOR`), so a `dexaflow deploy` that needs a real build runs it here with `buildctl` instead of a local container daemon. A person who is not in `subjects`, or has no `buildctl` or `kubectl`, is passed over for the local daemon. The chart refuses it next to `deploy.defaults.remoteBuilder.cloudBuild`; set it to false to keep Cloud Build as the cluster's default. |
| builder.affinity | object | `{}` | Affinity of the builder pod. |
| builder.appArmorProfile | object | `{"type":"Unconfined"}` | AppArmor profile of the builder container (Kubernetes 1.30 or later), `Unconfined` by default because the runtime default profile refuses the mounts. A `{type: Localhost, localhostProfile: <name>}` profile replaces it; `null` leaves the field out, for nodes without AppArmor or older clusters. |
| builder.cache.gcKeepStorage | string | `"10000"` | Storage buildkitd's garbage collector keeps, in MB, as `reserved[,free[,maximum]]` (passed as `--oci-worker-gc-keepstorage`). |
| builder.cache.sizeLimit | string | `"20Gi"` | Size limit of the emptyDir holding layers and the build cache. The kubelet evicts the pod when it is passed, so keep it above `gcKeepStorage` plus the largest build. |
| builder.enabled | bool | `false` | Deploy the in-cluster builder: a Deployment, a ServiceAccount with no token, a Role (with a RoleBinding when `builder.subjects` is set) and, unless `builder.networkPolicy.enabled` is false, a NetworkPolicy, all in `builder.namespace`. |
| builder.image.digest | string | `""` | Digest appended to the tag (`sha256:...`) to pin the image. Empty pulls by tag. |
| builder.image.pullPolicy | string | `"IfNotPresent"` | Pull policy of the builder image. |
| builder.image.repository | string | `"moby/buildkit"` | Image of the builder: rootless BuildKit, which runs as uid 1000. Another image must run rootless BuildKit as uid 1000 too. |
| builder.image.tag | string | `"v0.33.1-rootless"` | Tag of the builder image. Keep a `-rootless` tag. |
| builder.imagePullSecrets | list | `[]` | Pull secrets for the builder image, which must exist in `builder.namespace`, such as `[{name: regcred}]`. |
| builder.namespace | string | `""` | Namespace of the builder. Required when `builder.enabled`; it must exist (the chart does not create it) and must be neither the release namespace nor `taskNamespace`, which the chart refuses. With the default Unconfined `seccompProfile` and `appArmorProfile` the namespace must allow the privileged Pod Security level (`pod-security.kubernetes.io/enforce: privileged`); the pod itself is not privileged. |
| builder.networkPolicy.enabled | bool | `true` | Render the builder NetworkPolicy: no ingress, egress to DNS and everywhere but the cloud metadata range (169.254.0.0/16) and `extraExcept`. On by default with the builder because build steps run Dockerfile code; a CNI that does not enforce policies ignores it. |
| builder.networkPolicy.extraEgress | list | `[]` | Extra egress rules appended verbatim, such as a registry inside a blocked range. |
| builder.networkPolicy.extraExcept | list | `[]` | More CIDRs the builder may not reach, such as the cluster's Service and pod ranges. |
| builder.nodeSelector | object | `{}` | nodeSelector of the builder pod. |
| builder.podAnnotations | object | `{}` | Annotations on the builder pod. |
| builder.resources | object | `{"limits":{"memory":"4Gi"},"requests":{"cpu":"500m","memory":"1Gi"}}` | Resources of the builder container. A build runs inside it, so its memory limit is the limit of the largest build step. |
| builder.seccompProfile | object | `{"type":"Unconfined"}` | Seccomp profile of the builder container. Rootless BuildKit creates a user namespace and mounts in it, which the runtime default profile refuses, so the default is `Unconfined`. A `{type: Localhost, localhostProfile: <path>}` profile that allows those calls replaces it. |
| builder.subjects | list | `[]` | Who may build: RBAC subjects bound to the builder Role, which allows `get` and `list` on pods and `create` and `get` on `pods/exec` in `builder.namespace` only. Each is `{kind: User|Group, name}` or `{kind: ServiceAccount, name, namespace}`. Everyone bound shares one daemon and its cache and can read what the others build, so bind people who already trust each other. Empty renders the Role with no binding. |
| builder.tolerations | list | `[]` | Tolerations of the builder pod. |
| config.agentControlPlaneAddr | string | `""` | gRPC address task pods dial back to reach the control plane. Defaults to the in-cluster Service DNS on `ports.grpc` when empty. Override for cross-cluster or external task pods. |
| config.alerts.allowedCIDRs | list | `[]` | CIDRs or single addresses exempted from `blockPrivateDestinations` (`scheduler.alerts.allowed_cidrs`), e.g. an on-premises chat server. Rendered as a comma-joined `DEXAFLOW_SCHEDULER_ALERTS_ALLOWED_CIDRS`. An invalid entry fails server startup. |
| config.alerts.blockPrivateDestinations | bool | `nil` | Refuse on-failure alert requests to loopback, private, link-local (including the `169.254.169.254` metadata address), shared, unspecified, multicast and broadcast addresses (`scheduler.alerts.block_private_destinations`). An alert's URL and headers come from a tenant's connection, so keep it on when tenants that do not trust each other share the engine. The check runs on the address actually dialed, after DNS resolution and on every redirect; with it on, alert requests ignore `HTTP_PROXY`/`HTTPS_PROXY`. Unset: on under the cluster profile, off under legacy. A set value wins over the profile: set `false` (or list the endpoint in `allowedCIDRs`) to keep an in-cluster alert endpoint reachable. |
| config.basePath | string | `""` | Serve the UI and the API under a path prefix (`server.base_path`, #1145), such as `/dexaflow`, for a host shared by path. Every `ingress.hosts[].paths[].path` must then start with it (the chart refuses otherwise), and `publicUrl`, `auth.oidc.redirectUrl` and the redirect URL registered at the identity provider must include it. `/healthz` and `/readyz` still answer at the root, so the probes need no change. Empty (default) serves at the root. |
| config.cors.allowedOrigins | list | `[]` | CORS origins the API accepts (`server.cors.allowed_origins`). Dexaflow serves its UI same-origin with the API, so most deployments need no entry here. Empty (the default) renders nothing and leaves the server's own default in place, which is what every install has actually been running: this key was documented but read by no template until #1144, so whatever was set here was silently ignored. It now takes effect, so check the value you have. The previous documented default of `["*"]` is not restored and is now rejected at render time, because rendering it would have widened CORS to every origin on the next `helm upgrade` for anyone who only ever copied it out of this file; set `DEXAFLOW_SERVER_CORS_ALLOWED_ORIGINS` through `extraEnv` if you want the wildcard deliberately. Rendered as a comma-joined `DEXAFLOW_SERVER_CORS_ALLOWED_ORIGINS`, which viper splits back into a list. |
| config.dagsArePausedAtCreation | bool | `true` | Start a DAG paused when it is registered for the first time (`dags_are_paused_at_creation`, Airflow's setting of the same name), so its schedule creates no run until someone unpauses it. A DAG's own `is_paused_upon_creation` wins over it. Applies only on creation: a redeploy never pauses or unpauses an existing DAG. Set `false` to register new DAGs active, as releases before 0.5.4 did. Rendered as `DEXAFLOW_DAGS_ARE_PAUSED_AT_CREATION`. |
| config.logsDir | string | `"/var/log/dexaflow"` | Directory inside the pod where task logs are written. Mounted from `logs.persistence` (a PVC by default) so logs survive pod restarts. Set `logs.persistence.enabled: false` to fall back to an ephemeral emptyDir (dev only). |
| config.maxPageLimit | int | `nil` | Largest `limit` a list endpoint serves (`server.max_page_limit`, Airflow's `[api] maximum_page_limit`); a larger `limit` is served as this many rows, and the response's total and links let a client page through the rest. Unset (null): 1000 under the cluster profile, no cap under legacy. 0 renders nothing and keeps the server default, no cap, where one request can ask for a whole table. |
| config.maxRequestBodyBytes | int | `nil` | Largest JSON request body in bytes (`server.max_request_body_bytes`); a larger one answers 413 before it is read. File uploads have their own limit, `server.max_upload_body_bytes`, through `extraEnv`. Unset (null): 33554432 (32 MiB) under the cluster profile, no limit under legacy. 0 renders nothing and keeps the server default, no limit. |
| config.poolsReadOnly | bool | `false` | Mostly for multi-tenant installs. Make the tenant-facing pool API (`/api/v2/pools`) read-only (`server.pools_read_only`). Create, resize and delete answer 403 for every role, tenant `admin` included; list and get keep working. Turn it on when one engine serves many tenants and the platform operator sizes each tenant's pools, so no tenant can raise its own slot budget. It also makes a task naming a pool its tenant has not defined draw on `default_pool` instead of running unlimited. False (the default) renders nothing and keeps pools writable under `write:pool`. |
| config.publicUrl | string | `""` | The address a browser reaches the UI at (`server.public_url`), such as `https://dexaflow.example.com`. Each task attempt gets its log page URL from it, which a failure callback reads as `ti.log_url` to link its alert to the log (#2565). Empty (default) renders nothing, and `ti.log_url` is empty. |
| config.scheduler.dispatch.bufferSize | int | `nil` | Depth of the queued-dispatches channel (`scheduler.dispatch.buffer_size`). Unset: 512 under the cluster profile, synchronous dispatch under legacy. 0 = synchronous dispatch inside the tick (server default). |
| config.scheduler.dispatch.workers | int | `nil` | Goroutines creating task pods from the queue (`scheduler.dispatch.workers`). Unset: 16 under the cluster profile. Ignored while `bufferSize` is 0; 0 with a buffer means 1. |
| config.scheduler.enabled | bool | `true` | Run the scheduler loop. Disable only for read-only API-only replicas (rare). |
| config.scheduler.incrementalTick | string | `nil` | The scheduler tick of ADR 0115 (`scheduler.incremental_tick`): `off` reads and plans every active run each tick; `on` keeps the leader's view of active runs between ticks and reads only the runs a committed change or a due timer names, with a full resync every `scheduler.resync_interval` (60 s); `shadow` runs both and applies the full tick, counting any difference in `dexaflow_scheduler_shadow_drift_total`. Unset: `on` under the cluster profile while lease fencing is on, nothing rendered otherwise (the server default, `off`). A set value wins over the profile. Any mode but `off` needs `leaseFencing`; the chart refuses that combination. |
| config.scheduler.leaseFencing | bool | `nil` | Fence the leader's writes by its lease term (`scheduler.lease_fencing`, ADR 0106, #2329): every acquisition of leadership takes a new term, the scheduler's writers run on a dedicated pool (`database.schedulerMaxConns`, or 8 connections when unset) whose sessions carry it, a new leader ends the sessions of older terms, and the database refuses a write to runs or task instances from an older term, so a deposed leader cannot change them after a failover. Unset: on under the cluster profile, off under legacy. A set value wins over the profile. |
| config.scheduler.loopIntervalMs | int | `1000` | Scheduler loop interval in milliseconds. Lower = faster reactivity, higher CPU. 1000ms is the production-tested default. |
| config.scheduler.poolStarvationThreshold | string | `""` | How long a task held only by its pool waits before the pool is reserved for it (`scheduler.pool_starvation_threshold`, ADR 0066), so smaller tasks cannot keep a larger one out forever. A duration such as `2m`; `0s` disables it. Empty renders nothing and keeps the server default of 60s. |
| config.trustedProxies | list | `[]` | Proxy IPs/CIDRs whose `X-Forwarded-For` the server honors when resolving the client IP (`server.trusted_proxies`). Empty (default) trusts NO proxy, so a spoofed XFF cannot forge the client IP. Behind an ingress this MUST be set to the ingress/pod CIDR, otherwise every request is attributed to the ingress IP and the per-IP login rate-limit locks out the whole deployment on a few bad logins (#725). Rendered as a comma-joined `DEXAFLOW_SERVER_TRUSTED_PROXIES` env var, which viper splits into a list. |
| database.agentMaxConns | int | `0` | Size of a dedicated pool for the agent handlers (heartbeats, state reports, reschedules and, since 0.6.5, the tasks' XCom pushes and reads; connection and secret reads stay on the main pool), so API traffic that holds every `maxOpenConns` connection cannot block a heartbeat while the reapers, on the scheduler pool, judge agents silent (#1624), nor a task's XCom. Set it together with `schedulerMaxConns`; 4 serves a few hundred running tasks, 8 when they push XCom on the Postgres datastore. Counts on top of `maxOpenConns`, and is opened only by a replica that runs the scheduler. 0 (default) keeps them on the main pool. |
| database.caConfigMap | string | `""` | Name of a ConfigMap with key `ca.crt` holding the managed-Postgres CA bundle (#315). When set, the chart mounts it at `/etc/dexaflow/db-ca/ca.crt`, in the control plane **and in the pre-install migration Job** (#1052), which reads the same DSN, so the operator can pin `sslmode=verify-full&sslrootcert=/etc/dexaflow/db-ca/ca.crt` in the DSN. It is also mounted at `/etc/leoflow/db-ca/ca.crt`, the path from before the rename, so a DSN that pins it there keeps verifying. Empty (default) means TLS still works via `sslmode=require`, but the server cert is NOT verified: the connection is encrypted but MITM-vulnerable, the standard managed-DB posture before this knob. |
| database.connMaxLifetimeJitterMs | int | `0` | Random extra lifetime, in milliseconds, added to each pooled connection so replicas started together do not all reconnect at once. 0 (default) adds none. |
| database.existingSecret | string | `""` | Name of a Secret with key `databaseUrl` (takes precedence over `url`), and optionally `databaseReadUrl` (see `readUrl`). |
| database.maxIdleConns | int | `2` | Idle DB connections each pod keeps open even when quiet (the pool's floor). This is what each pod opens at boot, so a server must hold `pods x (maxIdleConns + 3)` plus 1 for the migration Job just to start; the install notes warn when that exceeds 20, the budget of the smallest managed tiers (Cloud SQL `db-f1-micro`, the smallest RDS and Azure Flexible sizes cap `max_connections` near 25). Should be ≤ `maxOpenConns`. Was 5 before #1088. |
| database.maxOpenConns | int | `20` | Max concurrent open DB connections per control-plane pod (Postgres-side load gate): the ceiling the pool grows to under load. Increase for high-throughput Cluster deployments. Each pod also opens up to 3 more (2 for health checks, 1 for the scheduler's leader lock), so the cluster-wide ceiling is `(maxOpenConns + 3)` times the most pods that can run at once (`autoscaling.maxReplicas` with the HPA on, plus the surge pods of a rolling update, 25% of the replicas rounded up), plus 1 for the migration Job. With the HPA on at `maxReplicas` 6 that is 6 + 2 surge = 8 pods, and the defaults reach `8 * 23 = 184`, above stock Postgres' `max_connections` of 100: lower this, raise `max_connections`, or cap `maxReplicas`. With more than one pod the install notes print the peak total when it exceeds 20. A server that runs out answers SQLSTATE 53300, which the boot error names (#1088). See the "Postgres connection budget" section of the control-plane HA guide. |
| database.readUrl | string | `""` | DSN of a read replica of `url` (#2331). The API serves the list pages and the dashboard from it (DAGs, runs, task instances, the grid, the audit log, the dashboard counts), and everything else from `url`; a page can show a change a little later, by the replica's lag. Each pod opens a pool of up to `maxOpenConns` connections on the replica. When the replica cannot be reached, those reads go to `url`. With `existingSecret`, put it in that Secret's `databaseReadUrl` key instead. Empty (default) reads everything from `url`. |
| database.schedulerMaxConns | int | `0` | Size of a dedicated pool for the scheduler loop, its reapers and janitors, so API traffic that holds every `maxOpenConns` connection cannot stall a scheduler tick. Counts on top of `maxOpenConns`, and is opened only by a replica that runs the scheduler (`config.scheduler.enabled`). 0 (default) keeps them on the main pool. |
| database.statementTimeoutMs | int | `nil` | `statement_timeout` in milliseconds for the main pool, which serves the API. Unset: 30000 under the cluster profile where the scheduler has a pool of its own (lease fencing, on in the profile, or `schedulerMaxConns`), none otherwise and under legacy. A set value wins, and 0 sets none. Never applied to the leader election connection, the health checks, the scheduler pool or migrations; deleting a DAG, clearing its history and the XCom janitor lift it for their own transaction. Without `schedulerMaxConns` the scheduler shares the main pool and so this timeout, so set both together. Applied with `SET` after each connection opens, so it works through PgBouncer in session mode; in transaction mode set `statement_timeout` on the database role instead and set this to 0. |
| database.url | string | `""` | External Postgres DSN. Required for Cluster (the embedded datastore is Local-only); the chart `fail`s the install if neither this nor `existingSecret` is set. Example: `postgres://user:pass@host:5432/dexaflow?sslmode=disable`. |
| datastore | string | `""` | Where XCom, the live log tail and the sign-in rate limits live (ADR 0117): `redis` (needs `redis.*`), `postgres` (Postgres alone, no Redis needed), or empty, which means `redis` when any `redis.*` is set and `postgres` otherwise, so a new install runs without Redis and an install that already has Redis keeps it on upgrade (0.6.3). With `postgres` and `redis.*` still set, Redis only serves XCom reads of values pushed before the move: remove `redis.*` once the XCom TTL (7 days) has passed. See the datastore page of the operator docs. |
| deploy.defaults.baseImage | string | `""` | Base image of the generated Dockerfile for projects that set no `base_image`. Empty (the default) leaves the built-in one. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_BASE_IMAGE` only when set. The chart refuses whitespace, quotes, a backslash or `$`, which `FROM` cannot carry, as the server does at boot. |
| deploy.defaults.platforms | list | `[]` | Platforms a deploy builds for, each `os/arch` or `os/arch/variant` (`[linux/amd64, linux/arm64]`). Empty (the default) leaves the built-in `linux/amd64`. A list (with `--set`, `deploy.defaults.platforms={linux/amd64,linux/arm64}`). Rendered comma-joined as `DEXAFLOW_DEPLOY_DEFAULTS_PLATFORMS` only when set. The chart refuses a value that is not a list or a platform outside that form, as the server does at boot. |
| deploy.defaults.registry | string | `""` | Image prefix a deploy pushes to, such as `ghcr.io/acme`: a host, an optional port and a path, lowercase, with no scheme, credentials, tag or trailing `/`. The image name defaults to the `dag_id`. Empty (the default) advertises none. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_REGISTRY` only when set. The chart refuses a scheme, credentials, a tag, capitals, whitespace, quotes, a backslash, `$` or a trailing `/`, as the server does at boot. |
| deploy.defaults.remoteBuilder.cloudBuild.project | string | `""` | Google Cloud project of the remote builder (Cloud Build, ADR 0083) a deploy to this cluster uses for builds no daemonless path covers (a project `Dockerfile`, `system_packages`, a package without wheels), when the project's `build.remote_builder`, its target and its workspace name none (#1890). Empty (the default) advertises none. Required when any other `cloudBuild` value is set. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_PROJECT` only when set. The person deploying signs in with `gcloud` and needs `roles/cloudbuild.builds.editor` there. The chart refuses a value that is not a project id, as the server does at boot. |
| deploy.defaults.remoteBuilder.cloudBuild.region | string | `""` | Cloud Build region of that remote builder, such as `us-central1`; required with `workerPool`. Empty uses gcloud's `builds/region`, else global. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_REGION` only when set. |
| deploy.defaults.remoteBuilder.cloudBuild.serviceAccount | string | `""` | Account the remote build runs as, `projects/<project>/serviceAccounts/<email>`. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_SERVICE_ACCOUNT` only when set. |
| deploy.defaults.remoteBuilder.cloudBuild.workerPool | string | `""` | Private pool of that remote builder, `projects/<project>/locations/<region>/workerPools/<name>`, in `region`. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_WORKER_POOL` only when set. |
| deploy.defaults.sourceMode | bool | `false` | Advertise `execution.sourceMode.image` to `dexaflow deploy` as the runtime image for source mode (#1772): a deploy to this cluster that names no runtime image of its own then registers the DAG's `dag.py` on it, with no build and no push, and refuses a DAG that needs a build. The value served is the server's own runtime image, so nothing is copied by hand. Off (the default) advertises none. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_SOURCE_MODE` only when on. Requires `execution.sourceMode.enabled`; the chart fails the render otherwise, as the server refuses to start. |
| deploy.defaults.taskServiceAccount | bool | `false` | Advertise the task ServiceAccount (`taskServiceAccount.name`, the server's `executor.task_service_account`) to `dexaflow deploy`, which then says which account tasks that set no `execution.service_account` run as (#1890). Reported only: nothing is written into `dag.json`. Off (the default) advertises none. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_TASK_SERVICE_ACCOUNT` only when on. Requires `taskServiceAccount.create` (or `DEXAFLOW_EXECUTOR_TASK_SERVICE_ACCOUNT` in `extraEnv`); the chart fails the render otherwise, as the server refuses to start. |
| deploy.defaults.warmPools | bool | `false` | Advertise the warm pool settings (`execution.warmPoolsEnabled`, `execution.minIdleWorkers`, `execution.maxPoolSize`) to `dexaflow deploy`, which then says whether warm pools are on and how many idle workers the DAG gets: its own `min_idle_workers`, else the cluster's, capped at the pool size (#1890). Reported only. Off (the default) advertises none. Rendered as `DEXAFLOW_DEPLOY_DEFAULTS_WARM_POOLS` only when on. |
| deploy.requireDigest | string | `"warn"` | What the control plane does with an image not pinned by a full sha256 digest (`<repository>@sha256:<64 hex>`, #1703), when a DAG version is registered and when one is made current again. `"off"` accepts it silently, the server default and the chart default before 0.7.0. `warn` (the chart default since 0.7.0) accepts it with a warning in the answer (printed by `dexaflow push`, `dexaflow deploy` and `dexaflow rollback`), a log line, a count in `dexaflow_unpinned_image_total` and `require_digest` and `image_pinned` in the audit entry. `enforce` refuses it with a 400 naming the setting and the way out. `dexaflow deploy`, and the split path (`dexaflow compile` with its build and push flags, then `dexaflow push`), register the image by digest (#1703); a CLI from before that registers a tag on the split path, so start with `warn` to find those pipelines. Quote `"off"`: a bare `off` is YAML for false, which the chart also reads as off. Rendered as `DEXAFLOW_DEPLOY_REQUIRE_DIGEST` only when `warn` or `enforce`. The chart refuses any other value, as the server does at boot. |
| deployment.preStopSleepSeconds | int | `0` | Seconds the control-plane container sleeps in its `lifecycle.preStop` hook before the process is signalled. `0` (default) omits the `lifecycle` block entirely. Endpoint removal is asynchronous: a terminating replica stays in kube-proxy's and every client's endpoint set for a propagation window, so task pods keep opening NEW agent log streams against a control plane that is already shutting down, and each one creates an empty log object for an attempt whose lines then have nowhere to land. This sleep spends the propagation window before SIGTERM, so those streams land on a replica that will still be alive to flush them. It uses the native `sleep` hook action rather than `exec`, because the image is distroless and has no shell. That action is GA on every Kubernetes the chart supports (1.33 and later), so the hook always renders when this is above 0. It runs INSIDE `terminationGracePeriodSeconds` and ahead of the drain, so it adds to the shutdown budget: count it when sizing the grace. Kubernetes validates the sleep as `0 < seconds <= terminationGracePeriodSeconds` and rejects a sleep ABOVE the grace, so the chart refuses to render one that does not fit the effective grace (30 when `terminationGracePeriodSeconds` is left unset, nil or `0`, because the renderer omits the field on all three and Kubernetes' own default is then what the pod gets). The chart draws its line one step tighter than upstream draws it: a sleep EQUAL to the grace is a spec the apiserver accepts, but it leaves zero budget for the shutdown that runs after the sleep, so the chart refuses that too and says which of the two rules it is applying. Off by default, because a replica the streams can move TO is what makes it worth anything, and neither shipped topology has one: `replicaCount` is 1, an RWO logs PVC auto-selects the `Recreate` strategy, and in split mode the agent gRPC lives on the scheduler side, whose Deployment runs a single replica unless `split.scheduler.replicaCount` is 2. On those the sleep buys nothing **for agent log streams** and adds its own seconds of downtime to every upgrade, for the same reason `terminationGracePeriodSeconds` ships empty. That is the scheduler-side singleton case, not the whole story: the hook renders on BOTH split Deployments on purpose, and on the api side with `split.api.replicaCount` > 1 the same sleep spends the same endpoint-propagation window for HTTP and UI requests, where a second endpoint really is there to take them. Set it (5 is a sensible start, and `examples/values-ha.yaml` ships that) once a second replica is serving agent gRPC. Note what it does NOT do: an already-established gRPC connection is pinned by conntrack and gets `Unavailable` at SIGTERM regardless of any sleep (only streams not yet opened are moved), and 5s is at the low end when a service-mesh sidecar is in the path. |
| deployment.strategy | string | `""` | Update strategy: `RollingUpdate`, `Recreate`, or `""` (auto). Auto picks `Recreate` when `logs.persistence` is a ReadWriteOnce/ReadWriteOncePod PVC, a RollingUpdate surges a second pod that Multi-Attach-deadlocks on the single-writer volume and the rollout never converges (#868/#282), and `RollingUpdate` otherwise (RWX or ephemeral emptyDir). Set explicitly to override, EXCEPT that an explicit `RollingUpdate` over a single-writer logs PVC now fails the render: an override defeated the auto-selection and walked back into the same deadlock, with no second pod to serve while the rollout was wedged. The value is an allowlist of those three, trimmed first: any other spelling fails the render, because it used to be rendered verbatim into `spec.strategy.type` and compared exactly, so a lowercase `rollingupdate` skipped both the refusal and the auto-selection and the apiserver rejected the install, while `RollingUpdate ` with a trailing space skipped the refusal and the apiserver ACCEPTED it, delivering the deadlock the refusal exists to prevent. |
| execution.admission.failOpen | bool | `false` | Admit an attempt unchanged when the endpoint errors, times out or is skipped after repeated failures, instead of holding it until the endpoint is back (and failing it after 15 minutes). The endpoint's own hold or refusal always applies. Rendered as `DEXAFLOW_EXECUTION_ADMISSION_FAIL_OPEN` only when on with a `url`. |
| execution.admission.timeout | string | `""` | How long the control plane waits for the endpoint, in `ms` or whole `s`, from `1ms` to `5s`; the chart refuses anything else, as the server does at boot. Empty keeps the server default, `500ms`. Rendered as `DEXAFLOW_EXECUTION_ADMISSION_TIMEOUT` only with a `url`. |
| execution.admission.webhook.caConfigMap | string | `""` | Name of a ConfigMap with key `ca.crt` holding the PEM bundle the endpoint's certificate must chain to, mounted at `/etc/dexaflow/admission-ca/ca.crt` on the roles that dispatch. Read at boot, so a changed bundle takes a restart. Empty uses the system roots. Ignored while `url` is empty. |
| execution.admission.webhook.tokenSecret | string | `""` | Name of a Secret with key `token` holding a bearer token sent as `Authorization: Bearer`, mounted at `/etc/dexaflow/admission-token/token` on the roles that dispatch. The server reads it on every call, so a rotated Secret is picked up without a restart. Empty sends none. Ignored while `url` is empty. |
| execution.admission.webhook.url | string | `""` | Endpoint the control plane POSTs each attempt to. `https`, unless the host is loopback; the chart fails the render otherwise, as the server refuses to start. Empty (the default) installs no hook. Rendered as `DEXAFLOW_EXECUTION_ADMISSION_WEBHOOK_URL` only when set. |
| execution.maxAttemptsPerWorker | int | `50` | Attempts a warm worker serves before it drains and recycles (ADR 0058 D9). Bounds credential-leak and stale-image exposure by forcing a fresh pod periodically. Ignored while `warmPoolsEnabled` is false. |
| execution.maxPoolSize | int | `8` | Cap on the warm workers a single dag_version may hold (ADR 0058 D6). Also the ceiling a DAG author's own warmth request is clamped to. Ignored while `warmPoolsEnabled` is false. |
| execution.maxWarmPodsPerTenant | int | `100` | Cap on the TOTAL warm pods one tenant may hold across ALL its dag_versions (ADR 0058 M4). With one tenant it is the install's warm pod cap. Where `maxPoolSize` bounds one version, this bounds a tenant's aggregate footprint so one team cannot pin idle pods and starve neighbours on a shared cluster. Enforced by refusing to create new warm pods, never by deleting a busy worker. The idle floors of versions with an active run are created even above the cap, unless busy workers already hold the tenant's budget, in which case the missing workers are created on a later tick; prewarmed pools (ADR 0082) share what is left and are served after those floors, and a prewarmed pool whose share drops keeps its idle workers until `workerIdleTtl` retires them, so the tenant can exceed the cap by those workers for at most one `workerIdleTtl` after each drop. Ignored while `warmPoolsEnabled` is false. |
| execution.maxWorkerLifetime | string | `"1h"` | Wall-clock lifetime of a warm worker before it drains and recycles, independent of the attempt count (ADR 0058 D9). A Go duration string (`1h`, `30m`). Recycle is a graceful drain, never a mid-attempt kill. Ignored while `warmPoolsEnabled` is false. |
| execution.minIdleWorkers | int | `0` | Warm workers kept ready per dag_version when a DAG declares no warmth of its own (ADR 0058 D6). `0` (default) is scale-to-zero: nothing idles until a DAG asks for it. Ignored while `warmPoolsEnabled` is false. |
| execution.sourceMode.enabled | bool | `false` | Turn Cluster source mode on (ADR 0067). OFF by default: Cluster ignores a version's source and nothing below reaches the server. Renders `DEXAFLOW_EXECUTION_SOURCE_MODE_ENABLED` and `DEXAFLOW_EXECUTION_SOURCE_MODE_IMAGE` only when on. Requires `image`; the chart fails the render otherwise. |
| execution.sourceMode.image | string | `""` | The runtime image source-mode versions name as their `image`, pinned by a full digest: `name@sha256:` and 64 lowercase hex characters. A source-mode version must name this exact string as its image, byte for byte (pass it to `dexaflow compile` as the image). Required when `enabled`; the chart refuses a tag alone or a short digest, as the server does at boot. Ignored while `enabled` is false. |
| execution.sourceMode.packages | bool | `false` | Let a source-mode version carry a source package (ADR 0125): the DAG source with the local modules and data files beside it, which the agent of the task pod checks and extracts before the task starts, so a project of several files deploys with no build. OFF by default: the server refuses a version with a package. Turn it on only when `image` carries an agent from 0.6.4 or later; an older agent runs the task without the package's files. Advertised to `dexaflow deploy` on `GET /api/v2/deployDefaults`. Package versions always run on dedicated pods. Rendered as `DEXAFLOW_EXECUTION_SOURCE_MODE_PACKAGES` only when on. Ignored while `enabled` is false. |
| execution.sourceMode.previousImages | list | `[]` | Runtime images, each pinned by a full digest, that versions registered before `image` changed still run on in source mode. When an upgrade moves `image`, list the old one here, so DAGs deployed on it keep receiving their `dag.py` (without it their Python tasks start with no `dag.py` and fail) until they are deployed again on the new image; then remove it. Rendered as `DEXAFLOW_EXECUTION_SOURCE_MODE_PREVIOUS_IMAGES` only when set. Ignored while `enabled` is false. |
| execution.sourceMode.warmPools | bool | `false` | Let source-mode versions run on warm workers (ADR 0095): the control plane sends the version's `dag.py` with each warm assignment, and the worker runs the attempt from it, as a dedicated source-mode pod runs from its projected `dag.py`. OFF by default: source-mode versions run on dedicated pods. Needs `warmPoolsEnabled` and a runtime `image` whose agent is from 0.5.7 or later; a warm worker on an older agent is never given a source-mode attempt, which then takes a dedicated pod, and is logged and counted in `dexaflow_scheduler_decisions_total{decision_type="warm_worker_no_source_delivery"}`. Rendered as `DEXAFLOW_EXECUTION_SOURCE_MODE_WARM_POOLS` only when on. Ignored while `enabled` is false. |
| execution.warmPoolEventRefill | bool | `false` | Refill warm pools on events instead of every 30s: read the warm fleet from a pod informer instead of a LIST per tick, react at once when a warm pod is deleted, fails or is claimed, and create replacements in parallel (up to 4). The periodic tick stays as a backstop. Ignored while `warmPoolsEnabled` is false. |
| execution.warmPoolsEnabled | bool | `false` | Reuse one warm pod across many attempts of a dag_version (ADR 0058). OFF = dedicated pod-per-task. Requires `auth.agentTokenTransport: exchange` AND `auth.secretLivenessMode: enforce`; the chart fails the render otherwise. Read ADR 0058's "Measurement & enable readiness" before enabling on a shared cluster, the go/no-go bar is stated in rates on a real cluster, not in unit tests. |
| execution.warmReadOnlyRootFilesystem | bool | `false` | Mount every warm worker's root filesystem read only, give each attempt its own `HOME` and XDG dirs inside the scratch the worker wipes between attempts, and empty the `/tmp` emptyDir and `/dev/shm` before each attempt and again as soon as it ends, so nothing one attempt writes reaches the next one on the same worker. Off by default because a task that writes outside `$HOME`, `$TMPDIR`, `/tmp` and `/dev/shm` fails with it on. Takes effect on warm pods created after it is turned on; running warm pods keep their spec until they recycle. Dedicated task pods are not affected. Ignored while `warmPoolsEnabled` is false. |
| execution.warmRequireAttemptHomeSweep | bool | `false` | With `warmReadOnlyRootFilesystem` on, refuse a warm worker whose agent does not confirm, when it registers, that it empties `/tmp` and `/dev/shm` between attempts, so that DAG version's attempts run on dedicated pods. Off by default: such a worker is only logged and counted in `dexaflow_scheduler_decisions_total{decision_type="warm_worker_sweep_unconfirmed"}`, because task images built on runtimes from v0.5.1 sweep but only newer ones confirm it. A refused worker exits and the pool replaces it, so turn this on once your task images are rebuilt. Ignored while `warmPoolsEnabled` or `warmReadOnlyRootFilesystem` is false. |
| execution.workerIdleTtl | string | `"5m"` | How long an idle warm worker is kept before it is recycled (ADR 0058 D6). A Go duration string (`5m`, `90s`). This is also what drains the pool of a superseded dag_version after a deploy. Ignored while `warmPoolsEnabled` is false. |
| executor.collectSettledRunPods | bool | `true` | Collect a settled run's finished task pods as soon as every outcome is recorded, in one DeleteCollection by the run's label, instead of one delete per pod after the 10 minute grace period. On by default (ADR 0115), which grants the executor Role `deletecollection` on pods; a failed pod of a settled run is then gone on the next sweep, its logs and outcome kept in Dexaflow. `false` keeps finished pods inspectable with kubectl for the grace period. Without the verb (a Role managed by hand) the server deletes the pods one by one. |
| executor.defaults.executionAllowlist.deniedLabels | list | `[]` | Pod labels, as `key=value`, no DAG may declare in `execution.labels`. The chart always adds `app.kubernetes.io/instance=<release>` while task pods run in the release namespace, so a task pod is never selected by the control plane's Service or NetworkPolicy; list more here. |
| executor.defaults.executionAllowlist.deniedServiceAccounts | list | `[]` | ServiceAccounts no DAG may name in `execution.service_account`, even when `serviceAccounts` allows them. The chart always adds the control plane's own ServiceAccounts while task pods run in the release namespace (`taskNamespace` empty or equal to it), so a task cannot run with their cloud identity; list more here. |
| executor.defaults.executionAllowlist.fields | list | `["*"]` | Execution fields a DAG may set, by their `dag.json` names: `node_selector`, `tolerations`, `affinity`, `topology_spread_constraints`, `priority_class_name`, `runtime_class_name`, `resource_claims`, `termination_grace_period_seconds`, `labels`, `annotations`. `["*"]` (default) allows all of them; an empty list (or `["none"]`) allows none. |
| executor.defaults.executionAllowlist.images | list | `[]` | When not empty, the only DAG images that may run: exact references (`busybox:1.36`) or prefixes ending in `*` (`registry.example.com/team-a/*`). Empty (default) allows any. |
| executor.defaults.executionAllowlist.priorityClasses | list | `[]` | When not empty, the only `priority_class_name` values a DAG may set. Empty (default) allows any. |
| executor.defaults.executionAllowlist.serviceAccounts | list | `[]` | When not empty, the only `execution.service_account` values a DAG may name. A task that names none runs as the task ServiceAccount (`taskServiceAccount`), which is not checked. Empty (default) allows any. |
| executor.defaults.limits | object | `{"cpu":"2","memory":"4Gi"}` | Default CPU and memory **limit** for every task pod whose resources leave that limit empty, including a task that declares requests only (#537). A declared limit is never changed, a request above the default raises the filled limit to the request, and where the request is empty too it gets `executor.defaults.requests` (or, with that empty, Kubernetes sets it to the limit, as a `LimitRange` default does). Without `executor.unit` a warm worker pod (`execution.warmPoolsEnabled`) gets what a task that declares nothing gets on a dedicated pod (`executor.defaults.resources` where set, these limits for the rest), and a task runs on one only with exactly the limits it would get on a dedicated pod. Either may be set alone. Defaults to 2 CPU and 4Gi since 0.7.0, so every task pod has a ceiling; empty sets no limit. Not applied with `executor.unit`, which always sets both limits. Kubernetes quantities. |
| executor.defaults.limits.cpu | string | `"2"` | Default CPU limit. Every task pod gets a CPU ceiling unless it declares its own limit. Set `""` to drop the default limit (0.7.0 changed it from `""`). |
| executor.defaults.limits.memory | string | `"4Gi"` | Default memory limit. Every task pod gets a memory ceiling unless it declares its own limit. Set `""` to drop the default limit (0.7.0 changed it from `""`). |
| executor.defaults.requests | object | `{"cpu":"250m","memory":"512Mi"}` | Default CPU and memory **request** below the default limits (#3121). A task pod whose resources leave a dimension's request and limit empty reserves this request and may burst up to the default limit (Burstable QoS), instead of reserving the whole limit. A task's own request or limit wins. Each needs the default limit of its dimension, at least as large: the chart renders a request only beside its limit, so setting a limit to `""` drops its request too. Not applied with `executor.unit`. Kubernetes quantities. |
| executor.defaults.requests.cpu | string | `"250m"` | Default CPU request (0.7.0). Set `""` to reserve the whole default limit instead. |
| executor.defaults.requests.memory | string | `"512Mi"` | Default memory request (0.7.0). Set `""` to reserve the whole default limit instead. |
| executor.defaults.resources | object | `{"cpu":"","memory":""}` | Default CPU **and** memory, each for a task that sets none of its own. Set BOTH: the control plane applies each value as its own request AND limit, and Kubernetes grants Guaranteed QoS (least likely to be throttled/evicted under node pressure) only when requests == limits for cpu AND memory. Setting just one lands the task in **Burstable** with NO request or limit at all on the other dimension (nothing else fills it in), and the control plane logs a boot WARN naming the missing key (#802). Empty (default) leaves tasks with no platform resource floor, i.e. BestEffort QoS unless the DAG sets its own (#725). Kubernetes quantities. |
| executor.defaults.resources.cpu | string | `""` | Default CPU request+limit (e.g. `250m`, `1`). Empty = unset. Set together with `memory`. |
| executor.defaults.resources.memory | string | `""` | Default memory request+limit (e.g. `256Mi`, `1Gi`). Empty = unset. Set together with `cpu`. |
| executor.defaults.staging | object | `{"size":"","storageClass":""}` | Default size + StorageClass for the per-run staging volume when the DAG enabled staging without pinning them (#743). Env-only override path: the chart mounts no server config file, so these render as DEXAFLOW_* env. Empty leaves the PVC on the cluster's default StorageClass and an unset size. |
| executor.defaults.staging.size | string | `""` | Default staging PVC size (e.g. `10Gi`). Empty = unset. |
| executor.defaults.staging.storageClass | string | `""` | Default staging PVC StorageClass (e.g. the cluster's RWX class). Empty = cluster default. |
| executor.kubeClient.burst | int | `nil` | Token-bucket burst of the dispatch client. Unset: 100 under the cluster profile, the server default (10) under legacy. 0 = server default. |
| executor.kubeClient.exchangeBurst | int | `nil` | Token-bucket burst of the token exchange's client. Ignored while exchangeQps is unset or 0; unset or 0 with exchangeQps set takes the dispatch burst. |
| executor.kubeClient.exchangeQps | int | `nil` | Requests per second of the agent token exchange's own client (one TokenReview per pod bootstrap under `auth.agentTokenTransport: exchange`). Unset or 0: the dispatch client's limits. |
| executor.kubeClient.maintenanceBurst | int | `nil` | Token-bucket burst of the maintenance client. Unset: 200 under the cluster profile and the server default (200) under legacy. Ignored while maintenanceQps is 0. |
| executor.kubeClient.maintenanceQps | int | `nil` | Requests per second of a SEPARATE maintenance client (informer, reconciler, reapers, staging GC, warm pool reconciler). Unset: 100 under the cluster profile and the server default (100) under legacy. 0 = share the dispatch client, which takes the reconciler's finished pod deletes out of the dispatch budget. |
| executor.kubeClient.qps | int | `nil` | Requests per second of the dispatch client (task pod creation; the agent token exchange uses its own client with the same limits unless exchangeQps is set). Unset: 50 under the cluster profile, the server default (5) under legacy. 0 = server default. |
| executor.pendingTimeoutSeconds | string | `null` (900 under the `cluster` profile) | Seconds a task pod may stay unschedulable (a `node_selector` no node matches, a missing toleration, a request larger than any node, a volume that never binds) before the task is failed with `unschedulable:` and the pod deleted (#1609). Counted from when the pod became unschedulable; leave room for a cluster autoscaler. Null (default): 900 under the `cluster` profile, off under `legacy`. 0 turns it off: such a pod waits for a node, holding its pool slot. |
| executor.policy | object | `{}` | Pod fields the operator forces on every task pod and every warm pod (`executor.policy`, ADR 0063): `force.runtime_class_name`, `force.service_account`, `force.node_selector` and `force.labels` and `force.annotations` (merged over the task's, the policy's keys winning), and `force.tolerations` (appended to the task's). A DAG and an admission hook cannot undo them; what a DAG may set at all is `executor.defaults.executionAllowlist`. Warm pods carry the same fields, so a task that sets no placement of its own runs on a warm worker exactly as on a dedicated pod, and one that does takes a dedicated pod (#1479). Written into the mounted server config file, the only route a dotted node label key or a toleration list has. An unknown key, a reserved `leoflow.io/` or `dexaflow.io/` key, or a value Kubernetes would refuse fails boot. Empty (default) forces nothing. Example: `{force: {runtime_class_name: gvisor, node_selector: {pool: tasks}, labels: {team: data}}}`. |
| executor.unit.cpu | string | `""` | CPU of one pool slot (e.g. `250m`). Empty = no unit. Set together with `memory`. |
| executor.unit.enforce | string | `"refuse"` | `refuse` fails a task larger than its size; `warn` runs it with its own resources, logs it and counts it in `dexaflow_unit_misfit_total`. Roll a unit out with `warn` first. |
| executor.unit.maxSize | int | `64` | Largest pool_slots a task may have while a unit is set, whatever its pool. |
| executor.unit.memory | string | `""` | Memory of one pool slot (e.g. `512Mi`). Empty = no unit. Set together with `cpu`. |
| extraEnv | list | `[]` | Extra environment variables appended to the control-plane container, for server settings this chart does not model as a first-class value (see `docs/configuration.md` for the full `DEXAFLOW_*` surface). Standard K8s `env` entries, so `valueFrom` works, and a `value` is always rendered as a string (Kubernetes rejects a numeric one). Appended AFTER the chart-managed entries; do not use it to redefine one: the chart refuses to render an entry that shadows a variable whose value it guards (the warm-pool / agent-credential coupling). Example: `[{name: DEXAFLOW_SCHEDULER_DISPATCH_WORKERS, value: "4"}]`. An entry under the name before the rename (`LEOFLOW_*`) is rendered under its `DEXAFLOW_*` name, so it still wins over the chart's own entry; with both names listed, the `DEXAFLOW_*` one is rendered (#2156). |
| fullnameOverride | string | `""` | Replaces the full generated name (release name plus chart name). Empty (default) derives it from the release and `nameOverride`. |
| goMemLimit.enabled | string | null (on under the cluster profile) | Render `GOMEMLIMIT` as `percent` of `resources.limits.memory`, in whole MiB (80% of the shipped 512Mi is `409MiB`). The Go runtime does not read the container limit on its own, so without it the GC paces on heap growth alone and a burst can be OOM-killed before a collection runs; with it the GC works harder near the ceiling instead. Requires `resources.limits.memory`: any Kubernetes byte quantity is read, whole or decimal (`512Mi`, `1.5Gi`, `.5Gi`), with a `Ki` to `Ei` or `k` to `E` suffix or a decimal exponent (`1e9`). The render fails on anything else (a sign, or the `m`/`u`/`n` sub-byte suffixes); for those leave this off and set `GOMEMLIMIT` through `extraEnv`. Applies to both Deployments in split mode. Unset (null), the `profile` decides: on under `cluster` when `resources.limits.memory` is set, off under `legacy`. A set value wins over the profile. |
| goMemLimit.percent | int | `80` | Share of `resources.limits.memory` given to `GOMEMLIMIT`, from 1 to 100. The rest is headroom for memory the Go runtime does not track but the container is charged for, such as cgo allocations and kernel page cache. |
| httpTLS.enabled | bool | `false` | Serve the API and UI port over HTTPS with the certificate in `secretName`. The kubelet probes switch to `scheme: HTTPS` with it. Clients inside the cluster that call the API (an in-cluster CLI, an ingress controller, a port-forward) must then use `https://` and trust the certificate. The metrics port stays plain HTTP. The server re-reads the files when the Secret changes, so a cert-manager renewal is served without a restart. |
| httpTLS.secretName | string | `""` | Name of a `kubernetes.io/tls` Secret (keys `tls.crt` and `tls.key`) for the API listener, typically a cert-manager `Certificate` whose SANs cover the name the load balancer dials (the Service DNS name, or the pod IP when the LB targets pods directly). Required when `enabled`. Mounted only into the pods that serve the API (the `api` role when split). |
| image.pullPolicy | string | `"IfNotPresent"` |  |
| image.repository | string | `"ghcr.io/dexadata/dexaflow-server"` | Control-plane image. Published by GoReleaser on every tag, signed with cosign. |
| image.tag | string | `""` | Image tag. Defaults to `.Chart.appVersion` when empty; to pin a specific release set `--set image.tag=vX.Y.Z` (the `v`-prefix and no-`v` forms are both published and resolve to the same digest, so either works). |
| imagePullSecrets | list | `[]` |  |
| ingress.annotations | object | `{}` | Ingress annotations (controller-specific: rewrites, TLS, auth, etc.). |
| ingress.className | string | `""` | Ingress class name (e.g. `nginx`). Leave empty to use the cluster default. |
| ingress.enabled | bool | `false` | Enable an Ingress resource exposing the control plane via HTTP/HTTPS. Requires an Ingress controller (nginx/traefik/etc.) in the cluster. |
| ingress.hosts | list | `[{"host":"dexaflow.local","paths":[{"path":"/","pathType":"Prefix"}]}]` | Host + path rules. Each host maps to one or more path entries routed to the Dexaflow server's `http` port. |
| ingress.maintenancePage.enabled | bool | `false` | Deploy the maintenance page and set the ingress-nginx `default-backend` and `custom-http-errors: "502,504"` annotations on the Ingress. Needs `ingress.enabled`. Every path of the page answers 503, so API clients still see an outage status. |
| ingress.maintenancePage.image.digest | string | `""` | Digest appended to the tag (`sha256:...`) to pin the image. Empty pulls by tag. |
| ingress.maintenancePage.image.pullPolicy | string | `"IfNotPresent"` | Pull policy of the maintenance page image. |
| ingress.maintenancePage.image.repository | string | `"nginxinc/nginx-unprivileged"` | Image of the maintenance page: any unprivileged nginx listening on 8080 as uid 101. |
| ingress.maintenancePage.image.tag | string | `"1.30.6-alpine-slim"` | Tag of the maintenance page image. |
| ingress.maintenancePage.imagePullSecrets | list | `[]` | Pull secrets for the maintenance page image, such as `[{name: regcred}]`. |
| ingress.maintenancePage.message | string | `""` | Message shown on the page, rendered escaped. Empty shows a generic "unavailable, retrying" text. |
| ingress.maintenancePage.operatorText | string | `""` | Optional operator text shown under the message, rendered escaped. |
| ingress.maintenancePage.refreshSeconds | int | `10` | Seconds between automatic reloads of the page, also sent as `Retry-After`. 0 turns both off. |
| ingress.maintenancePage.replicas | int | `1` | Replicas of the maintenance page Deployment. |
| ingress.maintenancePage.resources | object | `{"limits":{"memory":"32Mi"},"requests":{"cpu":"10m","memory":"16Mi"}}` | Resources of the maintenance page container. |
| ingress.maintenancePage.statusText | string | `""` | Label of the `statusUrl` link. Empty shows "Status page". |
| ingress.maintenancePage.statusUrl | string | `""` | Optional status or support URL linked from the page; must start with `http://` or `https://`. |
| ingress.tls | list | `[]` | TLS configuration. Each entry maps hosts to a TLS Secret (typically a cert-manager Certificate Secret). |
| installation.id | string | `""` | Pins the installation id. Leave it empty: a first install generates one. Set it to accept a replaced database, once: to the id the database carries to adopt a database from another installation, or to a new id for an emptied database, which the migration Job then writes. 1 to 128 letters, digits, `.`, `_` or `-`. See [a replaced database](https://dexaflow.dexadata.ai/operate/troubleshooting/#a-replaced-database). |
| logs.persistence.accessMode | string | `"ReadWriteOnce"` | PVC access mode, one of `ReadWriteOnce`, `ReadWriteMany`, `ReadWriteOncePod`; any other value (a typo, an empty string, or `ReadOnlyMany`, which the log-writing control plane cannot use) FAILS the render, because an unrecognized mode used to skip both the single-writer refusal and the `Recreate` auto-selection and fail at the apiserver instead. `ReadWriteOnce` (default) is fine for single-replica deployments. At `replicaCount > 1` (or an HPA / split with more than one mounter) the chart FAILS the render on `ReadWriteOnce` / `ReadWriteOncePod`, a single-writer volume Multi-Attach-deadlocks the extra pods silently, so HA needs either `ReadWriteMany` here or `persistence.enabled: false` + the object-store `sink`. Also drives `deployment.strategy`: an RWO/RWOP PVC auto-selects `Recreate` (a rolling upgrade would Multi-Attach-deadlock). |
| logs.persistence.enabled | bool | `true` | Persist control-plane logs in a PVC (default ON). Disable for the object-store sink (HA, the bucket owns durability) or for an ephemeral emptyDir (dev only, logs lost on pod restart, and per-pod at `replicaCount > 1`). |
| logs.persistence.size | string | `"50Gi"` | PVC size for control-plane logs. ~1 GB/day per ~1000 active task runs is a sane starting point. |
| logs.persistence.storageClass | string | `""` | StorageClass for the PVC. Empty uses the cluster default. Specify an RWX class when `accessMode: ReadWriteMany`. |
| logs.sink.bucket | string | `""` | Target bucket. Required when `provider` is `s3` or `gcs`. |
| logs.sink.endpoint | string | `""` | [s3] Endpoint override for S3-compatible stores (MinIO, Ceph RGW). Empty uses the AWS default. NOT the way to reach GCS, use `provider: gcs`. |
| logs.sink.existingSecret | string | `""` | [s3] Name of a Secret with keys `accessKeyId` and `secretAccessKey` for static credentials. Discouraged, prefer keyless (IRSA). Empty (recommended) uses the ambient credential chain. (For `gcs`, use keyless Workload Identity, the discouraged file escape hatch is a config-level `logs.sink.credentials_file`.) |
| logs.sink.forcePathStyle | bool | `false` | [s3] Use path-style addressing (bucket in the path, not the host). Required by MinIO and some S3-compatible stores. |
| logs.sink.layout | string | `"single"` | How new attempts are written: `single` (default) keeps one object per attempt at `{try}.log`, rewritten on every flush; `segmented` writes numbered segments under `{try}.log.d/` (`{try}.e{epoch}.log.d/` for a later execution of the try) so each flush uploads only the open segment. Both layouts are always readable; enable `segmented` only once every replica runs a version that reads it. Before downgrading to an older version, switch back to `single`; attempts already written as segments stay unreadable by older versions. On S3, `segmented` needs `s3:ListBucket` on the bucket so a missing segment answers not-found; the server checks this at startup and refuses to start when a missing key is not answered with not-found. |
| logs.sink.prefix | string | `""` | Optional key prefix under which attempt objects are laid out (`{prefix}/{tenant}/{dag}/{run}/{task}/{try}.log`). |
| logs.sink.provider | string | `"disk"` | Durable task-log backend: `disk` (default, the PVC above), `s3` (AWS S3, MinIO, Ceph RGW), or `gcs` (Google Cloud Storage). Object storage is opt-in; `disk` leaves the on-disk path unchanged. |
| logs.sink.region | string | `""` | [s3] Store region (e.g. `us-east-1`). Required by AWS S3; ignored by some S3-compatible stores. |
| logs.tail.publish | string | `nil` | When received task-log lines are published for live followers: `always` publishes every line as it arrives; `on_demand` publishes only while someone follows the attempt, checking at most once a second per log stream (or once per 512 lines or 512 KiB of output when the task logs faster than that) and replaying to a new follower every line received since the last check (a single line over 1 MiB is not replayed). Unset: `on_demand` under the cluster profile, `always` under legacy (a server with Redis defaults to `on_demand` from 0.6.1). Every version since 0.5.1 skips replayed lines, so `on_demand` is safe during a rolling upgrade from any of them. |
| metrics.dropLegacyNames | bool | `true` | Publish each metric family once, under its `dexaflow_*` name only, and stop the `leoflow_*` twin of every family (`observability.metrics.drop_legacy_names`). Halves the scrape. The chart renders `DEXAFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES` with the value set here; true is the default of both the chart and the server since 0.7.0. False keeps both names, for dashboards and alerts still written against `leoflow_*`. |
| metrics.grafanaDashboard.annotations | object | `{}` | Annotations on the ConfigMap, for example `grafana_folder: Dexaflow` to choose the folder with a sidecar that reads it. |
| metrics.grafanaDashboard.enabled | bool | `false` | Render a ConfigMap with the Dexaflow overview dashboard (scheduler loop and schedule delay, leader step-downs, task queue wait, failure ratio, dispatch, API traffic and errors, database pool and Redis). The Grafana sidecar of kube-prometheus-stack loads every ConfigMap carrying `labels`. Needs a Prometheus data source that scrapes `/metrics` (`metrics.serviceMonitor.enabled`). The JSON is also in the chart's `dashboards/` directory for a manual import. |
| metrics.grafanaDashboard.labels | object | `{"grafana_dashboard":"1"}` | Labels the Grafana sidecar selects dashboards by. `grafana_dashboard: "1"` is the kube-prometheus-stack default. |
| metrics.grafanaDashboard.namespace | string | `""` | Namespace of the ConfigMap. Defaults to the release namespace; set it to the namespace the Grafana sidecar watches when it does not search all namespaces. |
| metrics.prometheusRule.additionalLabels | object | `{}` | Extra labels on the PrometheusRule. Required when the Prometheus instance has a `ruleSelector` filter (e.g. `{release: kube-prometheus-stack}`). |
| metrics.prometheusRule.enabled | bool | `false` | Render a PrometheusRule with the Dexaflow alerts: a `dexaflow-page` group (schema not ready, no scheduler leader, reaper valves open, task queue wait, API 5xx ratio, database pool canceled acquires, Redis failures, a disabled resilience backstop) and a `dexaflow-ticket` group (leader step-downs, lost task attempts, TLS reload failures, failed alert dispatches, usage events lag, oldest queued task, mixed versions, a finished pods backlog, a plan feed that cannot prune or keeps growing). Each alert links its runbook. Requires kube-prometheus-stack CRDs and a scrape of `/metrics` (`metrics.serviceMonitor.enabled`). See the Alerts and runbooks page of the docs. |
| metrics.prometheusRule.namespace | string | `""` | Namespace for the PrometheusRule resource. Defaults to the release namespace. |
| metrics.prometheusRule.runbookBaseURL | string | `"https://dexaflow.dexadata.ai/operate/runbooks/"` | Base of the `runbook_url` annotation of every alert; each alert appends its own page. Point it at a mirror of the docs when the cluster cannot reach the public site. |
| metrics.prometheusRule.slo.enabled | bool | `true` | Render the `dexaflow-slo` group (#2314): the error ratio of each service level objective over 5m, 30m, 1h and 6h (`dexaflow:slo_errors:ratio_rate<window>`), the objectives (`dexaflow:slo_objective`), `dexaflow:scheduler_leaderless:bool`, and two alerts on the 30 day error budget: `DexaflowErrorBudgetFastBurn` (critical, 14.4 times the allowed rate over 1h and 5m) and `DexaflowErrorBudgetSlowBurn` (warning, 6 times over 6h and 30m). See the Service level objectives page of the docs. |
| metrics.prometheusRule.slo.minEventsPerWindow | int | `100` | The burn rate alerts fire only when the long window of the pair held at least this many events (attempts, requests, runs): on sparse traffic one bad event is a large error ratio, and that is not an outage. |
| metrics.prometheusRule.slo.objectives.apiAvailability | float | `0.999` | Share of API requests answered without a 5xx, the probes (`/healthz`, `/readyz`) and `/metrics` left out. |
| metrics.prometheusRule.slo.objectives.platformFailures | float | `0.999` | One minus the highest share of finished attempts the platform may fail (`agent_lost`, `pod_lost`, `dispatch_lost`, `warm_worker_lost`). Needs `observability.usage_metrics` for the attempts count. |
| metrics.prometheusRule.slo.objectives.schedulePunctuality | float | `0.99` | Share of scheduled runs created within 60 s of their slot. |
| metrics.prometheusRule.slo.objectives.taskStart | float | `0.99` | Share of task attempts running within 120 s of `queued`. |
| metrics.prometheusRule.thresholds.apiErrorRatio | float | `0.01` | `DexaflowAPIErrorRatioHigh` pages when the share of API requests answered with a 5xx stays above this ratio for 10 minutes. |
| metrics.prometheusRule.thresholds.lostTasksPerHour | int | `10` | `DexaflowTasksLost` opens a ticket above this many attempts failed as agent_lost, pod_lost, dispatch_lost or warm_worker_lost in one hour, per reaper. |
| metrics.prometheusRule.thresholds.mixedVersionsFor | string | `"30m"` | `DexaflowMixedVersions` opens a ticket when processes report more than one version for this long. Longer than your slowest rollout. |
| metrics.prometheusRule.thresholds.oldestQueuedSeconds | int | `600` | `DexaflowOldestQueuedTask` opens a ticket when the oldest queued attempt of a tenant has waited more than this many seconds, for 5 minutes. |
| metrics.prometheusRule.thresholds.planFeedRows | int | `1000000` | `DexaflowPlanFeedRowsHigh` opens a ticket when the plan_changes feed holds more than this many rows for 15 minutes (`scheduler.incremental_tick` shadow or on). |
| metrics.prometheusRule.thresholds.planFeedXminAgeSeconds | int | `600` | `DexaflowPlanFeedXminStuck` opens a ticket when the xmin of the plan feed watermark has not moved for this many seconds (`scheduler.incremental_tick` shadow or on). |
| metrics.prometheusRule.thresholds.queueWaitP99Seconds | int | `300` | `DexaflowTaskQueueWaitHigh` pages when the p99 wait from queued to running of a tenant stays above this many seconds for 15 minutes. |
| metrics.prometheusRule.thresholds.stepDownsPerHour | int | `3` | `DexaflowSchedulerStepDowns` opens a ticket above this many leader step-downs in one hour, shutdowns excluded. |
| metrics.prometheusRule.thresholds.usageEventsLagSeconds | int | `900` | `DexaflowUsageEventsLag` opens a ticket when the usage events lag stays above this many seconds for 15 minutes. |
| metrics.serviceMonitor.additionalLabels | object | `{}` | Extra labels on the ServiceMonitor. Required when the Prometheus instance has a `serviceMonitorSelector` filter (e.g. `{release: kube-prometheus-stack}`). |
| metrics.serviceMonitor.enabled | bool | `false` | Enable ServiceMonitor for Prometheus scraping. Requires kube-prometheus-stack CRDs. |
| metrics.serviceMonitor.interval | string | `"30s"` | Prometheus scrape interval. |
| metrics.serviceMonitor.namespace | string | `""` | Namespace for the ServiceMonitor resource. Defaults to the release namespace; override when Prometheus expects ServiceMonitors in a dedicated namespace. |
| metrics.serviceMonitor.scrapeTimeout | string | `"10s"` | Prometheus scrape timeout (must be ≤ interval). |
| migrations.enabled | bool | `true` |  |
| migrations.image.pullPolicy | string | `"IfNotPresent"` |  |
| migrations.image.repository | string | `"ghcr.io/dexadata/dexaflow-migrate"` | dexaflow-migrate image: the golang-migrate CLI compiled from the version in our `go.mod`, plus the Dexaflow SQL migrations, on distroless static. Published per release by `release.yaml`, signed with cosign, multi-arch (amd64 + arm64). |
| migrations.image.tag | string | `""` | Migration image tag. Empty: `image.tag`, so the migrations match the server when only that is set (since 0.7.0; before, the chart's `appVersion` even when `image.tag` was set), else `.Chart.appVersion`. Pin to the same tag as `image.tag` (both server and migrate publish both `v`-prefix and no-`v` forms; use whichever convention you prefer, they resolve to the same digest): `--set migrations.image.tag=vX.Y.Z`. |
| migrations.onBoot | bool | `false` | Let the control plane apply the embedded migrations itself at boot when the schema is absent or behind (ADR 0090 decision 4), never when it is ahead or dirty or the database is reported as replaced. Rendered on the `all` role, and in split mode on the scheduler only: the api role never migrates. The server's `database.url` must then be allowed to run DDL. The hook Job above stays the default path and keeps the ordering an upgrade needs; this covers what the hook cannot see, such as `migrations.enabled=false` installs and a `database.url` repointed between upgrades. golang-migrate's advisory lock serializes the two. |
| migrations.path | string | `"/migrations"` | Path inside the migrate image where the SQL files live. Must match the COPY destination in `deploy/Dockerfile.migrate`. |
| migrations.podSecurityContext.fsGroup | int | `65532` |  |
| migrations.podSecurityContext.runAsGroup | int | `65532` |  |
| migrations.podSecurityContext.runAsNonRoot | bool | `true` |  |
| migrations.podSecurityContext.runAsUser | int | `65532` |  |
| migrations.podSecurityContext.seccompProfile.type | string | `"RuntimeDefault"` |  |
| migrations.resources | object | `{"limits":{"cpu":"200m","memory":"256Mi"},"requests":{"cpu":"100m","memory":"128Mi"}}` | Resources for the migration Job container. Small on purpose, the work is a few dozen DDL statements, but **not empty**: with no requests the pod is BestEffort, and a namespace `ResourceQuota` on `requests.cpu`/`requests.memory` then rejects it at admission, which fails `helm install` because this is a pre-install hook (#1053). BestEffort is also first out under node pressure, and an eviction part-way through leaves the schema dirty. Limits stay within **2:1** of requests on both axes on purpose: a namespace `LimitRange` with `maxLimitRequestRatio` is as common as a quota, and a wider ratio is rejected at admission, the same install-wedge the requests are here to prevent. Keep the limits: a quota on `limits.*` rejects a pod that declares none. Clearing the block needs explicit nulls (`--set-json 'migrations.resources=null'`, or `migrations:\n  resources: null` in a values file for Argo CD / Flux, which cannot pass `--set-json`), Helm coalesces chart defaults back into a bare `{}`, so `{}` leaves these values in place. |
| migrations.securityContext.allowPrivilegeEscalation | bool | `false` |  |
| migrations.securityContext.capabilities.drop[0] | string | `"ALL"` |  |
| migrations.securityContext.readOnlyRootFilesystem | bool | `true` |  |
| migrations.securityContext.runAsNonRoot | bool | `true` |  |
| migrations.securityContext.runAsUser | int | `65532` |  |
| nameOverride | string | `""` | Replaces the chart name in generated resource names and labels. Empty (default) uses the chart name. |
| networkPolicy.egress | list | `[]` | Explicit egress rules. Empty = allow-all (DNS is ALWAYS allowed regardless). Lock down to your DB/Redis/kube-apiserver endpoints in regulated environments. |
| networkPolicy.enabled | bool | `false` | Enable NetworkPolicy gating ingress + egress on the control-plane pods. Requires a CNI that enforces policies (Calico/Cilium/etc.). |
| networkPolicy.grpcFrom | list | `[]` | NetworkPolicy `from` rules for the agent gRPC port only. Empty (the default) keeps gRPC in the same rule as HTTP, sourced from `ingressFrom`. Set it to admit gRPC only from task pods, e.g. `[{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: <task namespace>}}, podSelector: {matchExpressions: [{key: leoflow.io/run-id, operator: Exists}]}}]`, plus a matching entry for `leoflow.io/warm-worker` when warm pools are on. A leaked agent token is then not usable from an arbitrary pod. See the in-transit encryption guide. |
| networkPolicy.ingressFrom | list | `[]` | NetworkPolicy `from` rules for HTTP + gRPC ingress (task pods dial back). Empty = allow from anywhere: every pod in every namespace, node and host traffic, and off-cluster clients where the CNI keeps the client IP. For pods of the release namespace only, use `[{podSelector: {}}]`. Task pods must still reach the gRPC port, so when `taskNamespace` differs from the release namespace add `{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: <taskNamespace>}}}`. Do not use `[{namespaceSelector: {}}]` for this: an empty namespaceSelector matches every namespace (#1076). |
| networkPolicy.metricsFrom | list | `[{"namespaceSelector":{}}]` | NetworkPolicy `from` rules for the metrics port (Prometheus scrape). **Narrow this**: the default below allows any namespace, and the metrics listener is unauthenticated and labels its series with `dag_id` and `task_id`. Replace it with your Prometheus namespace, e.g. `[{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}}]`. An empty list means no rule at all, which an Ingress-typed policy denies, that was the old default, and it made `networkPolicy.enabled` plus `metrics.serviceMonitor.enabled` a scrape target that never answered and failed nothing at install (#1067). Stated as a real value rather than left to a comment about what empty means, because a magic empty is how #1067 happened. |
| nodeSelector | object | `{}` | Pod nodeSelector (standard K8s scheduling label match). |
| observability.logFormat | string | `"json"` | Log format: `json` (production / log aggregators) or `console` (dev / human-readable; `text` is the same). |
| observability.logLevel | string | `"info"` | Log level: `debug`, `info`, `warn`, `error`. Production default is `info`. |
| observability.otel.enabled | bool | `false` | Export OpenTelemetry traces. When false, internal spans are no-ops. |
| observability.otel.endpoint | string | `""` | OTLP/gRPC endpoint of the collector, e.g. `otel-collector.monitoring:4317`. Required when `otel.enabled: true`: left empty, the render fails (since 0.7.0; before, the server exported to `localhost:4317`). For a collector in the same pod, set `localhost:4317`. The exporter speaks plaintext gRPC, so point it at a collector inside the cluster. |
| observability.otel.sampleRatio | float | `nil` | Share of new request traces kept, from 0 to 1 (`observability.otel.sample_ratio`). Null (default) renders nothing: the server keeps every trace. |
| observability.otel.skipProbeSpans | bool | `false` | Drop the spans of `/healthz`, `/readyz` and `/static/*` before they are recorded (`observability.otel.skip_probe_spans`). False (default) renders nothing. |
| podAnnotations | object | `{}` | Extra annotations on the control-plane pod template. EKS/Karpenter opt-in: `karpenter.sh/do-not-disrupt: "true"` exempts the pod's node from Karpenter's voluntary disruption (consolidation, drift, expiration), trading maintenance friction, that node is never consolidated or upgraded by Karpenter while the pod runs, for eviction protection. Not set by default; a second replica plus the auto PDB is the platform-neutral answer. |
| podDisruptionBudget.enabled | bool | `nil` | Tri-state. Unset/empty (default) = auto: the PDB renders iff the guaranteed replica floor is `> 1`. `true` forces it on (on a single replica this blocks node drains and auto-upgrades, an informed choice; NOTES warns). `false` forces it off. The quoted string spellings `"true"` / `"false"` are accepted too, because Argo CD's `helm.parameters` and helm `--set-string` pass every override as a string, reading those as "not a boolean" used to fall through to auto, so a forced-on budget silently never rendered. Any OTHER non-empty value fails the render rather than falling back to auto. |
| podDisruptionBudget.maxUnavailable | string | `""` | Maximum replicas allowed unavailable during voluntary disruption. Set only ONE of minAvailable / maxUnavailable, setting this one means clearing `minAvailable` (`""`), since the chart fails the render when both are set. |
| podDisruptionBudget.minAvailable | int | `1` | Minimum replicas that must remain up during voluntary disruption. Set only ONE of minAvailable / maxUnavailable, a PDB spec carries exactly one, the apiserver rejects both together, and the chart fails the render on the pair rather than letting the install fail after a clean render. |
| podDisruptionBudget.unhealthyPodEvictionPolicy | string | `"AlwaysAllow"` | `spec.unhealthyPodEvictionPolicy` (policy/v1, GA since Kubernetes 1.27; older apiservers prune the field, set `""` to omit it). `AlwaysAllow` (default) lets unhealthy pods be evicted even when the budget is unmet: with the Kubernetes default `IfHealthyBudget`, both replicas unready (bad DB credentials after a rotation, image-pull failure, wedged rollout) means even the broken pods cannot be evicted and node drains hang on an already-down control plane. |
| podSecurityContext.fsGroup | int | `65532` |  |
| podSecurityContext.runAsGroup | int | `65532` |  |
| podSecurityContext.runAsNonRoot | bool | `true` |  |
| podSecurityContext.runAsUser | int | `65532` |  |
| podSecurityContext.seccompProfile.type | string | `"RuntimeDefault"` |  |
| ports | object | `{"grpc":9091,"http":8080,"metrics":9090}` | Ports the Dexaflow server listens on. http: API + UI, metrics: Prometheus /metrics, grpc: agent ↔ control plane channel (task pods dial back here). |
| probes | object | `{"liveness":{"failureThreshold":3,"initialDelaySeconds":10,"periodSeconds":20,"timeoutSeconds":5},"readiness":{"failureThreshold":3,"initialDelaySeconds":5,"periodSeconds":10,"timeoutSeconds":3},"startup":{"enabled":true,"failureThreshold":36,"periodSeconds":5}}` | Liveness/readiness probes for the Dexaflow server container. Exposed so an operator can loosen the timeout under load: a busy scheduler can miss a 1s `/healthz` during a task-pod burst and be kubelet-killed mid-run, which cascades in-flight tasks to agent_lost (#860). Defaults are deliberately forgiving (5s liveness / 3s readiness timeout, 3 failures) rather than Kubernetes' 1s/3. /readyz bounds its own work at `readiness.timeoutSeconds` minus one second (rendered as `DEXAFLOW_SERVER_PROBE_BUDGET`, #1050), so it answers before the kubelet gives up; raise the timeout to give a slow metadatabase more room. `readiness.timeoutSeconds` has a **floor of 3** and the render fails below it: a shorter kubelet timeout leaves the server under its 2s minimum and you get a bare timeout instead of a 503 naming the failing dependency (#1041). To react faster, lower `readiness.periodSeconds` or `failureThreshold` instead. |
| probes.startup | object | `{"enabled":true,"failureThreshold":36,"periodSeconds":5}` | Startup gate for the control-plane boot. Kubernetes runs neither the liveness nor the readiness probe until this one succeeds, so a slow boot reads as "not ready yet" instead of being killed and restarted. Without it liveness points at the same API listener the boot has not bound yet, and any boot-path dependency that is slow or stuck becomes a restart loop whose every cycle is recorded as `Completed exit=0`, because SIGTERM is handled cleanly (#1083). The budget is `periodSeconds * failureThreshold` = 180s, and it is sized from the server's own boot bounds rather than picked: the Postgres connect retry is 30s and runs TWICE (the request pool and the dedicated probe pool), the pod-informer warm-up is bounded at 10s (#1141), and on top of those sit credential detection for an object-store log sink and OIDC discovery, neither of which carries a bound of its own. That is 70s of code-defined budget before anything cloud-shaped, and a gate tighter than the boot would kill a pod that was about to come up, which is the loop again. Generous on purpose, because the two directions are not symmetric: a boot that FAILS returns an error and the process exits 1, so CrashLoopBackOff reports it promptly no matter what this says, and the gate only bounds a boot that HANGS, where a restart is a lottery ticket rather than a fix. The render refuses a budget at or below the liveness budget it replaces (10 + 3*20 = 70s), since that only moves the kill from one probe to the other. It probes `/healthz`, never `/readyz`: a failing startup probe RESTARTS the container, so gating it on dependency health would turn a database outage into a crash loop, which is the exact thing `/healthz` is deliberately static to avoid. Nothing is lost by that, because readiness still gates endpoint membership on `/readyz` once the gate opens. Set `enabled: false` to go back to liveness policing the boot. |
| profile | string | `""` | Install profile (#2323): `cluster` turns on the defaults the scheduler design assumes (buffered dispatch with 512 slots and 16 workers, Kubernetes client QPS 50 / burst 100 with a separate maintenance client at 100 / 200, `GOMEMLIMIT` at `goMemLimit.percent` of the memory limit, the live log tail published on demand, a 15 minute `executor.pendingTimeoutSeconds`, leader writes fenced by the lease term, and alert requests to private addresses refused); `legacy` keeps the defaults of charts before 0.5.10. Empty (default): `cluster`, on a fresh install, on `helm upgrade` and under `helm template` alike. Since 0.7.0 an upgrade no longer inherits `legacy` from the live release (#3069): set `legacy` to keep the older defaults, and read the 0.7.0 version notes for the values that change. Each value the profile governs wins over it once set. The dedicated database pools (`database.schedulerMaxConns`, `database.agentMaxConns`) are not part of the profile: they add connections on every pod, so size them against the Postgres connection budget and set them together by hand. The lease fencing the profile turns on needs its own scheduler pool, of `database.schedulerMaxConns` connections or 8 when unset, on each pod that runs the scheduler: count it in that budget, or set `config.scheduler.leaseFencing: false`. |
| rbac.create | bool | `true` | Create the Role + RoleBinding the pod-per-task executor needs in `taskNamespace`: create/get/list/watch/delete on pods, get on pods/log, create/delete on persistentvolumeclaims for the per-run staging volume (ADR 0022), and create/get/delete on configmaps for the warm-pool GC anchor (ADR 0058 D11). Additionally, when `auth.agentTokenTransport` is `exchange`, a ClusterRole + ClusterRoleBinding granting `create` on `authentication.k8s.io/tokenreviews`, cluster-scoped because the TokenReview API is, and the only cluster-scoped objects this chart creates. The grant is checked against the code's actual API calls by `scripts/rbac-covers-executor.sh` in CI, so this list cannot silently fall behind the code again. Set `false` only if you bring your own Role, and then that check does not protect you. |
| redis.caConfigMap | string | `""` | Name of a ConfigMap with a `ca.crt` key containing the PEM CA bundle the client trusts when negotiating TLS to a `rediss://` URL (#312). Required when the managed-Redis server cert is signed by a provider / per-instance CA that is not in the system roots: Memorystore SERVER_AUTHENTICATION, ElastiCache in-transit encryption, Azure Cache for Redis. Mounted read-only at `/etc/dexaflow/redis-ca` and exposed to the server via `DEXAFLOW_REDIS_CA_FILE`. Leave empty when Redis uses a public CA or no TLS. |
| redis.cluster.addrs | list | `[]` | Seed nodes of a Redis Cluster, `host:port`; one configuration endpoint is enough. A Cluster has database 0 only. |
| redis.dialTimeout | string | `""` | Bound on one connection attempt, a Go duration such as `2s`. Empty keeps the client's default, 5s. |
| redis.existingSecret | string | `""` | Name of a Secret with key `redisUrl` (takes precedence over `url`). |
| redis.poolSize | int | `0` | Connections per Redis node. 0 keeps the client's default, 10 per CPU. |
| redis.readTimeout | string | `""` | Bound on reading one reply. Empty keeps the client's default, 3s. Keep it above the slowest XCom read. |
| redis.requireNoEviction | bool | `false` | Refuse to boot unless Redis runs `maxmemory-policy noeviction`, or when the policy cannot be read (#2354). XCom values carry a TTL, so a `volatile-*` policy, the default of several managed services, evicts them first under memory pressure and the downstream task fails with "not found". Off, an unsafe policy logs a warning at boot, sets `dexaflow_redis_eviction_policy_safe` to 0 and fires `DexaflowRedisEvictionPolicyUnsafe`. |
| redis.sentinel.addrs | list | `[]` | The sentinels' `host:port` addresses. |
| redis.sentinel.existingSecret | string | `""` | Name of a Secret with key `sentinelPassword`, when the sentinels require a password of their own. |
| redis.sentinel.master | string | `""` | Name of the master the sentinels monitor. Set with `addrs` to reach Redis through Sentinel, which follows a failover. |
| redis.url | string | `""` | External Redis URI. Setting it (or `existingSecret`, `sentinel.master` or `cluster.addrs`) keeps XCom, the live tail and the sign-in counters on Redis unless `datastore` is `postgres`; leave all of them empty to run on Postgres alone. Example: `redis://host:6379/0`, or `rediss://host:6380/0` for TLS. |
| redis.writeTimeout | string | `""` | Bound on writing one command. Empty keeps the client's default, the read timeout. |
| redis.xcomFormat | string | `""` | How new XCom values are stored: `json` (every release reads it) or `binary` (the raw value, up to a quarter less memory). Empty keeps the server's default, `json`. Both are always read. Use `binary` once no replica, and no release you would roll back to, is older than 0.6.1. |
| replicaCount | int | `1` | Number of control-plane replicas. The scheduler leader-elects (ADR 0009), so `>1` is HA-safe (active-passive scheduler, active-active API) and is the recommended production posture: a single replica evicted by consolidation, a drain, or a node upgrade costs a full restart (image pull + boot + leadership, tens of seconds) during which nothing dispatches; a standby replica turns that into seconds of failover. The shipped default stays `1` because HA needs a log store every replica can write, see `logs.persistence.accessMode` / `logs.sink`, and the chart refuses to render `>1` onto the default single-writer PVC. `examples/values-ha.yaml` is the one-file HA profile. |
| resources | object | `{"limits":{"cpu":"1","memory":"512Mi"},"requests":{"cpu":"250m","memory":"256Mi"}}` | Resource requests + limits for the Dexaflow server container. `250m`/`256Mi` requests are a floor for a small Cluster install (50–500 DAGs); bump CPU+memory for larger deployments. The request guarantees the control plane its CPU shares under node contention (so a task-pod burst can't starve it); the actual probe-timeout fix is `probes.liveness.timeoutSeconds` below (CFS throttling is bounded by the CPU *limit*, not the request). See #860. |
| retention.auditLogDays | int | `nil` | Delete audit log entries older than this many days (`retention.audit_log_days`). Null or 0 (default) renders nothing: the audit log is kept forever. |
| retention.dagRunsDays | int | `nil` | Delete settled runs that ended more than this many days ago, with their task instances, attempt history and XCom (`retention.dag_runs_days`). The newest run of each DAG is always kept. Null or 0 (default) renders nothing: runs are kept forever. |
| retention.dryRun | bool | `false` | Count what the janitor would delete and delete nothing (`retention.dry_run`), logged and exported as `dexaflow_retention_rows_eligible`. Turn it on for the first rollout of a window. False (default) renders nothing. |
| secretKey | string | `""` | AES-256 key encrypting Connection passwords + Extra at rest (ADR 0019). MUST be exactly 32 raw bytes OR 64-char hex OR base64-of-32-bytes. Without it, Connection management is disabled (Variables still work). |
| secretKeyExistingSecret | string | `""` | Name of a Secret with key `secretKey` (takes precedence over `secretKey`). |
| secrets.backend | string | `""` | Provider secrets-backend class the in-pod resolver drives (e.g. `airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend`). Empty disables external secrets. |
| secrets.backendKwargs | string | `""` | Backend kwargs as a JSON object string (e.g. `'{"connections_prefix":"airflow/connections","variables_prefix":"airflow/variables","region_name":"us-east-1"}'`). A kind is served iff its `*_prefix` is present. Keyless auth (IRSA / Workload Identity) uses the task pod's ServiceAccount, set `taskServiceAccount` accordingly. |
| securityContext.allowPrivilegeEscalation | bool | `false` |  |
| securityContext.capabilities.drop[0] | string | `"ALL"` |  |
| securityContext.readOnlyRootFilesystem | bool | `true` |  |
| securityContext.runAsNonRoot | bool | `true` |  |
| securityContext.runAsUser | int | `65532` |  |
| service.annotations | object | `{}` | Service annotations (e.g. cloud LB controller hints, ExternalDNS). |
| service.type | string | `"ClusterIP"` | Service type. `ClusterIP` for internal-only; `LoadBalancer` to expose externally; `NodePort` for k3d/kind. |
| serviceAccount.annotations | object | `{}` | ServiceAccount annotations, the usual home of a cloud-identity binding for the object log sink: IRSA on EKS (`eks.amazonaws.com/role-arn`), Workload Identity on GKE (`iam.gke.io/gcp-service-account`). EKS **Pod Identity**, AWS's current recommendation, needs no annotation at all: leave this empty and create a Pod Identity association against the ServiceAccount instead. In split mode this one value is rendered onto BOTH ServiceAccounts, and both need the identity (the scheduler writes task logs, any api replica reads them back). |
| serviceAccount.create | bool | `true` | Create a dedicated ServiceAccount for the Dexaflow server. Set `false` only if you bring your own via `name`. |
| serviceAccount.name | string | `""` | Override the ServiceAccount name. Defaults to the chart fullname when empty. |
| split.api.automountServiceAccountToken | bool | `false` | Mount the ServiceAccount token into the api pods. Off: the api role never calls the Kubernetes API and its ServiceAccount is bound to no Role, so the token is unused. Turn it on only for a sidecar that reads the default token mount. The scheduler (and the single `all` Deployment when split is off) always keeps its token, because it creates the task pods. Ignored unless split.enabled. |
| split.api.replicaCount | int | `2` | API Deployment replicas (active-active; HPA-friendly). Ignored unless split.enabled. |
| split.enabled | bool | `false` | Render separate `api` and `scheduler` Deployments instead of one `all` Deployment. Cluster-only (Dexaflow Local is single-host and never splits). |
| split.scheduler.replicaCount | int | `1` | Scheduler Deployment replicas: `1` (a single leader, the default) or `2` (a leader and a standby that waits on the same advisory lock, as the non-split `replicaCount: 2` does, ADR 0105). With `2` the chart adds a PodDisruptionBudget for the scheduler, so a drain evicts the leader only while the standby is up, and the standby takes the lock within seconds after the leader goes. Both replicas mount the logs volume, so `2` needs object storage or a ReadWriteMany logs PVC. Any other value fails the render; charts before 0.5.10 ignored this value and always ran one. Ignored unless split.enabled. |
| taskNamespace | string | `""` (the release namespace) | Namespace where the control plane creates task pods + per-run staging PVCs. The chart wires this into both the executor RBAC (Role/RoleBinding) AND the server (DEXAFLOW_EXECUTOR_TASK_NAMESPACE), so the server acts on exactly the namespace it is granted (#480). Empty (the default) means the release namespace on a fresh install. On `helm upgrade`, empty keeps the namespace the running control plane already uses (charts before 0.5.4 defaulted to `leoflow`), so an upgrade never moves task pods on its own; `helm template` and GitOps renderers cannot read the live release, so set it explicitly there (#1682). |
| taskNetworkPolicy.allowMetadataEgress | list | `[]` | Host CIDRs within the always-blocked cloud-metadata range to RE-ALLOW, scoped to a single host each. Needed for keyless external-secrets auth that reaches a metadata/link-local endpoint: GKE Workload Identity (`169.254.169.254/32` on Dataplane V2, `169.254.169.252/32` with network policy enforcement; list both if unsure) and EKS Pod Identity (`169.254.170.23/32`). AWS IRSA needs nothing here (it uses the public STS endpoint). Empty keeps the full metadata block. **One host per entry is enforced, not merely documented: the render FAILS on anything wider than an IPv4 `/32` or an IPv6 `/128`**, and also on a bare address, a malformed CIDR or a scalar instead of a list. A wider entry would not widen the hatch, it would remove the block: NetworkPolicy egress rules are additive, so a rule allowing `169.254.0.0/16` overrides the `except` in the allow-all rule and the manifest still shows a block that no longer exists. To reach a wider range that is NOT the metadata range, use `extraEgress`. |
| taskNetworkPolicy.blockPrivateNetworks | bool | `false` | ALSO deny RFC1918 private ranges, which on most clusters takes the apiserver with them, but not always: GKE's newer default Service range (34.118.224.0/20) is outside RFC1918, so print your own Service CIDR before assuming. IPv4 only, so on dual-stack an IPv6 metadata or apiserver endpoint is unaffected. OFF by default: a DAG calling an internal service is legitimate, and the policy cannot tell that from the apiserver by IP (ADR 0047). Turn on for high-security clusters; the control-plane gRPC is re-allowed explicitly. On Cilium, GKE Dataplane V2 included, turn this ON with `taskNetworkPolicy.enabled`: without it the task pod's own node stays reachable on link-local addresses (GKE serves Workload Identity tokens at `169.254.169.252:988`) whatever `allowMetadataEgress` says. |
| taskNetworkPolicy.enabled | bool | `true` | Render the task-pod egress NetworkPolicy in `taskNamespace`, plus a second one with the same rules for warm workers (`execution.warmPoolsEnabled`), selected by their `leoflow.io/warm-worker` label. Denies ingress, allows DNS + the control-plane gRPC, then all other egress except the blocked ranges below. On by default since 0.6.0 (#539): task pods run author-supplied code, and this policy is what keeps it from the cloud metadata endpoint. Set `false` to opt out, for example on a cluster where tasks read keyless credentials from the metadata endpoint and `allowMetadataEgress` cannot express the hosts they need. |
| taskNetworkPolicy.extraEgress | list | `[]` | Extra raw egress rules appended verbatim (e.g. allow a specific data store when blockPrivateNetworks is on). |
| taskNetworkPolicy.extraExcept | list | `[]` | Extra CIDRs to add to the egress `except` list (e.g. a specific internal admin subnet). |
| taskPodSecurity.readOnlyRootFilesystem | bool | `false` | Mount every task container's root filesystem read-only. Off by default deliberately: `restricted` does not require it, and it breaks ordinary Python tasks that write to `/tmp`, the pip cache, or a matplotlib config dir. Turn it on for a fleet of tasks known to write only to their mounted volumes. |
| taskPodSecurity.runAsNonRoot | bool | `true` | Refuse to start a task container whose image runs as UID 0. This completes Pod Security Admission's `restricted` set, so a `restricted` namespace will admit your task pods. On by default: the runtime base image runs as the numeric non-root UID 65532 (`USER 65532:65532`, the distroless `nonroot` UID) and the `examples/` images inherit it, and the executor pairs it with a pod-level `fsGroup` so the per-run staging PVC stays writable. **This default changed from `false` to `true`**, a fleet whose task images legitimately run as root must set this to `false` (or rebuild those images non-root), else every such task pod fails to start with `CreateContainerConfigError` ("container has runAsNonRoot and image will run as root"). This is a cluster-wide switch by design: pod security is not a per-DAG setting, so a DAG author cannot elevate their own task. |
| taskSecret.mountPath | string | `"/etc/dexaflow/secrets"` | Read-only mount path in the task pod. A connection references files here, e.g. `/etc/dexaflow/secrets/key.json`. At this default the server also mounts the Secret at `/etc/leoflow/secrets`, the path from before the rename, so a DAG that reads it there keeps working; a path of your own is mounted once. |
| taskSecret.name | string | `""` | Name of an existing Kubernetes Secret to mount into task pods. Empty = none. |
| taskServiceAccount.annotations | object | `{}` | Annotations. GKE Workload Identity: `iam.gke.io/gcp-service-account: GSA@PROJECT.iam.gserviceaccount.com`. EKS IRSA: `eks.amazonaws.com/role-arn: ...`. |
| taskServiceAccount.create | bool | `false` | Create a ServiceAccount in taskNamespace for task pods to run as. When true, task pods DEFAULT to this ServiceAccount (no per-DAG `execution.service_account` needed), so keyless secret access works out of the box; a DAG may still set `execution.service_account` to override per task. NOTE: the auto-default is wired only when `create: true`. If you bring your own pre-existing SA (`create: false` + `name:`), task pods do NOT auto-default to it, reference it per-DAG via `execution.service_account: <name>` (which always works), or let the chart both create and default to it with `create: true`. |
| taskServiceAccount.imagePullSecrets | list | `[]` | Pull secrets for private DAG images. Kubernetes auto-injects these into every task pod that runs as this SA, so a `dexaflow deploy` to a private registry can be pulled (ADR 0041). Reference an existing docker-registry secret, e.g. `[{name: regcred}]`. |
| taskServiceAccount.name | string | `"leoflow-task"` | Name of the task ServiceAccount. With `create: true` it becomes the default task-pod SA; you can also reference it explicitly as `execution.service_account`. It keeps the name from before the rename on purpose: DAGs name it in `execution.service_account` and cloud IAM bindings (GKE Workload Identity, EKS IRSA) name it too, so renaming the default would cut task pods off from both on upgrade. |
| tenancy.mode | string | `"single"` | How many tenants this install may hold (`tenancy.mode`, #2762): `single` (default) or `multi`. Under `single` the install has the one tenant `default`, and the operator service API refuses to create another. A release whose database already holds several tenants keeps them and keeps creating them under either value, so an upgrade needs no change. `multi` is an advanced setup for one operator serving several organizations from one control plane; read [Multitenancy](https://dexaflow.dexadata.ai/operate/multitenancy/) first. Any other value fails the render. |
| terminationGracePeriodSeconds | string | `""` | Pod `terminationGracePeriodSeconds` for the control plane. Empty (default) omits the field: Kubernetes applies its own 30s, a default install's pod spec is unchanged, and no downtime is added to a single-replica `Recreate` upgrade (a chart default would). An explicit `0` and an explicit `null` are treated the same as empty, the field is omitted and **Kubernetes' 30s applies**. The chart deliberately does NOT render a literal `0`: that means SIGKILL with no grace at all, so nothing drains, in-flight HTTP requests are cut, the dispatch pool never settles (task instances are left stuck `queued`), open agent log streams are never flushed, and any `deployment.preStopSleepSeconds` becomes unsatisfiable. If you truly want no grace, set it on the pod spec yourself; the chart's `0` means "the Kubernetes default applies". A voluntary eviction sends SIGTERM and waits this long before SIGKILL. What the grace buys is headroom for the HTTP shutdown (in-flight requests get up to 10s) and the dispatch-pool drain (in-flight dispatches settle instead of leaving task instances stuck `queued`). It does NOT decide leadership handoff, the scheduler lease is released within a tick of SIGTERM and frees anyway when the connection drops. With tasks running, open agent log streams are closed and flushed at SIGTERM and the gRPC stop is bounded (5s, then forced), so the shutdown completes within the default 30s instead of being SIGKILLed. `deployment.preStopSleepSeconds` runs INSIDE this grace and ahead of everything above, so count it in the budget. The HA profile sets `60` for drain headroom under load. |
| tolerations | list | `[]` | Pod tolerations (standard K8s, allow scheduling on tainted nodes). |
| topologySpreadConstraints | list | `[]` | Pod `topologySpreadConstraints` for the control plane (standard K8s schema), rendered on every control-plane Deployment. A constraint that omits `labelSelector` gets the Deployment's own selector labels, so a values file need not know the release name or role. Empty by default. Set for HA: consolidation bin-packs both replicas onto one node unless told otherwise, and two replicas on one node are one replica, a node failure takes the whole control plane, and the PDB then blocks that node's drain. Use `whenUnsatisfiable: ScheduleAnyway`, not `DoNotSchedule`: the latter leaves the second replica Pending on a single-node cluster, where the PDB then blocks every drain. |
| ui.autoRefreshIntervalSeconds | string | `""` | How often the bundled SPA re-polls DAG, run and task-instance state, in seconds. Empty uses the server's default of 5s (30s before 0.5.9). It is POLLING, so this multiplies request and query load by the number of open browser tabs, not by the number of users: 1s is five times the traffic of the 5s default for every open tab, and it is what `dexaflow local` uses precisely because Dexaflow Local is one person against a local database. Lower it when operators watch runs progress and the metadata database has room; the honest way to choose is to measure one refresh cycle against your own DAG count rather than to copy Dexaflow Local (#1196). A zero or negative value is not an error and not a fast refresh: the server falls back to the 5s default, deliberately, so a misconfigured variable cannot drop the interval to 0 and hammer the database. |
| ui.dashboardAlerts | list | `[]` | Banners on the UI home page, each `{text: ..., category: info|warning|error}`, rendered as JSON in `DEXAFLOW_UI_DASHBOARD_ALERT`. Empty (the default) shows none. |
| ui.defaultWrap | bool | `false` | Wrap long log lines by default in the log view. |
| ui.externalLog.name | string | `""` | Label of that button, such as `Kibana`. |
| ui.externalLog.url | string | `""` | URL template of an attempt's logs in another system (Kibana, Grafana, Datadog): the log view then shows a button that opens it. Placeholders `{dag_id}`, `{run_id}`, `{task_id}`, `{try_number}` and `{map_index}` are replaced, escaped. Must be an absolute http(s) URL. Empty (the default) shows no button. |
| ui.faviconUrl | string | `""` | Favicon URL for the UI, http(s) or root-relative. Empty keeps the stock icon. |
| ui.hidePausedDagsByDefault | bool | `false` | Hide paused DAGs in the DAG list until the user shows them (#1930). |
| ui.homeLink.label | string | `""` | Text of an optional link from the UI back to the platform you serve it from, such as an internal portal (#1290). Shown on every page at the bottom-left, opens in the same tab. Set it together with `url`. |
| ui.homeLink.url | string | `""` | Absolute `http://` or `https://` URL the home link opens. Empty (the default) shows no link and renders no variable. The server refuses to boot on a URL with another scheme or with a label missing. |
| ui.plugins.volume | object | `{}` | A Kubernetes volume source holding UI plugins (#1456), for example `configMap: {name: ui-plugins, items: [{key: plugin.yaml, path: run-notes/plugin.yaml}, {key: run-notes.js, path: run-notes/run-notes.js}]}`, a `persistentVolumeClaim` or an `image` volume. Each top-level directory is one plugin with a `plugin.yaml`. Mounted read-only at `/etc/dexaflow/ui-plugins` in the pods that serve the API (not the scheduler of a split install), and rendered as `DEXAFLOW_UI_PLUGINS_DIR`. Empty (the default) mounts nothing and serves no plugins besides the built-in one. See the UI plugins page of the docs. |
| ui.requireConfirmationDagChange | bool | `false` | Ask for confirmation before the UI pauses, unpauses or triggers a DAG. |
| ui.rerunWithLatestVersion | string | `null` | Default of the "run on the latest version" switch in the clear and backfill dialogs: `true` or `false`. Null (the default) keeps each dialog's own default. |
| ui.stylesheetUrls | list | `[]` | Extra stylesheets every UI page loads, typically the web fonts a `theme` names (for example a Google Fonts CSS URL). Each must be http(s) or root-relative and contain no comma, because the list travels comma-joined in `DEXAFLOW_UI_STYLESHEET_URLS`. |
| ui.theme | object | `{}` | Theme for the bundled UI, in the shape of Airflow's `[api] theme` (#1289): `tokens` (Chakra design tokens, for example `colors.brand` with shades 50 to 950 and `fonts.heading`/`fonts.body`/`fonts.mono`), `globalCss`, `icon` and `icon_dark_mode`. Rendered as compact JSON in `DEXAFLOW_UI_THEME`. Empty (the default) keeps the stock look. The server refuses to boot on an unknown top-level key, or an icon that is not an http(s) URL or a root-relative path. |

## Trademarks

Apache Airflow®, Apache and Airflow are either registered trademarks or
trademarks of the [Apache Software Foundation](https://www.apache.org/) in the
United States and/or other countries. Dexaflow is an independent project, not
affiliated with or endorsed by the ASF.
