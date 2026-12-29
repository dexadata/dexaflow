---
# --- AUTO redirect aliases (build_redirects.py) — do not edit by hand ---
aliases:
  - /architecture.html
# --- end AUTO redirect aliases ---
title: Architecture
weight: 30
description: "The Go control plane, the split API/scheduler roles, and the execution data flow."
---

Dexaflow is a **Go control plane** that compiles each DAG to an immutable artifact and
runs it **pod-per-task**. The diagram below traces one DAG from `dexaflow compile` in
dev, through the split API/scheduler roles of the control plane, to the
**executor** that decides where each task's pod runs, and into the pod, where the
**agent** starts the **runtime** the task's **kind** needs. The sections that
follow walk each stage in turn; the three layers are defined in
[Executor, runtime and task kind](#executor-runtime-and-task-kind).

```mermaid
flowchart LR
  subgraph Dev["Dev / CI"]
    A[dexaflow.yaml + dag.py] -->|dexaflow compile| B["dag.json (task kinds)<br/>+ image FROM the runtime image"]
  end
  B -->|dexaflow push| API

  subgraph CP["Control plane (Go) · role=all collapses both into one process (Local)"]
    subgraph APIR["role=api · restricted"]
      API[HTTP API /api/v2, /ui<br/>JWT · OIDC/SSO login]
    end
    subgraph SCHR["role=scheduler · privileged"]
      SCH[Scheduler<br/>state machine]
      NOPOD["Kinds settled with no pod<br/>latest_only · time_branch · time_wait<br/>external_wait · trigger_dag_run"]
      DSP[Dispatch]
      REC[Warm-pool reconciler<br/>+ slot index]
      GRPC[Agent gRPC endpoint]
      SCH --- NOPOD
      SCH --- DSP
      SCH --- REC
      SCH --- GRPC
    end
  end

  subgraph EXL["Executor · where the pod runs"]
    K8S[Kubernetes executor<br/>client-go · pod-per-task]
    SUB[Subprocess executor<br/>Local, dev only]
  end
  DSP -->|"python · bash · airflow_operator"| K8S
  DSP -->|Local --executor subprocess| SUB

  subgraph POD["Task pod (or host process) · from the DAG image"]
    AG[Agent<br/>Go, PID 1]
    subgraph RTL["Runtime · what executes the task"]
      PY[Python runtime<br/>python · airflow_operator<br/>templated bash]
    end
    SH[bash -c<br/>plain bash, no runtime]
    AG -->|starts| PY
    AG -->|starts| SH
  end
  K8S --> AG
  SUB --> AG
  REC -. "Cluster · warm pools ON" .-> WP
  subgraph WP["Warm pool · per dag_version"]
    W1[Warm worker pod<br/>agent + runtime]
    W2[Warm worker pod<br/>agent + runtime]
  end
  W1 <-->|"AwaitAssignment (bidi gRPC · TLS)<br/>lease · ack · reclaim"| GRPC
  AG -. "gRPC over TLS<br/>token: envvar | exchange" .- GRPC
  GRPC -->|streamed task logs| LOG[(Log sink<br/>PVC · S3/GCS object store)]

  API --- PG[(Postgres<br/>metadata · audit_log<br/>Local XCom/locks)]
  SCH --- PG
  SCH -. Cluster only .- RD[(Redis<br/>XCom + live log tail)]
```

The two halves of the control plane are separate deployments joined only by
Postgres ([ADR 0049](/project/adrs/0049-split-api-and-scheduler-roles/)); `role=all`
collapses them into one process for Dexaflow Local. See
[Operating modes](/concepts/editions/#deployment-topology-role-split) for the
deployment topology.

**Control plane (Go).** Gin HTTP serving the Airflow-compatible `/api/v2/*` and
`/ui/*`; a goroutine-based scheduler (state machine, leader-elected via Postgres
advisory locks, [ADR 0009](/project/adrs/0009-leader-election/)); and
dispatch, which hands each task that needs a pod to the executor (Kubernetes via
client-go, or a subprocess for dev, [ADR 0002](/project/adrs/0002-pod-per-task/)).
The scheduler settles the task kinds that need no pod itself, and since the
inline `http_api` path was removed
([ADR 0047](/project/adrs/0047-deprecate-native-inline-http/), ADR 0048) no
task runs user code in the control plane.

**Split roles — API and scheduler ([ADR 0049](/project/adrs/0049-split-api-and-scheduler-roles/)).**
`server.role` selects which components a process runs. `role=api` serves only the
HTTP API + UI — a **restricted** network identity with no cluster-write and no
agent gRPC listener; `role=scheduler` runs the **privileged** half: the
state-machine scheduler, executor dispatch, the warm-pool reconciler, and the
agent gRPC endpoint. Split across two deployments, the two halves share nothing
but Postgres, so the internet-facing API can run under least-privilege RBAC while
only the scheduler holds pod-create and agent-facing rights. `role=all` (the
default, and Dexaflow Local's only mode) collapses both into one process, byte-for-byte the
historical monolith. (`RoleAll`/`RoleAPI`/`RoleScheduler` +
`ServesAPI`/`ServesScheduler` in `internal/config/server.go`; gated in
`cmd/dexaflow-server/main.go`.)

**Authentication.** The API authenticates every request with a bearer JWT
([ADR 0008](/project/adrs/0008-jwt-auth/)). For human login it also supports
**OIDC/SSO** ([ADR 0057](/project/adrs/0057-oidc-sso/)): an Authorization Code + PKCE
flow against an external identity provider, ID-token verification (issuer pin,
audience, nonce, `azp`, clock skew, `email_verified`, **tenant pin**, and an
email-domain allowlist), just-in-time user provisioning with IdP-authoritative
role mapping, after which the control plane mints its own session token. A
verification failure is a hard `403` that never falls back to a default identity.
(`internal/oidc/`, `internal/api/oidc_handler.go`; login flow drawn below.)

**Worker pod.** Each task runs in its own pod from the DAG's image. The
**agent** (Go, PID 1) talks gRPC to the control plane: fetches the task spec,
starts the runtime the task kind needs (the Python runtime, or `bash -c` for a
plain `bash` task), streams logs, pushes XCom, reports state. The agent never runs
user code in its own process. That channel is
**TLS** ([#58](https://github.com/dexadata/dexaflow/issues/58)) — one-way
(server) TLS: the agent verifies the control plane's certificate against a CA and
authenticates itself with its bearer token, never a client cert. The Helm chart
auto-generates a stable self-signed CA + server cert by default
(`agentTLS.autoGenerate`), so a stock Cluster install is encrypted without
cert-manager; see [Cluster TLS](/operate/cluster-tls/). (`internal/agent/dial.go` builds the
verifying transport; `internal/config/server.go` `GRPCTLSCert`/`GRPCTLSKey` gate
the listener.)

**Audit.** Privileged actions and auth events are appended to a tenant-scoped
**`audit_log` table in Postgres** — not a log file — so the trail is queryable and
transactional with the data it describes. (`CreateAuditLog`/`ListAuditLogs` in
`internal/storage/queries/audit.sql.go`, generated by sqlc.)

**Task logs.** The agent streams a task attempt's logs to the control plane
(`StreamLogBatches`, up to 100 lines or 256 KiB per message and at most 200 ms
late, or `StreamLogs` line by line with a control plane older than 0.6.1, on the
scheduler role's gRPC endpoint), which persists them to a
**sink**: a `PersistentVolumeClaim` by default, or an **S3 / GCS object store**
([ADR 0056](/project/adrs/0056-task-log-object-sink/)) for shared multi-team clusters,
where the object store's own lifecycle policy handles retention. Each backend
uses its native, keyless-first SDK. (`internal/logs/object.go`.)

**State.** Postgres holds metadata for every edition; on **Local** it also holds
XCom and the scheduler's advisory locks (no Redis required — [ADR 0026](/project/adrs/0026-lite-datastore-no-redis/)).
On **Cluster**, Redis stores XCom (≤256 KB) and the multi-node locks.

**Stack:** Go 1.26 · Gin · sqlc/pgx · golang-migrate · client-go · gRPC ·
log/slog · Prometheus · OpenTelemetry · Cobra · Viper. Python only in the DAG
parser sidecar and inside user task containers.

## Executor, runtime and task kind

Three layers sit between the scheduler and your code. Each answers one
question, and every setting or flag belongs to one of them
([Glossary](/reference/glossary/)):

| Layer | Question it answers | Today | Configured by |
|---|---|---|---|
| **Executor** | Where does a task's pod run? | Kubernetes (Cluster, and Local on k3d); a host subprocess (Local, dev only) | `executor.*`, `execution.*` warm pools, Dexaflow Local's `--executor` |
| **Runtime** | What executes the task inside the pod? | The Python runtime, started by the agent; a plain `bash` command needs none | the runtime image the DAG image is built `FROM` (`base_image` in `dexaflow.yaml`) |
| **Task kind** | What does the task do? | `python`, `bash`, `airflow_operator`; `latest_only`, `time_branch`, `time_wait`, `external_wait`, `trigger_dag_run` with no pod | the operator in `dag.py`, compiled to the task's `type` in `dag.json` |

The path of one task through them:

```mermaid
sequenceDiagram
  autonumber
  participant SCH as Scheduler (control plane)
  participant EX as Executor (Kubernetes or subprocess)
  participant AG as Agent (Go, in the pod)
  participant RT as Runtime (Python runtime)
  SCH->>SCH: Read the task kind from dag.json
  alt kind settled with no pod (latest_only, time_wait, ...)
    SCH->>SCH: Settle the task, no executor involved
  else kind runs in a pod (python, bash, airflow_operator)
    SCH->>EX: Dispatch the attempt
    EX->>AG: Create the pod (or reuse a warm pod) and start the agent
    AG->>SCH: GetTaskSpec over gRPC
    alt python, airflow_operator or templated bash
      AG->>RT: Start the Python runtime with the spec
      RT-->>AG: Exit code, return value file
    else plain bash
      AG->>AG: Run bash -c, no runtime
    end
    AG->>SCH: Logs, XCom, final state
  end
```

Two names are easy to mix up. The **runtime image**
(`ghcr.io/dexadata/dexaflow-runtime`) is the image that carries the agent and
the Python runtime: say "runtime image" when the image is meant, and "runtime"
for the process that runs the task. A second runtime, Dexa Engine, is decided
in [ADR 0126](/project/adrs/0126-native-engine-runtime/): it adds runtimes and
task kinds, and leaves the executor layer unchanged. And Airflow's `KubernetesExecutor` and
`CeleryExecutor` are executors in the same sense as Dexaflow's: they decide where
a task runs, not what runs it.

## Execution: dedicated pods, warm pools, and the token transport

By default each task attempt runs in its **own** pod ([ADR 0002](/project/adrs/0002-pod-per-task/)) —
maximal isolation, at the cost of re-paying cold start every attempt. Two Cluster
features change how the executor and the agent credential behave, both **off by
default** so a stock deployment is byte-for-byte the historical path:

- **Warm worker pools** ([ADR 0058](/project/adrs/0058-warm-worker-pools/), behind
  `execution.warm_pools_enabled`) reuse **one pod across many attempts of the same
  DAG version** to amortize the infrastructure cold start. A **warm-pool reconciler**
  behind the execution seam keeps a target number of warm pods ready per DAG version
  and owns an in-memory slot index over Postgres truth; each warm pod holds a
  long-lived bidirectional gRPC stream (`AwaitAssignment`) over which the scheduler
  **leases** a slot, the worker **acks** (writing a durable binding), and lost or
  capped workers are **reclaimed**. There is no new controller — the existing
  single-leader scheduler owns it. See [Warm worker pools](/operate/warm-pools/).
- **The agent credential transport** ([ADR 0055](/project/adrs/0055-secret-scoping-and-token-liveness/),
  behind `auth.agent_token_transport`) selects how the in-pod agent obtains its
  bearer credential: `envvar` (a plaintext token on the pod spec — today's default)
  or `exchange` (a projected ServiceAccount token the control plane validates once
  via a Kubernetes `TokenReview`, then swaps for a task-scoped JWT — nothing secret
  on the pod object). The exchange transport carries a **per-attempt** identity,
  which is what makes pod reuse safe; warm pools therefore **require** it (plus
  liveness enforcement), validated at boot. See
  [Agent credential transport](/operate/agent-credential-transport/).

The credential mechanics are already drawn on the credential-transport page and
are not redrawn here: the one-`TokenReview`-then-task-scoped-JWT handshake is the
[exchange flow](/operate/agent-credential-transport/#exchange--projected-sa-token--tokenreview),
and the pod-scoped-vs-attempt-scoped split that makes warm-pool reuse safe is the
[two-token model](/operate/agent-credential-transport/#the-two-token-model) (also reused
by link from [Warm worker pools](/operate/warm-pools/)).

## Authentication: OIDC/SSO login flow

With OIDC configured ([ADR 0057](/project/adrs/0057-oidc-sso/)), a browser logging in
never sees a Dexaflow password — it is redirected to the identity provider, and
the control plane only trusts the identity once the returned ID token passes every
check, including the **tenant pin**. On success the browser carries a Dexaflow
session token, exactly as a password login would.

```mermaid
sequenceDiagram
  autonumber
  participant Browser
  participant API as Control plane (role=api)
  participant IdP as Identity provider
  Browser->>API: GET /api/v2/auth/oidc/login
  API-->>Browser: 302 to IdP<br/>(signed state + PKCE in cookie)
  Browser->>IdP: Authorize (Authorization Code + PKCE)
  IdP-->>Browser: 302 back with code + state
  Browser->>API: GET /api/v2/auth/oidc/callback?code&state
  API->>API: Verify state (CSRF), exchange code (PKCE + secret)
  API->>IdP: Fetch keys, verify ID token
  API->>API: Pin issuer/audience/nonce · check email_verified<br/>tenant pin · email-domain allowlist
  API->>API: Resolve or JIT-provision user · map roles<br/>append to audit_log · mint session token
  API-->>Browser: 302 to app (session cookie set)
```

Any failed check is a `403` that is audited and never falls back to a default
identity. (`internal/api/oidc_handler.go`, `internal/oidc/`.)

## Map-reduce (fan-in) data flow

Dexaflow treats *N independent tasks → 1 aggregator* — the map-reduce
topology that dominates ML and batch pipelines — as a first-class shape
in the DAG. The activation criterion is purely syntactic: the parser
captures fan-in when **a parameter is bound to a list (or tuple) where
every element is a task call**.

```python
# Activates fan-in (3 equivalent forms):
select_best([trial(lr) for lr in LRs])      # list comprehension
combine([estimate(0), estimate(1), ...])    # explicit list
report((extract_a(), extract_b()))          # tuple

# Does NOT activate fan-in:
transform(extract())            # single upstream — normal TaskFlow path
shard(n=0)                      # literal kwarg → captured as call_args
start >> [a, b, c]              # dependency edge only, no arg binding
f(items=[1, 2, 3])              # list of literals → call_args JSON
```

The pipeline:

1. **Parser** (`_bind_call_arguments`) inspects the bound arguments at the
   call site. If every element of a `list`/`tuple` argument is a
   `XComArg`, it records `xcom_input[param] = [upstream_task_id_1, …,
   upstream_task_id_N]` in `dag.json`. Single-upstream is also a list
   (1-element) so the schema is uniform.

2. **Scheduler** sees the dependency edges in `depends_on` and dispatches
   the N map tasks in parallel. When all are terminal under the
   reducer's trigger rule (default `all_success`), the reducer enters
   `queued`.

3. **Agent** (in the reducer's pod / subprocess), upon `GetTaskSpec`,
   receives `xcom_input_mapping: {param: XComUpstreams{task_ids: [...]}}`.
   For each parameter it fetches every upstream's `return_value` via the
   existing `FetchXCom` gRPC (N round-trips), assembles the values into
   a JSON array in **declaration order**, and stamps
   `DEXAFLOW_XCOM_<PARAM>` with the array. A missing upstream contributes
   `null` so the reducer always receives `len(upstreams)` elements.

4. **Python runtime** (`_resolve_kwargs`) JSON-decodes the env var; the reducer
   function receives the list directly as its parameter — no XCom API
   call inside the user code.

The wire format on the agent contract is
`map<string, XComUpstreams>` (a proto wrapper), not a delimited string or
a polymorphic value — see [ADR 0034](/project/adrs/0034-fan-in-map-reduce-binding/)
for the full design + non-options considered. The cookbook page at
[map-reduce.md](/author-dags/map-reduce/) covers user-facing guarantees
(scope, order, null semantics, the 256 KB ceiling, the dynamic-mapping
roadmap gap).

See the [Architecture Decision Records](/project/adrs/0001-why-leoflow/) for the *why*.
