---
# --- AUTO redirect aliases (build_redirects.py): do not edit by hand ---
aliases:
  - /agent-credential-transport.html
# --- end AUTO redirect aliases ---
title: Agent credential transport
weight: 90
description: "How declared secrets reach the in-container agent, and the trust boundary."
---

Every task pod runs a Dexaflow **agent** ([ADR 0004](/project/adrs/0004-thin-agent/)) that
talks to the control plane over gRPC to fetch the task spec, resolve the task's
Variables and Connections, push XCom, and report state. To do that the agent needs
a **bearer credential** the control plane trusts. How that credential reaches the
pod is the **agent token transport**, selected by
`auth.agent_token_transport`: **operator-scoped, never DAG-author-settable**.

There are two transports: **`envvar`** (the default; today's behavior, byte-for-byte)
and **`exchange`** (the projected-ServiceAccount-token path). The exchange transport
is a **prerequisite for [warm worker pools](/operate/warm-pools/)**.

{{% alert title="Cluster / Kubernetes only" color="info" %}}
Both transports concern the Kubernetes executor. Dexaflow Local runs the agent as a
subprocess of the server with an in-process credential handoff: there is no pod
spec, no ServiceAccount, and no `TokenReview`, so this setting does not apply to
Local.
{{% /alert %}}

## `envvar`: the plaintext bearer (default)

With `auth.agent_token_transport=envvar`, the control plane mints a Dexaflow JWT at
dispatch and sets it as a plaintext `DEXAFLOW_AGENT_TOKEN` environment variable on the
task pod's spec. This is the historical behavior and remains the default so that
nothing regresses.

The in-pod agent reads the variable; an agent-only environment strip removes it (and
every other `LEOFLOW_`-prefixed variable outside a tiny allowlist) before user code
runs, so **task code cannot read the token from its own process environment**.

Because the token is minted at dispatch, its 10 minute TTL runs while the pod is
still `Pending` (node provisioning, a large image pull on a cold node, init
containers). The TTL is not stretched for that: a longer one, or a grace for an
expired token, would also keep a token read from the `Pod` object usable for
longer. Instead, a pod still `Pending` 8 minutes after its task was queued is
re-placed with a fresh credential, as an infra failure that spends no retry, and
the attempt's log says `killed: start_expired`
([#1126](https://github.com/dexadata/dexaflow/issues/1126)). If your pods
routinely take that long to start, pre-pull the image or keep warm nodes, or use
the `exchange` transport, whose credential is minted when the agent starts.

The residual exposure this transport cannot close: the token sits **in plaintext on
the `Pod` object in etcd**. Any principal with `get pods` in the task namespace can
read it (`kubectl get pod -o yaml`, the Kubernetes API, any controller or audit sink
that logs pod specs). The in-process strip closes the task's own read path; it does
nothing for the cluster read path. That, plus the fact that a single per-pod
credential cannot carry a **per-attempt** identity, is why warm pools cannot use this
transport.

## `exchange`: projected SA token + TokenReview

With `auth.agent_token_transport=exchange`, **no bearer credential sits on the pod
object at all.** Instead the pod mounts a **projected ServiceAccount token**
(audience `leoflow-control-plane`, pod-bound, short-lived, auto-rotated by the
kubelet). The agent presents that token **once**, and the control plane exchanges it
for a task-scoped Dexaflow JWT:

```mermaid
flowchart LR
  subgraph POD["Task pod"]
    SA["Projected SA token<br/>(audience leoflow-control-plane,<br/>pod-bound, short-lived)"]
    AG["Agent"]
    SA -->|mounted| AG
  end
  AG -->|"1 · Register<br/>(presents SA token)"| CP["Control plane"]
  CP -->|"2 · TokenReview<br/>(once per pod)"| API["Kubernetes<br/>API server"]
  API -->|"authenticated:<br/>pod-name + pod-uid"| CP
  CP -->|"3 · resolve pod → task instance<br/>via pod annotation"| CP
  CP -->|"4 · minted task-scoped<br/>Dexaflow JWT"| AG
  AG -->|"5 · steady-state RPCs<br/>(secrets, XCom, heartbeat)<br/>: apiserver-free"| CP
```

1. **Register.** At `Register` the agent presents the projected SA token.
2. **TokenReview: once per pod.** The control plane calls the Kubernetes
   `TokenReview` API to validate the token. This call lands **inside the window the
   API server was already required to create the pod**, so the net added API-server
   coupling is ≈ 0. (Doing a `TokenReview` on *every* secret fetch was explicitly
   rejected: it would load the API-server budget on the secret hot path, and an SA
   token identifies the ServiceAccount, not the attempt.)
3. **Resolve pod → task instance.** From the authenticated pod identity the control
   plane resolves the exact task instance via the pod's identity annotation (pod
   labels are sanitized and lossy, so the annotation is the single-sourced contract).
   Only a pod in the task namespace (`executor.task_namespace`) resolves: a token
   whose ServiceAccount lives in another namespace is refused before any pod is
   read, since the control plane creates task pods only there.
   The identity must carry the control plane's signature
   (`leoflow.io/agent-identity-sig`): an HMAC, keyed from `auth.jwt.secret`, of
   the pod's name, the time it was signed, and its identity (the identity
   annotation of a task pod, the dag_version and tenant labels of a warm pod).
   The executor signs a pod right before it creates it, and the exchange
   refuses a signature made more than 5 minutes away from the pod's creation.
   A pod that someone else created or edited in the task namespace therefore
   cannot claim an identity of its own choosing, nor reuse the signature of
   another pod, even one deleted since under the same name.
   During a secret rotation a signature made with a key of
   `auth.jwt.previous_secrets` still verifies, so add the new secret to
   `previous_secrets` on every replica before any replica signs with it.
   A pod created before the control plane process started, and carrying no
   signature, comes from a version that did not sign yet: a task pod is
   accepted with a warning (its credentials keep their attempt's lifetime
   ceiling), a warm pod only for the first 15 minutes, after which the pool
   replaces it with a signed one. A pod created after the process started must
   be signed. A mutating admission webhook that rewrites the dag_version or
   tenant label of a warm pod makes its signature fail.
   The pod is read from the control plane's pod informers when they hold it with the
   UID the `TokenReview` bound the token to, and from the API server otherwise (a pod
   created a moment ago, or a cache not synced yet), so a bootstrap usually costs one
   API call, the `TokenReview`. The exchange has its own Kubernetes client; it takes
   the dispatch client's limits unless `executor.kube_client.exchange_qps` and
   `exchange_burst` (Helm `executor.kubeClient.exchangeQps` and `exchangeBurst`) are
   set, which paces a mass restart of warm workers without touching pod creation's
   budget.
4. **Mint a task-scoped JWT.** The control plane returns a **task-scoped Dexaflow JWT**
   the identity that secret scoping filters on and that liveness enforcement checks.
   Its attempt origin is the pod's creation time, so a pod that exchanges again
   keeps the `auth.max_attempt_credential_lifetime` ceiling of its attempt instead
   of starting a new one, and an exchange for an attempt already past that
   ceiling is refused. A warm worker serves many attempts and is minted from
   the exchange time.
5. **Apiserver-free steady state.** Every steady-state RPC (secrets, XCom, heartbeat)
   authenticates with **that JWT**. The projected SA token was a bootstrap credential
   exchanged exactly once, not a per-fetch capability, so the secret hot path never
   touches the API server.

The invariant this satisfies is unconditional: **no bearer credential is ever a
plaintext field on the `Pod` object.** (For a cluster that cannot project a
ServiceAccount token, a `SecretKeyRef` fallback sources the credential from a
Kubernetes Secret rather than a plaintext value: still off the plaintext pod spec.)

## The two-token model

Under a warm pool the exchange cleanly separates a **pod-scoped** credential from an
**attempt-scoped** one: the property that makes reusing a pod across attempts safe:

```mermaid
flowchart TB
  subgraph BOOT["Bootstrap token · worker-scoped"]
    direction TB
    B1["Minted by: the projected-SA exchange<br/>(one TokenReview at Register)"]
    B2["Held by: the warm pod, for its whole life<br/>(short TTL, heartbeat-renewed)"]
    B3["Authorizes: Register + AwaitAssignment ONLY"]
    B4["Fetches NO secrets"]
  end
  subgraph TASK["Task-scoped token · per-attempt"]
    direction TB
    T1["Minted by: the control plane, per attempt"]
    T2["Held by: one attempt, for its lifetime<br/>(short TTL, renewed on heartbeat)"]
    T3["Authorizes: THAT attempt's declared<br/>secrets + XCom + state report"]
    T4["Liveness-gated: dies the instant its<br/>task instance is no longer live"]
  end
  BOOT -.->|"the pod bootstraps,<br/>then each attempt gets<br/>its own task token in-band"| TASK
```

| | Bootstrap token | Task-scoped token |
|---|---|---|
| **Scope** | worker (pod) | one attempt |
| **Minted by** | the projected-SA exchange (TokenReview at `Register`) | the control plane, per attempt, delivered in-band |
| **Lifetime** | pod lifetime; short TTL, heartbeat-renewed | the attempt; short TTL, renewed on heartbeat |
| **Authorizes** | `Register` + `AwaitAssignment` only | that attempt's declared secrets, XCom, state report |
| **Reaches the vault?** | **no** | yes: only its declared subset |
| **Liveness-gated?** | authenticates the pod only | **yes**: stops resolving secrets the instant its task instance is not live |

The task-scoped token is what "dies with the attempt": because it is minted per
attempt, short-lived, and gated on task-instance liveness, a finished or superseded
attempt's token stops resolving secrets **regardless of the clock**. On a reused pod
that is exactly what stops one attempt's credential from bleeding into the next.
This blast-radius argument holds **only** when `secret_liveness_mode=enforce`, the
default; under `observe` a superseded attempt's token would still resolve secrets. That
is why warm pools require **both** `agent_token_transport=exchange` **and**
`secret_liveness_mode=enforce`, validated fail-closed at boot: see
[Warm worker pools → How to enable](/operate/warm-pools/#how-to-enable).

## RBAC: the `tokenreviews` grant

The `TokenReview` call requires a **cluster-scoped** RBAC grant
(`create` on `authentication.k8s.io/tokenreviews`) for the control plane's
ServiceAccount. Token review is inherently cluster-scoped (it is not namespaced)
so this is a `ClusterRole` + `ClusterRoleBinding`, not a namespaced `Role`.

The Helm chart renders that `ClusterRole` and binding **only when the exchange
transport is selected**. On the default `envvar` transport nothing cluster-scoped is
created, so a default install grants the control plane no cluster-wide permission it
does not need. Selecting `exchange` is what opts the deployment into the
`tokenreviews` grant.

## Relationship to secret scoping

The transport is one of four related knobs from
[ADR 0055](/project/adrs/0055-secret-scoping-and-token-liveness/). They narrow different
dimensions of the same credential and are configured independently:

| Knob | Controls | Default | Notes |
|---|---|---|---|
| `agent_token_transport` | **how** the credential reaches the pod | `envvar` | `exchange` keeps it off the plaintext pod spec and enables per-attempt identity. |
| `secret_liveness_mode` | **when** a token stops resolving secrets and pushing XCom | `enforce` | `enforce` denies a not-live token's secret reads and XCom pushes; `observe` only logs and audits them. Always-on liveness renewal underlies both modes. |
| `secret_scoping` | **what** a task may fetch | `enforce` on a cluster server since 0.7.0, `permissive` in Local | `permissive` delivers the whole vault only to a DAG that declares nothing; `enforce` delivers only the declared subset, nothing when none is declared; `off` disables scoping. |
| `max_attempt_credential_lifetime` | **how long** an attempt's renewed credential may live, also the `activeDeadlineSeconds` floor of a task pod with no declared `execution_timeout`, and the warm-pool per-attempt watchdog | `24h` | A runaway-task backstop for the credential, the pod and the warm slot; the short per-attempt TTL is what bounds a stolen token. An attempt still running past it fails as a task failure with `credential_ceiling` (subject to its retries), not re-placed as `agent_lost`. In Dexaflow Local, which has no pod deadline, the reaper stops such an attempt's task at the ceiling ([#1511](https://github.com/dexadata/dexaflow/issues/1511)). Non-positive disables all of these (a wedged task then has no wall-clock bound of its own) and boot logs a `WARN`. |

Warm pools require `agent_token_transport=exchange` **and**
`secret_liveness_mode=enforce`. `secret_scoping` and
`max_attempt_credential_lifetime` are independent hardening choices with their own
rollout arcs. For `secret_scoping` that arc runs through the `permissive`
warning trail: a task that would receive less under `enforce` is warned about,
including one that declares nothing or whose declared names were since deleted
from the vault (recorded with `declared=0`), so a clean trail over a period that
ran every DAG means no DAG would lose secrets on the flip
([#800](https://github.com/dexadata/dexaflow/issues/800)). All are
operator-scoped and documented in the
[Configuration reference](/reference/configuration/#server-environment-dexaflow_).

## See also

- [Warm worker pools](/operate/warm-pools/): the feature that requires the exchange transport.
- [Variables & Connections](/author-dags/variables-connections/): what the task-scoped token resolves.
- [ADR 0055: Secret scoping and token liveness](/project/adrs/0055-secret-scoping-and-token-liveness/).
- [ADR 0004: The thin agent](/project/adrs/0004-thin-agent/).
- [Configuration reference](/reference/configuration/).
