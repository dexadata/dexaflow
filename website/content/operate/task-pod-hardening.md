---
title: Task pod hardening
description: What the executor puts in every task pod's securityContext, what readOnlyRootFilesystem changes, and how to run task pods in a Pod Security Admission `restricted` namespace.
weight: 78
---

Every task runs in its own pod. This page covers the security posture those pods
get by default, the one knob that tightens it further, and what to expect when a
cluster policy audits them.

## What you get without configuring anything

The executor builds each task container with:

| field | value | always emitted? |
|---|---|---|
| `allowPrivilegeEscalation` | `false` | yes |
| `capabilities.drop` | `["ALL"]` | yes |
| `seccompProfile` | `RuntimeDefault` | yes |
| `automountServiceAccountToken` | `false` (pod level) | yes |
| `runAsNonRoot` | `true` | follows `taskPodSecurity.runAsNonRoot` (default `true`) |
| `fsGroup` | `65532` (pod level) | only when `runAsNonRoot` is on |

The first four cost an ordinary task nothing and do not depend on the UID, so
the executor sets them whatever the image runs as. The last two move together:
turn `taskPodSecurity.runAsNonRoot` off for a fleet whose images legitimately
run as root, and the executor drops `runAsNonRoot` *and* the pod-level `fsGroup`
a root task already writes its volumes as root, so there is nothing to fix,
and leaving the pod context unset skips the kubelet's recursive volume chown.

Two of these are worth understanding rather than just reading.

**`runAsNonRoot` without `runAsUser`.** Dexaflow deliberately does not pin a UID.
The kubelet resolves the image's own `USER` and refuses the pod if it resolves
to root. That means a **numeric** `USER` in your DAG image: `USER 65532:65532`,
which the Dexaflow base image uses: is required: a symbolic `USER myuser` cannot
be resolved by the kubelet before the container starts, and the pod fails
admission with `CreateContainerConfigError`. If you build a DAG image from
something other than our base, make the final `USER` numeric.

**No ServiceAccount token.** Task pods authenticate to the control plane with
their own per-task token over gRPC and never call the Kubernetes API, so
mounting a SA token would hand a credential to untrusted code for no reason.

## `readOnlyRootFilesystem`

```yaml
taskPodSecurity:
  readOnlyRootFilesystem: true   # default: false
```

With this on, the task container's root filesystem is mounted read-only and the
executor mounts an `emptyDir` at `/tmp` so anything that needs scratch space
still has it. The Dexaflow base image already points dbt's target, log and
profiles paths at `/tmp`, so a dbt task needs no further configuration.

**It is off by default** because a DAG image that writes anywhere outside `/tmp`
a pip install at runtime, a library caching into `$HOME`, a tool writing next
to its input: stops working the moment you turn it on. Turn it on deliberately,
and run your DAGs once after.

Two things to know before you rely on it:

- **The `/tmp` emptyDir has no `sizeLimit`.** The volume itself is unbounded, but
  the DAG author already controls this per task: set
  `resources.limits.ephemeral_storage` in `dexaflow.yaml` (ADR 0054), which the
  kubelet enforces against the task container. A namespace `LimitRange` default,
  or failing that the node's own eviction threshold, is the cluster-side backstop
  reach for it only when you cannot change the DAG.
- **Airflow logs a warning in every task.** With a read-only root, Airflow cannot
  create `/home/leoflow/airflow/logs` and says so:
  `Could not create log folder … Read-only file system … Airflow will continue`.
  It is harmless: Dexaflow captures task output over its own channel, unaffected
  but it appears at the top of every task log.

## Running in a `restricted` namespace

The defaults above satisfy Pod Security Admission's `restricted` profile, so you
can label the task namespace and task pods will be admitted:

```bash
kubectl label ns <taskNamespace> pod-security.kubernetes.io/enforce=restricted
```

Nothing else is required. `restricted` does **not** require
`readOnlyRootFilesystem`; the two are independent, and you can enable either
without the other.

## Verifying it

On a running task pod:

```bash
kubectl get pod <task-pod> -n <taskNamespace> -o jsonpath='{.spec.containers[0].securityContext}{"\n"}{range .spec.volumes[*]}{.name} {end}{"\n"}'
```

With `readOnlyRootFilesystem: true` you should see `readOnlyRootFilesystem=true`,
`runAsNonRoot=true`, and a `leoflow-tmp` volume among the pod's volumes. Task
pods are short-lived, so read this while one is running, or from a pod that has
finished but not yet been garbage-collected.

**Verified on GKE 1.35 (Standard):** task pods admitted by a
`restricted`-enforcing namespace with `readOnlyRootFilesystem: true`, running a
hybrid DAG whose dbt models materialized normally.

## Task-pod network policy

`taskNetworkPolicy.enabled` renders a NetworkPolicy in the task namespace that
selects every task pod by its `leoflow.io/run-id` label, and a second one with
the same rules that selects every warm worker (`execution.warmPoolsEnabled`) by
its `leoflow.io/warm-worker` label, since a warm worker runs the same task code
but carries no run label. It is on by default
since v0.6.0 ([#539](https://github.com/dexadata/dexaflow/issues/539)), and
`enabled: false` opts out. Task pods run code your DAG authors wrote, and this
is the network-layer control for it. It:

- denies all ingress to task pods (the agent dials out, nothing dials in);
- allows DNS and the agent's connection back to the control-plane gRPC port;
- allows all other egress except the cloud metadata range `169.254.0.0/16`,
  plus any CIDRs in `taskNetworkPolicy.extraExcept`.

```yaml
taskNetworkPolicy:
  enabled: true   # the default; false opts out
```

Check these on a new cluster, and before upgrading an install that had it off:

- **Your CNI must enforce NetworkPolicy.** On one that does not, the object is
  created and changes nothing.
- **Tasks that use the metadata endpoint stop reaching it.** That is keyless
  auth through GKE Workload Identity or EKS Pod Identity, and anything else
  reading instance metadata from a task. Re-allow the single host with
  `taskNetworkPolicy.allowMetadataEgress`, as
  [External secrets](/operate/external-secrets/) shows. AWS IRSA needs nothing.
- **Anything that connects into a running task pod is refused.** A DAG that
  only calls out is unaffected.
- **Internal services stay reachable** unless you also set
  `taskNetworkPolicy.blockPrivateNetworks`, which denies the RFC 1918 ranges
  and with them, on most clusters, the apiserver. Turn that on only when no DAG
  calls an internal service, or allow those services back with
  `taskNetworkPolicy.extraEgress`.
- **On Cilium, GKE Dataplane V2 included, also set
  `taskNetworkPolicy.blockPrivateNetworks=true`.** There the metadata block does
  not cover link-local addresses served by the task pod's own node: measured on
  GKE Dataplane V2, a task with `allowMetadataEgress` empty still reached the
  node's metadata server at `169.254.169.252:988` and got a Workload Identity
  token. With `blockPrivateNetworks` on, that path closes and
  `allowMetadataEgress` opens exactly the hosts it lists. GKE with Calico network
  policy enforcement blocks it without this setting. The install NOTES warn when
  the chart sees Cilium and the setting is off.

To verify, run a task that calls `http://169.254.169.254/` and one that calls a
service it needs: the first must time out and the second must answer.

Before v0.6.0 the policy was off by default. An install that set `enabled`
explicitly keeps its choice across the upgrade; one that left it unset gets
the policy. See
[Upgrading to 0.6.0: the task-pod network policy is on](/operate/upgrades/version-notes/#upgrading-to-060-the-task-pod-network-policy-is-on).

## Memory limits, and what happens without one

A task pod gets the CPU, memory and ephemeral-storage `requests` and `limits` the
DAG author declares under `resources`. Unless the operator configures a default
(below), Dexaflow adds none of its own.

**If nobody declares a memory limit, there is none.** The pod inherits whatever
the namespace imposes, and if the namespace imposes nothing the task can grow
until the NODE runs short. The kubelet then starts evicting to reclaim memory,
and what it evicts is chosen by QoS class and by how far each pod is over its
request, not by who caused the problem. So the symptom appears on someone else's
task while the one at fault keeps running. A `LimitRange` on the task namespace
is the operator-side answer; a declared limit is the author-side one.

A pod with `requests` but no `limits` lands in QoS class `Burstable`. It runs
fine until the node tightens and then becomes an eviction candidate, which means
the failure shows up under load and not in testing.

### Default task limits

Since 0.7.0 the chart closes that gap by default, without touching any DAG:

```yaml
executor:
  defaults:
    limits:
      cpu: "2"
      memory: 4Gi
    requests:
      cpu: 250m
      memory: 512Mi
```

(`DEXAFLOW_EXECUTOR_DEFAULTS_LIMITS_CPU` and `_MEMORY` outside Helm.) Each value
fills the limit of its dimension on every task pod whose resources leave it
empty, including a task that declares `requests` only. The rules:

- A limit the DAG declares is never changed.
- A request above the default raises the filled limit to that request, because
  the apiserver rejects a request above its limit.
- Where the request is empty too, it gets the default request
  (`executor.defaults.requests`, #3121): the task reserves 250m and 512Mi and
  may burst up to 2 CPU and 4Gi (Burstable QoS). The limit is the task's speed
  ceiling: a CPU-bound task runs up to the limit when the node has the CPU, and
  is throttled there. With the default request empty, Kubernetes sets the
  request to the limit, exactly as a `LimitRange` default does, so a task that
  declares nothing *reserves* the whole limit.
- A task that declares only some requests gets the default limit and the
  default request in the other dimension. A task declaring only
  `requests.cpu: 100m` reserves 100m and 512Mi, with 2 CPU and 4Gi as ceilings.
- Each default request needs the default limit of its dimension, at least as
  large: the server refuses to boot otherwise, since a request alone would
  leave a task with no ceiling. The chart renders a request only beside its
  limit, so setting a limit to `""` drops its request too.
- The trade-off: Burstable tasks share the node's spare CPU, so a busy
  neighbour can slow a task down to its request, and under memory pressure a
  Burstable pod is evicted before a Guaranteed one. For tasks that need a fixed
  size, declare `requests` equal to `limits` on the task, or set
  `executor.defaults.resources`, which applies first and is Guaranteed.
- Either limit may be set alone. Set both to `""` to add no limit (the
  behaviour before 0.7.0), and `requests` to `""` to reserve the whole limit.
- With warm pools on (`execution.warmPoolsEnabled`) and no `executor.unit`, a
  warm worker pod gets what a task that declares nothing gets on a dedicated
  pod (`executor.defaults.resources`, then these limits), so it also requests
  that while it waits idle. A task runs on a warm worker only when it would get
  there exactly the limits it gets on a dedicated pod; one with another limit
  (a declared limit, or a request above the default) takes a dedicated pod,
  where it keeps that limit.
- With `executor.unit` set, the unit already gives every task and every warm pod
  both limits, and these values are not used.

### Reading an out-of-memory failure

When a limit IS set and the task exceeds it, the kernel kills the task process
and Dexaflow reports:

```
out of memory: the kernel killed this task's process. Raise the task's memory
limit (resources.limits.memory); if it uses an engine with its own memory
budget, such as DuckDB, set that budget too, because it sizes itself from
detected RAM and may not see the container's limit.
```

That message is derived from the kernel's own OOM-kill counter for the pod's
cgroup, sampled either side of the task, rather than from the exit code. The
distinction matters when you are debugging: exit 137 is SIGKILL and an external
kill looks identical, so a task killed for memory and a task killed by something
else are the same number and different problems.

### The second half of a memory limit

Setting `resources.limits.memory` alone is sometimes not enough.

An engine that manages its own memory budget: DuckDB is the common one, but
Spark, Polars and the JVM all behave this way: sizes that budget from the RAM it
detects. Depending on version and platform it may see the NODE's memory rather
than the container's limit. It then plans for memory it will never be allowed to
touch, does not spill to disk, and is killed instead of degrading.

A DuckDB task in a pod limited to 4 GiB should be told so:

```sql
SET memory_limit = '3GB';
```

Leaving headroom under the pod limit on purpose: the Python process, the agent
and the engine's own overhead all live in the same cgroup, so the engine's budget
should not be the whole of it.

## Related

- [Control-plane HA and disruption posture](/operate/control-plane-ha/)
- [Agent credential transport](/operate/agent-credential-transport/)
- [Troubleshooting](/operate/troubleshooting/)
