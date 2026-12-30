---
title: Placement allowlist
description: Restrict which task placement fields (priority class, node selector, affinity, tolerations and the rest) DAG authors may set on a shared cluster.
weight: 79
---

A DAG author can set placement and scheduling fields on each task under
`execution` in `dexaflow.yaml`: `priority_class_name`, `node_selector`,
`affinity`, `tolerations`, `topology_spread_constraints`, `runtime_class_name`,
`resource_claims` and more. Dexaflow applies every declared field to the task
pod. That is what a single team wants, but on a cluster shared by several teams
these fields reach beyond the DAG:

- `priority_class_name` can jump the preemption queue above other teams' work.
- `node_selector`, `affinity` and `tolerations` can target another team's
  dedicated (tainted) node pool.
- `labels` can match another team's NetworkPolicy or other selectors.

The structured fields (`tolerations`, `affinity`,
`topology_spread_constraints`, `resource_claims`, and `claims` under
`resources`) are checked against the Kubernetes types when the DAG is
registered, whatever the allowlist says. A misspelled key or a value of the
wrong type refuses the push with `400`, naming the task and the field, for
example `task "train" declares invalid execution.tolerations[0]: json: unknown
field "keyy"`. Keys use the Kubernetes spelling (`tolerationSeconds`,
`maxSkew`, `nodeAffinity`). Before this check such an entry was dropped when
the pod was built, so the task ran without it
([#628](https://github.com/dexadata/dexaflow/issues/628)).

The execution allowlist lets the cluster operator decide which of these fields
an author may set, and which priority classes. It is a cluster setting, like
[task pod hardening](/operate/task-pod-hardening/): an author cannot widen it
from a DAG.

## Default: everything allowed

Without configuration every field is allowed and any priority class is
accepted, exactly as before. Nothing changes until you set the list.

## Restricting fields

```yaml
executor:
  defaults:
    executionAllowlist:
      fields: [tolerations, node_selector, priority_class_name]
      priorityClasses: [etl-low, etl-normal]
```

As environment variables (both `DEXAFLOW_` and `LEOFLOW_` prefixes work, each
list is one comma-separated value):

```bash
DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_FIELDS=tolerations,node_selector,priority_class_name
DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_PRIORITY_CLASSES=etl-low,etl-normal
```

In a server config file the key is
`executor.defaults.execution_allowlist.fields` and `.priority_classes`.

The fields the list governs, by their `dag.json` names:

| field | why it matters on a shared cluster |
|---|---|
| `priority_class_name` | preemption order against other teams |
| `node_selector`, `affinity`, `tolerations` | which nodes the pod can land on |
| `topology_spread_constraints` | how pods spread across zones and nodes |
| `runtime_class_name` | which container runtime runs the pod |
| `resource_claims` | which devices (for example GPUs) the pod claims |
| `termination_grace_period_seconds` | how long the pod holds its node after a stop |
| `labels`, `annotations` | what other selectors and controllers see on the pod |

`*` (the default) allows all of them and `none` allows none. An explicitly
empty list (`fields: []`) also allows none, in a server config file and in Helm
alike, so writing an empty list to lock placement down never opens it. Only a
list you leave unset (or an empty environment variable, which counts as unset)
falls back to `*`. `service_account` and `image_pull_policy` are not
governed by this list. An unknown name fails boot, so a typo cannot silently
allow or refuse the wrong field.

`priorityClasses`, when set, is the list of values `priority_class_name` may
take. Leave it empty to accept any priority class (as long as
`priority_class_name` itself is allowed).

## Restricting service accounts and images

The same section also limits who a task runs as and what it runs:

```yaml
executor:
  defaults:
    executionAllowlist:
      serviceAccounts: [etl-reader, reports]
      images: ["registry.example.com/team-a/*", "busybox:1.36"]
```

```bash
DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_SERVICE_ACCOUNTS=etl-reader,reports
DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_IMAGES=registry.example.com/team-a/*,busybox:1.36
```

- `serviceAccounts`, when set, is the list of values `execution.service_account`
  may take. A task that names no service account runs as the operator's task
  ServiceAccount (`executor.task_service_account`, Helm `taskServiceAccount`),
  which is never checked. Without this list an author can name any
  ServiceAccount in the task namespace, and with it whatever cloud identity that
  account is bound to.
- `images`, when set, is the list of DAG images that may run. An entry is an
  exact image reference, or a prefix ending in `*` (`*` is allowed only at the
  end). A `*` right after `/`, `:` or `@` admits everything after it, so
  `registry.example.com/team-a/*` admits every image under that path. A `*` in
  the middle of a path component stands for the rest of that component only:
  `registry.example.com/team-a*` admits `team-a/etl` and `team-ab:v1`, but not
  `team-ab/etl`. Prefer a prefix that ends in `/`: the server logs a warning
  at boot for each entry that ends in `*` with no `/`, `:` or `@` before it,
  global or per tenant.
  It also warns when `deploy.defaults.registry` is set and no entry admits an
  image under it, since every project that pushes there would be refused at
  register.
  With [source mode](/operate/source-mode/) on, a DAG pushed in source mode
  runs on the runtime image, so list that image too or those DAGs are refused.
  With [warm pools](/operate/warm-pools/) on, a DAG version whose image is
  outside the list gets no warm workers, so no warm pod ever starts on it;
  warm workers left over from before the list changed are drained.

Both are empty by default, which allows any service account and any image.

### Per tenant

Every tenant of an install runs its tasks in the same task namespace
(`executor.task_namespace`), so a global list still lets a DAG
of one tenant name a ServiceAccount meant for another. With GKE Workload
Identity or IRSA that ServiceAccount carries a cloud identity, and
`automountServiceAccountToken: false` does not help: the cloud identity webhook
works from the ServiceAccount itself. `tenants` narrows both lists per tenant,
keyed by tenant name, in the server config file:

```yaml
executor:
  defaults:
    execution_allowlist:
      tenants:
        team-a:
          service_accounts: [team-a-runner]
          images: ["registry.example.com/team-a/*"]
        team-b:
          service_accounts: [team-b-runner]
        "*":
          service_accounts: [none]
```

- A key is a tenant name (lowercase letters, digits and `-`) or `"*"`. Any
  other key stops the boot: an entry no tenant can match would restrict
  nothing.
- A task must pass the global lists and its tenant's entry. A kind left out of
  an entry falls back to the global list. An explicitly empty
  `service_accounts: []` allows none, like `[none]`; an empty `images: []` is
  refused, since it would let the tenant run no DAG.
- `"*"` applies to every tenant without an entry of its own. Without `"*"`, such
  a tenant gets only the global lists.
- `service_accounts: [none]` allows no named ServiceAccount: the tenant's tasks
  run only as the operator's task ServiceAccount, which is never checked. A
  ServiceAccount actually named `none` cannot be listed.
- Warm pools follow the entry too: a version whose image its tenant may not
  run gets no warm workers. A ServiceAccount forced by `executor.policy` must
  be on every entry that lists ServiceAccounts, or the server refuses to start.
- The push of a DAG that breaks its tenant's entry answers `400` and names the
  tenant. A DAG pushed before the entry changed is refused at dispatch, as is a
  ServiceAccount an [admission hook](/operate/admission-hooks/) sets.

`tenants` is a map whose keys are tenant names, so it is read only from a YAML
or JSON config file (`DEXAFLOW_CONFIG`), verbatim, and not from environment
variables. The Helm chart does not render it yet: mount your own config file to
set it.

The strongest separation is still one install, and so one task namespace, per
tenant: then no list has to keep the tenants' ServiceAccounts apart. Use
`tenants` when tenants share an install.

## The control plane's identity is never a task's

Two more lists name what no DAG may use, whether or not the lists above are
set:

- `deniedServiceAccounts`: ServiceAccounts `execution.service_account` may
  never name, even when `serviceAccounts` lists them. An admission hook that
  sets one is refused too.
- `deniedLabels`: pod labels, as `key=value`, `execution.labels` may never
  carry.

When task pods run in the release namespace (`taskNamespace` empty, the
default), the chart fills them with the control plane's own ServiceAccounts and
with `app.kubernetes.io/instance=<release>`. A task running as the control
plane's account would get its cloud identity (the one the object log sink uses,
for example), and a pod carrying its instance label would be selected by the
control plane's Service and NetworkPolicy. Add your own entries under
`executor.defaults.executionAllowlist.deniedServiceAccounts` and
`deniedLabels`; outside Helm, set
`DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_DENIED_SERVICE_ACCOUNTS` and
`DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_DENIED_LABELS`. A DAG that uses
one is refused at registration with 400 naming the task, and a version
registered earlier is refused at dispatch.

## Forcing pod fields

The allowlist only refuses. To set a field on every task pod, whatever the DAG
says, give the server an executor policy ([ADR 0063](/project/adrs/0063-executor-policy/)).
The usual case is a sandboxed runtime for every task, on a node pool kept for it:

```yaml
executor:
  policy:
    force:
      runtime_class_name: gvisor
      service_account: dexaflow-sandboxed
      node_selector:
        node.example.com/pool: sandbox
      tolerations:
        - key: sandbox
          operator: Equal
          value: "true"
          effect: NoSchedule
```

- `runtime_class_name` and `service_account` replace the task's value.
- `node_selector` is merged over the task's own; on a key both set, the
  policy wins.
- `tolerations` are added after the task's own. Each takes `key`, `operator`
  (`Equal` or `Exists`), `value`, `effect` and, for `NoExecute`,
  `toleration_seconds`.
- `labels` and `annotations` are merged over the task's own, the policy
  winning on a key both set, so a NetworkPolicy or an admission policy can
  select every task pod by one label. A reserved `leoflow.io/` or
  `dexaflow.io/` key is refused.

The policy runs after every [admission hook](/operate/admission-hooks/), so
neither a DAG nor a hook can undo it. A field the policy sets is not the
author's choice, so `fields: none` above still lets the policy set the runtime
class. A forced service account must be in `serviceAccounts` when that list is
set.

The policy is read only from the server's YAML or JSON config file
(`DEXAFLOW_CONFIG`), because node label keys carry dots and tolerations cannot
travel as environment variables. With the chart, set `executor.policy` in your
values: the chart writes it into the config file it mounts and points
`DEXAFLOW_CONFIG` at it. The server refuses to boot on an unknown key, an
invalid value, or a policy in a config file of another format. Dexaflow Local runs no pod
and ignores the policy, with a warning at boot.

[Warm pods](/operate/warm-pools/) carry every forced field too (ADR 0063
Amendment A, #1479). A task that sets no placement or pod metadata of its own
runs on a warm worker exactly as it would on a dedicated pod; a task that does
takes a dedicated pod.

## What an author sees

A DAG whose task sets a field outside the list is refused when it is pushed:
the registration answers `400` naming the task and the field, for example

```text
task "train" sets execution.affinity, which this cluster does not allow DAGs to
set (executor.defaults.execution_allowlist.fields allows: tolerations,
node_selector, priority_class_name)
```

A DAG registered before you tightened the list is still checked: each task that
breaks the new list fails at dispatch with the same message, once, without
spending dispatch retries or the task's own `retries`. The task pod is never
created.

To set placement per tenant yourself instead of leaving it to DAG authors, or
to refuse work by a rule of your own, use an
[admission hook](/operate/admission-hooks/): it runs after this check and may
set fields this list keeps from authors.
