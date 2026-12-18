---
title: DexaflowFinishedPodsBacklog
weight: 180
description: What DexaflowFinishedPodsBacklog means and what to do when it fires.
---

**Symptom.** `dexaflow_executor_finished_pods`, the finished task pods the
leader's reconciler sweep saw, grew in every 5 minute window for 15 minutes:
the sweep deletes finished pods more slowly than tasks finish
([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)).

**Impact.** Nothing fails yet. Every sweep lists more pods, the apiserver and
etcd hold more objects, and a namespace quota on pods can end up refusing new
task pods.

**First commands.**

```shell
kubectl -n <task namespace> get pods -l leoflow.io/run-id --field-selector=status.phase=Succeeded --no-headers | wc -l
kubectl -n <task namespace> get pods -l leoflow.io/run-id --field-selector=status.phase=Failed --no-headers | wc -l
```

and the control plane's log for `garbage-collecting finished pod` and
`collecting a settled run's pods`.

**Decide.**

- Each sweep deletes at most `executor.pod_gc_share` of what the maintenance
  client's token bucket refills in 30 seconds: 1800 pods at the default
  `executor.kube_client.maintenance_qps` of 100, 90 when
  `maintenance_qps` is `0` and maintenance shares the dispatch client at
  5 QPS. Give maintenance its own client, or raise its QPS, to the rate the
  cluster finishes tasks at.
- `executor.collect_settled_run_pods: false`, or a Role without
  `deletecollection` on pods (the server then logs that it collects pod by
  pod), leaves every pod to the one by one deletes. Turn the collection on and
  grant the verb.
- Deletes that fail in the log (403, 429, timeouts) point at the Role or the
  apiserver, not at the budget.
