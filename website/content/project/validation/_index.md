---
title: Release validation
linkTitle: Release validation
weight: 30
description: What each Dexaflow release was tested on before it shipped, with the numbers, what failed and was fixed, and what was not tested.
---

Every release passes the checks in CI on the tagged commit: unit, integration,
end to end on k3d, chaos, the restore drill and the security scans. Those run
on every release and are not repeated here.

The pages in this section cover what CI cannot show: runs of a release
candidate on a real cloud cluster, for hours or days, with faults injected on
purpose. Each page says what ran, on which install, the measured result, what
the runs found and how it was fixed, and what was not tested. A row proves only
the configuration it ran on.

| Release | Cluster runs | Longest soak | Missed schedule slots | Findings fixed before the release |
|---|---|---|---|---|
| [0.6.0](0.6.0/) | GKE regional, Cloud SQL | 7 days | 0 | 3 |

The method, the faults and the scripts are in the repository:
[`test/release/rc-cluster-validation.md`](https://github.com/dexadata/dexaflow/blob/main/test/release/rc-cluster-validation.md)
and [`test/soak/cluster/`](https://github.com/dexadata/dexaflow/tree/main/test/soak/cluster).
The signed record of each candidate is in
[`test/release/results/`](https://github.com/dexadata/dexaflow/tree/main/test/release/results).
