---
name: Status of testing (maintainers)
about: Track the validation of a minor release candidate (ADR 0118). Opened at the rc, closed at the GA.
title: "Status of testing vX.Y.0-rc.N"
labels: []
---

Validation of `vX.Y.0-rc.N`, cut from `release-X.Y` at `<commit>`.
Procedure: [`test/release/rc-cluster-validation.md`](https://github.com/dexadata/dexaflow/blob/main/test/release/rc-cluster-validation.md).

**Level** (ADR 0118): 2, short cluster run / 3, long soak, because `<what changed>`.

## Cluster run

- [ ] cluster created with an end date (`test/soak/cluster/gke-val.sh create --until ...`)
- [ ] soak started (`soak-cluster.sh up`), faults planned: `<plan>`
- [ ] upgrade from the previous minor with runs in flight
- [ ] §6 rows recorded
- [ ] soak collected: slots due / ran / missed, fault recoveries
- [ ] level 3 only: 7 day soak, managed Postgres failover and point-in-time restore
- [ ] evidence copied to the bucket, cluster torn down

## Findings

| Issue | Severe (blocks the GA)? | Fixed in |
|---|---|---|

## Close

- [ ] record committed as `test/release/results/vX.Y.0-rc.N.md`
- [ ] validation page `website/content/project/validation/X.Y.0.md` and its row in the section index
