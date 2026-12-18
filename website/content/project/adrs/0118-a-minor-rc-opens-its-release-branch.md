---
title: "ADR 0118: A minor's first candidate opens its release branch, and cluster validation is sized to the change"
linkTitle: "0118 · Release branch at the minor rc"
weight: 1180
description: "ADR 0118: from the next minor on, release-X.Y opens at the minor's rc.1, so main takes the next release's work while the candidate is validated, and the GA tags the last rc's commit. Cluster validation has three levels: none for a patch, a 24 hour run on spot nodes for a minor, and a 7 day soak only for a minor that changes the scheduler core, the data model or the failover path. Amends ADR 0102."
---

**Status:** Accepted (2026-12-16)
**Date:** 2026-12-16
**Amends:** ADR 0102 (patches from main until main diverges). Patches of a minor still come from `main` until `main` diverges; what changes is that the minor itself is now validated and released from its branch.
**Relates:** ADR 0033 (release candidates), ADR 0062 (release branches and an open main), ADR 0109 (the GA promotes the rc images)

## Context

The cluster validation of 0.6.0 ran from 2026-11-30 to 2026-12-09: a 24 hour
soak on rc.1, a 7 day cluster soak on rc.2, resilience and recovery drills,
and a 48 hour gate on rc.3 (the record is on the
[0.6.0 validation page](/project/validation/0.6.0/)). It found three bugs that
were fixed before the release, and it was worth running once. It also used most
of the cloud budget set aside for it and held every 0.6.1 pull request in draft for
more than a week, because a minor was released from `main` and anything merged
there would ship in the GA.

Two smaller costs came from the same cause. A test fix that merged between
rc.3 and the GA made the GA rebuild its images instead of promoting the
validated ones (ADR 0109), and the GA cut ran the whole set of gates again on
a commit that differed from the rc only in that fix.

The release process was already fitted to one maintainer on 2026-12-12: a
patch needs no cluster run and the cluster run of a minor is bounded to a
day (RELEASING.md). This ADR adds the branch that keeps `main` open during
that day and states which minors get more than it.

## Decision

1. **A minor's rc.1 opens `release-X.Y`.** Right after `vX.Y.0-rc.1` is
   published, `release-X.Y` is created from the rc.1 tag and mapped in
   `.github/patch-branches.txt`. `main` takes the next release's work from
   that moment, with no draft-until-GA rule.
2. **The minor's later candidates, its GA and its patches are cut from
   `release-X.Y`.** A fix found while validating the candidate merges to
   `main` first and reaches the branch as a `git cherry-pick -x`, as ADR 0062
   describes; a fix becomes `rc.N+1`. With nothing picked since the last rc,
   the GA tags a commit that differs from it only in release metadata, so it
   promotes the rc images (ADR 0109).
3. **Cluster validation has three levels, chosen by what changed since the
   previous release:**

   | Level | Applies to | What runs | Blocks the GA |
   |---|---|---|---|
   | 1, CI only | every patch | the checks of the tag, as today | as today |
   | 2, short cluster run | every minor | up to 24 hours on a regional GKE cluster with spot nodes: the standard faults in the first hours, the upgrade from the previous minor with runs in flight, and the §6 rows of `rc-cluster-validation.md` | only for a finding judged severe; others go to the next patch with an issue |
   | 3, long soak | a minor that changes the scheduler core, the data model or the failover path | level 2, a 7 day soak and the managed Postgres failover and point-in-time restore drill | yes, on the release branch |

   The level of a minor is decided at its rc.1 and written in its status
   issue (point 4). The missed-slot reconciliation runs at every level that
   uses a cluster: a late run is acceptable, a due slot with no run is not.
4. **Each minor rc has a public "Status of testing" issue**, opened at the
   rc with one checkbox per validation item and closed at the GA. The
   validation page of the release (`website/content/project/validation/`)
   records the result.
5. **A cluster finding becomes a test or a harness fault**, so the next patch
   is covered without a cluster (AGENTS.md, "Release tooling is frozen").

## Consequences

- `main` never waits on a validation run. The cost is the pick workflow of
  ADR 0062 for the weeks between a minor's rc.1 and the moment its patches
  return to `main` (under ADR 0102 that can be its first patch, if `main` has
  not diverged).
- `scripts/release-base.sh` names `main` for every `X.Y.0` today. It must
  name the mapped branch for a minor's later candidates and its GA, and the
  changelog sync after a GA cut from the branch must cover a minor GA as it
  covers a patch GA. That change is tracked separately and lands before the
  next minor's rc.1; until then the next release behaves as before.
- A level 2 run costs about US$ 6 to 12 on spot nodes, against roughly ten
  times that for the 0.6.0 validation. A level 3 minor costs about what 0.6.0
  did, and the decision to run one is written down at the rc.
- A minor GA no longer runs the full gate set on a commit no candidate was
  tested on.

## Alternatives considered

- **Keep releasing a minor from `main` and freeze `main` until the GA.** What
  0.6.0 did; it held more than a week of work.
- **Drop cluster validation and rely on CI.** CI on k3d cannot show
  NetworkPolicy, cloud IAM, managed Postgres failover or multi-day behaviour,
  and the 0.6.0 cluster run found three bugs CI had not.
- **Run the 7 day soak for every minor, on the release branch.** It no longer
  blocks `main`, but it costs about US$ 60 each time for minors that may not
  touch what a long soak exercises.
