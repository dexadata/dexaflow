---
title: "ADR 0107: A stable channel on top of the weekly patch train"
linkTitle: "0107 · Stable channel"
weight: 1070
description: "ADR 0107 (implementation deferred until after 1.0): keep the weekly patch train and mark a patch stable once it has been out seven days with green CI, a passing weekly chaos run and no regression report; the 48 hour soak joins the bar once a runner can run it unattended. The install script, the chart README and the production profile point production users at the newest stable patch, and every release body states its rollback class."
---

**Status:** Accepted, **implementation deferred** (see "Status update" below)
**Date:** 2026-11-06 (accepted 2026-11-09; deferred 2026-12-12)
**Relates:** ADR 0033 (rc tags and E2E gates), ADR 0068 (patch content gated by safety), ADR 0071 (stage, verify, promote), ADR 0102 (patches from main), #1557 (release notes opening), #2308, #2671

## Status update (2026-12-12): deferred until after 1.0

The channel itself (decisions 2 to 4: the stable bar, `.github/stable.txt`,
`DEXAFLOW_CHANNEL` in `install.sh`, and docs that point production users at a
stable patch) is not built before 1.0, or before users outside the
maintainer's own deployments ask for it. Each mark needs evidence gathered and
a pull request every week, and the bar depended on a weekly chaos run, which
now runs only on the first rc of each minor (`chaos.yaml`); the faults it and
the 0.6.0 cluster validation found are fixed tests of the normal CI instead.
For a project with one maintainer, that recurring cost buys little while the
people running Dexaflow in production talk to the maintainer directly.

Two parts go ahead now, because they cost almost nothing and help every
operator:

- **Rollback class and Known issues in every release body** (decision 5),
  tracked in #2671 for 0.6.2.
- **The `regression` label** exists: an issue gets it when behavior that
  worked in an earlier GA broke, and names the first version it broke in.
  Known issues reads it.

Nothing in the install script, the chart README, the quickstart or the
production profile mentions a stable channel. When the channel is picked up
again, this ADR is the starting point, with the bar revisited against what
runs then.

## Context

Dexaflow ships a patch a week. ADR 0068 lets a 0.x patch carry features and
migrations when they meet a safety bar, and ADR 0102 cuts every patch from
`main`. That suits development: a fix reaches users in days, and nothing waits
for a minor.

It does not suit a production operator. A patch a week means a possible
schema change a week, and nothing in a release says which patch has had time
on a running install. Every GA is equally "Latest" on GitHub, so the default
`install.sh` and a chart pinned to the newest version always take the newest
patch, the one with the least time in use. The project already has the signals
a production operator would want, but they are not attached to a version:

- The soak battery (`test/soak`) runs for 48 hours on the maintainer's
  hardware; CI only runs its six minute smoke, nightly and on rc tags.
- The chaos scenarios (`scripts/chaos`) run every week on a k3d runner
  (`chaos-weekly.yaml`, #2411).
- Regressions are reported as issues, with no label that ties them to the
  version they appeared in.

The release body states what changed. Since #1557 it opens with Breaking
changes and Action required; it still does not say how an operator gets back
if the upgrade goes wrong, which is the first question before a production
upgrade.

## Decision

1. **The weekly train stays.** Every patch is still cut, tagged and published
   as today (ADR 0033, ADR 0071, ADR 0102). Nothing about its content changes.
2. **A patch becomes stable when all of these hold:**
   - it has been published for at least 7 days;
   - the workflows of the tag and of the rc it was promoted from are green,
     including the soak smoke that runs on every rc tag;
   - the first weekly chaos run (`chaos-weekly.yaml`) on a `main` commit that
     contains the tag passed;
   - no open issue labeled `regression` names it (the label is new; an issue
     gets it when a behavior that worked in an earlier GA broke, and names the
     first version it broke in).
   The 48 hour soak (`test/soak`) is not part of the bar yet: it runs on the
   maintainer's hardware, and requiring it every week would make one machine
   the gate. Until a runner can run it unattended it is optional evidence:
   when it has run on the tag, the pull request that marks the patch links its
   verdict file, and a failed soak blocks the mark. Once that runner exists,
   a passing 48 hour soak on the tag joins the bar (phase 2), by a change to
   this ADR.
   A later patch of the same minor that meets the bar replaces it. A patch
   found to carry a regression after it was marked stable loses the mark, and
   the previous stable patch is named again until a fixed one qualifies.
3. **One file records the channel.** `.github/stable.txt` on `main` lists the
   stable patch of each supported minor, one `X.Y vX.Y.Z` line each, changed
   only by pull request with the evidence above linked in its body. Tags stay
   immutable (ADR 0033); the mark is the file, not a moving tag.
4. **The defaults point at stable.**
   - `install.sh` gains `DEXAFLOW_CHANNEL=stable|latest`, default `stable`,
     which reads `.github/stable.txt` from `main`; `DEXAFLOW_VERSION` still
     pins an exact release.
   - The chart README, the quickstart and the production profile name the
     stable patch and say how to follow it.
   - The GitHub "Latest" mark stays on the newest patch: it is what GitHub
     shows on the repository page, and moving it backward would hide new
     patches from people who want them.
5. **Every release body states its rollback class**, in the opening #1557
   added, next to Action required:
   - **Binary swap:** no migration; rolling back is installing the previous
     version.
   - **Schema step:** migrations with down files that lose nothing; rolling
     back is `helm rollback` after running the down migrations to the
     previous schema, as `operate/upgrades/version-notes.md` describes for that version
     (Lite has no down command and restores its snapshot instead).
   - **Restore:** a migration the previous version cannot run on, or one whose
     down loses data; rolling back is restoring the pre-upgrade backup
     (`operate/backup-restore.md`).
   The class is the most severe of the release's changes. A new changelog kind
   is not needed: the release notes script reads the class from the `Upgrade`
   entries, and a release with no `Upgrade` entry and no new migration is a
   binary swap. It also gains a **Known issues** section, from the open
   `regression` issues that name the version.
6. **The rc and release checks do not change.** Stable is a statement made
   after a release, from evidence gathered after it; it never blocks a cut.

## Alternatives

- **Fix-only patches, features in minors.** A patch would carry only fixes,
  and features would wait for a minor every few weeks. It is the usual model
  and the one ADR 0068 replaced: in the 0.5 line almost every patch carried a
  feature someone was waiting for, and splitting them would mean either slower
  features or a second branch to pick into, the cost ADR 0102 removed. It
  makes every patch safer, but it does not tell an operator which one has been
  run for a week.
- **No change until 1.0.** Production users take the newest patch and read
  its notes. Cheapest now, but it leaves every production operator to judge
  each patch alone, without a signal from the project, for the months until
  1.0.
- **A moving `stable` git tag or a `stable` image tag.** Simple to consume,
  but it breaks tag immutability (ADR 0033) and the signed provenance of an
  image tag. The file keeps every artifact immutable and points at one.

## Consequences

- Production users get a default that has run for at least a week, and the
  weekly train keeps its pace for everyone else.
- The weekly chaos run and the rc soak smoke become release evidence; both
  already run on GitHub runners, so phase 1 adds no work on the maintainer's
  hardware. The 48 hour soak stays optional until a self-hosted runner can run
  it every week; that runner is the follow-up that starts phase 2.
- The `regression` label needs triage discipline: a report has to name the
  version it first appeared in, or the mark cannot be judged.
- A stable patch can be up to two or three weeks behind the newest one, and a
  security fix in a newer patch is the exception: a `Security` entry fixing a
  vulnerability rated Medium or higher makes the stable mark move to that patch
  once its rc checks pass, without the 7 days.

## Open questions

- Who marks a patch stable. Phase 1: the maintainer approves a pull request
  that changes `.github/stable.txt`, which any contributor can open once the
  evidence is in. A scheduled workflow that opens it is a later step.
- How many minors keep a stable line once 0.6 ships: only the newest, or the
  newest two while users move.
