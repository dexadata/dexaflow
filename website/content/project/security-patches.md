---
title: Security patch fast path
weight: 45
description: "The short path a security fix takes from a private advisory to a published patch on a supported line, and what it skips."
---

A security fix does not wait for the next planned release. This page is the
short version of the path it takes; [RELEASING.md](https://github.com/dexadata/dexaflow/blob/main/RELEASING.md)
has every detail of a cut, and [SECURITY.md](https://github.com/dexadata/dexaflow/blob/main/SECURITY.md)
has the response times by severity.

## The path

1. **Private advisory.** The report becomes a draft GitHub Security Advisory.
   The fix and its regression test are written in the advisory's private
   fork, never on a public branch or in a public issue.
2. **Neutral tracking.** The release milestone gets an item that names no
   vulnerability, so the plan is visible without the details.
3. **Merge to `main`.** The fix merges to `main` like any other change, with
   its changelog fragment of kind `Security`, which says what to upgrade to,
   not how to exploit it.
4. **Pick to the supported lines.** For each supported line that has a
   `release-1.Y` branch, a `[release-1.Y]` pull request carries the fix with
   `git cherry-pick -x`. `scripts/release-gap.sh` confirms the pick is there.
   Lines without a branch get the fix with the next patch cut from `main`.
5. **Cut the patch.** A patch without a new migration is cut straight to GA
   from the green branch with `scripts/cut-release.sh`; one with a migration
   gets an rc first and the upgrade and rollback check on it.
6. **Publish.** Once the patch is out: publish the advisory, request the CVE
   when one applies, and link both from the release notes.

## What it keeps and what it skips

The patch keeps every check that is cheap and asks a security question: the
required checks green on the commit, `make vuln`, the image scan, the docs
gap, and the changelog. It skips what a planned minor carries: no soak, no
cluster run, no chaos workflow and no review lines in a tracking issue.

Only active exploitation changes the order: then the advisory may be
published before the patch, with the mitigation, as SECURITY.md describes.
