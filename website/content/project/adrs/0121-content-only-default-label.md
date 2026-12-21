---
title: "ADR 0121: the default DAG version label names the content only, and a revert makes the older version current again"
linkTitle: "0121 · Content-only default label"
weight: 1210
description: "ADR 0121: the default --dag-version is c- and a hash of what the DAG is built from, with no git describe in it. Content equal to an older registered version is a revert when the current version is the newest and the checkout contains the clean commit of every version above the older one: deploy and sync make that version current again with nothing built, once its image is known to be in the registry. Any other older content, a rollback in effect included, is refused, as before."
---

**Status:** Accepted (2026-12-21)
**Date:** 2026-12-21
**Relates:** ADR 0041 (the pipelineless deploy), ADR 0073 (daemonless builds and the skip path), ADR 0076 (reusing an image by content label), ADR 0077 (the dependency image and the code layer), ADR 0082 (the warm pool follows the current version), ADR 0112 (dbt artifacts stored with the DAG version)

## Context

The default `--dag-version` was `<git describe>-<hash>`: `git describe --tags
--always` of the project directory, then a hash of what the DAG is built from.
The hash already changes exactly when the DAG's inputs change. The prefix
changed on every commit of the repository, so:

- every commit gave every DAG of a monorepo a new label. A `deploy --all` or a
  `sync` after a commit that touched one DAG rebuilt the code layer
  (ADR 0077) and registered a new version of every DAG, each one moving the
  warm pool (ADR 0082) and the dbt artifacts key (ADR 0112) for nothing;
- the same content got different labels in different clones. A shallow CI
  clone with no tags describes as a short sha, a laptop as `v1.2.3-4-gabc`, so
  `status` and `sync` read as drift wherever they ran from another clone than
  the deploy job;
- a `git revert` was a new commit, so it got a new label and a new version
  whose content equals an older one.

## Decision

1. **The default label is `c-<hash>`**, 16 hex digits of the content hash, and
   depends on nothing git says. The hash covers what it covered before: the
   resolved `dexaflow.yaml`, the CLI version and the files the image copies.
   The commit a version was built from stays in its `build_info` (#1702).
2. **A revert makes the older version current again.** When the default label
   is a registered version that is not current (the target), the deploy reads
   the versions the server lists. It is a revert only when all of these hold:
   - the target is numbered below the current version, and the current
     version is the newest registered one. Otherwise the current version was
     made current by a rollback (`dexaflow rollback`, or `sync --rollback`),
     and a deploy does not undo it: `dexaflow rollback <dag> --to <label>`
     chooses;
   - no version numbered above the target was built from a checkout with
     uncommitted changes (`build_info.dirty`): its commit does not say what
     it holds;
   - the commit every version above the target recorded, the current one
     included, is `HEAD` of the project directory or an ancestor of it
     (`git merge-base --is-ancestor <commit> HEAD`). A version built on
     another branch is not something this checkout went back from.

   Then this checkout is newer than what runs and its content went back: a
   revert. The deploy makes the older version current through the same call as
   `dexaflow rollback`, with nothing built, pushed or registered, then applies
   `--paused`, `--active` and `--trigger` as for content that is already
   current. `--plan` shows it as a `current` step. Right before the switch,
   the deploy reads the current version again and stops when it changed.
3. **Anything else stays refused**, with the reason: a rollback is in effect,
   a version above the target was built dirty, the checkout does not contain
   a commit (it may be older than what runs), it is a shallow clone that lacks
   the commit or the history to it (fetch the history), the project is not in git or git is
   missing, or the current version recorded no commit. The message keeps the
   `dexaflow rollback --to` and `--dag-version` ways out. `--force` skips the
   check, and `deploy --watch` follows the same rule.
4. **The older version's image must still be in the registry.** Before
   switching, the deploy resolves the digest the older version pins. If the
   registry answers that it no longer has it (404, `MANIFEST_UNKNOWN`,
   `NAME_UNKNOWN`), the revert is refused and names `--dag-version`. If the
   registry cannot be read (credentials, network), the revert is refused too,
   and the message says to check `dexaflow registry login` and retry.
5. **`sync` and `status` decide with the same function.** `status` shows a
   revert as drift that a deploy makes current again; `sync` applies it
   without `--rollback` (action `rollback`, reason `revert`), with the same
   image check and the same read of the current version before the switch.
   `status` and the `sync` dry run do not read the registry, so they say the
   revert happens if the image is still there. A DAG that is truly behind,
   or current by a rollback, still needs `--rollback`.
6. **The build info records a dirty checkout.** The deploy runs
   `git status --porcelain` on the project directory (the `dag.json` it
   compiles there, Python bytecode and virtual environments aside) and sends `build_dirty=true` when anything is
   uncommitted or untracked. The server keeps it as `build_info.dirty`.

## Alternatives considered

- **Keep `git describe` and only skip the build when the hash part matches.**
  The version still moves on every commit, so the warm pool and the dbt
  artifacts still churn, and clones still disagree on the label.
- **Treat any older content as a revert.** An old checkout (a stale laptop, a
  CI job of an older commit that finished last) would then silently roll the
  DAG back. The ancestor test is what tells the two apart.
- **Register the reverted content as a new version.** The label is taken by
  the older version with the same content, so the server refuses it (409); a
  label that differs only to be unique brings back the problem of point 1.

## Consequences

Each risk the change brings, and how it is handled:

1. **An old checkout could roll back what runs.** The ancestor test refuses
   it: only a checkout that contains the commit of every version above the
   target is a revert.
2. **A deploy or sync could undo a rollback.** After deploy v1, deploy v2,
   rollback to v1, a pipeline that redeploys v2's commit has content equal
   to v2, an older registered version by the server's answer, in a checkout
   that contains v1's commit. The number rule refuses it: v2 is above the
   current v1, so v1 is current by a rollback. The same holds when a rollback
   left a newer version above the current one.
3. **A dirty build would make a clean rerun look like a revert.** A version
   built with uncommitted changes records a commit that does not hold its
   content. The dirty flag refuses a revert past it. Versions registered
   before this flag existed carry none and count as clean.
4. **Two pipelines can race.** Another deploy or rollback can switch the
   version between the check and the switch. The deploy and sync read the
   current version again right before the switch and stop when it changed.
   That leaves a window of one request; the full fix is a switch that names
   the version it expects to replace, tracked in #2816.
5. **`sync` would stop on reverts.** It applies them, as deploy does, and
   keeps `--rollback` for what is truly behind.
6. **A version whose image the registry's garbage collection removed** would
   start runs that cannot pull. The digest check refuses the revert and names
   `--dag-version`; a registry that cannot be read is named as such, not as
   a missing image.
7. **Unpinned dependencies are no longer refreshed by unrelated commits.** A
   commit used to rebuild every image, which picked up a new upstream release
   of a dependency written without a version. Now only a content change
   rebuilds. Pin dependencies, or pass `--rebuild` or a new `--dag-version`.
8. **The tag is predictable for longer.** It no longer moves with each commit,
   so the window in which someone who can push could plant an image under the
   next tag is longer. The mitigation is the one of ADR 0076: limit push
   access to the deploy identity and turn on tag immutability.
9. **The label no longer says which commit it came from.** The commit stays in
   the version's `build_info`, and the deploy prints it when it makes a
   version current again; `tag_strategy: git_sha` or `git_tag` tags images by
   commit or tag for those who want it in the tag.
10. **After the upgrade, every DAG gets a new label once**: one code layer push
   and one new version per DAG, and `status` and `sync` show drift once. The
   version notes of 0.6.3 say so.
