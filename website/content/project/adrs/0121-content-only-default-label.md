---
title: "ADR 0121: the default DAG version label names the content only, and a revert makes the older version current again"
linkTitle: "0121 · Content-only default label"
weight: 1210
description: "ADR 0121: the default --dag-version is c- and a hash of what the DAG is built from, with no git describe in it. Content equal to an older registered version is a revert when the checkout contains the commit the current version was built from: deploy and sync make that version current again with nothing built, once its image is known to be in the registry. Any other older content is refused, as before."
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
   is a registered version that is not current, the deploy reads the commit
   the current version recorded. If it is `HEAD` of the project directory or
   an ancestor of it (`git merge-base --is-ancestor <commit> HEAD`), this
   checkout is newer than what runs and its content went back: a revert. The
   deploy makes the older version current through the same call as
   `dexaflow rollback`, with nothing built, pushed or registered, then applies
   `--paused`, `--active` and `--trigger` as for content that is already
   current. `--plan` shows it as a `make current` step.
3. **Anything else stays refused**, with the reason: the checkout does not
   contain the commit (it may be older than what runs), it is a shallow clone
   that lacks it (fetch the history), the project is not in git or git is
   missing, or the current version recorded no commit. The message keeps the
   `dexaflow rollback --to` and `--dag-version` ways out. `--force` skips the
   check, and `deploy --watch` follows the same rule.
4. **The older version's image must still be in the registry.** Before
   switching, the deploy resolves the digest the older version pins. If the
   registry no longer has it, the revert is refused and names `--dag-version`.
5. **`sync` and `status` decide with the same function.** `status` shows a
   revert as drift that a deploy makes current again; `sync` applies it
   without `--rollback` (action `rollback`, reason `revert`), with the same
   image check. A DAG that is truly behind still needs `--rollback`.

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
   it: only a checkout that contains the current version's commit is a
   revert.
2. **`sync` would stop on reverts.** It applies them, as deploy does, and
   keeps `--rollback` for what is truly behind.
3. **A version whose image the registry's garbage collection removed** would
   start runs that cannot pull. The digest check refuses the revert and names
   `--dag-version`.
4. **Unpinned dependencies are no longer refreshed by unrelated commits.** A
   commit used to rebuild every image, which picked up a new upstream release
   of a dependency written without a version. Now only a content change
   rebuilds. Pin dependencies, or pass `--rebuild` or a new `--dag-version`.
5. **The tag is predictable for longer.** It no longer moves with each commit,
   so the window in which someone who can push could plant an image under the
   next tag is longer. The mitigation is the one of ADR 0076: limit push
   access to the deploy identity and turn on tag immutability.
6. **The label no longer says which commit it came from.** The commit stays in
   the version's `build_info`, and the deploy prints it when it makes a
   version current again; `tag_strategy: git_sha` or `git_tag` tags images by
   commit or tag for those who want it in the tag.
7. **After the upgrade, every DAG gets a new label once**: one code layer push
   and one new version per DAG, and `status` and `sync` show drift once. The
   version notes of 0.6.3 say so.
