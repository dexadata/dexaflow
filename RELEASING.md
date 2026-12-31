# Releasing Dexaflow

Cutting a release is one command: `scripts/cut-release.sh <version>`. The script
owns the mechanical flow so it is not re-derived (and re-broken) by hand each time
(#879). You own the *decisions*: whether to cut, the version, and rc-vs-GA.

From a Mac, the cut is always this command, and only the version changes:

```bash
git -C ~/dev/dexaflow fetch -q origin main && git -C ~/dev/dexaflow show origin/main:scripts/release-from-mac.sh > /tmp/release-from-mac.sh && sh /tmp/release-from-mac.sh vX.Y.Z-rc.N
```

[`scripts/release-from-mac.sh`](scripts/release-from-mac.sh) sets up the
Homebrew tools, stops early when git or gh cannot reach GitHub, removes what an
earlier attempt left behind, cuts from a fresh worktree, and runs
`cut-release.sh --rehearse` (every preflight check, the prepare commit and every
gate, nothing pushed) before the real cut. It resumes a cut whose prepare pull
request already merged, and afterwards removes the cloud-session footer from
issue and pull request bodies. Nobody assembles a cut command by hand: each
hand-built command for v0.6.0-rc.1 failed in a new place.

## Branches: main is always open, release branches only when needed

Releases follow [ADR 0102](https://dexaflow.dexadata.ai/project/adrs/0102-patches-from-main-until-main-diverges/),
which amends [ADR 0062](https://dexaflow.dexadata.ai/project/adrs/0062-release-branches-and-open-main/):

- **`main` never freezes.** Every change merges to `main` first, including a
  fix meant for a patch release.
- **Releases are cut from `main` by default.** `X.Y.0`, its candidates and
  every later patch of the minor (`X.Y.Z-rc.N`, `X.Y.Z`) are prepared, merged
  and tagged on `main`, as long as everything on `main` may ship in the next
  patch of that minor under the safety bar of
  [ADR 0068](https://dexaflow.dexadata.ai/project/adrs/0068-patch-content-gated-by-safety/).
  `scripts/release-base.sh <version>` prints the branch a version is cut
  from, and the cut, the release gap and the docs gap all ask it.
- **A release branch opens only when `main` diverges.** The first change that
  may not ship in the minor's next patch (a feature of the next minor that is
  not ready, a breaking change) opens one: create `release-X.Y` from the
  minor's newest GA tag, and add the line `X.Y release-X.Y` to
  `.github/patch-branches.txt` in the pull request that brings that change.

      git push origin vX.Y.Z^{commit}:refs/heads/release-X.Y

  From then on the minor's patches are cut from `release-X.Y`, and the cut
  refuses a patch from `main` once `main`'s chart names a later minor.
- **A minor's rc.1 opens its release branch**
  ([ADR 0118](https://dexaflow.dexadata.ai/project/adrs/0118-a-minor-rc-opens-its-release-branch/),
  from the next minor on). Right after `vX.Y.0-rc.1` is published, create
  `release-X.Y` from the rc.1 tag and map it in `.github/patch-branches.txt`.
  The minor's later candidates and its GA are cut from the branch, so `main`
  takes the next release's work while the candidate is validated and the GA
  tags the commit of its last rc.

      git push origin vX.Y.0-rc.1^{commit}:refs/heads/release-X.Y

- **Fixes reach a mapped release branch only as cherry-picks.** Once the
  change is merged to `main`, it goes to `release-X.Y` with
  `git cherry-pick -x <sha>` (the `-x` records the original commit), in one
  `[release-X.Y] picks` pull request per day or per candidate rather than one
  per change. Carry each change's changelog fragment with it: patch notes are
  folded from the fragments on the release branch. Picks keep the migration
  order of `main`.
- **History:** patches v0.5.1 to v0.5.8 came from `release-0.5` under ADR
  0062. Nothing was ever held back from that branch, so from v0.5.9 on the
  0.5 patches come from `main` again and `release-0.5` takes no more picks.
- **Every PR to `main` names its release as a milestone** (`v0.5.1`,
  `v0.5.2`, ...). The milestone guard check fails a PR without one. A PR
  milestoned for the patch being cut needs its cherry-pick; one milestoned for
  a later release stays on `main` until then.
- **A milestone records what a release shipped, not only what was planned
  for it.** A patch cut from `main` ships everything merged before its tag,
  whatever milestone each change named. v0.5.10's GA was cut from `main` on
  2026-11-18 and carried all the work milestoned for v0.5.11, and v0.5.11-rc.1
  then had nothing left to say. So when a GA is published, every issue and
  pull request closed by a commit the GA carries moves to the GA's milestone,
  and the next milestone keeps only open work. The cut refuses a version with
  nothing to release (no fragment under `.changes/unreleased/` and an empty
  `[Unreleased]`) before it opens the prepare pull request, and the Release
  workflow composes the notes in its preflight, before any image or asset is
  built.
- **Nothing on `main` is left behind by accident** (mapped minors only; for
  a patch cut from `main` there is nothing to pick). `scripts/release-gap.sh
  X.Y.Z` lists every commit on `main` since `vX.Y.0` that `release-X.Y` does
  not carry, ignoring PRs milestoned for a later release and the lines of
  `.github/release-skip.txt` on the release branch (`#N reason` or
  `<sha> reason`, for what will never ship in this minor, such as an ADR).
  The cut runs it and refuses a patch while the list is not empty. The
  commits the cut itself lands on `main` (release prep, docs promotion) never
  count; a Dependabot bump has no milestone, so it shows in the list until it
  is cherry-picked or skipped. Between cuts the `Release gap watch` workflow
  runs the same check after every push to `main` and once a day, and keeps an
  issue titled `Release gap: release-X.Y` open while the list is not empty,
  with how long ago each commit merged and its open pick pull request.
- **Nothing user-facing ships undocumented.** `scripts/docs-gap.sh X.Y.Z`
  lists every commit the release ships since the previous GA (on
  the branch `scripts/release-base.sh` names for the version) that changes user-facing
  surface without editing `website/content/`: a chart value, the authoring
  schema, a CLI command, a server setting (`internal/config`), a migration,
  the OpenAPI document, or a changelog fragment of kind Added, Changed,
  Deprecated or Removed. Such a commit passes when its PR (or, for a
  cherry-pick, the original PR on `main`) carries the `skip-docs` label and a
  `Skip-docs: <reason>` line in its description, or when
  `.github/docs-skip.txt` on the branch being cut lists it (`#N reason` or
  `<sha> reason`, for example `#1352 documented in #1477`). The cut runs it
  for every rc and GA and refuses while the list is not empty. The docs guard
  applies the same rule to each PR when it is opened, so the list is normally
  empty; it catches what the per-PR check could not, such as a skip with no
  reason or a docs PR that was promised and never merged. The Docs gap
  workflow (`docs-gap.yaml`, #1938) runs it before the cut too, on every push
  to `release-X.Y` (for the next patch) and on every rc tag, together with
  `check-stale-versions.sh --candidate` for the same version, and fails with
  the list in its job summary. Its run on the candidate's commit is the
  evidence of the Docs line in the release's tracking issue. A `Skip-docs:`
  line added to a pull request afterwards needs a re-run of that job, or
  `gh workflow run docs-gap.yaml --ref <branch> -f version=X.Y.Z`.
- **The compatibility data is read before each minor.** Supported versions
  live in one file, [`website/data/compatibility.yaml`](website/data/compatibility.yaml),
  which [`reference/compatibility.md`](website/content/reference/compatibility.md)
  renders (#2580); the root `README.md`, the chart README and the guides link
  to that page instead of repeating a version. Before cutting `vX.Y.0-rc.1`,
  read every row against the CI jobs it links and against the upstream
  end-of-life dates of each platform (Kubernetes, PostgreSQL, Redis, Python),
  and add the new release line (#1566); that file is the only edit those facts
  need. Then check the few pages that still name a version in a command or an
  example: `get-started/installation.md` (prerequisites, platforms, Python)
  and the Lite managed Postgres distributions. A contradiction is fixed in the
  prepare work of that rc, not left for the GA.
- **Only the newest release branch takes patches.** The previous one takes
  security fixes for 8 weeks after the next minor's `X.Y.0` final ships, and
  nothing after that. The
  [versioning and support](https://dexaflow.dexadata.ai/project/versioning/)
  policy is the public promise; keep the two in step.

`release-X.Y` is a different name from the short-lived `release/<tag>` prepare
branches the script opens, so the two never collide. Nothing ever merges a
release branch back into `main`.

CI, the changelog and docs guards and the security scans run on pull requests
to `release-*` as they do on `main`, and CI and the security scans also run on
pushes to `release-*`, so the merge commit a patch is tagged from has a run to
gate on.

## The engine-next integration branch (until 1.0.0)

From the 0.6.5 rc.1 to the 1.0.0 GA, experimental Dexa Engine work merges
to `engine-next`, not to `main`
([ADR 0133](https://dexaflow.dexadata.ai/project/adrs/0133-the-1.0-contract-and-the-road-to-it/), point 6.1):

- Open engine pull requests against `engine-next`. They get the same review
  and the same `ci.yaml` and Engine checks as a pull request to `main`.
- Merge `main` into `engine-next` at least once a week (`git merge
  origin/main`, never a rebase, since the branch is shared), push, and
  dispatch a full run: `gh workflow run ci.yaml --ref engine-next`. Resolve a
  conflict on `engine-next` the same week.
- Nothing goes from `engine-next` to `main`, a release branch or a tag before
  the 1.0.0 GA. Preview images for measurement or demos are built from it by
  hand and are not releases.
- After the GA, one pull request from `engine-next` to `main` opens 1.1, with
  the full regression and the upgrade test from 1.0.

## The v1-next integration branch (until the 0.7.0 GA)

While `main` finishes the 0.7.0, the fixes the Airflow conformance suite asks
for in the 1.0.0 milestone (`test/conformance/known-gaps.toml`, issues #3108
to #3112) merge to `v1-next`, not to `main`. They change behavior users see
(retries, run state after a mark, the task context, API fields), so they wait
for the minor that may carry them:

- Open those pull requests against `v1-next`, with the 1.0.0 milestone and a
  changelog fragment, as for `main`. They get the `ci.yaml` checks, the
  changelog, docs and API compatibility guards and the Dexaflow side of the
  conformance workflow, and each one deletes the `known-gaps.toml` entry of
  the gap it closes.
- Every merge waits for a review of its final head by someone other than its
  author, as on `main`. A push after the review needs a new one.
- Merge `main` into `v1-next` at least once a week (`git merge origin/main`,
  never a rebase, since the branch is shared), push, and dispatch a full run
  and the conformance suite, which runs nightly only on `main`:
  `gh workflow run ci.yaml --ref v1-next` and
  `gh workflow run airflow-conformance.yaml --ref v1-next`.
- After the 0.7.0 GA, one reviewed pull request from `v1-next` to `main`
  brings the fixes, before the 1.0.0 rc.1, and the branch is deleted.

## How the changelog flows

`CHANGELOG.md` is assembled, not edited. Each pull request records its change
as one fragment file, the cut folds the fragments into the file, and after a
patch the result is brought back to `main`. The contributor side (how to write
a fragment, what not to edit) is in
[Record a change](https://dexaflow.dexadata.ai/contribute/recipes/record-a-change/);
this section is the whole lifecycle.

1. **A pull request to `main` writes a fragment.** `make changelog` (changie)
   writes `.changes/unreleased/<timestamp>-<slug>.yaml` with a `kind` (one of
   the kinds in `.changie.yaml`) and a `body`. A pull request with no
   user-facing change carries the `skip-changelog` label instead.
2. **For a mapped minor, a cherry-pick carries it to `release-X.Y`.** `git cherry-pick -x` copies
   the fragment with the same file name and the same text. Keep both: the sync
   in step 5 matches the fragment on `main` to what shipped by that name, and
   by its text.
3. **The cut folds the fragments, on the branch it cuts from.**
   `scripts/changelog-fold.sh` renders every pending fragment into
   `## [Unreleased]` and deletes the files, in the prepare commit. An rc stops
   there; its entries wait in `[Unreleased]` for the GA.
4. **A GA dates the section.** `[Unreleased]` becomes `## [X.Y.Z] - <date>`
   and a fresh, empty `[Unreleased]` opens above it.
5. **A patch GA from a release branch syncs back to `main`.** For `X.Y.Z`
   with `Z > 0` cut from `release-X.Y`, steps 3 and 4 happened there, so `main` still has every fragment the patch
   shipped and no `[X.Y.Z]` section. Right after pushing the tag, the cut runs
   `scripts/changelog-sync.sh X.Y.Z --pr`, which opens
   `changelog: sync vX.Y.Z to main` from a branch `changelog/sync-vX.Y.Z`:
   the dated sections of the minor's patches that `main` lacks, copied
   verbatim from the tag in version order, and the deletion of the fragments
   the release consumed. The cut does not wait for it, and its failure never
   fails the cut; merge it once it is green. It depends only on the tag, not
   on the release workflows reaching PUBLISHED: the changelog is true once
   the tag exists. The milestone guard exempts the branch, and
   `release-gap.sh` and `docs-gap.sh` treat its commit as release mechanics.
   When the tag's Release workflow completes green, the Docs promote
   workflow's `changelog-sync` job runs the same command unless the sync pull
   request is already open, so a patch tagged without the cut, as v0.5.4 was,
   gets its pull request too (#1937). Its commit is signed off by
   `github-actions[bot]`, and with the `DOCS_PROMOTE_TOKEN` secret its checks
   start on their own (see [Publishing the docs root](#publishing-the-docs-root-ga)).
6. **`X.Y.0`, and every patch cut from `main`, fold on `main`.** Steps 3 and
   4 happen on `main` itself, so there is nothing to sync. This is the cut that would publish an unsynced
   patch's fragments a second time, which is why it checks first (below).
7. **An old series moves out of the file.** The sections of the 0.1 to 0.4
   series live in `docs/changelog/X.Y.md`, one file per series, linked from
   the top of `CHANGELOG.md` (#2986). They are released history: nothing
   folds into them, and `changelog-sync.sh --check-all` skips a minor that
   has such a file instead of asking its sections back into `CHANGELOG.md`.

```
 main             release-X.Y
  |  PR + fragment   |
  |---cherry-pick -x-->  same fragment, same file name
  |                  |
  |                  |  cut X.Y.Z (Z > 0): fold, delete fragments, date [X.Y.Z]
  |                  o  tag vX.Y.Z
  |<--sync PR--------'  changelog: sync vX.Y.Z to main
  |   + [X.Y.Z] section, - consumed fragments
  |
  o  cut X.Y+1.0 on main: fold (only what never shipped), date, tag
```

What checks it, and when:

| Check | What it checks | When it runs |
|---|---|---|
| `check-changelog-entry.sh` (CHANGELOG guard) | The pull request adds a fragment or edits `[Unreleased]`, or carries `skip-changelog` | Every pull request to `main` and `release-*` |
| `check-changelog-structure.sh` (CHANGELOG structure) | One `[Unreleased]`, first; every other heading `## [X.Y.Z] - YYYY-MM-DD`, strictly descending; only declared kinds, once each, in order, none empty (from 0.4.7 on); every GA tag of a minor the file records has its section, except the newest tag of each minor while its sync pull request is open; every fragment parses, has a declared `kind` and a non-empty `body`, and is not already an entry of a dated section | Pull requests to `main` and `release-*` that touch the changelog, the fragments or these scripts; and every cut, as one of the `check-*.sh` gates |
| `changelog-sync.sh --check-all` | `main` carries the changelog of the newest patch of every minor: no missing section, no fragment the release consumed | Preflight of every cut. A minor cut (from `main`) refuses; a patch cut warns, because its own sync repairs the earlier ones. Also daily on `main`, and on pushes to `main` that change `CHANGELOG.md` (the Changelog sync workflow, `changelog-sync-check.yaml`): it fails while a patch lacks its sync and no sync pull request is open, and reports an open one as a notice |
| `changelog-fold.sh` | The fold drops no line of the file | Every cut |

### When the changelog drifts

- **The sync pull request failed to open, or was closed unmerged.** Nothing
  about the release is affected. From any checkout:
  `scripts/changelog-sync.sh X.Y.Z --pr --fetch`. It works from the tag in a
  scratch worktree of `origin/main`, never switches your checkout, and
  re-running it updates the same branch and pull request. Or run the Docs
  promote workflow with the tag (`gh workflow run docs-promote.yaml -f
  tag=vX.Y.Z`), which opens it when none is open. The Changelog sync workflow
  fails every day until one is.
- **A patch was synced late or never.** Syncing the newest patch of the minor
  also inserts every earlier section the minor is missing, so
  `scripts/changelog-sync.sh <newest X.Y.Z> --pr --fetch` repairs them all.
  `scripts/changelog-sync.sh --check-all --fetch` says which minor is behind.
- **CHANGELOG structure is red on a pull request.** It names the rule and the
  line. "vX.Y.Z is tagged but has no section" is a missed sync (above).
  "already an entry of a dated section" is a fragment that shipped: delete it
  in the same pull request. A malformed heading or a fragment that does not
  parse is fixed in the pull request that is red.
- **A fragment was renamed on one side.** The sync still removes it when its
  text matches a released entry, and says it matched by content. When a
  fragment of the consumed name is on `main` with different text (edited after
  the pick), the sync keeps it, reports it, and exits 1: decide by hand whether
  it is the shipped entry (delete it) or a new one (keep it, give it a new
  name).
- **Preview without changing anything:** `scripts/changelog-sync.sh X.Y.Z
  --check --fetch` prints what a sync would insert and delete.
  `scripts/changelog-sync.sh X.Y.Z` (no flag) applies the sync to the
  checkout you are in, for a pull request you open yourself.

## Release notes

`scripts/release-notes.sh` composes the GitHub Release body from the
version's section of `CHANGELOG.md`. It opens with what an operator reads
before upgrading (#1557, #2671), then the per kind lists:

1. **Highlights**, from the `Highlights` entries: three to five lines on what
   the release is for. The person preparing the release writes them, as one
   fragment of kind `Highlights` (`make changelog`) merged to the branch being
   cut before the GA cut, and before the rc cut when the rc should carry them.
   A release without a `Highlights` entry has no Highlights section.
2. **Breaking changes**, from the `Breaking` entries, or "None.".
3. **Action required**, from the `Upgrade` entries (a migration and its
   expected duration, a new required setting, a removed flag, each linking
   its section of `operate/upgrades/version-notes.md`), or "None.", followed by a link to
   the upgrades guide.

4. **Rollback**, how to undo the upgrade (#2671), the most severe class of
   the release's changes since the previous GA:
   - **Binary swap**: no new migration; rolling back is installing the
     previous version.
   - **Schema step**: every new migration's down loses nothing; rolling back
     is running the down migrations to the previous schema, then
     `helm rollback` (Lite restores its snapshot instead).
   - **Restore**: a migration the previous version cannot run on, or a down
     that loses data; rolling back is restoring the pre-upgrade backup.

   Each down file from migration 064 on declares its class with a line
   `-- rollback: lossless` or `-- rollback: restore`
   (`migrations/rollback_marker_test.go` requires it), and a down without one
   counts as restore. Every `Upgrade` entry ends with a line
   `Rollback: binary swap`, `Rollback: schema step` or `Rollback: restore`
   saying what undoing that change takes; an entry without one counts as
   restore. When the script cannot tell (no previous GA in the checkout), it
   says Restore, never something milder, and prints a `::warning::`. Before
   the tag exists, the class is computed from `HEAD`, so the rehearsal below
   shows it.
5. **Known issues**, the issues labeled `regression` that are open when the
   release is built, or "None known.". Add the label when behavior that
   worked in an earlier GA broke, and name the first version it broke in;
   close it, or remove the label, once no supported version carries it.
   Titles are printed as plain text. When the lookup fails, the section links
   the label search instead of saying "None known.".
   `RELEASE_NOTES_REGRESSIONS` (one `number<TAB>title` per line, or `none`)
   stands in for the lookup in a rehearsal.
6. **Ships with** (#2836): the embedded Airflow UI bundle
   (`AIRFLOW_UI_VERSION` in the Makefile), the Task SDK and the Airflow core it
   requires (`AIRFLOW_TASK_SDK_VERSION`, and `AIRFLOW_VERSION` once
   `runtime/Dockerfile` declares one), and the Python lines of the runtime
   images and of the data variant (`release.yaml`), each version linking its
   Airflow release notes or PyPI page. A pin it cannot read fails the notes.
   A GA also needs its row in `website/data/releases.yaml`, the table on the
   compatibility page: the GA prepare commit writes it
   (`scripts/release-notes.sh --add-ships-row vX.Y.Z`), and the notes of a GA
   without its row fail.

An entry is printed once: the three changelog kinds above are not repeated in
the lists that follow. Run `scripts/release-notes.sh vX.Y.Z` on the prepared branch to
read the body before the tag.

## The flow the script runs

1. **Preflight**: required tools (bash 4 or newer, GNU sed and GNU date on
   `PATH`, so on macOS put Homebrew's bash, `gnu-sed` and `coreutils` gnubin
   ahead of `/bin`), clean tree, version validated, rc-vs-GA
   detected from the `-rc.N` suffix, and the base branch picked from the
   version by `scripts/release-base.sh`: `main`, or `release-X.Y` for a patch
   of a minor mapped in `.github/patch-branches.txt` (it must exist on
   `origin`). A patch from `main` refuses once `main`'s chart names a later
   minor. Being checked out on another branch
   only warns; the cut builds on `origin/<base>` either way. It also runs
   `scripts/changelog-sync.sh --check-all`: a cut from `main` refuses while
   `main` lacks the changelog of a patch already released, and a patch cut
   warns. Last, the base's tip must pass every check the base requires
   (`scripts/release-ci-gate.sh`, see
   [Red CI blocks a release](#red-ci-blocks-a-release)); running checks are
   waited for, and a red one stops the cut before anything is prepared.
   For a **GA**, `scripts/release-data-image-scan.sh` then scans the
   published data image of the rc being promoted (its newest rc, else the
   newest rc of any version, refused unless its `runtime/`, `go.mod`, `go.sum`
   and `GO_VERSION` equal the tip's), both platforms, with a fresh advisory
   database and the tip's `.trivyignore.yaml`, under the GA rule of
   [ADR 0108](https://dexaflow.dexadata.ai/project/adrs/0108-findings-new-between-rc-and-ga/):
   a fixable CRITICAL stops the cut before anything is prepared, a fixable
   HIGH is listed and the cut goes on (the Release workflow opens the
   `vX.Y.Z: HIGH findings new since its rc` issue for it). A dry run reports
   the result. The cut scans again right before the tag, with the same rule.
2. **Prepare**: a `release/<tag>` branch off the base. Bump
   `helm/dexaflow/Chart.yaml` `version`+`appVersion` in lockstep (ADR 0028), regenerate the chart README with
   `helm-docs`, fold the pending changelog fragments into `[Unreleased]`, and
   for a **GA** move `CHANGELOG [Unreleased]` to `[X.Y.Z] - <date>`
   with a fresh empty `[Unreleased]` (an **rc** keeps `[Unreleased]`). See
   [How the changelog flows](#how-the-changelog-flows). Run every
   `scripts/check-*.sh` gate against the tag; the set must equal
   `.github/ci/gates.txt`, and the cut names any gate that is missing or
   unexpected. One of them,
   `check-changelog-entry.sh`, is a pull-request gate with no question to ask
   when there is no pull request, so it reports `gate SKIP`; the cut log
   distinguishes SKIP from PASS to keep the count honest. Another,
   `check-stale-versions.sh`, runs as `--candidate <tag>`: it judges the pages
   against the release being cut, because `versions.json` still names the GA
   that release replaces (on `release-X.Y`, an older one still), and v0.5.4
   was tagged with pages that pinned 0.5.3 (#1934).
3. **PR → wait green → merge**: opens the prepare PR against the base and waits
   for CI, re-running **only known-transient flakes** (registry rate-limits, Go
   module-proxy resets, the shallow-fetch merge-base gate, the cold-start
   `/readyz` timeout) and never hard-failing on them; then squash-merges.
4. **Guard → tag**: verifies the Chart at the merge commit matches the version,
   waits for the base branch's CI on that commit (every run green after the
   transient reruns, unless `--allow-red=<reason>`), checks again that every
   required check passed there, then, behind an explicit
   **confirmation gate**, tags and pushes.
5. **Sync the changelog to main** (**patch GA** only): right after the tag
   push and the `.release-<tag>.log` line, opens
   `changelog: sync vX.Y.Z to main` (`scripts/changelog-sync.sh X.Y.Z --pr`)
   and moves on without waiting for it. A failure warns and prints the command
   to run by hand; it never fails the cut.
6. **Watch**: writes `.release-<tag>.log` the moment the tag is pushed, then
   follows the tag's release workflows to **PUBLISHED**, un-drafting +
   re-running if the gate retracts on a flake (#862). PUBLISHED means the
   release run is green, which includes its `promote` job (see below).
7. **Publish the docs root** (**GA** only, and only if step 6 reached
   PUBLISHED): runs `scripts/docs-promote.sh <tag> --pr`, which opens a
   `docs/promote-<tag>` PR repointing `website/scripts/ci/versions.json`, or
   finds the one the Docs promote workflow already opened, then waits for it
   green and merges it. It runs
   last on purpose: the Pages deploy checks the tag out, so it cannot ride in
   the prepare commit; and the site root must never advertise a release whose
   artifacts are red or still draft. A failure here costs the docs root and
   nothing else, since the release is already out and logged. The promotion always
   targets `main`, also for a patch tagged on `release-X.Y`, and it leaves the
   root alone when the GA being cut is older than the one the root serves. See
   below.

## What becomes public, and when

A tag stages, the gate verifies, and one job promotes
([ADR 0071](https://dexaflow.dexadata.ai/project/adrs/0071-stage-verify-promote-releases/)).
Everything `release.yaml` pushes before its `gate` job is immutable and
versioned; only the `promote` job, which needs a green gate, moves a pointer
that people follow without naming a version.

| What | Who follows it | Moved by | rc | GA, newest minor | GA, older minor |
|---|---|---|---|---|---|
| Binaries, `dexaflow-server`, `dexaflow-mcp`, `dexaflow-cli`, `dexaflow-migrate` at `vX.Y.Z` and `X.Y.Z`, `dexaflow-runtime:py3.N-vX.Y.Z` | pinned installs, the `setup-dexaflow` action, pipelines | `release`, `migrate-image`, `runtime-image`, or `promote-images` for a GA that promotes its rc's images (ADR 0109) | yes | yes | yes |
| GitHub release, public, not Latest | pinned `install.sh`, the smokes | GoReleaser (`make_latest: false`) | prerelease | yes | yes |
| Helm chart `X.Y.Z` (`charts/dexaflow`, `charts/leoflow`) | `helm install`, `helm upgrade` | `promote` | yes | yes | yes |
| `dexaflow-runtime:py3.N`, `leoflow-runtime:py3.N` | development builds, the docs | `promote` | no | yes | no |
| GitHub release marked Latest | `install.sh` without a pinned version, Renovate, Dependabot | `promote` | no | yes | no |
| Docs root | the docs site | `docs-promote.yaml` and `cut-release.sh`, after PUBLISHED | no | yes | no |

The `setup-dexaflow` action (`.github/actions/setup-dexaflow`) is used at a
release tag of this repository (`dexadata/dexaflow/.github/actions/setup-dexaflow@vX.Y.Z`),
so the tag publishes it and it needs no job of its own.
`verify-server-signature` checks the `dexaflow-cli` signature, runs the image
(`dexaflow version`, `python3`, `git`, `uv`) and checks that it pulls without
credentials (`scripts/release-check-public.sh`: a warning on an rc, a failure
on a GA) before the gate.

### A new image

GHCR can create a package private on its first push, and every check in
`release.yaml` runs logged in. After the first release that publishes a new
image (`dexaflow-cli` from `v0.5.4-rc.1` on, `dexaflow-engine` from
`v0.6.4-rc.1` on), make its package public before the GA: the package's
settings on GitHub, "Change visibility", Public. GitHub has no API for this
step, so it stays a click.

`scripts/release-check-public.sh --packages <tag>` reads every package a
release publishes (the list is `PACKAGES` in the script; its self-test fails
when `website/content/reference/published-images.md` names an image the list
lacks) the way an anonymous client does. `verify-server-signature` runs it on
every tag: a private package is a warning on an rc and fails a GA.
`release-from-mac.sh` runs it at the end of the cut and prints the settings
page of each package that is still private. A new image goes into `PACKAGES`
and onto the published images page in the pull request that first publishes
it.

After an rc, as a follow-up and not a gate, check that the action resolves
its version from its ref: dispatch a workflow that uses
`dexadata/dexaflow/.github/actions/setup-dexaflow@vX.Y.Z-rc.N` with no
`version` input and runs `dexaflow version`. The docs pass `version:`
explicitly because `github.action_ref` is empty in some composite actions
(actions/runner#2473).

"Newest minor" means the tag is not older than any published GA
(`scripts/release-promote-plan.sh`, the same rule the docs root uses).
`promote` first checks with cosign that every image the chart and the moving
tags reference exists and carries this repository's release signature
(`scripts/release-verify-images.sh`), then pushes, signs and verifies the charts, moves
the `py3.N` tags and marks Latest last. Every step is idempotent: a failed
`promote` is recovered by re-running that job alone.

Every un-draft, the gate's and the one `cut-release.sh` does on a flake, passes
`--latest=false`: GitHub marks a release Latest by default when it leaves draft,
which would move the pointer before `promote` ran.

`helm-release.yaml` no longer runs on tags. Dispatch it from a release tag only
when the release run can no longer be re-run and a chart has to be published
again; it runs the same image check first.

### The engine image

`ghcr.io/dexadata/dexaflow-engine` (Dexa Engine, experimental, ADR 0126) is
published by `.github/workflows/release-engine.yaml`, a workflow of its own on
the same tag. It builds both architectures on native runners, checks that the
binary reports the release version, scans with ADR 0108's criterion (rc:
fixable HIGH or CRITICAL; GA: fixable CRITICAL), pushes by digest, tags
`vX.Y.Z` and `X.Y.Z`, signs and verifies the signature, and attests provenance
and an SPDX SBOM. A GA builds it again from its own tag; it is not promoted
from the rc (ADR 0109 covers the images `release.yaml` publishes).

It is off the cut's path on purpose: `release.yaml` does not wait for it, and
`cut-release.sh` leaves its run out of the tag's runs it watches
(`ENGINE_IMAGE_WORKFLOW`), so a red or slow engine run never drafts a release.
Read its result after the cut; a failure is fixed in a later pull request.

- **Drop it from the cuts:** set the repository variable
  `ENGINE_IMAGE_RELEASE` to `off` (Settings, Secrets and variables, Actions,
  Variables). Delete the variable to bring it back.
- **Publish it for a tag after the fact:** rerun the failed jobs of its run,
  or `gh workflow run release-engine.yaml --ref vX.Y.Z`. A tag that already
  holds an engine image is never moved to a different build, so a run whose
  publish job failed after tagging is recovered by rerunning that job within
  seven days, while its digest artifacts are kept.
- **The first release that publishes it:** make the `dexaflow-engine` package
  public, as for any new image above.

## If the cut dies after the prepare PR merged

The cut is a transaction with an irreversible middle. Once the prepare PR is
merged, `main` carries the bump and the `release/<tag>` branch is gone, so a
failure at the merge-commit gate (which is how a cut fails: the tag gate
refuses a run that did not finish) cannot be recovered by re-invoking, because
the re-cut guard sees `main` already carrying the version and cannot tell an
interrupted cut from an accidental re-cut of a released one.

    scripts/cut-release.sh <version> --resume

picks up at the merge-commit gate, on the same base branch the cut used. It
refuses unless the base's `Chart.yaml`
carries exactly the version being cut, which is what proves the prepare half
completed, and it tags the commit that **introduced** that version rather than
`main`'s tip: a chart version is a plateau, so anything merged since the
prepare would otherwise be swept into the tag. When they differ it prints what
it is excluding. There is deliberately no override for the version check: fix
the reason the gate refused, then resume.

Compose it with `--dry-run` first. It prints the sha it would tag and every
commit it is excluding, so you can check both by eye before anything is pushed:

    scripts/cut-release.sh <version> --resume --dry-run

It is a preview of the *target*, not a full preflight: it exits before the
working-tree and on-`main` checks, so a dirty tree still passes it and fails
the real run.

`--resume` refuses a shallow clone outright: `git rev-list` is truncated there,
and at depth 1 it would silently return `main`'s tip. Run `git fetch --unshallow`.

## Publishing the docs root (GA)

`website/scripts/ci/versions.json`'s `latest` entry is the ref the published
site root is built from. A GA repoints it and archives the one it replaces, in
its own PR to `main` **after the tag exists**, because the deploy checks the
tag out. `scripts/docs-promote.sh <tag> --pr` makes that PR, titled
`docs: publish <tag> at the documentation root` from the branch
`docs/promote-<tag>`: `versions.json` repointed (label `<tag> (latest)`), the
`[[params.versions]]` menu of `website/hugo.toml` rendered from it, and the
README install pins bumped. It never takes the root for an rc or for a GA
older than the one the root serves, it works in a scratch worktree of
`origin/main`, and re-running it finds the same branch and PR. If the PR does
not land, the release is still published; the docs root just still serves
the previous GA until it does.

Two things run it (#1935):

- **The Docs promote workflow** (`.github/workflows/docs-promote.yaml`), when
  the Release workflow of a tag push completes green, which includes its
  `promote` job. It enables auto-merge on the PR. This is what moves the root
  when the tag was pushed without the cut, as v0.5.4 was. For a patch GA the
  same run also opens the changelog sync pull request
  ([How the changelog flows](#how-the-changelog-flows), step 5).
- **`cut-release.sh`**, after it watched the release to PUBLISHED. It opens the
  PR or finds the workflow's, waits for it green and merges it.

A PR opened or pushed with the workflow's default `GITHUB_TOKEN` starts no
workflows, so its checks never run. Set the `DOCS_PROMOTE_TOKEN` repository
secret (a fine-grained token with Contents and Pull requests read and write
on this repository) and the workflow uses it instead. The secret is optional.
Without it the workflow pushes `docs/promote-vX.Y.Z` and, where the
repository lets `GITHUB_TOKEN` open pull requests, opens the PR and warns that
a maintainer must close and reopen it to start its checks. Where it may not,
the workflow ends green with a notice, and `cut-release.sh`, run right after
by a person, opens the PR on the pushed branch (`docs-promote.sh` exits 3 for
"pushed, no pull request"). Before this, that case failed the workflow and the
Branch red watch kept `main` red after every GA.

To promote by hand, for example when the release workflows were re-run after
the cut gave up: run the Docs promote workflow with the tag
(`gh workflow run docs-promote.yaml -f tag=vX.Y.Z`), or from any checkout
`scripts/docs-promote.sh vX.Y.Z --pr --fetch`. Do not edit `versions.json` by hand: the promotion also renders
`hugo.toml` and bumps the README, and a PR without them fails
`check-docs-version-menu.sh` and `check-stale-versions.sh`.

## Red CI blocks a release

No release candidate or GA is tagged on a commit of `main` or `release-X.Y`
whose CI is red. Before this rule the cut judged only the prepare PR's merge
commit, an hour into the cut, and a tag pushed by hand was judged by nothing,
while `main` went red three times in one day and stayed red until someone
looked.

**What counts as red.** A check the base branch's ruleset requires (the
`required_status_checks` rule, read from the API each time, so the gate and
the merge queue agree) whose newest run that was not skipped did not pass:
failure, cancelled, timed out, or never ran. A check still running is waited
for, not judged. A skipped run is not a verdict. A check the base does not
require (the coverage badge, an E2E job outside the required set) is reported
as a warning by the gate and judged by the merge commit wait, where transient
failures are rerun first.

**Where it is enforced.**

| Where | What it asks | Override |
|---|---|---|
| `cut-release.sh` preflight | the base's tip passes every required check (`CUT_TIP_WAIT_DEADLINE`, default 1800 s, for running ones) | none |
| `cut-release.sh` before the tag | every run on the merge commit green after the transient reruns | `--allow-red=<reason>` |
| `cut-release.sh` before the tag | every required check passed on the merge commit | none |
| `release.yaml`, job `ci-gate` | every required check passed on the tagged commit, so a tag pushed by hand is judged too | none |

A required check has no override: it is the line every change to the branch
is held to. `--allow-red=<reason>` is for a check the base does not require
that is red for a reason that does not touch the release (an external API
outage in the badge job); the reason goes into the tag annotation as
`Red-CI-override: <reason>` and into `.release-<tag>.log` as
`red_ci_override=`.

**Keeping the branch green.** The Branch red watch workflow
(`.github/workflows/branch-red.yaml`, `scripts/branch-red-watch.sh`) reruns a
failed run of a watched workflow on `main` or `release-X.Y` once when its log
matches `scripts/flake-patterns.sh` (or there is no log), and otherwise opens
the issue **CI is red on `<branch>`** (label `ci-red`) with each red workflow
and its run. Every hour it reads the newest finished run of every workflow on
each branch, adds what turned red, and closes the issue when all of them are
green again. An open `ci-red` issue is the first thing to fix: every release
from that branch waits for it.

```bash
# The gate, by hand, on any commit (exit 0 green, 1 red, 2 not finished)
scripts/release-ci-gate.sh "$(git rev-parse origin/main)" main --wait 600
# What the watch would do now, without writing anything
BRANCH_RED_DRY=1 scripts/branch-red-watch.sh reconcile main
```

## Release authorization

The tag + push (the irreversible publish) never happens without an explicit
confirmation: the interactive prompt (type the tag back), or `--yes` passed
deliberately for automation. Everything before the tag (prepare, PR, merge) is
recoverable; nothing is published until you confirm.

## Release freeze and the Actions queue

GitHub Actions has no job priority: release jobs wait behind every pull request
run already queued. The v0.5.3 GA was tagged during a wave of 245 PR runs and
its jobs waited about 50 minutes for a runner (#1685).

- **Freeze PR pushes while a release publishes.** From the go-ahead to publish
  until the release run is green, nobody pushes to pull request branches or
  opens new ones. Pushes to `main` and `release-X.Y` that the cut itself makes
  are the exception.
- **The cut checks the queue before the tag.** Right before the confirmation
  prompt it counts the queued and running workflow runs of the repository and
  refuses above `CUT_MAX_QUEUED` (default 25). Wait for the queue to drain and
  re-run with `--resume`, or pass `--force-queue` when the release cannot wait.
  `--dry-run` reports the same counts.
- **The watch clock starts when a job starts.** `CUT_WAIT_DEADLINE` (default
  5400 s) counts from the first release job that got a runner, not from the tag
  push, so a long queue no longer skips the docs root promotion. The time spent
  queued is logged as `queue_wait_s` in `.release-<tag>.log` and has its own cap,
  `CUT_QUEUE_DEADLINE` (default 14400 s).

## Commands

```bash
# Cut a release candidate (interactive confirm before the tag)
scripts/cut-release.sh v0.4.4-rc.1

# Promote it to GA once the RC is validated in staging
scripts/cut-release.sh v0.4.4

# What main carries that the patch would miss (the cut refuses while non-empty)
scripts/release-gap.sh 0.5.1 --fetch

# User-facing changes the release would ship without docs (the cut refuses while non-empty)
scripts/docs-gap.sh 0.5.2 --fetch

# Does main carry the changelog of every patch already tagged? (a minor cut refuses while not)
scripts/changelog-sync.sh --check-all --fetch

# Publish a GA at the docs root by hand (the Docs promote workflow and the cut do this)
gh workflow run docs-promote.yaml -f tag=v0.5.4
scripts/docs-promote.sh v0.5.4 --pr --fetch

# Bring a patch's changelog back to main by hand (the cut does this after a patch GA)
scripts/changelog-sync.sh 0.5.4 --pr --fetch

# A patch of a minor that already shipped is cut from release-0.5
scripts/cut-release.sh v0.5.1-rc.1

# Preview the plan: no branch, commit, PR, or tag
scripts/cut-release.sh v0.4.4 --dry-run

# Run the real cut up to its first push: preflight refuses as for real, the
# prepare commit is built on a local throwaway branch and every gate runs
scripts/cut-release.sh v0.4.4 --rehearse

# Tag even though the Actions queue is busy (the cut refuses by default)
scripts/cut-release.sh v0.4.4 --force-queue

# Tag although a check main does not require is red on the merge commit (never a required one)
scripts/cut-release.sh v0.4.4 --resume --allow-red="coverage badge: GitHub git data API outage"

# Non-interactive (skips the confirm prompt: use only in trusted automation)
scripts/cut-release.sh v0.4.4 --yes

# Mutation floors on the release branch before a candidate (ADR 0101)
gh workflow run mutation.yaml --ref release-0.5

# Pure-logic self-test (no network): also runnable in CI
scripts/cut-release.sh --self-test
```

## rc → GA promotion

**When a release is cut.** A patch ships when there is a fix to ship (a
security fix, a regression, a fix a user waits for), not on a weekly schedule.
A minor ships every two to three months.

**A minor** (`vX.Y.0`): cut `vX.Y.0-rc.1` first, let the field validate it
(especially the upgrade path and any security-sensitive change), then promote
to `vX.Y.0`. Before the GA, run the GA rows of
`test/release/perf-reliability-checklist.md` and, on a real cluster,
`test/release/rc-cluster-validation.md`, and commit its run header and §6
table as `test/release/results/<rc tag>.md` (from `results/TEMPLATE.md`). The
cut refuses a minor GA whose rcs have no complete record
(`scripts/check-rc-validation.sh`, #1026): every header field filled, every row
PASS, FAIL with the issue opened for it, or NOT VERIFIED when the cluster at
hand cannot settle it. The cluster run is bounded (a day, not weeks) and does
not freeze `main`.

**How much cluster validation** (ADR 0118), decided at the minor's rc.1 and
written in its "Status of testing" issue (opened from the issue template of
that name, closed at the GA):

| Level | Applies to | What runs | Blocks the GA |
|---|---|---|---|
| 1, CI only | every patch | the checks of the tag | as today |
| 2, short cluster run | every minor | up to 24 hours on GKE spot nodes (`test/soak/cluster/`): the standard faults, the upgrade from the previous minor with runs in flight, the §6 rows | only a finding judged severe; others go to the next patch with an issue |
| 3, long soak | a minor that changes the scheduler core, the data model or the failover path | level 2, a 7 day soak and the managed Postgres failover and restore drill | yes, on the release branch |

The result goes on the release's validation page
(`website/content/project/validation/`).

**A patch** (`vX.Y.Z`, Z > 0) needs no validation record and no cluster run
(from 2026-12-12; v0.5.11 to v0.6.0 patches were gated). A patch with a new
migration gets an rc first, so the upgrade and rollback of review 7 run on it.
A patch without one may be cut as a GA straight from a green `main`: it builds
its images (there is no rc to promote), and every other gate of the cut still
runs.

A GA publishes the container images its last green rc validated instead of
building new ones
([ADR 0109](https://dexaflow.dexadata.ai/project/adrs/0109-ga-promotes-the-rc-images/)),
when the GA commit differs from that rc only in release metadata
(`CHANGELOG.md`, `.changes/`, `helm/`, `test/`, `website/`, root `*.md`, any `*_test.go`;
`scripts/release-image-plan.sh`). The `image-plan` job decides and says why in
the run summary. On the promote path, `promote-images` verifies each rc image's
signature, scans the rc's data image with the day's database (ADR 0108),
writes every image under the GA tags with a new configuration and the rc's
layers (`internal/tools/imagepromote`, which fails on any layer difference) and
signs the GA digests; the binaries in them report the GA version and "built as"
the rc. GoReleaser still builds the GA archives. Every rc rehearses its own
promotion (`promote-rehearsal`, part of the gate). To build the GA images
anyway, cut with `scripts/cut-release.sh X.Y.Z --rebuild-images`, which writes
`Rebuild-images: true` in the tag annotation.

## If something goes wrong

- **PR/main red on a non-flake**: the script stops before tagging; inspect the
  run, fix, re-run the command (it refuses if the tag already exists).
- **Release retracted to a draft**: the script un-drafts **before** classifying
  the failure, then re-runs on a flake. That ordering is the fix for #979: the
  un-draft used to sit inside the flake branch, and a retracted release makes
  most smokes fail on the asset download instead: a failure that matches
  nothing in `FLAKE_RE`, so `isflake` went to 0 and the un-draft never ran. The
  deadlock defended itself. If you are watching from the Actions UI rather than
  driving `cut-release.sh`, the gate's step summary prints the two commands:
  `gh release edit <tag> --draft=false`, then re-run the failed jobs once the
  transient clears.
- **The cut stopped saying "non-flake" but the failure looks transient**: check
  whether the failed job died in `Initialize containers`. That step has no log
  for `gh run view --log-failed` to return, so the flake classifier used to read
  the empty output as "no flake pattern matched". It now falls back to the job
  logs API and treats a still-unreadable log as *unknown*, which reruns rather
  than stops (#978, #1007).
- **`promote` failed** (a registry blip, an image that is not signed): the
  gate already passed, so nothing needs retracting: the release is public but
  not Latest, and no chart was pushed. Fix the cause and re-run the failed
  `promote` job. The job summary says which pointers it moved, and why it left
  Latest and `py3.N` alone for an rc or an older minor.
- **The docs root still serves the previous GA.** Nothing about the release
  fails when the root is left behind, so a separate job watches for it:
  `.github/workflows/docs-root-lag.yaml` runs `scripts/docs-root-lag.sh`
  daily and on every change to `versions.json` on `main`. It fails when the
  `latest` leg names a different tag from the GitHub release marked Latest
  (which only `promote` moves, by the rule of
  `scripts/release-promote-plan.sh`), once that release is more than six
  hours old, and keeps one issue open, titled "docs: the documentation root
  does not serve the newest release", until the root catches up (#1936).
  Promote the release as [Publishing the docs root](#publishing-the-docs-root-ga)
  says.
- **`no merge base`** in the heavy-E2E gate: rebase the branch onto current
  `main` (tracked: #876).

Related: #878 (light promotion gate), #862 (draft fragility), #876 (merge-base gate).
