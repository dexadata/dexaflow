---
# --- AUTO redirect aliases (build_redirects.py): do not edit by hand ---
aliases:
  - /contributing.html
# --- end AUTO redirect aliases ---
title: Contributing
weight: 10
description: "How to contribute to Dexaflow, workflow, standards, and the TDD gate."
---

This page is the **functional path** from zero to a merged pull request. Every
command below is verified against the current repo. The exhaustive policy lives in
[`CONTRIBUTING.md`](https://github.com/dexadata/dexaflow/blob/main/CONTRIBUTING.md);
the design *why* lives in the [ADRs](/project/adrs/).

## The path at a glance

1. [Clone and see it run](#1-clone-and-see-it-run): the demo, one command.
2. [Set up for development](#2-set-up-for-development): tools, build, gates.
3. [Know the quality bar](#3-the-quality-bar-non-negotiable): TDD, A+, GoDocs.
4. [Pick or open an issue](#4-pick-or-open-an-issue).
5. [Fork → branch → TDD → PR](#5-fork--branch--tdd--pr).
6. [Pass the CI gates](#6-the-ci-gates).

---

## 1. Clone and see it run

The full stack: Postgres, Redis, and the control plane with the **embedded
Airflow 3.2.1 UI**: runs from a single Compose profile. No Go or Python toolchain
needed for this step, just Docker.

```bash
git clone https://github.com/dexadata/dexaflow.git
cd dexaflow
export DEXAFLOW_AUTH_JWT_SECRET=$(openssl rand -hex 32)
docker compose --profile demo up --build
```

Then open **<http://localhost:8080>** and log in as **`admin@dexaflow.local`** /
**`admin`**. Stop with `docker compose --profile demo down` (add `-v` to wipe data).

{{% alert title="What you're looking at" color="success" %}}
One process serves the API (`/api/v2`), the internal UI API (`/ui/*`), and the
React UI (ADR 0017). It auto-applies migrations and seeds the admin user on
first boot. The three operating modes (Local · Cluster · Demo) are
described in [Operating modes](/concepts/editions/).
{{% /alert %}}

## 2. Set up for development

```bash
# Read AGENTS.md at the repository root first: the standing rules for PRs,
# releases and CI.

make setup        # Go tools, Python parser/runtime, and the pre-commit hook
make build        # bin/dexaflow, bin/dexaflow-server, bin/dexaflow-agent
make dev-up       # start Postgres + Redis (Docker) and apply migrations
make lint test    # the gates you must pass before pushing
```

For a full author→run loop without Kubernetes, `dexaflow local` runs an isolated,
hot-reloading stack with the silver **Local** edition badge (see
[Operating modes](/concepts/editions/)):

```bash
make dev-install            # put dexaflow + server + agent on your PATH
dexaflow local provision           # check/provision dev dependencies
dexaflow init dags/my_dag    # scaffold a project
dexaflow local dags/my_dag     # hot-reload at http://localhost:8088 (Local edition)
```

## 3. The quality bar (non-negotiable)

These are enforced by the pre-commit hook **and** CI: a PR that misses them cannot
merge. They are not bureaucracy; they are why the codebase stays an A+.

- **Strict TDD**: every line of production code is written against a *failing*
  test (red → green → refactor). The preferred shape is two commits: a `test:`
  commit that fails, then the `feat:`/`fix:` that makes it pass. ([ADR 0011](/project/adrs/))
- **Every bug fix ships a regression test** that reproduces the bug, fails
  without the fix and passes with it. ([Fix a bug](/contribute/recipes/fix-a-bug/))
- **Go Report Card A+**: gofmt, govet, gocyclo ≤ 15, golint, ineffassign, misspell,
  license, plus the extended golangci-lint stack. `make lint` clean every commit.
  ([ADR 0012](/project/adrs/))
- **Go files stay at or under 1,500 lines**, not counting tests and generated
  code. `scripts/check-go-file-length.sh` fails CI on a longer file. The files
  already over it are pinned at their length in
  `scripts/go-file-length-allowlist.txt` and may not grow; a change that
  shortens one lowers its number, and a split that brings it under the limit
  removes its line.
- **Every `//nolint` names its linters and says why**, as in
  `//nolint:gosec // G304: the user's own config file`; nolintlint refuses a
  bare or blanket directive.
- **Shell scripts pass shellcheck** at warning severity (`make lint` runs it
  when shellcheck is installed; CI always does). **Dockerfiles pass hadolint**
  at warning severity; a finding that is deliberate gets a
  `# hadolint ignore=<rule>` line with the reason in the comment above it.
- **GoDocs on every exported identifier**: starting with the name, ending with a period.
- **English** for all code, comments, commit messages, and docs.
- **No new dependency** without justification; the supply-chain scans
  (govulncheck, gosec, Trivy, CodeQL) run on every PR. ([ADR 0014](/project/adrs/))

{{% alert title="ADRs win" color="warning" %}}
A change that contradicts an [ADR](/project/adrs/) is rejected unless the ADR is first
amended in a separate PR. When in doubt, open an issue and ask before coding.
{{% /alert %}}

## 4. Pick or open an issue

{{< tabpane text=true >}}
{{% tab header="Find something to work on" %}}

Browse [open issues](https://github.com/dexadata/dexaflow/issues). Good entry
points are labelled
[`good first issue`](https://github.com/dexadata/dexaflow/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22)
and [`help wanted`](https://github.com/dexadata/dexaflow/issues?q=is%3Aissue+is%3Aopen+label%3A%22help+wanted%22).
Comment on the issue to claim it before starting, so effort isn't duplicated.
{{% /tab %}}
{{% tab header="Report a bug" %}}

Open a [new issue](https://github.com/dexadata/dexaflow/issues/new/choose) and
pick **Bug report**. The form asks for repro steps, how you're running Dexaflow
(Local / Cluster / Demo), and environment; fill it in fully so we can
reproduce.
{{% /tab %}}
{{% tab header="Propose a feature" %}}

Open a [new issue](https://github.com/dexadata/dexaflow/issues/new/choose) and
pick **Feature request**. For anything architectural or cross-cutting, also open
a PR adding a draft ADR under `website/content/project/adrs/` with status **Proposed**: the design
discussion happens there.
{{% /tab %}}
{{< /tabpane >}}

{{% alert title="Discuss non-trivial work first" color="info" %}}
For anything beyond a small bug fix, open or comment on an issue before writing
code. This avoids misaligned designs and wasted effort.
{{% /alert %}}

## 5. Fork → branch → TDD → PR

```bash
# 1. Fork on GitHub, then clone YOUR fork and add the upstream remote
git clone https://github.com/<you>/dexaflow.git
cd dexaflow
git remote add upstream https://github.com/dexadata/dexaflow.git

# 2. Branch from an up-to-date main
git fetch upstream && git switch -c fix/clear-error-message upstream/main

# 3. Write the FAILING test first, watch it fail, then implement
#    (commit the test, then the code: red → green → refactor)
make lint test

# 4. Record what changed, as a fragment that cannot conflict with anyone else's
make changelog          # or: changie new

# 5. Push to your fork and open the PR
git push -u origin fix/clear-error-message
```

- **Branch names:** `feat/…`, `fix/…`, `docs/…`, `test/…`, `refactor/…`, `chore/…`.
- **Sign-off (DCO):** every commit ends with `Signed-off-by: Your Name
  <you@example.com>`, the author's name and email, under the
  [Developer Certificate of Origin](https://developercertificate.org).
  `git commit -s` adds it, and so does the hook `make setup` installs; the
  "DCO" check on the pull request names any commit without it.
- **Commits:** [Conventional Commits](https://www.conventionalcommits.org/),
  `feat: add XCom schema validation`, `fix: handle pod OOMKilled`, `test: failing
  test for retry backoff`.
- **One logical change per PR.** If you write "and also…" in the description, split it.
- Opening the PR loads a **template**: fill in what changed, how you tested, and
  tick the checklist (TDD, lint, GoDocs, ADR compliance).
- **The changelog entry is a file, not an edit.** `make changelog` (a wrapper
  around `changie new`) asks for a kind and a one-line body and writes
  `.changes/unreleased/<slug>.yaml`. Commit it with your change; the release cut
  assembles every pending fragment into `CHANGELOG.md`. Write the body for the
  person who will read the release notes: what an operator or DAG author will
  notice, with the issue number.

  This exists because `CHANGELOG.md` has one `## [Unreleased]` section, so every
  open PR edits the same few lines: each merge conflicts the rest, each conflict
  costs a rebase, and each rebase re-runs the full CI matrix. Two fragments are
  two different files and cannot conflict. Hand-editing `CHANGELOG.md` still
  passes the gate; the fragment is the cheaper way to do the same thing. Dated
  sections are published release notes: never edit them. What happens to the
  fragment after it merges is in
  [Record a change](/contribute/recipes/record-a-change/#what-happens-to-the-fragment).

  A PR with no user-facing change (release prep, chore, dependency bump,
  docs-only) carries a `Skip-changelog: <reason>` line in its description, or
  the **`skip-changelog`** label. Dependabot PRs are exempt without either.
- **User-facing changes update the docs in the same PR.** A chart value, the
  authoring schema, a CLI command, a server setting, a migration, the OpenAPI
  document, or a changelog fragment of kind Breaking, Upgrade, Added, Changed,
  Deprecated or Removed needs an edit under `website/content/`. When nothing in the PR is
  user-discoverable, put a `Skip-docs: <reason>` line in the PR description
  (the **`skip-docs`** label is optional); the label without a reason fails
  the docs guard, and the release cut reads the reason back.
- **Pull requests from forks pass the same guards.** The `Skip-changelog:` and
  `Skip-docs:` lines replace the labels a fork cannot apply, the milestone
  guard passes a fork's PR with a notice (a maintainer sets the milestone
  before merging), and no pull request workflow depends on a repository
  secret. See "Pull requests from a fork" in
  [`CONTRIBUTING.md`](https://github.com/dexadata/dexaflow/blob/main/CONTRIBUTING.md).
- **Public APIs and the other stable surfaces do not break by accident.** The
  API compatibility check compares `proto/` (`buf breaking`),
  `docs/api/openapi.yaml` (`oasdiff breaking`), the exported API of every
  package under `pkg/` (`apidiff`) and the surfaces that
  `scripts/surface-compat.py` reads (the Helm values schema, the
  `dexaflow.yaml` and DAG schemas, the generated CLI and settings references:
  a removed value, key, variable, command or flag is a break, and what the
  [stability page](/project/stability/) marks Experimental is left out). It
  compares with the base branch and again with the last GA tag. Against the
  base, an intended break needs the **`breaking-change`** label, applied by a
  maintainer, and a changelog fragment of kind `Breaking`, `Changed` or
  `Removed` that names it. Against the GA, every break since that release is
  listed, and the check passes while the pending changelog announces one of
  those kinds. Run `scripts/api-compat.sh <checkout-of-main>`, or
  `API_COMPAT_AGAINST=ga scripts/api-compat.sh <checkout-of-the-tag>`, to see
  the verdict locally.
- **Performance changes show their numbers.** A pull request that touches the
  scheduler, storage, API, UI, executor or domain packages gets a Benchmarks
  job: the baseline benchmarks run six times on the base branch and on the
  pull request, on the same runner, and the `benchstat` comparison is the job
  summary. It reports and does not fail. Run
  `scripts/bench-compare.sh <checkout-of-main>` for the same comparison locally.

{{% alert title="Security-sensitive areas need extra review" color="danger" %}}
Changes to `internal/auth/`, `internal/executor/`, `internal/storage/`,
`migrations/`, `proto/`, or anything touching credentials/secrets are **not
accepted from first-time contributors**: open a discussion issue first.
{{% /alert %}}

- **Migrations.** `migrations/NNN_name.up.sql` and `.down.sql`, numbered one
  past the highest file on `main`. A change that cannot be undone gets a down
  file that is a comment saying why it is a no-op. A migration that changes a
  built-in role or its grants applies to every tenant's built-in roles (join on
  `roles.is_system`), never to `default` alone, and leaves custom roles and
  `user_roles` alone: tenants created through the service API copy their
  built-in roles from `default` only once (#1305).
  `migrations/tenant_roles_test.go` enforces it.
- **Tenant predicates in SQL.** A query over a tenant-owned table (one with a
  `tenant_id` column: `dag_runs`, `task_instances`, `xcom_index` and the rest)
  that selects, updates or deletes by an internal id takes the caller's tenant
  as a parameter and filters on it (`WHERE tenant_id = $1 AND ...`). Resolving
  the id inside the tenant first is not enough on its own: the predicate keeps
  a stray id from reaching another tenant's rows when some path skips the
  resolve (#508). An agent call takes the tenant from its token. The
  exception is the server's own work across every tenant (the scheduler, the
  dispatcher, the reapers and the janitors), whose ids come from its own
  listings; its unscoped queries say so in their comments where a scoped
  variant exists (`GetDagRunByID`, `GetDagVersionByID`).

## 6. The CI gates

Every PR runs, and must pass: the **build + unit/integration tests** with the
per-package coverage floor (the total, each package's coverage and its change
against the base branch are in the "Test + Coverage" job summary, and main's
total is the README's coverage badge), **golangci-lint** (the A+ stack),
**shellcheck**, **hadolint**, the
**security** suite (govulncheck, gosec, Trivy, CodeQL, gitleaks), the
**CHANGELOG guard** (a fragment, a hand-written entry, or a `Skip-changelog:`
line or label), the **docs guard** (an edit under `website/content/`, or a
`Skip-docs: <reason>` line), and the **API compatibility** check (no breaking
change to `proto/`, the OpenAPI document or `pkg/client`, or the
`breaking-change` label and a `Changed`/`Removed` fragment). The same
`make lint test` you run locally is the fast feedback loop; CI is the source of
truth. Push fixes until everything is green, then a maintainer reviews: we aim
for three business days.

### Fuzz targets

The parsers that read untrusted or hand-written input (`dexaflow.yaml`,
`dag.json` and its schedule, the agent's credential and termination message,
the API's paging parameters) have native Go fuzz targets, the `FuzzXxx`
functions in their packages' `*_test.go` files. `make test` replays their seeds
and every committed failing input under `testdata/fuzz/`, so they guard every
PR as ordinary tests. The open-ended run is not on PRs: the Fuzz workflow runs
every target nightly, and you can run them yourself:

```bash
make fuzz                                # every target, 30s each
make fuzz FUZZTIME=5m FUZZ=FuzzSchedule  # one target, longer
```

When a run finds a failing input, fix the code in its own commit and keep the
input file it wrote under the package's `testdata/fuzz/<Target>/`, so the
regular test run replays it from then on. A new parser of untrusted input gets
a fuzz target next to its tests; `scripts/fuzz.sh` finds it by its name.

---

By contributing you agree your work is licensed under
[Apache 2.0](https://github.com/dexadata/dexaflow/blob/main/LICENSE). Thank you for
helping make Dexaflow better.

## Editing the docs

This site is Hugo + Docsy, and its source is `website/`. Install [Hugo
extended](https://gohugo.io/installation/) (0.110.0 or newer; CI pins 0.165.0) and
run `npm ci` once inside `website/` for the theme's PostCSS toolchain, then preview
with live reload:

```bash
cd website
hugo server     # serves at http://localhost:1313/
```

The CLI and Go references are **generated, not written**: `website/scripts/gen-cli.sh`
renders `content/reference/cli/` from Cobra, and `gen-go.sh` renders
`content/reference/go/` from gomarkdoc. Both trees are committed so a fresh clone can
preview without those toolchains, but CI reruns every generator before it builds, so
**a hand edit to either tree never reaches the published site**. Change the command
definition or the GoDoc instead.

[Build the docs](/contribute/build-docs/) covers the rest: the other two generators
(OpenAPI and the Python runtime API), the redirect aliases, and the production build.
