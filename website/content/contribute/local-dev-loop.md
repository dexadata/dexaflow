---
# --- AUTO redirect aliases (build_redirects.py) — do not edit by hand ---
aliases:
  - /dev-workflow.html
  - /local-deploy.html
# --- end AUTO redirect aliases ---
title: The local dev loop
linkTitle: Local dev loop
weight: 20
description: Two inner loops for working on Dexaflow from source, the dexaflow local hot-reload loop for DAGs, and make lite-redeploy for Go changes.
---

Working on Dexaflow from source has **two inner loops**, and you pick by what you
changed:

- **Iterating on a DAG** (Python/YAML) — use the
  [`dexaflow local` hot-reload loop](#the-dexaflow-local-hot-reload-loop): save a file,
  the watcher recompiles and registers a new version in seconds.
- **Iterating on the control plane, agent, or CLI** (Go) — use
  [`make lite-redeploy`](#redeploying-go-changes-make-lite-redeploy): it rebuilds all
  three binaries, swaps them in lockstep, and reboots `dexaflow local`.

Neither loop goes near `git tag` or the release pipeline — that keeps release tags
clean.

## A ready toolchain: the devcontainer

The repository ships a devcontainer (`.devcontainer/`) with the toolchain the
CI gates use, so a contributor needs only Docker and an editor that opens
devcontainers (VS Code with the Dev Containers extension, or GitHub
Codespaces):

- Go at the version `go.mod` pins (the base image's `GO_VERSION`, which
  `scripts/check-go-toolchain-pin.sh` keeps equal to `go.mod`);
- Python 3.11, shellcheck, Node 22 and Docker in Docker;
- after the container is created, `.devcontainer/post-create.sh` runs
  `make setup` (golangci-lint, govulncheck, changie and the other tools at the
  Makefile's pins, the parser and runtime packages, the git hooks), installs
  Hugo extended at the version `website-build.yml` pins and k3d at the version
  CI installs, and runs `npm --prefix website ci`.

Nothing is copied: each version is read from the file that already pins it,
so a bump there reaches the devcontainer too.

## Running the CI gates locally (`make ci-local`)

`make ci-local` runs the gates CI runs on a pull request: gofmt, `go build`,
golangci-lint, `go test`, govulncheck, the chart unit tests, the parser tests
and the Hugo build. No gate needs a repository secret or a cloud credential.
A gate whose tool is not installed is skipped with how to install it, and the
run ends by listing every gate that did not run, so a green line never hides
one:

```text
ci-local clean, but 2 gate(s) did not run and CI will run them:
  - helm unittest: helm or its unittest plugin is not installed (helm plugin install https://github.com/helm-unittest/helm-unittest)
  - hugo build: hugo extended is not installed (https://gohugo.io/installation/)
```

In the devcontainer every gate runs except the chart unit tests, which need
helm and its unittest plugin.

## The `dexaflow local` hot-reload loop

`dexaflow local` runs the whole stack locally, control plane, the embedded Airflow
UI, and a real executor — against an **isolated local database**, and
**hot-reloads on every save**. The UI is served on a Local port (default
**8088**), marked with the **LOCAL** badge, so it never collides with a demo or
production instance.

This page is the **from-source** loop for working on Dexaflow itself:

```bash
make dev-install            # build + put dexaflow / server / agent on your PATH
dexaflow local provision          # provision local dev deps (base image, local DB)
dexaflow init dags/my_dag    # scaffold a project
dexaflow local dags/my_dag    # hot-reload at http://localhost:8088 (marked LOCAL)
```

{{% alert title="Login" color="info" %}}
If you ran [`dexaflow setup`](/get-started/installation/#what-dexaflow-setup-does) (the
end-user installer does), Local enforces a real **admin login**, recover it
with `dexaflow local reset-password`. A bare source checkout without that
config falls back to no-auth (loopback only) with a warning, for a quick loop.
A no-auth instance answers only requests addressed to `localhost` or a loopback
address, and refuses a change sent from another site's page, so a web page you
open cannot drive it.
{{% /alert %}}

(End users install Dexaflow Local with one command, see [Installation](/get-started/installation/).)

{{% alert title="Reaching Local from another machine" color="info" %}}
Dexaflow Local binds **loopback** (`127.0.0.1`) by default, so the UI opens on the
machine running it. To reach it from your internal network/VPN (e.g. a
headless box), pass `--host 0.0.0.0` — **only with a configured admin login**
(a no-auth instance is always forced back to loopback) and only on a trusted
network. Otherwise, an SSH tunnel works without exposing anything:
`ssh -L 8088:localhost:8088 <host>`.
{{% /alert %}}

{{% alert title="Edit in the browser" color="success" %}}
Local includes a small built-in code editor (Python/YAML highlighting, file
tree) — click the **IDE** button in the UI, or open `/ide`. See
[The Local web editor](/author-dags/local-web-editor/).
{{% /alert %}}

{{% alert title="Removing a DAG" color="info" %}}
Two ways to deregister a DAG from the Local registry:

- **Delete the project directory** — the watcher's per-tick set-diff
  notices the project vanished from disk and calls the control plane's
  hard-delete endpoint (cascades versions, runs, task instances, XCom).
  Logged on stderr: `✗ removed dag "my_dag" from registry (folder gone)`.
- **`dexaflow local forget <dag_id>`**, explicit deregister via the Local
  DB. Use it to remove a DAG without touching the source files (e.g.
  paused work on an example you'll come back to). Flags: `--all`
  (deregister everything), `--dry-run` (print what would be removed).

Both paths go through the same FK cascade — versions, runs, TIs, XCom
are all dropped atomically with the `dags` row.
{{% /alert %}}

{{% alert title="Per-DAG venvs (subprocess executor)" color="info" %}}
Each DAG gets its own virtualenv under `~/.dexaflow/dev/venvs/<dag_id>/`, so
editing one project's `dependencies:` only re-runs pip for **that** DAG —
other DAGs' venvs are untouched. Two DAGs can pin **conflicting** versions
of the same package without interfering. If
[`uv`](https://github.com/astral-sh/uv) is on `PATH`, Dexaflow Local uses it for the
install (5–10× faster cold runs); otherwise it falls back to `pip` from
the venv. The k3d executor is unaffected — each DAG already ships in its
own image.
{{% /alert %}}

### Two executors

| `--executor` | What it does | Reload to a new version |
|---|---|---|
| `k8s` (default) | Real pod-per-task on a dedicated, isolated k3d cluster (`leoflow-dev`); rebuilds the DAG image each change — highest fidelity. | **~8 s** (code-only change, layer cache warm) |
| `subprocess` | Tasks run unsandboxed on the host venv; no image build — the fast inner loop. | **~1–2 s** |

These numbers are the time from **save** to the **new version registered in the
control plane** (measured against the `lifecycle` example).

### Choosing an executor

There are **only these two** — and deliberately **no Docker executor**
([ADR 0015](/project/adrs/0015-kubernetes-only-execution/)).
A Docker-socket executor would mean importing the Docker Go SDK
(`github.com/docker/docker`), which carries an unfixable advisory (Moby AuthZ
bypass, GO-2026-4887) reachable from the control-plane binary — it would fail the
security gate (ADR 0014) — and talking to the Docker socket is itself a
root-equivalent privilege-escalation surface. So **Kubernetes is the sole
container path** (the same `KubernetesExecutor` locally and in production), and
**subprocess is a dev-only, unisolated escape hatch**. Docker, when installed, is
only the engine that hosts the local k3d cluster — never an executor.

| | `subprocess` | `k8s` (k3d / prod) |
|---|---|---|
| Speed (per task, reload) | fastest — host process, no build | slower — image build + pod schedule |
| Isolation | **none** (shared host venv) | real pods (limits, RBAC) |
| Cluster fidelity | low | **high** (identical path to prod) |
| Moving parts that can break | few (just the venv) | more (cluster, scheduler, registry, PVC) |
| Project files beside `dag.py` | the `include_paths` entries, linked from the project on disk: `exclude_paths` is not applied, and a task's writes change the project | the `include_paths` entries copied into the image, `exclude_paths` left out, read only |
| Shared `/staging` volume (ADR 0022) | a per-run directory on the host (`DEXAFLOW_STAGING_DIR` set, `0700`, freed on the volume's lifecycle); no size limit | **yes**, a per-run PVC at `/staging`, `DEXAFLOW_STAGING_DIR` set, GC'd |

Rule of thumb: iterate on DAG logic in **`subprocess`** (instant loop), then
validate in **`k8s`** before deploy — especially anything that uses the staging
volume, resource limits, Connections injection, or other pod-only behavior, since
those only exist on the Kubernetes path.

### The edit → reload → see-it cycle

On save, the watcher recompiles and registers a **new DAG version** in seconds.
But one thing trips people up:

{{% alert title="The page does not auto-refresh DAG structure — reload it" color="warning" %}}
The hot reload is of the **backend** (recompile + register), not of the open
browser tab. A new version (added/removed task, changed code) appears in the
control plane in ~1–2 s, but the **open page keeps showing the old structure
until you reload it** (Cmd/Ctrl-R).
{{% /alert %}}

| What changed | Updates in the open page automatically? |
|---|---|
| **DAG structure / version** — task added/removed, code edited | ❌ No — reload the page |
| **Run state** — a task going green/red during a run | ✅ Yes — Airflow's auto-refresh handles it |

#### Gotcha: a `@task` only appears when you call it

In the Airflow TaskFlow API, defining a task is not enough — it joins the graph
only when **called inside the `with DAG(...)` block**:

<!-- docs-example: skip (a fragment: the other tasks and the imports are elided) -->
```python
@task
def validate() -> None: ...

with DAG("my_dag", ...):
    load(transform(extract()))
    validate()      # ← without this call, `validate` never shows up in the graph
```

If a task you expected is missing, check that it is *called* — then reload the page.

### When a DAG is broken

Edit a DAG into a parse/compile error (a stray syntax error, a bad import) and the
watcher refuses to register the broken version — the last good version keeps
serving. The failure surfaces in **two** places:

**1. The dev terminal** prints the real traceback, with file and line:

```text
[22:13:52] change detected → reloading …
✗ running parser "python3 -m leoflow_parser": exit status 1
  File "examples/lifecycle/dag.py", line 51
    def broken(  # missing close paren
              ^
SyntaxError: '(' was never closed
```

**2. The Airflow home** lights up its native **Dag Import Error** banner (the same
mechanism real Airflow uses). The stat card turns red with the count:

![The home dashboard showing the red "Dag Import Error 1" card](/assets/screenshots/dev-import-error-home.png)

Open it to see the offending file, its bundle, and the full traceback:

![The Dag Import Error detail listing the broken file and its traceback](/assets/screenshots/dev-import-error-detail.png)

Fix the file and save — the watcher registers the next good version and the banner
**clears automatically** (~2 s). No restart, no manual cleanup.

{{% alert title="Local vs Cluster" color="info" %}}
This banner is driven by a control-plane feed (`GET /api/v2/importErrors`) and
works in any environment. In **Cluster** you rarely see it: DAGs are
immutable artifacts and a broken DAG fails `dexaflow compile` in **CI** before it
is ever deployed, CI is the safety net there. In **Local**, where you edit live,
the `dexaflow local` watcher publishes the error so you catch it in the UI, not
only the terminal.
{{% /alert %}}

### Where to look when something's wrong

- **Edited and nothing changed in the UI?** Reload the page (structure does not
  auto-refresh). If it's still wrong, check the terminal for `✗`.
- **A task is missing from the graph?** Make sure it is *called* inside the DAG,
  then reload.
- **`Dag Import Error` on the home?** Your DAG failed to parse — open the banner
  (or read the terminal) for the traceback, fix it, and save.
- **A task ran red?** That's a runtime failure, not a parse error — open the run
  and read the task logs.

### Local credentials — GCP, AWS, Azure

`dexaflow local`'s subprocess executor runs each task as a **local process under your
user**, inheriting your shell environment and `$HOME`. So your **local cloud
credentials just work** — no managed Connection needed for local dev:

- **GCP** — `GOOGLE_APPLICATION_CREDENTIALS`, or Application Default Credentials
  (`gcloud auth application-default login` → `~/.config/gcloud`).
- **AWS** — `AWS_ACCESS_KEY_ID`/`AWS_PROFILE` in the env, or `~/.aws/credentials`.
- **Azure** — `AZURE_*` in the env, or the Azure CLI cache (`~/.azure`).

The provider SDKs find these through their default credential chains, exactly as if
you ran the task by hand — so iterating on a DAG that touches your *real* cloud
accounts needs no extra credential wiring locally.

> In **Cluster** mode, task pods are isolated and do **not** inherit your
> local env — there you deliver credentials through managed **Connections** (see
> [Variables & Connections](/author-dags/variables-connections/)). Same DAG, two credential
> sources: local env for the Local loop, managed Connections in production.

### Resilience (self-healing)

Dexaflow Local keeps its own state consistent without manual cleanup:

- **Stale state self-heals on boot.** If a reused metadata DB still carries DAGs or
  import errors from a previous run or workspace, on startup Local reconciles them
  against your workspace — deregistering DAGs whose files are gone and clearing
  orphan import errors (fail-safe: if it cannot list the control plane, it removes
  nothing).
- **A DAG's per-DAG venv is reclaimed when the DAG is removed** (and re-created if
  it comes back), so virtualenvs don't pile up on disk.
- **Docker wedged? Dexaflow Local still runs.** If Docker is present but unresponsive, Local
  falls back to a Docker-free managed Postgres and the subprocess executor instead
  of aborting, or force it with `dexaflow local --postgres managed`.



## Redeploying Go changes (`make lite-redeploy`)

The fastest way to validate a change end-to-end against `dexaflow local` , 
without going through `git tag`, the release pipeline, install-smoke, or
`curl | sh`. The script is `scripts/lite-redeploy.sh`, wired as a
Makefile target.

### When to use

- Validating a Go change in the control plane, the agent, or the CLI
  against a real `dexaflow local` boot.
- Reproducing a runtime bug a user reported, without round-tripping
  through the release machinery.
- Smoke-testing a fix BEFORE cutting a tag — keeps release tags clean.

This is **not** an install path. Real users still install via
`install.sh` from a published release (see `docs/installation.md`).

### What it does

1. **Builds** `dexaflow`, `dexaflow-server`, and `dexaflow-agent` from the
   current working tree (no `git tag` needed).
2. **Ad-hoc code-signs** the binaries on macOS so the OS does not
   SIGKILL them at exec (Sequoia 14+ refuses to run an unsigned binary
   that carries `com.apple.provenance` — silent failure mode with
   exit 137 and no log output).
3. **Stops** any running `dexaflow local` (via the script's pidfile, with
   a `pkill -f "dexaflow local"` fallback).
4. **Swaps the binaries in both locations** `dexaflow local` resolves
   them from — `./bin/` (the repo's local bin, preferred by
   `resolveBinary` in `internal/cli/dev_binaries.go`) and `~/.dexaflow/bin/` (the
   user-install location). Keeping them in lockstep is critical: if
   only one is updated the stale one silently runs and the dev loop
   becomes confusing fast (this happened — see the commit that added
   the script).
5. **Starts** `dexaflow local --postgres managed` (a docker-free local
   Postgres on a Unix socket, so the loop does not collide with any
   `postgres:18` you already have on 5432).
6. **Polls** `/readyz` and reports the boot URL + PID + log path.

### Usage

```sh
make lite-redeploy            # rebuild, restart, tail-ready
PORT=9090 make lite-redeploy  # custom HTTP port
LOG_LEVEL=debug make lite-redeploy   # verbose
```

After it returns:

```sh
# log tail (boot lines, http requests, executor activity)
tail -f /tmp/leoflow-lite.log

# get / rotate the admin password
~/.dexaflow/bin/dexaflow local reset-password

# stop
kill "$(cat /tmp/leoflow-lite.pid)"
```

### The two-binary trap (why this script exists)

`dexaflow local` is a thin orchestrator: it spawns `dexaflow-server` as a
subprocess. The Subprocess executor (the dev-only path that runs your
Python tasks) in turn spawns `dexaflow-agent`. So a single `dexaflow local`
process tree uses **all three binaries**:

```
dexaflow local (CLI / orchestrator)
└── dexaflow-server (control plane HTTP + gRPC + scheduler)
    └── dexaflow-agent (per-task subprocess; runs the user's dag.py)
```

If you rebuild only `dexaflow` (the CLI) but leave a stale `dexaflow-server`
behind, lite still boots — but the control plane that actually handles
requests is the OLD code. Symptom: your code change "doesn't show up"
and you waste 30 minutes second-guessing the test. The script avoids
this by rebuilding and swapping all three on every invocation.

### How this fits the GitOps flow

| Layer | Tool | Triggered by | Validates |
|---|---|---|---|
| **Local dev loop** | `make lite-redeploy` | manual `make` | a change runs against a real `dexaflow local` |
| **PR CI** | `.github/workflows/ci.yaml` | `pull_request` | unit + integration + lint + e2e on the PR HEAD |
| **Release CI** | `.github/workflows/release.yaml` | `push: tags: v*` | the published binaries install, boot, and upgrade cleanly across 7 distros |

The local loop is the **inner ring** — it catches "does my change boot
at all" in seconds, before you push. The release smoke jobs are
designed for stable releases; they retract a published tag to a draft
on any failure. Using the local loop first keeps release tags clean
and avoids the retract / re-cut churn.

If you find yourself cutting a release tag purely to test a Local change,
that is a smell — `make lite-redeploy` will give you the same
validation in seconds without burning a tag number.
