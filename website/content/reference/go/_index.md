---
# --- AUTO redirect aliases (build_redirects.py) — do not edit by hand ---
aliases:
  - /go-api.html
# --- end AUTO redirect aliases ---
title: Go packages (GoDocs)
linkTitle: Go packages
weight: 30
description: GoDocs for the control plane, scheduler, executor, agent, and storage — one page per package.
cascade: { type: docs }
---

Dexaflow's control plane, agent, and CLI are Go. Every exported identifier carries a
GoDoc (Go Report Card A+ is the quality floor), and each symbol links to its source
on GitHub. One page per package keeps each reference a readable length.

The per-package pages are **generated from source** by `gomarkdoc`
(`website/scripts/gen-go.sh`) and listed in the sidebar. Packages exported to this
reference:

- `pkg/client`: the typed `/api/v2` client (**Stable**)
- `pkg/dagspec`: validates a compiled `dag.json` with the registration rules (**Stable**)
- `pkg/mcp`: the MCP server core, to build a server with tools of your own (**Experimental**)
- `pkg/admission`: the dispatch admission hook contract (ADR 0100) (**Stable**)
- `pkg/server`: runs the control plane from your own Go program (ADR 0099) (**Stable**)
- `pkg/logsink`: the task log sink contract, for `server.WithLogSink` (ADR 0099) (**Stable**)
- `pkg/xcomstore`: the XCom value store contract, for `server.WithXComBackend` (ADR 0099) (**Stable**)
- `pkg/authn`: the sign-in contracts, for `server.WithAuthenticator` and `server.WithTrustedIssuer` (ADR 0099) (**Stable**)
- `internal/domain` — core types (DAG, Task, Run, …)
- `internal/scheduler` — the state machine
- `internal/executor` — K8s / subprocess executors
- `internal/dispatch` — executor routing
- `internal/agent` — the in-container agent
- `internal/agentrpc` — agent gRPC
- `internal/storage` — Postgres / Redis
- `internal/auth` — JWT + RBAC
- `internal/config` — configuration
- `internal/cli` — the `leoflow` CLI
- `internal/api` — HTTP handlers

## Compatibility of the public packages

The packages under `pkg/` are public API ([ADR 0099](/project/adrs/0099-public-server-package/)),
and the `internal/` ones are not: Go refuses to import them from another module,
and they change in any release. Each public package has a
[stability level](/project/stability/): `pkg/mcp` is **Experimental**, as the
MCP server is, and every other package listed above is **Stable**. A package
added under `pkg/` starts Experimental until the stability page lists it.

From 1.0.0 ([ADR 0133](/project/adrs/0133-the-1.0-contract-and-the-road-to-it/),
whose rule replaces the one of ADR 0099 from then on):

- **A Stable package only gains things within the 1.x line.** Adding a
  function, an option, a struct field or a method to a struct is not a break.
  A removal or an incompatible change needs a deprecation of two minors and
  waits for 2.0.0.
- **An Experimental package may change or go away in any minor.**
- **An interface you implement does not grow.** A method added to an exported
  interface would break every implementation, so a new capability comes as an
  optional second interface that the server checks for.

Before 1.0.0 a patch release never breaks an exported identifier of `pkg/`,
and a minor may once the identifier was marked `Deprecated:` in the previous
minor, with a changelog entry that says what to use instead.

Every pull request runs `apidiff` on each `pkg/` package against its base
branch and against the last GA tag. An incompatible change to a Stable package
fails unless it is announced as above; one to an Experimental package is
listed and does not fail.
