---
title: "ADR 0119: an install runs one tenant unless the operator asks for more"
linkTitle: "0119 · One tenant by default"
weight: 1190
description: "ADR 0119: tenancy.mode is single by default, so the operator service API refuses to create a second tenant until it is set to multi. A database that already holds several tenants is served as multi-tenant under either value, so an upgrade does not change it."
---

**Status:** Accepted (2026-12-16)
**Date:** 2026-12-16
**Relates:** ADR 0068 (what a patch may carry), ADR 0104 (row level security as a second tenant barrier), #2762, #1283 (the operator service API)

## Context

Every install starts with one tenant, `default`, created by migration 001. The
only product path to another is the operator service API
(`PUT /api/v2/service/tenants/{tenant}`, #1283), open to whoever configured
`auth.service_token`.

Serving several tenants from one control plane is a different job from running
one. The operator decides how tenants share a task namespace, nodes and
credentials, sizes their pools and sets their limits. Most installs serve one
organization and need none of it, yet nothing in the product says which of the
two setups an install is, and the first call to the service API moves it from
one to the other.

## Decision

1. **`tenancy.mode` is `single` or `multi`, and `single` by default**, in every
   edition. The chart exposes it as `tenancy.mode`. Any other value fails boot,
   and the render.
2. **Under `single`, creating a tenant besides `default` is refused** with a
   `403` that names the setting, and nothing is written. `default` can still be
   updated (limits, pool size, display name). The refusal is audited.
3. **A database that already holds another tenant is served as `multi`**,
   whatever the setting says: its tenants run, are updated, and can be added
   to. The API process logs at boot that the setting can say so.
4. **`multi` is documented as an advanced setup**, with one tenant as the
   default and the recommendation. No multi-tenant feature is removed.

The check is in the repository's `EnsureTenant`, the one place that creates a
tenant, and the server's repository refuses to be built without being told the
mode.

### Against the safety bar of ADR 0068

One case changes in a patch: an install that has only `default`, has a service
token, and whose automation creates its first other tenant after the upgrade.
That call answers `403` until `tenancy.mode: multi` is set. Nothing already
running is affected, the answer names the fix, and the version notes list the
case, so it is accepted here as a recorded exception to point 2 of the bar.

## Alternatives considered

- **Refuse to start when `single` meets several tenants.** It is explicit, but
  it turns an upgrade that sets nothing into an outage.
- **Let the chart keep the mode of the live release**, as the install profile
  does. `helm template` and GitOps renderers cannot see the live release, and
  installs outside Helm have no chart. The database knows the answer on every
  path.
- **Default to `multi` in the server and `single` in the chart.** Two defaults
  for one setting, and an install outside the chart would keep today's
  behavior without anyone choosing it.
- **Documentation only.** It would leave the first service API call as the only
  thing that decides which setup an install is.

## Consequences

- An operator who hosts several organizations sets one value on a new install.
- `single` describes what may be created, not what exists: an install that once
  had a second tenant is treated as multi-tenant for good, because nothing in
  the product deletes a tenant.
- Tests and tools that build a bare repository create tenants freely, as before.
