---
title: "ADR 0120: sign-in behind Google Identity-Aware Proxy"
linkTitle: "0120 · Sign-in behind IAP"
weight: 1200
description: "ADR 0120: auth.provider iap signs in the person Google Identity-Aware Proxy authenticated, from the ES256 assertion Google signs for this backend only. The user is keyed like a Google OIDC sign-in, every request must keep carrying an assertion for the same person, break-glass password accounts stay, and the CLI reaches the server through IAP with Proxy-Authorization."
---

**Status:** Accepted (2026-12-17)
**Date:** 2026-12-17
**Relates:** ADR 0057 (OIDC sign-in), ADR 0060 (break-glass accounts), ADR 0074 (API tokens), #2721, #1177

## Context

On GKE the usual way to put an internal web application behind Google
sign-in is Identity-Aware Proxy (IAP), as Cloud Composer does: the Google load
balancer authenticates every request, IAM on the backend service decides who
gets through, and the application receives a JWT that Google signs,
`x-goog-iap-jwt-assertion`.

Dexaflow could already run behind IAP, but only with OIDC behind it: the person
signs in twice, once at IAP and once at Google again through the OIDC flow, and
an operator configures and keeps two OAuth clients in step. A test on GKE
(#2721) confirmed what the assertion carries:

- ES256, issuer `https://cloud.google.com/iap`, audience
  `/projects/NUMBER/global/backendServices/ID`, about ten minutes of validity;
- `sub` is `accounts.google.com:ID`, where the OIDC ID token has the bare `ID`;
- no `email_verified` claim; `hd` only for a Workspace account;
- IAP also adds `x-goog-authenticated-user-email` and `-id`, which are **not
  signed**.

The requirement for this work was that it adds no way into the control plane
that does not exist today.

## Decision

1. **`auth.provider: iap`** (Cluster edition) signs a person in from the
   assertion alone. `GET /api/v2/auth/iap/login` verifies it and resolves the
   user through the same code as an OIDC sign-in (tenant, default role, JIT,
   inactive user, tenant mismatch, address already in use), then sets the same
   session cookie. The sign-in page sends the browser there directly; a refused
   sign-in renders the page instead, so there is no redirect loop.
2. **Only the signed assertion is read.** It must verify against Google's
   published keys, as ES256 only, with the issuer and the one configured
   audience (`auth.iap.audience`) equal, `exp` and `iat` present and within
   `clock_skew_seconds` (30 s by default), and a subject and email present.
   The unsigned `x-goog-authenticated-user-*` headers are never read.
3. **The tenant is decided by configuration**: either one fixed tenant
   (`auth.iap.tenant`, so IAM alone decides who gets in, the setting for Gmail
   accounts), or the `hd` claim pinned through `tenant_claims`, refused when
   absent or unmapped and never sent to `default`. `allowed_email_domains`
   narrows further. Exactly one of the two tenant modes, checked at boot and at
   render.
4. **Only Google accounts sign in, keyed like a Google OIDC sign-in.**
   `accounts.google.com:ID` becomes provider `https://accounts.google.com` and
   subject `ID`, so moving from `provider: oidc` with Google to `iap` keeps
   every user. Any other subject (an Identity Platform or external identity) is
   refused at sign-in; where only passage through IAP is checked it keeps the
   IAP issuer as provider and the whole `sub`, so it can never collide with a
   Google account.
5. **The email counts as verified.** IAP sends no `email_verified`, but the
   email of a Google account is its own address, which Google has verified for
   the account to sign in at all.
6. **Roles are Dexaflow's.** The assertion carries no groups, so
   `default_role` is granted when the user is created and a returning user's
   roles are left as an administrator set them, unlike OIDC, which reconciles
   them with the IdP's groups at every sign-in. A returning user whose stored
   address is no longer the assertion's is refused (`email_changed`), because
   every later request is bound to that address.
7. **Every authenticated request keeps carrying an assertion**
   (`auth.iap.require_assertion`, on by default). A person's session token,
   from the cookie or sent as a bearer, is refused unless the request carries
   a valid assertion under the sign-in policy for the same email as the
   session; a refused cookie is cleared. A machine credential, an API token
   (ADR 0074) or a CI session (ADR 0092), only needs a valid assertion for this
   backend, for any caller: it is its own credential, and a CI service account
   has no Workspace domain. Token renewal, which authenticates its own token,
   needs a request that came through IAP. The operator service API
   (`/api/v2/service/`), authenticated by `auth.service_token`, is outside the
   gate: it is an operator credential that in-cluster automation uses without
   the load balancer. This closes the paths that reach the
   server without passing through IAP, such as a port-forward or a Service
   exposed by mistake, stops a copied session token from working for anyone
   but its owner, and ends a session within a request once IAM stops admitting
   its owner, instead of at the end of the token's lifetime.
8. **Break-glass accounts stay** (`auth.iap.break_glass_emails`): password
   sign-in is refused for every other account, as under OIDC. Their sessions in
   tenant `default`, the only tenant a password login lands in, need no
   assertion, so they still work when IAP is what is broken; their API tokens
   do. The IAP sign-in refuses a break-glass address so that such a session
   can only come from the password login.
9. **The CLI reaches the server through IAP** by sending a Google ID token from
   `DEXAFLOW_IAP_TOKEN` as `Proxy-Authorization`, which IAP consumes, so
   `Authorization` keeps carrying the Dexaflow token. It is sent only over
   https and never on a redirect to another host.
10. **The chart** renders a GKE `BackendConfig` with IAP on and a `/readyz`
   health check, points the control-plane Service's `http` port at it, asks for
   the `gce` Ingress class when none is chosen, refuses a `LoadBalancer`
   Service, which would be an address around IAP, and refuses at render what
   the server would refuse at boot. The agent gRPC port is not behind the load
   balancer and is not affected.

## Consequences

- One Google sign-in instead of two, and no OAuth client secret in Dexaflow.
- The load balancer's address must be in `config.trustedProxies`, or the audit
  log records the load balancer instead of the client.
- The assertion carries no groups, so sign-in grants only `default_role`, at
  creation; further roles are assigned in Dexaflow and kept across sign-ins.
- A trusted issuer (`auth.trusted_issuer`) can still hand sessions off under
  `iap`; they are held to the gate like any person's session.
- Sign-out clears the Dexaflow session, and the next request signs the person
  in again through IAP. Ending the IAP session is documented
  (`?gcp-iap-mode=CLEAR_LOGIN_COOKIE`).
- With `require_assertion` on, a session is bound to the person at IAP, so two
  people cannot share a browser session through a copied cookie.

## Alternatives considered

- **Keep OIDC behind IAP.** It works today and needs no code, but the person
  signs in twice and the deployment holds a second OAuth client.
- **Trust the `x-goog-authenticated-user-email` header.** It is not signed:
  anything that reaches the server without IAP can set it.
- **Read the assertion on every request instead of minting a session.** It
  would make the assertion the only credential, but every existing check
  (roles, inactive users, tenant binding, API tokens) is built on the
  session; a gate on top of it reuses them and adds the binding.
