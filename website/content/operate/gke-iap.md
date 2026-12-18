---
title: Run on GKE behind Identity-Aware Proxy
linkTitle: Sign-in with IAP (GKE)
weight: 94
description: Put the control plane behind Google Identity-Aware Proxy, so people sign in once with Google and IAM decides who gets in.
---

On GKE, Identity-Aware Proxy (IAP) can sign people in at the Google load
balancer, the way Cloud Composer does. With `auth.iap.enabled`, Dexaflow signs
in the person IAP authenticated: one Google sign-in, no OAuth client secret in
Dexaflow, and IAM on the backend service decides who reaches the server at all.
The design is [ADR 0120](/project/adrs/0120-sign-in-behind-identity-aware-proxy/).

What the server trusts is only the JWT that IAP adds and Google signs,
`x-goog-iap-jwt-assertion`, checked against Google's published keys, the IAP
issuer and this deployment's audience. The unsigned
`x-goog-authenticated-user-*` headers are never read.

## Before you start

- A GKE cluster, the chart installed with `ingress.enabled` and a hostname
  with a Google-managed or your own certificate. IAP needs HTTPS.
- The OAuth consent screen configured in the project. For browsers of people
  inside your Google Workspace organization the Google-managed OAuth client is
  enough. For accounts outside it, and for the CLI or CI (programmatic access
  needs a client ID to request tokens for), create an OAuth client and put its
  `client_id` and `client_secret` in a Secret named by
  `auth.iap.backendConfig.oauthClientCredentialsSecret`.
- At least one local admin account with a password, for
  `auth.iap.breakGlassEmails`. It is the way back in when IAP, Google or a
  wrong audience is what is broken.

{{% alert title="Set break-glass accounts first" color="warning" %}}
With IAP on, password sign-in is refused for every account not in
`auth.iap.breakGlassEmails`. Create the local account and list it before you
turn IAP on.
{{% /alert %}}

## 1. Install with IAP at the load balancer

The assertion's audience names the backend service the GKE Ingress creates, and
that exists only after the first install. So the first install turns IAP on at
the load balancer only, and the second step tells the server the audience.

```yaml
ingress:
  enabled: true
  hosts:
    - host: dexaflow.example.com
      paths:
        - path: /
          pathType: Prefix
auth:
  iap:
    loadBalancerOnly: true
```

This renders a `BackendConfig` with IAP on and a `/readyz` health check and
points the Service's `http` port at it. When `ingress.className` is empty the
chart asks for the `gce` class, because IAP through a BackendConfig works only
on the GKE Ingress controller. Until step 2 the server keeps its password
sign-in behind IAP.

Grant access in IAM: **Security → Identity-Aware Proxy**, select the backend
service, **Add principal** with the role **IAP-secured Web App User**, for a
group, a domain or single accounts.

## 2. Read the audience and turn the sign-in on

```sh
gcloud compute backend-services list --filter="name~dexaflow"
gcloud compute backend-services describe NAME --global --format='value(id)'
gcloud projects describe PROJECT_ID --format='value(projectNumber)'
```

The audience is `/projects/PROJECT_NUMBER/global/backendServices/ID`.

```yaml
config:
  # The load balancer's address, so the audit log records the client.
  trustedProxies:
    - 130.211.0.0/22
    - 35.191.0.0/16
    - LOAD_BALANCER_IP/32

auth:
  iap:
    enabled: true
    loadBalancerOnly: false
    audience: /projects/123456789012/global/backendServices/1234567890123456789
    # Workspace: pin the hd claim to a tenant.
    tenantClaim: hd
    tenantClaims:
      "example.com": default
    # Or, for Gmail accounts or when IAM alone decides: one tenant for everyone.
    # tenant: default
    defaultRole: viewer
    breakGlassEmails:
      - admin@example.com
```

`helm upgrade` with these values. The chart refuses to render when the audience
is not a backend service path, when no tenant decision is set, when both are, or
together with `auth.oidc.enabled`.

## What people see

Opening the UI sends them through Google sign-in at IAP, then straight in: the
sign-in page forwards to `/api/v2/auth/iap/login`, which creates the user on the
first visit (`jitProvisioning`) with `defaultRole`. The assertion carries no
groups, so any other role is assigned in Dexaflow, and sign-in leaves the roles
of a returning user as they are. Only Google accounts sign in. A first IAP
sign-in never links to an existing account by address, since the assertion
carries no `email_verified` claim (`auth.oidc.link_by_email` applies to OIDC
only); an address already held by another account is refused as
`email_in_use`.

Users are keyed like a Google OIDC sign-in, so a deployment that moves from
`auth.oidc` with Google to IAP keeps its users. Their roles are kept as they
were at the last OIDC sign-in; from then on an administrator manages them.

**Sign out** clears the Dexaflow session; the next request signs the person in
again through IAP, without asking anything. To end the IAP session too, open
`https://dexaflow.example.com/?gcp-iap-mode=CLEAR_LOGIN_COOKIE`.

## Every request is checked

With `auth.iap.requireAssertion` (on by default) every authenticated request
must carry a valid assertion:

- A browser session must belong to the person the assertion names, under the
  tenant and domain rules as they are now. When IAM stops admitting someone,
  their session stops working at the next request, and the cookie is cleared.
- A session token sent as a bearer is held to the same rule: it is a person's
  credential wherever it travels.
- An API token or CI session needs an assertion for this backend from whoever
  IAM admitted, so CI can call as a service account.
- A break-glass account's session (tenant `default`, password login) needs
  none, so it works with IAP down. Its API tokens still need IAP.
- Renewing a session token needs a request that came through IAP.

The chart refuses `service.type: LoadBalancer` with IAP on, because that
address does not pass through IAP. With `NodePort`, keep the nodes' ports
closed to everything but Google's health check and proxy ranges
(`130.211.0.0/22`, `35.191.0.0/16`), which is what the GKE Ingress firewall
rule does.

The operator service API (`/api/v2/service/`), which authenticates with
`auth.serviceToken`, is the exception: in-cluster automation calls it without
the load balancer, so keep that token as closely held as the database password.

A request that reaches the server without IAP, through a port-forward or a
Service exposed by mistake, is refused with `401` even when it holds a valid
session cookie, and the refusal is audited as `iap.request.denied`.

## The CLI behind IAP

IAP answers the CLI before Dexaflow does, so the CLI sends a Google ID token in
`Proxy-Authorization`, which IAP consumes, and its Dexaflow token in
`Authorization` as usual. Set it in `DEXAFLOW_IAP_TOKEN`:

```sh
# A service account (CI): the audience is the client ID of the OAuth client
# named by auth.iap.backendConfig.oauthClientCredentialsSecret.
export DEXAFLOW_IAP_TOKEN="$(gcloud auth print-identity-token \
  --impersonate-service-account=ci@PROJECT.iam.gserviceaccount.com \
  --audiences=OAUTH_CLIENT_ID --include-email)"
export DEXAFLOW_TOKEN=...   # a Dexaflow API token
dexaflow dags list
```

The service account needs the IAP-secured Web App User role. The token is sent
only over `https`. Google ID tokens last an hour, so a long pipeline fetches a
new one per step.

## When sign-in is refused

A refused sign-in shows the sign-in page with the error and writes an
`iap.login.failure` row to the audit log with the reason:

| Reason | Cause |
|---|---|
| `missing_assertion` | The request did not come through IAP. |
| `token_invalid` | Signature, issuer or audience wrong: check `auth.iap.audience`. |
| `token_expired` | Clock skew larger than `clockSkewSeconds`. |
| `not_google_account` | The identity is not a Google account (Identity Platform, external). |
| `email_changed` | The user's stored address is not the account's address any more: update the user. |
| `tenant_not_allowed` | No `hd` claim (a Gmail account) or a domain not in `tenantClaims`. |
| `email_domain_not_allowed` | Not in `allowedEmailDomains`. |
| `break_glass_account` | A break-glass address signs in with its password only. |
| `no_user_jit_off` | `jitProvisioning` is off and the user does not exist. |
| `email_in_use` | A local account of the tenant already has this address. |
