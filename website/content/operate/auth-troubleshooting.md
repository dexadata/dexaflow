---
title: Why a sign-in or a request was refused
linkTitle: Auth refusals
weight: 85
description: How to find the exact reason Dexaflow refused a sign-in or an API request, from the reference the user reports, and what each reason code means.
---

Dexaflow tells a browser or a client as little as possible about why it was
refused: `invalid credentials`, `invalid token`, or a sign-in page that says
single sign-on did not complete. Telling a caller that an address is unknown,
or that a tenant is not mapped, tells whoever is probing the deployment the
same thing. The exact reason goes to two places only an operator reads: the
server log and the [audit log](/operate/audit-log/). A request id ties the
three together.

## Find the refusal from what the user saw

Every response carries the request's id:

- an API error body (`application/problem+json`) has it in `request_id`, and
  every response has it in the `X-Request-Id` header;
- the sign-in page a refused single sign-on lands on shows it as
  **Reference for the administrator**, and so does the CLI device sign-in page.

Ask the user for that value, then search the server log for it. The request's
log line (`"msg":"http request"`) carries `auth_reason`, and for a refused
single sign-on the WARN line `oidc: login denied` (or `iap: request denied`)
carries `reason` and the same `request_id`:

```sh
kubectl logs deploy/dexaflow --since=1h | grep '"request_id":"<reference>"'
```

Sign-in refusals are also in the audit log, with the reason and the request id
in the entry's metadata:

```sql
SELECT occurred_at, action, metadata->>'email' AS email,
       metadata->>'outcome' AS outcome, metadata->>'reason' AS reason, metadata->>'request_id' AS request_id
FROM audit_log
WHERE action LIKE 'auth.%' OR action LIKE 'oidc.%' OR action LIKE 'iap.%'
ORDER BY occurred_at DESC
LIMIT 20;
```

A client may send its own `X-Request-Id` to correlate with its logs. One that
is not 1 to 128 characters of letters, digits, `.`, `_`, `:` or `-` is
replaced with a fresh id.

## Password sign-in

The client always hears `401 invalid credentials`. The reason is in
`auth_reason` and in the `auth.login` or `auth.break_glass` audit entry.

| Reason | What happened | What to change |
|---|---|---|
| `unknown_user` | No user of the tenant has that address. | Check the address and the tenant; create the user. |
| `user_inactive` | The user exists and is deactivated. | Reactivate the user if they should sign in. |
| `sso_only_user` | The user signs in through single sign-on and has no password. | Use the single sign-on button. |
| `wrong_password` | The password does not match. | Have the user check it, or set a new one ([Users, roles and tokens](/operate/users-roles-tokens/)). |
| `break_glass_not_allowed` | Single sign-on is on and the address is not in `auth.oidc.break_glass_emails` (or `auth.iap.break_glass_emails` under IAP). | Add it there if this account is meant to be a break-glass account. |
| `bad_credentials` | A credential store that names no reason refused it: a custom authenticator plugged in through `pkg/authn`. | Read that authenticator's own log. |

A sign-in refused this way still counts toward the address's login rate limit.

## API requests and the UI session

The client hears `401 invalid token` (or `missing bearer token`), or `403` with
the permission or scope it lacks. `auth_reason` says which:

| Reason | Status | What happened | What to change |
|---|---|---|---|
| `missing_credentials` | 401 | The request carried no bearer token and no session cookie. | Sign in, or send `Authorization: Bearer <token>`. |
| `token_expired` | 401 | The token is past its expiry. | Sign in again; a CLI renews by itself up to `auth.jwt.max_lifetime_seconds`. |
| `token_user_inactive` | 401 | The token (a session, a CLI token or an API token) is valid and its user, or the API token's owner, was deactivated since. | Reactivate the user. |
| `token_user_not_found` | 401 | The token is valid and its user was deleted. | Create the user again and sign in. |
| `token_session_revoked` | 401 | The session began before the user was last deactivated, which ends it even once the user is active again. | Sign in again. |
| `session_lifetime_exceeded` | 401 | A renewal (`POST /api/v2/auth/token/renew`) came after `auth.jwt.max_lifetime_seconds` since the first sign-in. | Sign in again. |
| `api_token_unknown` | 401 | No API token has that value: it was deleted, or mistyped. | Create a new token. |
| `api_token_revoked` | 401 | The API token was revoked. | Create a new token. |
| `api_token_expired` | 401 | The API token is past its expiry. | Create a new token, with a longer lifetime up to `auth.api_tokens.max_ttl`. |
| `api_token_tenant_mismatch` | 401 | The API token's owner is now in another tenant than the token was created in. | Create the token again from the owner's tenant. |
| `token_tenantless` | 401 | The token names no tenant. | Mint it again from this control plane. |
| `token_invalid` | 401 | Anything else: another signing key (a rotated `auth.jwt.secret`, another install), a malformed token, another audience. The log line's `cause` has the parser's error. | Compare `auth.jwt.secret` and `previous_secrets` across replicas; sign in again. |
| `session_wrong_host` | 401 | A session cookie of another tenant's host was sent here. | Sign in on this host. |
| `cookie_cross_origin` | 403 | A change authorized only by the session cookie came from another origin. | Send the token in the `Authorization` header. |
| `missing_permission` | 403 | The user's roles do not grant the route's permission, named in the answer. | Grant a role that has it. |
| `missing_scope` | 403 | A scoped token lacks the route's scope, named in the answer. | Mint a token with that scope. |
| `scoped_token_route` | 403 | A scoped token called a route no scope opens. | Use a user's own token. |
| `deploy_requires_issuer` | 403 | `auth.trusted_issuer.deploy_audience` is set and the caller is not a bearer of it. | Deploy from the trusted CI issuer. |
| `dag_outside_credential` | 403 | The deploy token or CI session is limited to some DAGs (`dag_ids`) and the DAG is not one of them. The detail names the patterns and the DAG. | Deploy the DAG with a credential that covers it, or widen the token's `--dag-ids` or the CI rule's `dag_ids`. |
| `no_principal` | 401 | A permission check ran on a route the authentication middleware did not cover. | Report it: it is a wiring fault. |

## Single sign-on

The reasons of a refused OIDC sign-in (`tenant_not_allowed`,
`email_not_verified`, `no_user_jit_off`, `issuer_mismatch` and the rest) and
what to change for each are listed in
[SSO with Google Workspace: when a login is denied](/operate/sso-google-workspace/#when-a-login-is-denied);
they hold for every provider. The IAP sign-in reasons are in
[Run on GKE behind Identity-Aware Proxy: when sign-in is refused](/operate/gke-iap/#when-sign-in-is-refused).
