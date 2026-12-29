---
title: Users, roles and API tokens
linkTitle: Users and tokens
weight: 94
description: Local and single sign-on users, the built-in roles and what each can do, session tokens, and long-lived API tokens for CI and scripts.
---

Every request to the control plane acts as a user of one tenant. What the user
may do is the union of its roles' permissions. A request carries the user's
identity as a short session token, from a sign-in, or as a long-lived API
token the user created, which can only narrow what the user may do.

## Local users and single sign-on users

A **local user** signs in with an email and a password. The first one is the
bootstrap admin, created at boot from `bootstrap.email` and
`bootstrap.password_hash` (or `bootstrap.password`) in tenant `default`; on
Dexaflow Local it is the admin `dexaflow local` sets up. An admin creates more:

```sh
dexaflow auth create-user --email ana@example.com --password-stdin \
  --role operator < password.txt
```

or through the API, `POST /api/v2/users` with
`{"email": "...", "password": "...", "roles": ["operator"]}`. The email is
lowercased and must be unique in the tenant; the password must be at least 8
characters; each role must exist in the tenant. Creating users needs
`write:user`, which only `admin` has. `GET /api/v2/users` lists them.

A **single sign-on user** has no password. With OIDC
([Google Workspace](/operate/sso-google-workspace/),
[Entra ID, Okta and others](/operate/sso-other-providers/),
[Cognito](/operate/sso-cognito/)), the user row is created at the first sign-in
when `auth.oidc.jit_provisioning` is on, with the roles that
`auth.oidc.role_mappings` gives the user's groups, or `auth.oidc.default_role`
when none match. To create SSO users beforehand instead, turn on
`auth.oidc.link_by_email` and create them with `dexaflow auth create-user`:
the first SSO sign-in with the same verified address binds to that account,
removes its password, ends the sessions and revokes the API tokens it had, and
replaces its roles with the mapped ones. An account
with administrative permissions, an inactive one, or one whose address is in
`auth.oidc.break_glass_emails` is never linked. With a [trusted issuer](/reference/configuration/#trusted-issuer-bearer-tokens),
the platform in front of Dexaflow creates the user and sets its roles through
the operator service API. While OIDC is on, password sign-in is refused except
for the emails in `auth.oidc.break_glass_emails`.

An admin deactivates or reactivates a user of their tenant with
`PATCH /api/v2/users/{user_id}` and the body `{"is_active": false}` (or
`true`). The admin needs `write:user` and cannot deactivate their own account.
A deactivated user is refused at its next request, and so are its session,
its token renewals and its API tokens; a new sign-in is refused too. The
change is recorded in the [audit log](/operate/audit-log/) as
`user.deactivate` or `user.activate`; the deactivation entry also counts the
API tokens it revoked. Deactivating ends the user's credentials for good: its
API tokens are revoked, and every session it had stays refused. Reactivating
restores the user with the roles it had, and the user signs in again and
creates new API tokens.

The same call changes a local (password) user's roles and password. The body
`{"roles": ["editor", "operator"]}` replaces every role the user has, and
`{"roles": []}` removes them all. `{"password": "..."}` sets a new password,
8 characters to 72 bytes, and ends the sessions the user had; its API tokens
stay, so revoke them too after a suspected compromise. One body can carry
`is_active`, `roles` and `password` together, and each part is recorded in
the audit log (`user.roles_set`, `user.password_set`). A single sign-on or
trusted issuer user gets its roles from the identity provider at each sign-in
and has no password here, so the call refuses both for it with 409. No change
may leave a tenant that has an active admin without one: removing the last
admin's `admin` role or deactivating the last active admin answers 409.

From the command line, `dexaflow auth update-user` does the same, naming the
user by `--id` or `--email`:

```bash
dexaflow auth update-user --email bob@example.com --role editor --role operator
dexaflow auth update-user --email bob@example.com --deactivate
dexaflow auth update-user --email bob@example.com --password-stdin < new-password.txt
```

A password change ends the sessions opened under the old password. When the
bootstrap admin's password changes (a new `bootstrap.password` or
`bootstrap.password_hash` at boot, or `dexaflow local reset-password`), every
session and renewal the admin had is refused and the admin signs in again.
A restart with the same password ends nothing. The admin's API tokens are not
tied to the password: after a suspected compromise, list and revoke them too.

## Built-in roles

Every tenant has these roles. They are system roles: they cannot be deleted,
and an upgrade does not assign them to anyone.

| Role | Can |
|---|---|
| `viewer` | Read DAGs, runs, task instances, XComs, pools, connections, variables and the configuration. |
| `editor` | What `viewer` can, plus author DAGs, write connections and variables, and give a DAG's tasks secrets (`use:variable`, `use:connection`). |
| `operator` | What `editor` can, plus trigger runs, set run and task states, clear tasks, and write pools. |
| `deployer` | Read DAGs and their versions, register versions and set the current version, keeping the secrets each DAG already receives. Nothing else: meant for CI. |
| `admin` | Everything in its tenant, including users, every user's API tokens and the [audit log](/operate/audit-log/). |

Permissions are pairs such as `read:dag` or `write:pool`; a route that a role
lacks the permission for answers `403`. A user with several roles gets every
permission of each.

### Deploying and secrets

Deploying a DAG runs its code with the variables and connections its tasks
receive, so a principal that may deploy could otherwise read every secret of
the tenant by deploying a DAG that prints them. `use:variable` and
`use:connection` close that: a register or a rollback (`PUT
.../currentVersion`) by a principal without them may give the DAG's tasks only
the secrets of that kind its current version already receives.

- A version that declares a secret the current version does not reach, or a
  rollback to such a version, answers `403` and names the secret and the
  permission. Someone with the permission deploys it once; after that the
  deployer keeps deploying it.
- Under `auth.secret_scoping: permissive`, a task that declares nothing
  receives the whole vault. A version pushed without the permission that would
  newly receive it, such as a new DAG that declares nothing, is stored
  declared-only for that kind: its tasks receive only what they declare, as
  under `enforce`. A DAG that already received the whole vault keeps it, so
  CI keeps deploying the DAGs it deploys today, and the deployer can change
  their code: on an install that stays `permissive` this limit protects only
  the secrets a DAG does not already receive. Turn on `enforce` to end that.
  The register answers with a warning when it marks a version, and a version
  pushed by a principal with the permission is never marked.
- Under `off` every task receives the whole vault and nothing is gated.

Roles decide, not token scopes: a deploy token of a user whose role holds
`use:*` deploys with them. `editor` and `operator` hold both; `admin` holds
every permission; `deployer` and custom roles hold neither until you grant it.

## Sessions

Signing in, in the UI or with `dexaflow auth login`, gives a session token
that lives `auth.jwt.token_ttl_seconds` (one hour by default). The UI renews
it while it is open, up to `auth.jwt.max_lifetime_seconds` (one day by default)
after the first sign-in; then the user signs in again.

Signing out (`GET /api/v2/auth/logout`, the UI's sign-out) clears the session
cookie in that browser. With single sign-on it also ends the identity
provider's session when `auth.oidc.logout` is not `local` and the provider
publishes an `end_session_endpoint`. It does not revoke the token on the
server: a copy of it made before keeps working, and can be renewed through
`POST /api/v2/auth/token/renew`, up to `auth.jwt.max_lifetime_seconds` after
the sign-in. To end every session of a user at once, deactivate the user. The UI reads its
token back from the session cookie through `POST /ui/auth/token`, the
endpoint the Airflow UI calls for it; that endpoint answers only a request
that already carries the session, and a cross-site page cannot read its answer.

`dexaflow auth login` saves the session for the server it signed in to, and
the other commands use it. With single sign-on it opens the browser, or prints
a code to confirm on another device with `--device`. To sign in with a
password from a script, pass the credentials in the environment rather than on
the command line:

```sh
export DEXAFLOW_USERNAME=ana@example.com
export DEXAFLOW_PASSWORD=...
dexaflow auth login --server https://dexaflow.example.com
```

A password is not sent over plain `http` to a server that is not on the same
machine unless you pass `--allow-insecure-password`.

### Offboarding a single sign-on user

The identity provider is asked only at sign-in. After that, the session renews
without it, so a user disabled or removed at the IdP keeps a session they
already have until `auth.jwt.sso_max_lifetime_seconds` (eight hours by default,
Helm `auth.ssoSessionMaxLifetimeSeconds`) after their sign-in, plus the
`auth.jwt.token_ttl_seconds` of the last renewal, and keeps any API token they
created until it expires. That ceiling covers every session that began with
single sign-on (OIDC, IAP, the CLI device sign-in, a trusted issuer); the
general `auth.jwt.max_lifetime_seconds` (one day by default) still applies when
it is shorter. Set both to zero or less and the session lasts as long as it
keeps renewing. Disabling the user at the IdP only stops new sign-ins.

To end their access at once, also deactivate them in Dexaflow:

1. Disable or remove the user at the identity provider, so they cannot sign in
   again.
2. Deactivate them in each tenant they belong to with
   `PATCH /api/v2/users/{user_id}` and `{"is_active": false}`, as an admin of
   that tenant. A user has a separate row, and so a separate `user_id`, in each
   tenant: find it with `GET /api/v2/users` in that tenant. Their next request
   is refused, their sessions and renewals with it, and their API tokens are
   revoked.

A shorter `auth.jwt.sso_max_lifetime_seconds` shrinks the window for single
sign-on users you do not deactivate; a shorter `auth.jwt.max_lifetime_seconds`
shrinks it for every user, local ones included.

## API tokens

An API token is a long-lived credential a user creates for CI or a script. It
starts with `dxf_`, is shown once, and the server keeps only its SHA-256 hash.
It acts as its owner, with the owner's roles read again on every request, and
its scope narrows them:

- `deploy` reads DAGs and their versions, registers versions and sets the
  current version. Everything else is refused, whatever the owner's roles.
  This is the token for a CI pipeline.
- `read` reads everything its owner can read.

Create one while signed in:

```sh
dexaflow auth create-token --scope deploy --name github-my-dags --ttl 90d
```

or with `POST /api/v2/apiTokens` and
`{"name": "github-my-dags", "scope": "deploy", "expires_in_seconds": 7776000}`.
The owner's roles must allow what the scope does, or the create answers `403`.

- **DAGs.** `--dag-ids 'team_a_*,report'` (`"dag_ids"` in the request)
  limits a deploy token to the DAGs whose `dag_id` matches one of the
  patterns. The deploy routes refuse any other DAG with `403`. See
  [limiting a token to some DAGs](/operate/cicd-deploy/credentials/#credentials-for-the-control-plane).

- **Lifetime.** 90 days by default, from one hour up to
  `auth.api_tokens.max_ttl` (90 days unless the operator changes it, at most
  365 days). A longer lifetime answers `400`. An expired token answers `401`.
- **Listing.** `dexaflow auth tokens list`, `GET /api/v2/apiTokens`, or
  **User > API tokens** in the UI show the name, scope, owner, expiry and last
  use, never the token. A user sees its own tokens; an admin sees every token
  of the tenant.
- **Revoking.** `dexaflow auth tokens revoke <id>`,
  `DELETE /api/v2/apiTokens/{id}`, or **Revoke** in the UI stops the token on
  its next request. An admin can revoke any token of the tenant.
- **Limits.** A user holds at most 50 live tokens, with names unique among
  them. A token cannot create, list or revoke tokens, and it works only in the
  `Authorization` header, never as a browser session.
- **Audit.** Creating, revoking and retiring a token are recorded in the
  [audit log](/operate/audit-log/), with the token's id and name.
- **Turned off.** `auth.api_tokens.disabled: true` stops serving the token
  routes and screen and refuses every API token, for platforms that decide
  access at each sign-in.

The [CI deploy guide](/operate/cicd-deploy/credentials/#credentials-for-the-control-plane)
walks through a service user with the `deployer` role and its deploy token. A
CI job can also skip stored tokens and exchange its own identity token
([CI OIDC](/operate/cicd-deploy/credentials/#deploying-without-a-stored-token-ci-oidc)).

## Tokens from a trusted issuer

A platform in front of Dexaflow can send its own signed tokens as bearer
tokens. Their scopes (`dexaflow:read`, `dexaflow:run`, `dexaflow:deploy`)
narrow the user's roles the same way. The
[configuration reference](/reference/configuration/#trusted-issuer-bearer-tokens)
lists what each scope grants.

## Rotating the JWT secret

`auth.jwt.secret` signs user sessions, task agent tokens and CI sessions.
Rotate it without signing everyone out or failing running tasks by listing the
old secret in `auth.jwt.previous_secrets` for a while: tokens it signed still
verify, and every new or renewed token is signed with the new secret.

With more than one control plane replica, a rolling update runs old and new
replicas side by side, so the new secret has to be known everywhere before
any replica signs with it. Rotate in three rollouts:

1. Generate a new secret (`openssl rand -hex 32`) and add it to
   `auth.jwt.previous_secrets`, keeping the current secret as it is. Roll out
   every replica. Nothing signs with the new secret yet, but every replica now
   accepts it.
2. Swap them: set the new secret as `auth.jwt.secret` and put the old one in
   `auth.jwt.previous_secrets` in its place. Roll out again. Tokens either
   replica signs now verify on both.
3. Wait `auth.jwt.max_lifetime_seconds` (one day by default), at least the
   longest a task attempt runs, and, with warm pools, at least
   `execution.max_worker_lifetime` plus one hour, so every session, task and
   worker token has been renewed onto the new secret or has lapsed. Then
   remove the old secret from `auth.jwt.previous_secrets` and roll out a last
   time.

A single replica, or a `Recreate` rollout, can do steps 1 and 2 in one change.
With the Helm chart, set `auth.jwtSecret` and `auth.jwtPreviousSecrets`, or,
with `auth.existingSecret`, the `jwtSecret` and `jwtPreviousSecrets` keys of
that Secret (several previous secrets comma-separated); the chart refuses
`auth.jwtPreviousSecrets` next to `auth.existingSecret`. A secret listed as
previous cannot contain a comma or start or end with whitespace, a trailing
newline included: one created with `kubectl create secret --from-file` from a
file that ends in a newline has to be recreated without it. A previous secret
is held to the same strength as the current one: a server other machines can
reach (every server that is not Local, and Local listening beyond loopback)
refuses one under 32 bytes or one of the example secrets, since it would keep
verifying tokens anyone could forge. Replacing a short secret therefore signs
everyone out once.

A token signed with a secret that is in neither setting is refused with `401`.
Sign-in codes of `dexaflow auth login` and the single sign-on state cookie are
checked with the current secret only; they live minutes, so a sign-in under
way during the rollout is started again. If the old secret leaked, skip the
wait: leave `auth.jwt.previous_secrets` empty, so every session signs in again
and every running task attempt fails its next call.
