-- name: GetDefaultTenant :one
SELECT id, name FROM tenants WHERE name = 'default';

-- name: GetTenantByName :one
SELECT id, name FROM tenants WHERE name = $1;

-- name: InsertUser :one
-- Mirrors the bootstrap CreateUser insert (tenant_id, email, password_hash) but
-- returns the columns the admin create-user API echoes back to the caller.
INSERT INTO users (tenant_id, email, password_hash)
VALUES ($1, $2, $3)
RETURNING id, email, is_active, created_at;

-- name: GetUserByEmail :one
SELECT u.id, u.tenant_id, u.email, u.password_hash, u.is_active
FROM users u
JOIN tenants t ON t.id = u.tenant_id
WHERE t.name = $1 AND u.email = $2;

-- name: GetUserByOIDCSubject :one
-- Resolve an OIDC identity to a Dexaflow user by its immutable (provider,
-- subject) pair (the trusted link key). Returns the tenant name (not the uuid)
-- so the reconstructed principal matches the login path's User.TenantID, plus
-- the active flag the login gates on. Never selects password_hash.
SELECT u.id, t.name AS tenant, u.email, u.is_active
FROM users u
JOIN tenants t ON t.id = u.tenant_id
WHERE u.oidc_provider = $1 AND u.oidc_subject = $2;

-- name: InsertOIDCUser :one
-- Just-in-time provisioning insert for a first OIDC login: an OIDC-only user
-- (NULL password) linked by (oidc_provider, oidc_subject). The unique
-- (oidc_provider, oidc_subject) constraint makes a concurrent double-provision
-- surface as a conflict rather than a duplicate identity.
INSERT INTO users (tenant_id, email, oidc_provider, oidc_subject)
VALUES ($1, $2, $3, $4)
RETURNING id, email, is_active, created_at;

-- name: GetUserByID :one
-- The by-id lookup backing the per-request authz reload. Returns the tenant
-- name (not the uuid) so the reconstructed principal matches the login path's
-- User.TenantID, plus the active flag the authenticator gates on.
SELECT u.id, t.name AS tenant, u.email, u.is_active
FROM users u
JOIN tenants t ON t.id = u.tenant_id
WHERE u.id = $1;

-- name: GetUserPrincipalByID :one
-- The per-request authz reload in ONE round trip: what GetUserByID,
-- GetUserRoles and GetUserPermissions return, folded into a single statement.
-- Permissions are a JSON array of distinct [action, resource] pairs.
SELECT u.id, t.name AS tenant, u.email, u.is_active, u.sessions_valid_after,
       ARRAY(
           SELECT r.name
           FROM user_roles ur
           JOIN roles r ON r.id = ur.role_id
           WHERE ur.user_id = u.id
       )::text[] AS roles,
       COALESCE((
           SELECT json_agg(json_build_array(dp.action, dp.resource))
           FROM (
               SELECT DISTINCT p.action, p.resource
               FROM user_roles ur
               JOIN role_permissions rp ON rp.role_id = ur.role_id
               JOIN permissions p ON p.id = rp.permission_id
               WHERE ur.user_id = u.id
           ) dp
       ), '[]'::json)::json AS permissions
FROM users u
JOIN tenants t ON t.id = u.tenant_id
WHERE u.id = $1;

-- name: UpdateUserPassword :execrows
-- Sets a user's password hash. When the hash actually changes, it also stamps
-- sessions_valid_after, so a session or renewal issued under the old password
-- is refused (#2684): resetting a password after a suspected compromise ends
-- the sessions it may have opened. Writing the same hash again, as a restart
-- that reconciles the bootstrap admin does, leaves the stamp alone.
UPDATE users
SET password_hash = $3,
    sessions_valid_after = CASE WHEN password_hash IS DISTINCT FROM $3
                                THEN now() ELSE sessions_valid_after END
WHERE email = $2
  AND tenant_id = (SELECT id FROM tenants WHERE name = $1);

-- name: SetUserActive :one
-- Activate or deactivate one user of the tenant (the admin user API, #960).
-- No row means no such user in this tenant, which the caller answers as 404,
-- so a user of another tenant is indistinguishable from a missing one. The
-- per-request authz reload reads is_active, so the change takes effect on the
-- user's next request, for sessions and API tokens alike. Deactivating also
-- stamps sessions_valid_after, so the sessions the user had stay refused after
-- a reactivation; reactivating leaves the stamp as it is.
UPDATE users u
SET is_active = $3,
    sessions_valid_after = CASE WHEN $3 THEN u.sessions_valid_after ELSE now() END
FROM tenants t
WHERE t.id = u.tenant_id AND t.name = $1 AND u.id = $2
RETURNING u.id, u.email, u.is_active, u.created_at,
    ARRAY(
        SELECT r.name
        FROM user_roles ur
        JOIN roles r ON r.id = ur.role_id
        WHERE ur.user_id = u.id
        ORDER BY r.name
    )::text[] AS roles;

-- name: ListUsers :many
-- One row per user in the tenant, newest first, with every granted role name
-- aggregated into a text array (empty when the user holds none). Paged by the
-- caller. Never selects password_hash — the list must not expose secrets.
SELECT u.id, u.email, u.is_active, u.created_at,
    COALESCE(array_remove(array_agg(r.name), NULL), '{}')::text[] AS roles
FROM users u
LEFT JOIN user_roles ur ON ur.user_id = u.id
LEFT JOIN roles r ON r.id = ur.role_id
WHERE u.tenant_id = $1
GROUP BY u.id, u.email, u.is_active, u.created_at
ORDER BY u.created_at DESC, u.id DESC
LIMIT $2 OFFSET $3;

-- name: GetUserRoles :many
SELECT r.name
FROM user_roles ur
JOIN roles r ON r.id = ur.role_id
WHERE ur.user_id = $1;

-- name: GetRoleIDForUserTenant :one
-- Resolve a role name to its id within the user's OWN tenant, so an OIDC login
-- can reconcile the user's grants to the group-mapped set without the caller
-- passing the tenant separately. A name that is not a role in that tenant yields
-- no row, which the reconcile turns into a fail-closed error.
SELECT r.id
FROM roles r
JOIN users u ON u.tenant_id = r.tenant_id
WHERE u.id = $1 AND r.name = $2;

-- name: DeleteUserRoles :exec
-- Remove every role grant for a user: the delete half of the IdP-authoritative
-- reconcile that sets the grants to exactly the group-mapped set on each login.
DELETE FROM user_roles WHERE user_id = $1;

-- name: GetUserPermissions :many
SELECT DISTINCT p.action, p.resource
FROM user_roles ur
JOIN role_permissions rp ON rp.role_id = ur.role_id
JOIN permissions p ON p.id = rp.permission_id
WHERE ur.user_id = $1;

-- name: CountUsersByEmailFold :one
-- Does any user of the tenant hold this address, compared case-insensitively?
-- OIDC just-in-time provisioning asks before it inserts. The table's
-- users_email_per_tenant UNIQUE compares exact text, so without this check an
-- address the IdP sends in another case than the stored one would create a
-- second account for the same person, and one in the same case would fail as an
-- unexplained conflict. Local and OIDC users count alike.
SELECT COUNT(*)
FROM users u
JOIN tenants t ON t.id = u.tenant_id
WHERE t.name = $1 AND lower(u.email) = lower($2);

-- name: CountLocalPasswordUser :one
-- Does this address have a usable LOCAL password login in the tenant? The boot
-- check on auth.oidc.break_glass_emails asks it: an address on that allowlist
-- with no password row is an escape hatch that does not open, which is worse
-- than an empty allowlist because the operator believes they have one.
--
-- password_hash IS NOT NULL is the point, not merely that the row exists. A user
-- created by OIDC just-in-time provisioning has a NULL password (the table's
-- users_has_auth check permits it because the OIDC subject is the other half),
-- so the row can exist while no password can ever be verified against it.
SELECT COUNT(*)
FROM users u
JOIN tenants t ON t.id = u.tenant_id
WHERE t.name = $1 AND lower(u.email) = lower($2) AND u.password_hash IS NOT NULL AND u.is_active;

-- name: GetOIDCLinkCandidates :many
-- Every account of the tenant holding this address, compared
-- case-insensitively, locked for the link that follows in the same
-- transaction. The caller refuses unless exactly one row comes back, and
-- reads the rest to name the refusal: an inactive account or one that already
-- has an OIDC identity. users_email_per_tenant compares exact text, so two
-- spellings of one address can both exist; that is ambiguous, never a pick.
-- Whether the account is privileged is asked by CountUserAdminGrants after
-- this lock, not here: a role grant committed while this statement waited for
-- the lock would not be seen by a subquery of the same statement.
SELECT u.id, u.email, u.is_active,
       (u.oidc_provider IS NOT NULL OR u.oidc_subject IS NOT NULL)::boolean AS linked,
       (u.password_hash IS NOT NULL)::boolean AS has_password
FROM users u
JOIN tenants t ON t.id = u.tenant_id
WHERE t.name = $1 AND lower(u.email) = lower($2)
ORDER BY u.id
FOR UPDATE OF u;

-- name: CountUserAdminGrants :one
-- How many of the user's roles make it an administrator, the way the
-- authorizer decides it (pkg/authn): a role named admin, a permission with the
-- admin action, or a write on users (which can create users and grant any
-- role, so it reaches admin). An OIDC link refuses such an account. Asked
-- after GetOIDCLinkCandidates locked the user row: a grant needs a key-share
-- lock on that row, so none can land between this read and the link.
SELECT COUNT(*)
FROM user_roles ur
JOIN roles r ON r.id = ur.role_id
WHERE ur.user_id = $1
  AND (r.name = 'admin' OR EXISTS (
      SELECT 1
      FROM role_permissions rp
      JOIN permissions p ON p.id = rp.permission_id
      WHERE rp.role_id = r.id
        AND (p.action = 'admin' OR (p.action = 'write' AND p.resource IN ('user', '*')))
  ));

-- name: LinkOIDCIdentity :execrows
-- Bind an OIDC identity to one existing account and remove its local
-- password, so the identity provider becomes its only sign-in. Guarded so it
-- writes nothing unless the row is still in the tenant, active and unlinked:
-- a concurrent link or deactivation makes it a no-op the caller reports. A
-- subject already bound elsewhere fails the (oidc_provider, oidc_subject)
-- unique and surfaces as a conflict.
--
-- The account changes hands, so the sessions it had end, as on a password
-- change (#2684): sessions_valid_after becomes the caller's cutoff, the end of
-- the second before the link, taken on the application clock that mints the
-- login's session. The check compares whole seconds and refuses a session from
-- the cutoff's own second, so a cutoff in the link's own second would refuse
-- that session too. A later cutoff already stored (a deactivation or password
-- change in the same second) is never moved back.
UPDATE users
SET oidc_provider = $3, oidc_subject = $4, password_hash = NULL,
    sessions_valid_after = GREATEST(sessions_valid_after, sqlc.arg(sessions_cutoff)::timestamptz)
WHERE id = $1 AND tenant_id = $2
  AND is_active
  AND oidc_provider IS NULL AND oidc_subject IS NULL;

-- name: LockTenantUserAdmins :exec
-- Serializes the admin user changes of one tenant for the rest of the
-- transaction (#2229), so two admins removing each other's admin role, or
-- deactivating each other, at the same time cannot both pass the check that
-- the tenant keeps an active admin.
SELECT pg_advisory_xact_lock(hashtextextended('dexaflow.user_admins:' || ($1::uuid)::text, 0));

-- name: GetTenantUserForUpdate :one
-- One user of the tenant, locked for the change an admin makes through PATCH
-- /api/v2/users/{user_id} (#2229). local is true for a password account: no
-- single sign-on or trusted issuer identity, whose roles come from the
-- identity provider and which has no password to set.
SELECT u.id, u.email, u.is_active, (u.oidc_subject IS NULL)::bool AS local
FROM users u
WHERE u.tenant_id = $1 AND u.id = $2
FOR UPDATE;

-- name: CountActiveTenantAdmins :one
-- How many active users of the tenant are administrators, with the same
-- predicate as CountUserAdminGrants: a role named admin, a permission with the
-- admin action, or a write on users. PATCH /api/v2/users/{user_id} refuses a
-- change that takes this from one or more to zero (#2229).
SELECT COUNT(DISTINCT u.id)
FROM users u
JOIN user_roles ur ON ur.user_id = u.id
JOIN roles r ON r.id = ur.role_id
WHERE u.tenant_id = $1 AND u.is_active
  AND (r.name = 'admin' OR EXISTS (
      SELECT 1
      FROM role_permissions rp
      JOIN permissions p ON p.id = rp.permission_id
      WHERE rp.role_id = r.id
        AND (p.action = 'admin' OR (p.action = 'write' AND p.resource IN ('user', '*')))
  ));

-- name: SetUserPasswordByID :exec
-- An admin sets a local user's password (#2229). It always stamps
-- sessions_valid_after, so the sessions and renewals the user had are refused
-- and the user signs in again with the new password.
UPDATE users
SET password_hash = $2, sessions_valid_after = now()
WHERE id = $1;

-- name: GetTenantUser :one
-- One user of the tenant with its role names, sorted, for the answer of PATCH
-- /api/v2/users/{user_id}.
SELECT u.id, u.email, u.is_active, u.created_at,
    ARRAY(
        SELECT r.name
        FROM user_roles ur
        JOIN roles r ON r.id = ur.role_id
        WHERE ur.user_id = u.id
        ORDER BY r.name
    )::text[] AS roles
FROM users u
WHERE u.tenant_id = $1 AND u.id = $2;
