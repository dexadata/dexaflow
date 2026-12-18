-- 064_secret_use_permission.up.sql
-- use:variable and use:connection, and the install default of
-- auth.secret_scoping.
--
-- Deploying a DAG runs its code with the secrets its tasks receive, so a
-- principal that may deploy but not use secrets must not widen them. The
-- register and the rollback of a version by a principal without these grants
-- may reach only the secrets the DAG's current version already reaches. They
-- go to the built-in editor and operator roles of every tenant, which already
-- write DAGs and connections; admin holds every grant. The deployer role, and
-- every custom role, gain nothing.
--
-- secret_scoping_default records, once, the scoping policy a server uses
-- when auth.secret_scoping is not set: enforce on a database that holds no
-- DAG version yet (a new install), permissive on one that does, so an
-- upgrade keeps delivering what it delivered. Lite ignores it.
--
-- Small tables only. Every statement is idempotent.
BEGIN;
SET LOCAL lock_timeout = '5s';

INSERT INTO permissions (action, resource, description) VALUES
    ('use', 'variable', 'Give a DAG''s tasks a variable its current version does not receive'),
    ('use', 'connection', 'Give a DAG''s tasks a connection its current version does not receive')
ON CONFLICT (action, resource) DO NOTHING;

INSERT INTO role_permissions (role_id, permission_id)
SELECT r.id, p.id
FROM roles r
JOIN (VALUES
    ('editor',   'use', 'variable'),
    ('editor',   'use', 'connection'),
    ('operator', 'use', 'variable'),
    ('operator', 'use', 'connection')
) AS g(role_name, action, resource) ON g.role_name = r.name
JOIN permissions p ON p.action = g.action AND p.resource = g.resource
WHERE r.is_system
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS secret_scoping_default (
    singleton   BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    policy      TEXT NOT NULL CHECK (policy IN ('permissive', 'enforce')),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO secret_scoping_default (policy)
SELECT CASE WHEN EXISTS (SELECT 1 FROM dag_versions) THEN 'permissive' ELSE 'enforce' END
ON CONFLICT (singleton) DO NOTHING;
COMMIT;
