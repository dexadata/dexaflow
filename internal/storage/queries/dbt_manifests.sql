-- name: PutDbtManifest :execrows
-- Stores one dbt project's manifest for a version of a DAG of the tenant
-- (#570). Zero rows: no such DAG or version in the tenant. A push of the same
-- version again replaces it.
INSERT INTO dag_version_dbt_manifests (dag_version_id, grp, sha256, size_bytes, body)
SELECT v.id, @grp::text, @sha256::text, @size_bytes::bigint, @body::bytea
FROM dag_versions v
JOIN dags d ON d.id = v.dag_id
WHERE d.tenant_id = @tenant_id AND d.dag_id = @dag_id AND v.version = @version::text
ON CONFLICT (dag_version_id, grp) DO UPDATE
SET sha256 = EXCLUDED.sha256, size_bytes = EXCLUDED.size_bytes, body = EXCLUDED.body, created_at = now();

-- name: ListDbtManifests :many
-- The dbt manifests of a version of a DAG of the tenant, without their
-- bodies: the version named, or the current one when version is empty. The
-- version column says which one that was.
SELECT m.grp, m.sha256, m.size_bytes, v.version
FROM dags d
JOIN dag_versions v ON v.dag_id = d.id
JOIN dag_version_dbt_manifests m ON m.dag_version_id = v.id
WHERE d.tenant_id = @tenant_id AND d.dag_id = @dag_id
  AND CASE WHEN @version::text = '' THEN v.id = d.current_version_id ELSE v.version = @version::text END
ORDER BY m.grp;

-- name: GetDbtManifestBody :one
SELECT m.body
FROM dags d
JOIN dag_versions v ON v.dag_id = d.id
JOIN dag_version_dbt_manifests m ON m.dag_version_id = v.id
WHERE d.tenant_id = @tenant_id AND d.dag_id = @dag_id AND v.version = @version::text AND m.grp = @grp::text;
