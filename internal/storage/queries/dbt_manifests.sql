-- name: PutDbtManifestBlob :exec
-- Stores a manifest file of the tenant once per content (#570). A file the
-- tenant already has is kept as it is.
INSERT INTO dbt_manifest_blobs (tenant_id, sha256, size_bytes, body)
VALUES (@tenant_id, @sha256::text, @size_bytes::bigint, @body::bytea)
ON CONFLICT (tenant_id, sha256) DO NOTHING;

-- name: LinkDbtManifest :execrows
-- Records that one dbt project of a version of a DAG of the tenant was
-- compiled from the manifest with this sha256. Zero rows: no such DAG or
-- version, or the project already has a manifest (see DbtManifestSha).
INSERT INTO dag_version_dbt_manifests (dag_version_id, grp, tenant_id, sha256)
SELECT v.id, @grp::text, d.tenant_id, @sha256::text
FROM dag_versions v
JOIN dags d ON d.id = v.dag_id
WHERE d.tenant_id = @tenant_id AND d.dag_id = @dag_id AND v.version = @version::text
ON CONFLICT (dag_version_id, grp) DO NOTHING;

-- name: DbtManifestSha :one
-- The sha256 a project of a version already records, to tell a repeated push
-- of the same manifest from one that would change a version.
SELECT m.sha256
FROM dags d
JOIN dag_versions v ON v.dag_id = d.id
JOIN dag_version_dbt_manifests m ON m.dag_version_id = v.id
WHERE d.tenant_id = @tenant_id AND d.dag_id = @dag_id AND v.version = @version::text AND m.grp = @grp::text;

-- name: ListDbtManifests :many
-- The dbt manifests of a version of a DAG of the tenant, without their
-- bodies: the version named, or the current one when version is empty. The
-- version column says which one that was.
SELECT m.grp, m.sha256, b.size_bytes, v.version
FROM dags d
JOIN dag_versions v ON v.dag_id = d.id
JOIN dag_version_dbt_manifests m ON m.dag_version_id = v.id
JOIN dbt_manifest_blobs b ON b.tenant_id = m.tenant_id AND b.sha256 = m.sha256
WHERE d.tenant_id = @tenant_id AND d.dag_id = @dag_id
  AND CASE WHEN @version::text = '' THEN v.id = d.current_version_id ELSE v.version = @version::text END
ORDER BY m.grp;

-- name: GetDbtManifestBody :one
SELECT b.body
FROM dags d
JOIN dag_versions v ON v.dag_id = d.id
JOIN dag_version_dbt_manifests m ON m.dag_version_id = v.id
JOIN dbt_manifest_blobs b ON b.tenant_id = m.tenant_id AND b.sha256 = m.sha256
WHERE d.tenant_id = @tenant_id AND d.dag_id = @dag_id AND v.version = @version::text AND m.grp = @grp::text;
