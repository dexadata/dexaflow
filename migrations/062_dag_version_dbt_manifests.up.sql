-- The dbt manifest.json each dbt project of a DAG version was compiled from
-- (ADR 0112, #570), so CI can export the deployed manifest for dbt's Slim CI
-- and the server can map a task back to its dbt models. Kept out of
-- dag_versions.spec so neither its GIN index nor the scheduler's spec reads
-- see it.
--
-- Stored once per tenant and content: most deploys push the same manifest as
-- the version before, and a copy per version would grow the table, its WAL
-- and every backup with each deploy. dbt_manifest_blobs holds the
-- gzip-compressed file under the sha256 of the uncompressed one;
-- dag_version_dbt_manifests says which file each project (grp, the dbt_group
-- name, '' for a dbt-only DAG) of a version was compiled from. A blob is
-- deleted with the last version that refers to it.
--
-- tenant_id is part of the content key, so one tenant's push never shares a
-- row with another's. Like dag_versions, these tables have no row security
-- policy of their own: every read joins dags on its tenant.
--
-- Additive (ADR 0090): the previous release does not read these tables and
-- keeps running on this schema. The whole file is one transaction.
BEGIN;

CREATE TABLE dbt_manifest_blobs (
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    sha256 TEXT NOT NULL,
    size_bytes BIGINT NOT NULL,
    body BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, sha256)
);

CREATE TABLE dag_version_dbt_manifests (
    dag_version_id UUID NOT NULL REFERENCES dag_versions(id) ON DELETE CASCADE,
    grp TEXT NOT NULL,
    tenant_id UUID NOT NULL,
    sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dag_version_id, grp),
    FOREIGN KEY (tenant_id, sha256) REFERENCES dbt_manifest_blobs(tenant_id, sha256)
);
CREATE INDEX dag_version_dbt_manifests_blob ON dag_version_dbt_manifests (tenant_id, sha256);

-- Deletes the blob a removed reference pointed at when no other reference
-- does. A push that links a new reference to the same blob at the same
-- moment holds a lock on it: the delete then fails the foreign key check,
-- and the blob is kept rather than the removal failing.
CREATE FUNCTION dbt_manifest_blob_release() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    BEGIN
        DELETE FROM dbt_manifest_blobs b
        WHERE b.tenant_id = OLD.tenant_id AND b.sha256 = OLD.sha256
          AND NOT EXISTS (
              SELECT 1 FROM dag_version_dbt_manifests m
              WHERE m.tenant_id = OLD.tenant_id AND m.sha256 = OLD.sha256);
    EXCEPTION WHEN foreign_key_violation THEN
        NULL;
    END;
    RETURN NULL;
END;
$$;

CREATE TRIGGER dag_version_dbt_manifests_release
AFTER DELETE ON dag_version_dbt_manifests
FOR EACH ROW EXECUTE FUNCTION dbt_manifest_blob_release();

COMMIT;
