-- Undoing it drops only what it added, which the previous release never reads.
-- rollback: lossless
BEGIN;
DROP TABLE IF EXISTS dag_version_dbt_manifests;
DROP FUNCTION IF EXISTS dbt_manifest_blob_release();
DROP TABLE IF EXISTS dbt_manifest_blobs;
COMMIT;
