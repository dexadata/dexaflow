-- The dbt manifest.json each dbt project of a DAG version was compiled from
-- (ADR 0112, #570), so CI can export the deployed manifest for dbt's Slim CI
-- and the server can map a task back to its dbt models. Kept out of
-- dag_versions.spec so neither its GIN index nor the scheduler's spec reads
-- see it. body is the gzip-compressed file; sha256 and size_bytes describe
-- the uncompressed one. grp is the dbt_group name, '' for a dbt-only DAG.
-- No tenant_id of its own: like dag_versions, the tenant is its DAG's.
--
-- Additive (ADR 0090): the previous release does not read the table and
-- keeps running on this schema.
CREATE TABLE dag_version_dbt_manifests (
    dag_version_id UUID NOT NULL REFERENCES dag_versions(id) ON DELETE CASCADE,
    grp TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes BIGINT NOT NULL,
    body BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dag_version_id, grp)
);
