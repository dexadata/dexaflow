-- 075_api_token_dag_ids.down.sql
-- rollback: lossless
-- Drops the DAG limit of API tokens. A binary before 075 cannot enforce it,
-- so the down first revokes every live token that carries one: rolling back
-- never turns a token limited to some DAGs into one that deploys them all.
-- No row is deleted; a revoked token stays listed as revoked, and its owner
-- creates a new one after the rollback.
BEGIN;
SET LOCAL lock_timeout = '5s';
UPDATE api_tokens SET revoked_at = now() WHERE dag_ids <> '{}' AND revoked_at IS NULL;
ALTER TABLE api_tokens DROP COLUMN IF EXISTS dag_ids;
COMMIT;
