-- 075_api_token_dag_ids.up.sql
-- The DAG limit of an API token (#2817): dag_ids holds path.Match patterns
-- of the dag_ids a deploy token may deploy, such as 'team_a_*'. Empty, the
-- default and what every existing token gets, is no limit: the token
-- deploys every DAG its owner may, as before.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE api_tokens ADD COLUMN IF NOT EXISTS dag_ids text[] NOT NULL DEFAULT '{}';
COMMIT;
