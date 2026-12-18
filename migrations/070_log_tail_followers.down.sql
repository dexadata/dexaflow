-- 070_log_tail_followers.down.sql
-- rollback: lossless
-- Drops the table: it holds only who follows a live log right now, which a
-- binary before 070 never reads.
-- rollback: lossless
DROP TABLE IF EXISTS log_tail_followers;
