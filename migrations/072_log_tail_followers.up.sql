-- 072_log_tail_followers.up.sql
-- The followers of the live log tail on the Postgres datastore (ADR 0117,
-- #2733): each API replica keeps one row per attempt it follows, refreshed
-- while the follow lasts, so the agent stream of any replica can ask whether
-- anyone follows an attempt before it publishes (logs.tail.publish
-- on_demand). UNLOGGED: a crash empties it, which only makes the next probes
-- find nobody until the followers' replicas refresh their rows.
CREATE UNLOGGED TABLE IF NOT EXISTS log_tail_followers (
    channel    TEXT        NOT NULL,
    replica    TEXT        NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (channel, replica)
);
