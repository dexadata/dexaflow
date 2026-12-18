-- name: UpsertControlPlaneReplica :exec
-- A scheduler or API replica records its release and capabilities (ADR 0113,
-- section 6), at startup and then on each heartbeat. The table is not tenant
-- data: it describes the control plane itself.
INSERT INTO control_plane_replicas (replica, release, capabilities, seen_at)
VALUES (sqlc.arg(replica), sqlc.arg(release), sqlc.arg(capabilities)::text[], now())
ON CONFLICT (replica) DO UPDATE
SET release = EXCLUDED.release, capabilities = EXCLUDED.capabilities, seen_at = now();

-- name: PruneControlPlaneReplicas :exec
-- Forgets the replicas not seen for a day, so the table holds the pods of the
-- recent rollouts only.
DELETE FROM control_plane_replicas WHERE seen_at < now() - interval '1 day';

-- name: ReplicasLackingCapability :one
-- The gate on claiming DAG-level callbacks (ADR 0113, section 6): how many
-- replicas seen within the window lack the capability, and how many were
-- seen at all. Claims open only when some replica was seen and none lacks it.
SELECT count(*) FILTER (WHERE NOT (sqlc.arg(capability)::text = ANY(capabilities)))::bigint AS lacking,
       count(*)::bigint AS seen
FROM control_plane_replicas
WHERE seen_at > now() - make_interval(secs => sqlc.arg(window_seconds)::double precision);

