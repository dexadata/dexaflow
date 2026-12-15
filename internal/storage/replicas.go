package storage

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// CapabilityDagCallbacks is the capability a replica reports when it handles
// callback attempts (ADR 0113, section 6).
const CapabilityDagCallbacks = "dag_callbacks"

// ControlPlaneReplicas records which release and capabilities each scheduler
// and API replica runs, and answers whether every replica seen recently
// reports a capability (ADR 0113, section 6).
type ControlPlaneReplicas struct {
	q    *queries.Queries
	pool txQuerier
}

// txQuerier is the one pool method the session check needs.
type txQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// NewControlPlaneReplicas builds the registry over pg.
func NewControlPlaneReplicas(pg *Postgres) *ControlPlaneReplicas {
	return &ControlPlaneReplicas{q: pg.Queries, pool: pg.Pool}
}

// Record stores that replica runs release with capabilities, now, and forgets
// the replicas not seen for a day.
func (r *ControlPlaneReplicas) Record(ctx context.Context, replica, release string, capabilities []string) error {
	if capabilities == nil {
		capabilities = []string{}
	}
	if err := r.q.UpsertControlPlaneReplica(ctx, queries.UpsertControlPlaneReplicaParams{
		Replica: replica, Release: release, Capabilities: capabilities,
	}); err != nil {
		return fmt.Errorf("recording the control plane replica: %w", err)
	}
	if err := r.q.PruneControlPlaneReplicas(ctx); err != nil {
		return fmt.Errorf("pruning control plane replicas: %w", err)
	}
	return nil
}

// AllReport reports whether at least one replica was seen within window and
// every replica seen within it reports capability.
func (r *ControlPlaneReplicas) AllReport(ctx context.Context, capability string, window time.Duration) (bool, error) {
	row, err := r.q.ReplicasLackingCapability(ctx, queries.ReplicasLackingCapabilityParams{
		Capability: capability, WindowSeconds: window.Seconds(),
	})
	if err != nil {
		return false, fmt.Errorf("reading the control plane replicas: %w", err)
	}
	return row.Seen > 0 && row.Lacking == 0, nil
}

// ReplicaWindow is how recently a replica must have recorded itself to count
// for a capability: a few of its beats, so a replica that stopped (a finished
// rollout, a crashed pod) stops counting within a minute.
const ReplicaWindow = time.Minute

// sessionsLackingCapability is the second half of the callback gate (ADR
// 0113, section 6): the sessions of this database and role, other than the
// caller's, whose application_name does not carry the capability. Every
// pool of a release that has it names its sessions ...;caps=<cap>[,<cap>...]
// (application_name.go). The previous release names its sessions nothing,
// what the database URL sets, or dexaflow-leader/<term> for a fenced leader,
// and never writes control_plane_replicas, so its sessions are what tell the
// gate it is still running. The admin tools matched by name (psql, pg_dump
// and the like) are left out, so an operator's session does not hold
// callbacks back; any other session of the role does, until it leaves. A
// role reads the application_name of its own sessions in pg_stat_activity
// on every Postgres, managed ones included, with no grant. The view is not
// in sqlc's catalog, so the statement is written here.
const sessionsLackingCapability = `
SELECT count(*)::bigint,
       COALESCE((array_agg(DISTINCT application_name))[1:5], '{}')::text[]
FROM pg_stat_activity
WHERE datname = current_database() AND usename = current_user
  AND pid <> pg_backend_pid() AND backend_type = 'client backend'
  AND application_name !~ (';caps=([a-z0-9_]+,)*' || $1::text || '(,|;|$)')
  AND application_name !~* '^(psql|pg_dump|pg_dumpall|pg_restore|pg_basebackup|pgcli|pgadmin|dbeaver|datagrip|tableplus|navicat)'`

// SessionsLack reports how many sessions of this database and role lack
// capability in their name, with up to five of their names.
func (r *ControlPlaneReplicas) SessionsLack(ctx context.Context, capability string) (int64, []string, error) {
	var n int64
	var names []string
	if err := r.pool.QueryRow(ctx, sessionsLackingCapability, capability).Scan(&n, &names); err != nil {
		return 0, nil, fmt.Errorf("reading the database sessions: %w", err)
	}
	return n, names, nil
}

// CallbacksEnabled reports whether the whole control plane handles callback
// attempts (ADR 0113, section 6). It is the scheduler's callback gate: open
// only while every replica seen within ReplicaWindow reports the capability
// and no session of the database role lacks it, so a replica of the previous
// release, which never records itself, still keeps the gate closed while it
// is connected.
func (r *ControlPlaneReplicas) CallbacksEnabled(ctx context.Context) (bool, error) {
	all, err := r.AllReport(ctx, CapabilityDagCallbacks, ReplicaWindow)
	if err != nil || !all {
		return false, err
	}
	n, names, err := r.SessionsLack(ctx, CapabilityDagCallbacks)
	if err != nil {
		return false, err
	}
	if n > 0 {
		slog.DebugContext(ctx, "DAG callbacks wait: sessions of an older release are connected",
			"sessions", n, "application_names", names)
	}
	return n == 0, nil
}
