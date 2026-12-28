package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// sqlstateTooManyConnections is Postgres' too_many_connections. The server
// answers it as "sorry, too many clients already" and, once only the reserved
// slots are left, as "remaining connection slots are reserved for ...". It also
// uses the same code for a per-role or per-database CONNECTION LIMIT ("too many
// connections for role ..."), which managed providers commonly set, so the
// explanation names both budgets.
const sqlstateTooManyConnections = "53300"

// perPodExtraConns is what a control-plane process opens on top of the main
// pool: healthPoolConns for the readiness checks, one for the scheduler's
// leader lock session (NewLeaderPool), and one for the listening connection
// of the live tail on the Postgres datastore (NewListenPool, #3013). The last
// one is counted on the Redis datastore too, which opens none: the number
// only explains a connection failure, and one too many errs on its side.
const perPodExtraConns = healthPoolConns + 2

// explainConnBudget turns a too_many_connections failure into an error that
// names the setting behind it (#1088).
//
// Postgres reports the symptom ("remaining connection slots are reserved"),
// which reads as a database problem: the operator goes looking for whatever is
// holding connections, or tries to raise max_connections on a tier that caps
// it. The usual cause is the pool size times the replica count, and nothing in
// the server's message says so. maxConns is the main pool's effective size.
// The original error stays wrapped, so errors.Is and errors.As still reach the
// *pgconn.PgError. Every other error is returned unchanged.
func explainConnBudget(err error, maxConns int32) error {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != sqlstateTooManyConnections {
		return err
	}
	return fmt.Errorf("%w: "+
		"Postgres has no free connection slots (SQLSTATE 53300). Each control-plane replica "+
		"opens up to database.max_open_conns=%d connections (Helm database.maxOpenConns, "+
		"env DEXAFLOW_DATABASE_MAX_OPEN_CONNS) + %d (health checks, the scheduler leader lock and, on the Postgres datastore, the live tail listener), "+
		"plus database.scheduler_max_conns and database.agent_max_conns when they are set, "+
		"and the total across every replica, rolling-update surge pod and the migration Job "+
		"must fit the server's max_connections minus its reserved slots, and any CONNECTION LIMIT "+
		"set on the database role or the database. Lower database.max_open_conns, run fewer "+
		"replicas, or raise the limit that was hit (see #1088)",
		err, maxConns, perPodExtraConns)
}

// processConnCeiling is how many connections one control-plane process may
// hold at once: the main pool, the health and leader lock connections, and the
// scheduler and agent pools when they are set (#1620 M-23). It does not know
// lease fencing, whose scheduler pool takes 8 connections when
// scheduler_max_conns is unset, so it is a lower bound there.
func processConnCeiling(cfg DatabaseOptions, mainMax int32) int {
	return int(mainMax) + perPodExtraConns + max(cfg.SchedulerMaxConns, 0) + max(cfg.AgentMaxConns, 0)
}

// availableConnSlots asks the server how many connections ordinary roles may
// open: max_connections less the slots reserved for superusers and, from
// Postgres 16, for pg_use_reserved_connections.
const availableConnSlots = `SELECT current_setting('max_connections')::int
	- current_setting('superuser_reserved_connections')::int
	- coalesce(nullif(current_setting('reserved_connections', true), '')::int, 0)`

// rowQuerier is the one method warnConnBudget needs from a pool.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// warnConnBudget warns at boot when the pools of this process alone cannot
// fit twice in the server's connection slots (#1620 M-23). The pool sizes are
// separate settings and nothing ties them to the server's limit, so a
// rolling update, which runs a second process next to each replica for a
// while, is where an oversized sum first fails, with "remaining connection
// slots are reserved". It only warns: replicas and other clients share the
// limit in ways one process cannot see, and a failed lookup says nothing.
func warnConnBudget(ctx context.Context, q rowQuerier, ceiling int, logger *slog.Logger) {
	var slots int
	if err := q.QueryRow(ctx, availableConnSlots).Scan(&slots); err != nil {
		logger.Debug("reading the server's connection limit failed; skipping the pool size check", "error", err)
		return
	}
	if 2*ceiling <= slots {
		return
	}
	logger.Warn("the database pools of one process do not fit twice in the server's connection slots: "+
		"a rolling update or a second replica can fail with SQLSTATE 53300. Lower database.max_open_conns, "+
		"database.scheduler_max_conns or database.agent_max_conns, or raise max_connections",
		"process_max_conns", ceiling, "server_slots", slots)
}
