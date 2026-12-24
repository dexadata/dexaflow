package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// TenantLimits returns the limits the operator set for tenant; a zero field is
// unlimited.
func (r *Repository) TenantLimits(ctx context.Context, tenant string) (domain.TenantLimits, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return domain.TenantLimits{}, err
	}
	return loadTenantLimits(ctx, r.q, tid)
}

func loadTenantLimits(ctx context.Context, q *queries.Queries, tid pgtype.UUID) (domain.TenantLimits, error) {
	limits, _, err := loadTenantState(ctx, q, tid)
	return limits, err
}

// loadTenantState reads a tenant's limits and its suspension from the one row
// that holds both.
func loadTenantState(ctx context.Context, q *queries.Queries, tid pgtype.UUID) (domain.TenantLimits, domain.TenantSuspension, error) {
	row, err := q.GetTenantLimits(ctx, tid)
	if err != nil {
		return domain.TenantLimits{}, domain.TenantSuspension{}, fmt.Errorf("loading tenant limits: %w", mapNotFound(err))
	}
	var suspension domain.TenantSuspension
	if row.SuspendedAt.Valid && row.SuspensionMode != nil {
		suspension = domain.TenantSuspension{
			Mode:   domain.SuspensionMode(*row.SuspensionMode),
			Reason: row.SuspensionReason,
			Since:  row.SuspendedAt.Time,
		}
	}
	return domain.TenantLimits{
		MaxDags:                    int(row.MaxDags),
		MaxRunsPerDay:              int(row.MaxRunsPerDay),
		MinScheduleIntervalSeconds: int(row.MinScheduleIntervalSeconds),
		MaxTaskPoolSlots:           int(row.MaxTaskPoolSlots),
	}, suspension, nil
}

// TenantSuspension returns the tenant's suspension; the zero value means it is
// not suspended.
func (r *Repository) TenantSuspension(ctx context.Context, tenant string) (domain.TenantSuspension, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return domain.TenantSuspension{}, err
	}
	_, suspension, err := loadTenantState(ctx, r.q, tid)
	return suspension, err
}

// SuspendTenant suspends the tenant, or changes the mode or reason of its
// suspension (#2181). From then on no new run is created for it, manual or
// scheduled; its DAGs keep their own paused flag. Under stop it also fails the
// tenant's queued and running task instances; the scheduler repeats that on
// every tick, so an attempt dispatched while this call ran is stopped too. An
// unknown tenant is ErrNotFound and a suspension the engine cannot apply is
// ErrValidation.
func (r *Repository) SuspendTenant(ctx context.Context, tenant string, s domain.TenantSuspension) error {
	if err := s.Validate(); err != nil {
		return err
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return err
	}
	if err := r.q.SuspendTenant(ctx, queries.SuspendTenantParams{TenantID: tid, Mode: string(s.Mode), Reason: s.Reason}); err != nil {
		return fmt.Errorf("suspending tenant: %w", err)
	}
	if s.Mode == domain.SuspensionStop {
		if _, err := r.q.FailStoppedTenantTaskInstances(ctx, tid); err != nil {
			return fmt.Errorf("stopping the tenant's task instances: %w", err)
		}
	}
	return nil
}

// ResumeTenant lifts the tenant's suspension. Resuming a tenant that is not
// suspended does nothing; an unknown tenant is ErrNotFound.
func (r *Repository) ResumeTenant(ctx context.Context, tenant string) error {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return err
	}
	if err := r.q.ResumeTenant(ctx, tid); err != nil {
		return fmt.Errorf("resuming tenant: %w", err)
	}
	return nil
}

// applyTenantLimits stores the limits the update sets and leaves the others. A
// limit below 0 or above 2147483647 (the INTEGER columns) is ErrValidation and
// reaches no query; the service API refuses the same values with a 400 first.
func applyTenantLimits(ctx context.Context, q *queries.Queries, tid pgtype.UUID, u domain.TenantLimitsUpdate) error {
	if u.IsZero() {
		return nil
	}
	for _, l := range []struct {
		name  string
		value *int
	}{
		{"max_dags", u.MaxDags},
		{"max_runs_per_day", u.MaxRunsPerDay},
		{"min_schedule_interval_seconds", u.MinScheduleIntervalSeconds},
		{"max_task_pool_slots", u.MaxTaskPoolSlots},
	} {
		if l.value != nil && (*l.value < 0 || *l.value > math.MaxInt32) {
			return domain.Safef(domain.ErrValidation,
				"tenant limit %s must be from 0 (unlimited) to %d, got %d", l.name, math.MaxInt32, *l.value)
		}
	}
	if err := q.UpdateTenantLimits(ctx, queries.UpdateTenantLimitsParams{
		TenantID:                   tid,
		MaxDags:                    int32Ptr(u.MaxDags),
		MaxRunsPerDay:              int32Ptr(u.MaxRunsPerDay),
		MinScheduleIntervalSeconds: int32Ptr(u.MinScheduleIntervalSeconds),
		MaxTaskPoolSlots:           int32Ptr(u.MaxTaskPoolSlots),
	}); err != nil {
		return fmt.Errorf("setting tenant limits: %w", err)
	}
	return nil
}

func int32Ptr(n *int) *int32 {
	if n == nil {
		return nil
	}
	v := toInt32(*n)
	return &v
}

// checkRegistrationLimits refuses a DAG version the tenant's limits do not
// allow: a schedule that fires more often than min_schedule_interval_seconds,
// a task whose pool_slots is above max_task_pool_slots, or a DAG the tenant
// does not have yet once it holds max_dags of them. A new
// version of a DAG the tenant already has never counts against max_dags.
//
// This check runs before the register's transaction, to refuse early;
// holdMaxDags checks max_dags again inside it, under a lock, so first
// registers racing at the cap cannot overshoot it.
func checkRegistrationLimits(ctx context.Context, q *queries.Queries, tid pgtype.UUID, spec domain.DAGSpec) error {
	limits, err := loadTenantLimits(ctx, q, tid)
	if err != nil {
		return err
	}
	if serr := domain.CheckScheduleInterval(spec, limits.MinScheduleIntervalSeconds); serr != nil {
		return serr
	}
	if terr := domain.CheckTaskPoolSlots(spec, limits.MaxTaskPoolSlots); terr != nil {
		return terr
	}
	_, err = checkMaxDags(ctx, q, tid, spec.DagID, limits.MaxDags)
	return err
}

// holdMaxDags is the max_dags check of a register, on its transaction qtx:
// when the tenant has max_dags and the DAG is new, it takes the tenant's DAG
// creation lock (held until the transaction ends) and counts again, so
// concurrent first registers are decided one after the other.
//
// The recount sees the DAGs the previous lock holder committed because the
// register's transaction is READ COMMITTED (the pool default), where each
// statement takes a new snapshot. The wait is bounded (dagCreationWait), so
// a burst of first registers queues for seconds, not for a pool connection
// each without limit; a register that waits longer is refused as a conflict
// to retry.
func holdMaxDags(ctx context.Context, qtx *queries.Queries, tid pgtype.UUID, dagID string) error {
	limits, err := loadTenantLimits(ctx, qtx, tid)
	if err != nil || limits.MaxDags <= 0 {
		return err
	}
	isNew, err := checkMaxDags(ctx, qtx, tid, dagID, 0)
	if err != nil || !isNew {
		return err
	}
	if lerr := lockDagCreation(ctx, qtx, tid, dagID); lerr != nil {
		return lerr
	}
	_, err = checkMaxDags(ctx, qtx, tid, dagID, limits.MaxDags)
	return err
}

// dagCreationWait bounds how long a first register waits for the tenant's
// DAG creation lock, and dagCreationPoll how often it tries again.
const (
	dagCreationWait = 5 * time.Second
	dagCreationPoll = 25 * time.Millisecond
)

// lockDagCreation takes the tenant's DAG creation lock on qtx's
// transaction, trying again until dagCreationWait has passed; then the
// register is refused as a conflict to retry.
func lockDagCreation(ctx context.Context, qtx *queries.Queries, tid pgtype.UUID, dagID string) error {
	deadline := time.Now().Add(dagCreationWait)
	for {
		got, err := qtx.TryLockTenantDagCreation(ctx, tid)
		if err != nil {
			return fmt.Errorf("locking dag creation: %w", err)
		}
		if got {
			return nil
		}
		if time.Now().After(deadline) {
			return domain.Safef(domain.ErrConflict,
				"dag %q: other first registers of this tenant are deciding its max_dags; retry the register", dagID)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(dagCreationPoll):
		}
	}
}

// checkMaxDags refuses dagID when it is new to the tenant and the tenant
// already holds maxDags DAGs; maxDags 0 or less is no limit. It reports
// whether the DAG is new.
func checkMaxDags(ctx context.Context, q *queries.Queries, tid pgtype.UUID, dagID string, maxDags int) (bool, error) {
	if _, gerr := q.GetDagByDagID(ctx, queries.GetDagByDagIDParams{TenantID: tid, DagID: dagID}); gerr == nil {
		return false, nil
	} else if !errors.Is(gerr, pgx.ErrNoRows) {
		return false, fmt.Errorf("looking up dag: %w", gerr)
	}
	if maxDags <= 0 {
		return true, nil
	}
	n, err := q.CountTenantDags(ctx, tid)
	if err != nil {
		return true, fmt.Errorf("counting dags: %w", err)
	}
	if n >= int64(maxDags) {
		return true, domain.Safef(domain.ErrLimitExceeded,
			"dag %q cannot be registered: the tenant has %d DAGs and its limit max_dags of %d is reached", dagID, n, maxDags)
	}
	return true, nil
}

// runCreation is one DAG run to create under the tenant's daily run cap
// (createRunWithinDailyLimit).
type runCreation struct {
	// insert creates the run on q and reports whether it did; false means the
	// run already existed and nothing was written (ON CONFLICT DO NOTHING).
	insert func(q *queries.Queries) (bool, error)
	// exists reports whether the run already exists. It is read only when the
	// cap refuses the charge, so that a run which exists gets its usual
	// answer, existsErr (nil for a scheduled slot, a conflict for a manual
	// run id), with or without headroom left, and nothing is written.
	exists    func(q *queries.Queries) (bool, error)
	existsErr error
}

// createRunWithinDailyLimit charges one run to the tenant's max_runs_per_day
// and then creates it. A suspended tenant is refused first, with
// ErrTenantSuspended and nothing charged or written (#2181). A tenant without the limit runs the insert on q as
// before. A tenant with it runs the charge and the insert in one transaction,
// charge first: the charge locks the tenant row, so concurrent triggers cannot
// both take the last run of the day, and a refusal (zero rows from the
// conditional UPDATE) ends the transaction before anything is written, so the
// retries of a capped tenant leave no dead rows in dag_runs or its indexes.
// An insert that creates nothing (a scheduled slot that already exists) or
// fails rolls the whole transaction back, charge included.
func createRunWithinDailyLimit(ctx context.Context, q *queries.Queries, pool txBeginner, tid pgtype.UUID, run runCreation) error {
	limits, suspension, err := loadTenantState(ctx, q, tid)
	if err != nil {
		return err
	}
	if suspension.Active() {
		return suspension.RefusalError()
	}
	if limits.MaxRunsPerDay <= 0 {
		_, ierr := run.insert(q)
		return ierr
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning run tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := q.WithTx(tx)
	n, err := qtx.ReserveTenantDailyRun(ctx, tid)
	if err != nil {
		return fmt.Errorf("charging the daily run limit: %w", err)
	}
	if n == 0 {
		// Nothing has been written. A run that already exists is not a
		// refusal: it gets the answer the insert would have given it.
		exists, eerr := run.exists(qtx)
		if eerr != nil {
			return fmt.Errorf("looking up the run: %w", eerr)
		}
		if exists {
			return run.existsErr
		}
		return domain.Safef(domain.ErrLimitExceeded,
			"the tenant reached its limit max_runs_per_day of %d for today (UTC)", limits.MaxRunsPerDay)
	}
	if created, ierr := run.insert(qtx); ierr != nil || !created {
		return ierr // the deferred rollback gives the charge back
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing run tx: %w", err)
	}
	return nil
}
