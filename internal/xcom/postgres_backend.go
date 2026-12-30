package xcom

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// pgxQuerier is the subset of *pgxpool.Pool the Postgres XCom backend needs,
// declared here (near the consumer) so the backend is decoupled from storage
// and trivially faked in tests.
type pgxQuerier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Begin(ctx context.Context) (pgx.Tx, error)
}

// ExpirySlots is the number of partitions of xcom_values (migration 071): a
// value lives in slot (day of its expiry) modulo ExpirySlots, so every value
// that expires on one day shares a partition the sweep can truncate.
const ExpirySlots = 16

// xcomPushLockClass is the first key of the transaction advisory lock a push
// takes on its XCom key ('XCOM'); the other advisory locks of the server use
// single keys below 2^32, which never share it.
const xcomPushLockClass = 0x58434F4D

// ExpirySlot returns the partition of xcom_values that holds a value expiring
// at t: the UTC day of t modulo ExpirySlots.
func ExpirySlot(t time.Time) int16 {
	day := t.UTC().Unix() / int64(24*time.Hour/time.Second)
	return int16(((day % ExpirySlots) + ExpirySlots) % ExpirySlots)
}

// PostgresBackend is the XCom Backend of the Postgres datastore: Lite, and a
// Cluster install without Redis (ADR 0026, ADR 0117). Values live in the
// xcom_values table, partitioned by expiry day and carrying their tenant
// (migration 071). Since the contract step of 071 (#3011) a push no longer
// writes xcom_store; reads still take the newest copy of the two tables, for
// the values earlier releases pushed there. The RedisBackend serves installs that configure Redis
// (ADR 0006).
type PostgresBackend struct {
	db  pgxQuerier
	now func() time.Time
}

// NewPostgresBackend builds a PostgresBackend over the given pgx pool.
func NewPostgresBackend(db pgxQuerier) *PostgresBackend {
	return &PostgresBackend{db: db, now: time.Now}
}

// Push stores the entry under key, expiring it ttl from now.
func (b *PostgresBackend) Push(ctx context.Context, key string, entry Entry, ttl time.Duration) error {
	return b.PushIndexed(ctx, key, entry, ttl, nil)
}

// PushIndexed stores the entry under key and runs record, which writes the
// value's index row, in the same transaction: either both land or neither
// does (#2732). A nil record stores the value alone.
func (b *PostgresBackend) PushIndexed(ctx context.Context, key string, entry Entry, ttl time.Duration, record func(ctx context.Context, tx pgx.Tx) error) error {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	tenant, err := tenantOfKey(key)
	if err != nil {
		return err
	}
	expires := b.now().Add(ttl)
	tx, err := b.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("writing xcom to postgres: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // a no-op after Commit; the commit error is returned
	// Pushes of one key take turns, so a retried task's push on another
	// expiry day cannot leave a second copy next to a concurrent one.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`, xcomPushLockClass, key); err != nil {
		return fmt.Errorf("writing xcom to postgres: %w", err)
	}
	// The index row is written before the value. A clear and a run or DAG
	// delete remove the index rows first, in their own transaction, and the
	// values after, on another connection while that transaction is still
	// open. Writing the value first would take the two locks in the
	// opposite order: a push of a key whose index row a clear just deleted
	// would wait on the clear, while the clear's delete of the value waited
	// on the push. Postgres cannot see that cycle, since the clear's
	// transaction waits on the server, not on a lock, so it would hold until
	// a context ended. In this order the push waits on the clear and the
	// clear finishes.
	if record != nil {
		if err := record(ctx, tx); err != nil {
			return fmt.Errorf("indexing xcom: %w", err)
		}
	}
	// A key pushed again (a retried task) replaces its value: drop the copy
	// another expiry day put in another slot.
	if _, err := tx.Exec(ctx, `DELETE FROM xcom_values WHERE xcom_key = $1 AND expiry_slot <> $2`, key, ExpirySlot(expires)); err != nil {
		return fmt.Errorf("writing xcom to postgres: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO xcom_values (tenant_id, xcom_key, expiry_slot, value, content_type, size_bytes, created_at, expires_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		 ON CONFLICT (xcom_key, expiry_slot) DO UPDATE SET
		   tenant_id = EXCLUDED.tenant_id, value = EXCLUDED.value, content_type = EXCLUDED.content_type,
		   size_bytes = EXCLUDED.size_bytes, created_at = EXCLUDED.created_at,
		   expires_at = EXCLUDED.expires_at`,
		tenant, key, ExpirySlot(expires), entry.Value, entry.ContentType, entry.SizeBytes, entry.CreatedAt, expires); err != nil {
		return fmt.Errorf("writing xcom to postgres: %w", err)
	}
	// Contract step of migration 071 (#3011): the value is no longer written
	// to xcom_store, which only 0.6.2 and earlier read alone. A copy an
	// earlier release left there for this key is removed, so the newest
	// value is the only one; reads still take the newest copy of the two
	// tables, for the values earlier releases pushed during a rolling
	// upgrade, until their TTL ends.
	if _, err := tx.Exec(ctx, `DELETE FROM xcom_store WHERE xcom_key = $1`, key); err != nil {
		return fmt.Errorf("writing xcom to postgres: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("writing xcom to postgres: %w", err)
	}
	return nil
}

// tenantOfKey reads the tenant id out of a key in the form of Key.String,
// xcom:{tenant_id}:...; every row of xcom_values carries it for the tenant
// policy (ADR 0104).
func tenantOfKey(key string) (string, error) {
	parts := strings.SplitN(key, ":", 3)
	if len(parts) < 3 || parts[0] != "xcom" {
		return "", fmt.Errorf("xcom key %q is not in the form xcom:{tenant_id}:{dag}:{run}:{task}:{name}", key)
	}
	if !uuidPattern.MatchString(parts[1]) {
		return "", fmt.Errorf("xcom key %q does not start with a tenant id", key)
	}
	return parts[1], nil
}

// uuidPattern matches the textual form of a UUID.
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// legacyTenantBarrier holds reads of xcom_store, which has no tenant column,
// to the tenant policy of ADR 0104 by hand: a connection bound to a tenant
// reads only the keys that name it (xcom:{tenant_id}:...), as the policy
// on xcom_values does.
const legacyTenantBarrier = `((SELECT dexaflow_bound_tenant()) IS NULL OR split_part(xcom_key, ':', 2) = (SELECT dexaflow_bound_tenant())::text)`

// liveValues is the set of unexpired values of both tables, xcom_values
// (pref 0) and xcom_store (pref 1), which holds the values pushed before 071
// and, during a rolling upgrade or after a rollback, the ones the previous
// release pushed. It reads the keys in $1, a text array.
const liveValues = `
SELECT 0 AS pref, xcom_key, value, content_type, size_bytes, created_at
  FROM xcom_values WHERE xcom_key = ANY($1) AND expires_at > now()
UNION ALL
SELECT 1 AS pref, xcom_key, value, content_type, size_bytes, created_at
  FROM xcom_store WHERE xcom_key = ANY($1) AND expires_at > now() AND ` + legacyTenantBarrier

// Fetch returns the entry at key, or ErrNotFound when it is absent or expired.
func (b *PostgresBackend) Fetch(ctx context.Context, key string) (Entry, error) {
	entries, found, err := b.FetchMany(ctx, []string{key})
	if err != nil {
		return Entry{}, err
	}
	if !found[0] {
		return Entry{}, ErrNotFound
	}
	return entries[0], nil
}

// FetchMany reads every key with one query, in order. Absent or expired keys
// come back as not found; a key requested twice is answered twice. A key in
// both tables is answered with its newest copy, from xcom_values on a tie,
// so a value the previous release pushed during a rolling upgrade wins over
// an older one this release pushed.
func (b *PostgresBackend) FetchMany(ctx context.Context, keys []string) (entries []Entry, found []bool, err error) {
	entries = make([]Entry, len(keys))
	found = make([]bool, len(keys))
	if len(keys) == 0 {
		return entries, found, nil
	}
	rows, err := b.db.Query(ctx,
		`SELECT DISTINCT ON (xcom_key) xcom_key, value, content_type, size_bytes, created_at
		   FROM (`+liveValues+`) v
		  ORDER BY xcom_key, created_at DESC, pref`, keys)
	if err != nil {
		return nil, nil, fmt.Errorf("reading xcom from postgres: %w", err)
	}
	defer rows.Close()
	byKey := make(map[string]Entry, len(keys))
	for rows.Next() {
		var k string
		var e Entry
		if serr := rows.Scan(&k, &e.Value, &e.ContentType, &e.SizeBytes, &e.CreatedAt); serr != nil {
			return nil, nil, fmt.Errorf("reading xcom from postgres: %w", serr)
		}
		byKey[k] = e
	}
	if rerr := rows.Err(); rerr != nil {
		return nil, nil, fmt.Errorf("reading xcom from postgres: %w", rerr)
	}
	for i, k := range keys {
		entries[i], found[i] = byKey[k]
	}
	return entries, found, nil
}

// Delete removes the entry at key.
func (b *PostgresBackend) Delete(ctx context.Context, key string) error {
	return b.DeleteMany(ctx, []string{key})
}

// DeleteMany removes the entries at keys in one round trip (#2360), from both
// tables.
func (b *PostgresBackend) DeleteMany(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if _, err := b.db.Exec(ctx,
		`WITH v AS (DELETE FROM xcom_values WHERE xcom_key = ANY($1))
		 DELETE FROM xcom_store WHERE xcom_key = ANY($1)`, keys); err != nil {
		return fmt.Errorf("deleting xcom from postgres: %w", err)
	}
	return nil
}

// List returns the unexpired keys matching the Redis-glob pattern.
func (b *PostgresBackend) List(ctx context.Context, pattern string) ([]string, error) {
	rows, err := b.db.Query(ctx,
		`SELECT xcom_key FROM xcom_values WHERE xcom_key LIKE $1 AND expires_at > now()
		 UNION
		 SELECT xcom_key FROM xcom_store WHERE xcom_key LIKE $1 AND expires_at > now() AND `+legacyTenantBarrier, globToLike(pattern))
	if err != nil {
		return nil, fmt.Errorf("listing xcom keys: %w", err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var k string
		if serr := rows.Scan(&k); serr != nil {
			return nil, fmt.Errorf("scanning xcom key: %w", serr)
		}
		keys = append(keys, k)
	}
	if rerr := rows.Err(); rerr != nil {
		return nil, fmt.Errorf("iterating xcom keys: %w", rerr)
	}
	return keys, nil
}

// DeleteExpired removes the values past their TTL and returns how many it
// removed. It is the periodic sweep that replaces Redis's native key expiry.
// A slot of xcom_values whose rows have all expired is truncated, which
// leaves nothing to vacuum; a slot that still holds a live value, or whose
// lock is busy, has its expired rows deleted. xcom_store, which earlier
// releases wrote, is drained with DELETE.
//
// A slot that fails does not stop the sweep: the next slots and xcom_store
// are still swept, and the errors are returned joined, with the rows the
// others removed (#3012). Stopping at the first error would starve every
// later slot, in the same order on every cycle.
func (b *PostgresBackend) DeleteExpired(ctx context.Context) (int64, error) {
	var total int64
	var errs []error
	for slot := 0; slot < ExpirySlots; slot++ {
		n, err := b.sweepSlot(ctx, fmt.Sprintf("xcom_values_s%02d", slot))
		if err != nil {
			errs = append(errs, err)
			if ctx.Err() != nil {
				// Shutting down: the other slots would fail the same way.
				return total, errors.Join(errs...)
			}
			continue
		}
		total += n
	}
	tag, err := b.db.Exec(ctx, `DELETE FROM xcom_store WHERE expires_at <= now()`)
	if err != nil {
		errs = append(errs, fmt.Errorf("sweeping expired xcom: %w", err))
	} else {
		total += tag.RowsAffected()
	}
	return total, errors.Join(errs...)
}

// TableBytes returns the bytes on disk, indexes and TOAST included, of
// xcom_values (all its partitions) and of xcom_store, for the XCom volume
// gauge (#3012).
func (b *PostgresBackend) TableBytes(ctx context.Context) (values, legacy int64, err error) {
	if err := b.db.QueryRow(ctx,
		`SELECT (SELECT coalesce(sum(pg_total_relation_size(inhrelid)), 0)::bigint FROM pg_inherits WHERE inhparent = 'xcom_values'::regclass),
		        pg_total_relation_size('xcom_store')::bigint`).Scan(&values, &legacy); err != nil {
		return 0, 0, fmt.Errorf("measuring the xcom tables: %w", err)
	}
	return values, legacy, nil
}

// sweepSlot empties one partition of its expired rows: TRUNCATE when none of
// its rows is live, DELETE otherwise. table is one of the fixed partition
// names, never input.
func (b *PostgresBackend) sweepSlot(ctx context.Context, table string) (int64, error) {
	var anyRow, live bool
	if err := b.db.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM `+table+`), EXISTS (SELECT 1 FROM `+table+` WHERE expires_at > now())`).
		Scan(&anyRow, &live); err != nil {
		return 0, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
	}
	if !anyRow {
		return 0, nil
	}
	if !live {
		// Counted before the lock, so the exclusive lock is held only for
		// the check and the truncate; the count is what the slot held then.
		var rows int64
		if err := b.db.QueryRow(ctx, `SELECT count(*) FROM `+table).Scan(&rows); err != nil {
			return 0, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
		}
		truncated, err := b.truncateExpiredSlot(ctx, table)
		if err != nil {
			return 0, err
		}
		if truncated {
			return rows, nil
		}
	}
	tag, err := b.db.Exec(ctx, `DELETE FROM `+table+` WHERE expires_at <= now()`)
	if err != nil {
		return 0, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
	}
	return tag.RowsAffected(), nil
}

// truncateExpiredSlot truncates table when, under its exclusive lock, it
// still holds no live row. The lock is asked for with NOWAIT: a push or a
// read through the parent table holds a lock on every partition, and waiting
// behind one would queue every later XCom call of the install behind the
// sweep. It reports false, with no error, when the lock was busy or a live
// row arrived meanwhile, so the caller deletes the expired rows instead.
func (b *PostgresBackend) truncateExpiredSlot(ctx context.Context, table string) (truncated bool, err error) {
	tx, err := b.db.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // a no-op after Commit; the commit error is returned
	if _, err := tx.Exec(ctx, `LOCK TABLE `+table+` IN ACCESS EXCLUSIVE MODE NOWAIT`); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return false, nil
		}
		return false, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
	}
	var live bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+table+` WHERE expires_at > now())`).Scan(&live); err != nil {
		return false, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
	}
	if live {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `TRUNCATE `+table); err != nil {
		return false, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("sweeping expired xcom in %s: %w", table, err)
	}
	return true, nil
}

// globToLike converts a Redis glob ("*", "?") to a SQL LIKE pattern, escaping
// the LIKE metacharacters ("%", "_", "\\") that are literal in a glob so they
// match literally.
func globToLike(pattern string) string {
	escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(pattern)
	return strings.NewReplacer(`*`, `%`, `?`, `_`).Replace(escaped)
}

// OnPool returns backend with its Postgres store opened on db instead: a
// PostgresBackend is rebuilt over db, and a fallback keeps its previous store
// with its primary moved. A store that keeps values elsewhere (Redis, one an
// embedder supplied) is returned unchanged. The agent handlers use it to push
// and pull on their own pool when database.agent_max_conns is set, so API
// traffic holding every main pool connection cannot block a task's XCom.
func OnPool(backend Backend, db pgxQuerier) Backend {
	switch b := backend.(type) {
	case *PostgresBackend:
		return &PostgresBackend{db: db, now: b.now}
	case *indexedFallbackBackend:
		return NewFallbackBackend(OnPool(b.primary, db), b.previous)
	case *FallbackBackend:
		return NewFallbackBackend(OnPool(b.primary, db), b.previous)
	default:
		return backend
	}
}
