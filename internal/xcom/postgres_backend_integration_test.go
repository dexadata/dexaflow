//go:build integration

package xcom

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// openPGBackend connects to the migrated integration database (DATABASE_URL) or
// skips. The xcom_store table comes from migration 014.
func openPGBackend(t *testing.T) (*PostgresBackend, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatalf("connecting to %s: %v", url, err)
	}
	t.Cleanup(pool.Close)
	return NewPostgresBackend(pool), pool
}

// testPrefix is a key prefix of its own under the default tenant: every row
// of xcom_values carries the tenant its key names, which must exist.
func testPrefix(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var tenant string
	if err := pool.QueryRow(context.Background(), `SELECT id::text FROM tenants WHERE name = 'default'`).Scan(&tenant); err != nil {
		t.Fatalf("reading the default tenant: %v", err)
	}
	return fmt.Sprintf("xcom:%s:itest%d", tenant, time.Now().UnixNano())
}

// TestPostgresBackendRoundTripIntegration exercises the full Backend contract
// against real Postgres: push, fetch, list by glob, delete, and not-found.
func TestPostgresBackendRoundTripIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	prefix := testPrefix(t, pool)
	key := prefix + ":dag:run:task:value"

	entry := Entry{Value: []byte(`{"x":1}`), ContentType: "application/json", SizeBytes: 7, CreatedAt: time.Now().UTC().Truncate(time.Second)}
	if err := b.Push(ctx, key, entry, time.Hour); err != nil {
		t.Fatalf("Push: %v", err)
	}

	got, err := b.Fetch(ctx, key)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if string(got.Value) != string(entry.Value) || got.ContentType != entry.ContentType || got.SizeBytes != entry.SizeBytes {
		t.Errorf("Fetch = %+v, want value/type/size of %+v", got, entry)
	}

	keys, err := b.List(ctx, prefix+":*")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 1 || keys[0] != key {
		t.Errorf("List = %v, want [%s]", keys, key)
	}

	if err := b.Delete(ctx, key); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := b.Fetch(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Errorf("Fetch after Delete = %v, want ErrNotFound", err)
	}
}

// TestPostgresBackendExpiryIntegration proves an entry past its TTL is invisible
// to Fetch and removed by DeleteExpired (the durable equivalent of Redis expiry).
func TestPostgresBackendExpiryIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	key := testPrefix(t, pool) + ":d:r:t:v"

	// now() an hour in the past, so a 1-minute TTL lands expires_at before real now.
	b.now = func() time.Time { return time.Now().Add(-time.Hour) }
	if err := b.Push(ctx, key, Entry{Value: []byte("v"), ContentType: "text/plain", SizeBytes: 1, CreatedAt: time.Now()}, time.Minute); err != nil {
		t.Fatalf("Push: %v", err)
	}

	if _, err := b.Fetch(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Errorf("Fetch of expired entry = %v, want ErrNotFound", err)
	}
	n, err := b.DeleteExpired(ctx)
	if err != nil {
		t.Fatalf("DeleteExpired: %v", err)
	}
	if n < 1 {
		t.Errorf("DeleteExpired removed %d rows, want >= 1", n)
	}
}

// TestPostgresBackendFetchManyIntegration reads several keys in one query and
// leaves out expired and absent ones.
func TestPostgresBackendFetchManyIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	prefix := testPrefix(t, pool)
	live, expired, absent := prefix+":a", prefix+":b", prefix+":c"
	t.Cleanup(func() { _ = b.Delete(ctx, live); _ = b.Delete(ctx, expired) })
	if err := b.Push(ctx, live, Entry{Value: []byte(`1`), ContentType: "application/json", SizeBytes: 1, CreatedAt: time.Now()}, time.Hour); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if err := b.Push(ctx, expired, Entry{Value: []byte(`2`), CreatedAt: time.Now()}, time.Hour); err != nil {
		t.Fatalf("Push: %v", err)
	}
	b.now = func() time.Time { return time.Now().Add(-2 * time.Hour) }
	if err := b.Push(ctx, expired, Entry{Value: []byte(`2`), CreatedAt: time.Now()}, time.Hour); err != nil {
		t.Fatalf("Push: %v", err)
	}
	entries, found, err := b.FetchMany(ctx, []string{live, expired, absent, live})
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	want := []bool{true, false, false, true}
	for i := range want {
		if found[i] != want[i] {
			t.Errorf("found[%d] = %v, want %v", i, found[i], want[i])
		}
	}
	if string(entries[0].Value) != `1` || string(entries[3].Value) != `1` {
		t.Errorf("values = %q, %q, want 1", entries[0].Value, entries[3].Value)
	}
}

// DeleteMany removes every listed key in one statement and ignores an absent
// one (#2360).
func TestPostgresBackendDeleteManyIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	prefix := testPrefix(t, pool)
	keep, k1, k2 := prefix+":keep", prefix+":a", prefix+":b"
	t.Cleanup(func() { _ = b.Delete(ctx, keep) })
	for _, k := range []string{keep, k1, k2} {
		if err := b.Push(ctx, k, Entry{Value: []byte(`1`), CreatedAt: time.Now()}, time.Hour); err != nil {
			t.Fatalf("Push: %v", err)
		}
	}
	if err := b.DeleteMany(ctx, []string{k1, k2, prefix + ":absent"}); err != nil {
		t.Fatalf("DeleteMany: %v", err)
	}
	_, found, err := b.FetchMany(ctx, []string{keep, k1, k2})
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	if !found[0] || found[1] || found[2] {
		t.Errorf("found after DeleteMany = %v, want only the kept key", found)
	}
}

// A key that does not name a tenant id is refused: every row of xcom_values
// carries its tenant for the tenant policy (ADR 0104, #2732).
func TestPostgresBackendRefusesAKeyWithoutATenantIntegration(t *testing.T) {
	b, _ := openPGBackend(t)
	err := b.Push(context.Background(), "xcom:not-a-uuid:d:r:t:v", Entry{Value: []byte(`1`), CreatedAt: time.Now()}, time.Hour)
	if err == nil {
		t.Fatal("Push of a key without a tenant id succeeded")
	}
}

// The value and its index row commit together: when record fails, no value
// is left behind; when it succeeds, both are there, and the row carries the
// key's tenant in the slot of its expiry day (#2732).
func TestPostgresBackendPushIndexedIsAtomicIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	key := testPrefix(t, pool) + ":d:r:t:v"
	tenant := strings.Split(key, ":")[1]
	t.Cleanup(func() { _ = b.Delete(ctx, key) })
	entry := Entry{Value: []byte(`{"x":1}`), ContentType: "application/json", SizeBytes: 7, CreatedAt: time.Now()}

	boom := errors.New("index insert failed")
	err := b.PushIndexed(ctx, key, entry, time.Hour, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("PushIndexed with a failing record = %v, want it", err)
	}
	if _, ferr := b.Fetch(ctx, key); !errors.Is(ferr, ErrNotFound) {
		t.Errorf("Fetch after a failed index write = %v, want ErrNotFound (an orphan value)", ferr)
	}

	// record runs in the push's transaction: the value row it commits
	// carries the same transaction id.
	var recordTx int64
	if err := b.PushIndexed(ctx, key, entry, time.Hour, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT txid_current() % 4294967296`).Scan(&recordTx)
	}); err != nil {
		t.Fatalf("PushIndexed: %v", err)
	}
	var gotTenant string
	var slot int16
	var expires time.Time
	var valueTx int64
	if err := pool.QueryRow(ctx, `SELECT tenant_id::text, expiry_slot, expires_at, xmin::text::bigint FROM xcom_values WHERE xcom_key = $1`, key).Scan(&gotTenant, &slot, &expires, &valueTx); err != nil {
		t.Fatalf("reading the row: %v", err)
	}
	if valueTx != recordTx {
		t.Errorf("the value was written by transaction %d, record ran in %d; want one transaction", valueTx, recordTx)
	}
	if gotTenant != tenant {
		t.Errorf("tenant_id = %s, want %s", gotTenant, tenant)
	}
	if slot != ExpirySlot(expires) {
		t.Errorf("expiry_slot = %d, want %d for %s", slot, ExpirySlot(expires), expires)
	}
}

// A key pushed again on another expiry day replaces its value instead of
// leaving two copies in two slots; a push removes the copy an earlier
// release left in xcom_store and writes none there (contract step of
// migration 071, #3011); and a newer copy that an earlier release writes to
// xcom_store during a rolling upgrade wins over an older one in xcom_values.
func TestPostgresBackendRepushAndLegacyStoreIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	key := testPrefix(t, pool) + ":d:r:t:v"
	t.Cleanup(func() { _ = b.Delete(ctx, key) })

	if _, err := pool.Exec(ctx, `INSERT INTO xcom_store (xcom_key, value, content_type, size_bytes, expires_at) VALUES ($1, 'old', 'text/plain', 3, now() + interval '1 hour')`, key); err != nil {
		t.Fatalf("seeding xcom_store: %v", err)
	}
	got, err := b.Fetch(ctx, key)
	if err != nil || string(got.Value) != "old" {
		t.Fatalf("Fetch of a pre-071 value = %q, %v; want old", got.Value, err)
	}
	if keys, _ := b.List(ctx, key); len(keys) != 1 {
		t.Errorf("List of a pre-071 value = %v, want the key", keys)
	}

	if err := b.Push(ctx, key, Entry{Value: []byte("day1"), CreatedAt: time.Now()}, time.Hour); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if err := b.Push(ctx, key, Entry{Value: []byte("day3"), CreatedAt: time.Now()}, 49*time.Hour); err != nil {
		t.Fatalf("Push: %v", err)
	}
	var copies, legacy int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM xcom_values WHERE xcom_key = $1), (SELECT count(*) FROM xcom_store WHERE xcom_key = $1)`, key).Scan(&copies, &legacy); err != nil {
		t.Fatalf("counting copies: %v", err)
	}
	if copies != 1 || legacy != 0 {
		t.Errorf("after two pushes: %d copies in xcom_values and %d in xcom_store, want 1 and 0", copies, legacy)
	}
	if got, err := b.Fetch(ctx, key); err != nil || string(got.Value) != "day3" {
		t.Errorf("Fetch = %q, %v; want day3", got.Value, err)
	}

	// An earlier release, during a rolling upgrade, pushes the key again.
	if _, err := pool.Exec(ctx, `INSERT INTO xcom_store (xcom_key, value, content_type, size_bytes, created_at, expires_at) VALUES ($1, 'from the old pod', 'text/plain', 16, now() + interval '1 second', now() + interval '1 hour')`, key); err != nil {
		t.Fatalf("writing as the previous release: %v", err)
	}
	if got, err := b.Fetch(ctx, key); err != nil || string(got.Value) != "from the old pod" {
		t.Errorf("Fetch after the previous release pushed = %q, %v; want its newer value", got.Value, err)
	}
}

// Concurrent pushes of one key that land on different expiry days leave one
// copy in xcom_values, the last one committed.
func TestPostgresBackendConcurrentPushesLeaveOneCopyIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	key := testPrefix(t, pool) + ":d:r:t:race"
	t.Cleanup(func() { _ = b.Delete(ctx, key) })
	const workers = 16
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Different TTLs put the pushes in different slots.
			errs <- b.Push(ctx, key, Entry{Value: []byte(fmt.Sprint(i)), CreatedAt: time.Now()}, time.Duration(1+i)*24*time.Hour)
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Push: %v", err)
		}
	}
	var copies int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM xcom_values WHERE xcom_key = $1`, key).Scan(&copies); err != nil {
		t.Fatalf("counting: %v", err)
	}
	if copies != 1 {
		t.Errorf("%d concurrent pushes left %d copies, want 1", workers, copies)
	}
}

// DeleteExpired truncates a slot whose rows have all expired, deletes the
// expired rows of a slot that still holds a live one, and drains xcom_store.
func TestPostgresBackendSweepTruncatesExpiredSlotsIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	// Three days ago: no other test pushes a value that expires then, and
	// with 16 slots a live value lands there only with a TTL of 13 days or
	// more.
	past := time.Now().Add(-72 * time.Hour)
	slot := ExpirySlot(past)
	table := fmt.Sprintf("xcom_values_s%02d", slot)
	b.now = func() time.Time { return past }
	expired := testPrefix(t, pool) + ":d:r:t:old"
	// seed pushes the expired value and an expired xcom_store row, and
	// returns the slot's filenode before the sweep.
	seed := func() int64 {
		t.Helper()
		if err := b.Push(ctx, expired, Entry{Value: []byte("x"), CreatedAt: past}, time.Minute); err != nil {
			t.Fatalf("Push: %v", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO xcom_store (xcom_key, value, size_bytes, expires_at) VALUES ($1, 'x', 1, now() - interval '1 minute')`, expired+":legacy"); err != nil {
			t.Fatalf("seeding xcom_store: %v", err)
		}
		var filenode int64
		if err := pool.QueryRow(ctx, `SELECT pg_relation_filenode($1::regclass)::bigint`, table).Scan(&filenode); err != nil {
			t.Fatalf("reading the filenode: %v", err)
		}
		return filenode
	}
	// sweep runs DeleteExpired, checks that the slot and xcom_store hold no
	// expired row afterwards, and returns the slot's filenode.
	sweep := func() int64 {
		t.Helper()
		if _, err := b.DeleteExpired(ctx); err != nil {
			t.Fatalf("DeleteExpired: %v", err)
		}
		var after int64
		var rows, legacy int
		if err := pool.QueryRow(ctx, `SELECT pg_relation_filenode($1::regclass)::bigint, (SELECT count(*) FROM `+table+`), (SELECT count(*) FROM xcom_store WHERE xcom_key = $2)`, table, expired+":legacy").Scan(&after, &rows, &legacy); err != nil {
			t.Fatalf("reading the slot: %v", err)
		}
		if rows != 0 || legacy != 0 {
			t.Fatalf("after the sweep %s holds %d rows and xcom_store %d expired ones, want 0 and 0", table, rows, legacy)
		}
		return after
	}

	// While another session holds a lock on the partitions (any XCom read
	// through the parent table does), the sweep does not wait for it: it
	// deletes the expired rows instead of truncating.
	locker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	before := seed()
	if _, err := locker.Exec(ctx, `SELECT count(*) FROM `+table); err != nil {
		t.Fatalf("locking the slot: %v", err)
	}
	if after := sweep(); after != before {
		t.Errorf("%s was truncated (filenode %d to %d) while another session held a lock on it: the sweep must not wait for the lock", table, before, after)
	}
	_ = locker.Rollback(ctx)

	// With the lock free, an all-expired slot is truncated. The integration
	// packages share one database and run in parallel, so an XCom read of
	// another package can hold the same lock for a moment and send this
	// sweep down the DELETE path above, which is correct behavior: try
	// again on fresh rows until the sweep gets the lock, for a bounded time.
	truncated := false
	for deadline := time.Now().Add(10 * time.Second); !truncated && time.Now().Before(deadline); {
		before = seed()
		truncated = sweep() != before
		if !truncated {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if !truncated {
		t.Errorf("%s was never truncated in 10 s: an all-expired slot with a free lock was swept with DELETE", table)
	}

	// A slot that holds a live value next to an expired one keeps the live
	// one: TTL 16 days lands in the same slot as the expired value.
	b.now = time.Now
	liveKey := testPrefix(t, pool) + ":d:r:t:live"
	t.Cleanup(func() { _ = b.Delete(ctx, liveKey) })
	b.now = func() time.Time { return past }
	if err := b.Push(ctx, expired, Entry{Value: []byte("x"), CreatedAt: past}, time.Minute); err != nil {
		t.Fatalf("Push: %v", err)
	}
	b.now = func() time.Time { return past.Add(time.Minute) }
	ttl := 16 * 24 * time.Hour
	if ExpirySlot(past.Add(time.Minute).Add(ttl)) != slot {
		t.Fatalf("the live value would land in slot %d, not %d", ExpirySlot(past.Add(time.Minute).Add(ttl)), slot)
	}
	if err := b.Push(ctx, liveKey, Entry{Value: []byte("y"), CreatedAt: time.Now()}, ttl); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if _, err := b.DeleteExpired(ctx); err != nil {
		t.Fatalf("DeleteExpired: %v", err)
	}
	if _, err := b.Fetch(ctx, liveKey); err != nil {
		t.Errorf("the sweep removed a live value: %v", err)
	}
	if _, err := b.Fetch(ctx, expired); !errors.Is(err, ErrNotFound) {
		t.Errorf("Fetch of the expired value = %v, want ErrNotFound", err)
	}
	var left int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM xcom_values WHERE xcom_key = $1`, expired).Scan(&left); err != nil {
		t.Fatalf("counting: %v", err)
	}
	if left != 0 {
		t.Errorf("the expired row next to a live one was not deleted")
	}
}

// A slot the sweep cannot read does not stop it: the later slots and
// xcom_store are still swept, and the error comes back (#3012).
func TestPostgresBackendSweepGoesOnPastAFailedSlotIntegration(t *testing.T) {
	_, pool := openPGBackend(t)
	ctx := context.Background()
	// A pool whose statements give up on a lock after 200 ms, so the slot
	// held below fails fast instead of waiting.
	cfg := pool.Config().Copy()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "200ms"
	short, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(short.Close)
	b := NewPostgresBackend(short)

	legacy := testPrefix(t, pool) + ":d:r:t:legacy"
	if _, err := pool.Exec(ctx, `INSERT INTO xcom_store (xcom_key, value, size_bytes, expires_at) VALUES ($1, 'x', 1, now() - interval '1 minute')`, legacy); err != nil {
		t.Fatalf("seeding xcom_store: %v", err)
	}
	hold, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(ctx) }() //nolint:errcheck // releases the lock
	if _, err := hold.Exec(ctx, `LOCK TABLE xcom_values_s03 IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}

	if _, err := b.DeleteExpired(ctx); err == nil || !strings.Contains(err.Error(), "xcom_values_s03") {
		t.Fatalf("DeleteExpired with slot 3 locked = %v, want an error naming xcom_values_s03", err)
	}
	var left int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM xcom_store WHERE xcom_key = $1`, legacy).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Errorf("xcom_store still holds the expired value after a sweep that failed on slot 3")
	}
	_ = hold.Rollback(ctx) //nolint:errcheck // releases the lock

	values, store, err := b.TableBytes(ctx)
	if err != nil {
		t.Fatalf("TableBytes: %v", err)
	}
	if values <= 0 || store <= 0 {
		t.Errorf("TableBytes = %d, %d; want both above 0 (the tables and their indexes exist)", values, store)
	}
}
