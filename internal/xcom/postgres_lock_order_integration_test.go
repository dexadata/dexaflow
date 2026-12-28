//go:build integration

package xcom

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// seedRun inserts a DAG, a version and a run under the default tenant, for
// an xcom_index row to reference, and returns the tenant and run ids.
func seedRun(t *testing.T, pool *pgxpool.Pool, dagID string) (tenant, run string) {
	t.Helper()
	ctx := context.Background()
	var dag, ver string
	if err := pool.QueryRow(ctx, `SELECT id::text FROM tenants WHERE name = 'default'`).Scan(&tenant); err != nil {
		t.Fatalf("reading the default tenant: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO dags (tenant_id, dag_id) VALUES ($1, $2) RETURNING id::text`, tenant, dagID).Scan(&dag); err != nil {
		t.Fatalf("inserting the dag: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO dag_versions (dag_id, version, image_reference, spec, spec_hash)
		VALUES ($1, '1', 'img', '{}', 'h') RETURNING id::text`, dag).Scan(&ver); err != nil {
		t.Fatalf("inserting the dag version: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO dag_runs (tenant_id, dag_id, dag_version_id, run_id, logical_date, trigger)
		VALUES ($1, $2, $3, 'r', now(), 'manual') RETURNING id::text`, tenant, dag, ver).Scan(&run); err != nil {
		t.Fatalf("inserting the run: %v", err)
	}
	return tenant, run
}

// TestPostgresPushWaitsOnClearIntegration: a clear deletes a task's index rows
// in its transaction and then the values on another connection, before it
// commits. A push of the same key running meanwhile must wait on the clear,
// not hold the value the clear is deleting: Postgres cannot see that cycle,
// because the clear's transaction waits on the server and not on a lock, so
// the clear and the push would both wait until a context ended.
func TestPostgresPushWaitsOnClearIntegration(t *testing.T) {
	b, pool := openPGBackend(t)
	ctx := context.Background()
	dagID := "lockorder" + time.Now().Format("150405.000000000")
	tenant, run := seedRun(t, pool, dagID)
	key := "xcom:" + tenant + ":" + dagID + ":r:t:progress"
	record := func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO xcom_index (tenant_id, dag_run_id, task_id, key, redis_key, size_bytes, content_type, expires_at)
			VALUES ($1, $2, 't', 'progress', $3, 1, 'application/json', now() + interval '1 day')
			ON CONFLICT (dag_run_id, task_id, key) DO UPDATE SET size_bytes = EXCLUDED.size_bytes`, tenant, run, key)
		return err
	}
	entry := Entry{Value: []byte("1"), ContentType: "application/json", SizeBytes: 1, CreatedAt: time.Now()}
	if err := b.PushIndexed(ctx, key, entry, time.Hour, record); err != nil {
		t.Fatalf("first push: %v", err)
	}

	// The clear's transaction deletes the task's index rows.
	clearTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = clearTx.Rollback(ctx) }() //nolint:errcheck // a no-op after Commit
	var keys []string
	rows, err := clearTx.Query(ctx, `DELETE FROM xcom_index WHERE dag_run_id = $1 AND task_id = 't' RETURNING redis_key`, run)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	rows.Close()

	// The running task pushes the same key again.
	pushed := make(chan error, 1)
	go func() {
		pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		pushed <- b.PushIndexed(pctx, key, entry, time.Hour, record)
	}()
	time.Sleep(500 * time.Millisecond)

	// The clear deletes the values on another connection, then commits.
	dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	derr := b.DeleteMany(dctx, keys)
	cancel()
	if derr != nil {
		t.Fatalf("the clear's value delete waited on the push: %v", derr)
	}
	if err := clearTx.Commit(ctx); err != nil {
		t.Fatalf("committing the clear: %v", err)
	}
	if err := <-pushed; err != nil {
		t.Fatalf("the push after the clear: %v", err)
	}
}
