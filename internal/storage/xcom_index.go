package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// XComIndex is the Postgres-backed XCom metadata index. It implements
// xcom.Index, recording each pushed value so the API can find and list it.
type XComIndex struct {
	q    *queries.Queries
	pool txBeginner
}

// NewXComIndex builds an XComIndex over the given Postgres connection.
func NewXComIndex(pg *Postgres) *XComIndex {
	return &XComIndex{q: pg.Queries, pool: pg.Pool}
}

// RecordXCom upserts the metadata for a pushed XCom value.
func (x *XComIndex) RecordXCom(ctx context.Context, e xcom.IndexEntry) error {
	return x.record(ctx, x.q, e)
}

// RecordXComTx upserts the metadata for a pushed XCom value inside tx, the
// transaction that writes the value on the Postgres datastore (#2732).
func (x *XComIndex) RecordXComTx(ctx context.Context, tx pgx.Tx, e xcom.IndexEntry) error {
	return x.record(ctx, x.q.WithTx(tx), e)
}

func (x *XComIndex) record(ctx context.Context, q *queries.Queries, e xcom.IndexEntry) error {
	tid, err := parseUUID(e.TenantID)
	if err != nil {
		return fmt.Errorf("parsing tenant id: %w", err)
	}
	rid, err := parseUUID(e.RunID)
	if err != nil {
		return fmt.Errorf("parsing run id: %w", err)
	}
	return q.RecordXCom(ctx, queries.RecordXComParams{
		TenantID:    tid,
		DagRunID:    rid,
		TaskID:      e.TaskID,
		Key:         e.Name,
		RedisKey:    e.RedisKey,
		SizeBytes:   toInt32(e.SizeBytes),
		ContentType: e.ContentType,
		ExpiresAt:   pgtype.Timestamptz{Time: e.ExpiresAt, Valid: true},
	})
}

// PurgeExpired deletes xcom_index rows past their expiry. Redis expires the
// values natively; this reclaims the metadata rows. A backlog of expired rows
// can take longer than the API statement timeout, which the janitor shares
// when the scheduler has no pool of its own, so it runs without it.
func (x *XComIndex) PurgeExpired(ctx context.Context) error {
	return withoutStatementTimeout(ctx, x.pool, x.q, func(q *queries.Queries) error {
		return q.DeleteExpiredXComIndex(ctx)
	})
}

// XComReader reads XCom values for the API: it resolves the Redis key from the
// Postgres index by name and fetches the value from the backend.
type XComReader struct {
	q       *queries.Queries
	backend xcom.Backend
}

// NewXComReader builds an XComReader over the given Postgres connection and
// XCom backend.
func NewXComReader(pg *Postgres, backend xcom.Backend) *XComReader {
	return &XComReader{q: pg.Queries, backend: backend}
}

// GetXCom returns the XCom entry for the named value, or domain.ErrNotFound when
// it is absent or expired (in the index or in Redis).
func (r *XComReader) GetXCom(ctx context.Context, tenant, dagID, runID, taskID, key string) (xcom.Entry, error) {
	if key == "" {
		key = "return_value"
	}
	row, err := r.q.GetXComByNames(ctx, queries.GetXComByNamesParams{
		Name: tenant, DagID: dagID, RunID: runID, TaskID: taskID, Key: key,
	})
	if err != nil {
		return xcom.Entry{}, mapNotFound(err)
	}
	entry, err := r.backend.Fetch(ctx, row.RedisKey)
	if errors.Is(err, xcom.ErrNotFound) {
		return xcom.Entry{}, domain.ErrNotFound
	}
	if err != nil {
		return xcom.Entry{}, err
	}
	return entry, nil
}

// ListXComEntries returns the metadata of every non-expired XCom pushed by a
// task instance (keys and timestamps, no values), for the XCom list view.
func (r *XComReader) ListXComEntries(ctx context.Context, tenant, dagID, runID, taskID string) ([]domain.XComEntryMeta, error) {
	rows, err := r.q.ListXComEntries(ctx, queries.ListXComEntriesParams{
		Name: tenant, DagID: dagID, RunID: runID, TaskID: taskID,
	})
	if err != nil {
		return nil, fmt.Errorf("listing xcom entries: %w", err)
	}
	out := make([]domain.XComEntryMeta, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.XComEntryMeta{
			Key:       row.Key,
			Timestamp: timeVal(row.CreatedAt),
			MapIndex:  -1,
		})
	}
	return out, nil
}
