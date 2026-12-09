package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// PutDbtManifest records the gzip-compressed manifest of one dbt project
// (group, empty for a dbt-only DAG) of a version of the tenant's DAG (#570).
// info describes the uncompressed file. The file is stored once per tenant
// and content, so pushing an unchanged manifest with a new version adds no
// copy. A version is immutable: pushing the same manifest again is accepted,
// a different one is domain.ErrConflict. domain.ErrNotFound when the tenant
// has no such DAG or version.
func (r *Repository) PutDbtManifest(ctx context.Context, tenant, dagID, version, group string, info domain.DbtManifestInfo, gz []byte) error {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return err
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning dbt manifest tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	q := r.q.WithTx(tx)
	if berr := q.PutDbtManifestBlob(ctx, queries.PutDbtManifestBlobParams{
		TenantID: tid, Sha256: info.SHA256, SizeBytes: info.SizeBytes, Body: gz,
	}); berr != nil {
		return fmt.Errorf("storing the dbt manifest: %w", berr)
	}
	n, err := q.LinkDbtManifest(ctx, queries.LinkDbtManifestParams{
		Grp: group, Sha256: info.SHA256, TenantID: tid, DagID: dagID, Version: version,
	})
	if err != nil {
		return fmt.Errorf("linking the dbt manifest: %w", err)
	}
	if n == 0 {
		have, serr := q.DbtManifestSha(ctx, queries.DbtManifestShaParams{TenantID: tid, DagID: dagID, Version: version, Grp: group})
		switch {
		case errors.Is(serr, pgx.ErrNoRows):
			return domain.Safef(domain.ErrNotFound, "DAG %q has no version %q", dagID, version)
		case serr != nil:
			return fmt.Errorf("reading the stored dbt manifest: %w", serr)
		case have != info.SHA256:
			return domain.Safef(domain.ErrConflict, "version %q of DAG %q already has a different dbt manifest for group %q; a version is immutable, push a new one", version, dagID, group)
		}
		// The same manifest again: nothing to change, and the blob insert
		// above did nothing either.
		return nil
	}
	if cerr := tx.Commit(ctx); cerr != nil {
		return fmt.Errorf("committing the dbt manifest: %w", cerr)
	}
	return nil
}

// ListDbtManifests returns the dbt manifests stored with a version of the
// tenant's DAG, the current one when version is empty, without their bodies.
// An empty list when the version has none (pushed before #570, or no dbt).
func (r *Repository) ListDbtManifests(ctx context.Context, tenant, dagID, version string) ([]domain.DbtManifestInfo, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.ListDbtManifests(ctx, queries.ListDbtManifestsParams{TenantID: tid, DagID: dagID, Version: version})
	if err != nil {
		return nil, fmt.Errorf("listing dbt manifests: %w", err)
	}
	out := make([]domain.DbtManifestInfo, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.DbtManifestInfo{Group: row.Grp, SHA256: row.Sha256, SizeBytes: row.SizeBytes, Version: row.Version})
	}
	return out, nil
}

// DbtManifestBody returns the gzip-compressed manifest of one dbt project of
// a version of the tenant's DAG; domain.ErrNotFound when none is stored.
func (r *Repository) DbtManifestBody(ctx context.Context, tenant, dagID, version, group string) ([]byte, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	body, err := r.q.GetDbtManifestBody(ctx, queries.GetDbtManifestBodyParams{TenantID: tid, DagID: dagID, Version: version, Grp: group})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.Safef(domain.ErrNotFound, "DAG %q version %q has no dbt manifest", dagID, version)
	}
	if err != nil {
		return nil, fmt.Errorf("reading the dbt manifest: %w", err)
	}
	return body, nil
}
