package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// LinkOIDCIdentityByEmail binds an OIDC identity (provider, subject) to the one
// existing account of the tenant that holds the verified address, compared
// case-insensitively, and removes that account's local password (#1166).
//
// It refuses, writing nothing, when no account holds the address
// (auth.ErrUserNotFound), when several do (auth.ErrLinkAmbiguous), when the
// account is inactive (auth.ErrLinkInactive), already has an OIDC identity
// (auth.ErrLinkAlreadyLinked) or holds an administrative permission
// (auth.ErrLinkPrivileged). A subject already bound to another account surfaces
// as domain.ErrConflict. The candidates are locked and the update is guarded on
// the same conditions, in one transaction. The privilege check runs after the
// lock, so a role grant committed while the link waited is seen, and a grant
// that starts after it waits for the link to commit. The account changes
// hands, so the link also ends its sessions and revokes its live API tokens.
//
// Whether a login may link at all (an opt-in setting, the break-glass list,
// the trust in the identity provider's email_verified) is the caller's
// decision; this method only enforces what the rows themselves rule out. The
// returned user carries its roles as they were before the link: the login's
// role reconciliation replaces them right after.
func (r *Repository) LinkOIDCIdentityByEmail(ctx context.Context, tenant, email, provider, subject string) (auth.OIDCLinkResult, error) {
	if provider == "" || subject == "" {
		return auth.OIDCLinkResult{}, domain.Safef(domain.ErrValidation, "an OIDC link needs both a provider and a subject")
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return auth.OIDCLinkResult{}, err
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return auth.OIDCLinkResult{}, fmt.Errorf("beginning oidc link tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)

	rows, err := qtx.GetOIDCLinkCandidates(ctx, queries.GetOIDCLinkCandidatesParams{Name: tenant, Lower: email})
	if err != nil {
		return auth.OIDCLinkResult{}, fmt.Errorf("finding oidc link candidates: %w", err)
	}
	target, err := linkTarget(rows)
	if err != nil {
		return auth.OIDCLinkResult{}, err
	}
	admin, err := qtx.CountUserAdminGrants(ctx, target.ID)
	if err != nil {
		return auth.OIDCLinkResult{}, fmt.Errorf("checking privileges before oidc link: %w", err)
	}
	if admin > 0 {
		return auth.OIDCLinkResult{}, auth.ErrLinkPrivileged
	}
	roles, err := qtx.GetUserRoles(ctx, target.ID)
	if err != nil {
		return auth.OIDCLinkResult{}, fmt.Errorf("reading roles before oidc link: %w", err)
	}
	// The cutoff is taken now, after the row lock, on the clock that mints the
	// login's session: a password session opened while the link waited for the
	// lock is still before it.
	cutoff := time.Now().Truncate(time.Second).Add(-time.Microsecond)
	n, err := qtx.LinkOIDCIdentity(ctx, queries.LinkOIDCIdentityParams{
		ID: target.ID, TenantID: tid, OidcProvider: strPtr(provider), OidcSubject: strPtr(subject),
		SessionsCutoff: pgtype.Timestamptz{Time: cutoff, Valid: true},
	})
	if err != nil {
		return auth.OIDCLinkResult{}, mapConflict(err)
	}
	if n != 1 {
		// Unreachable while the candidate row is locked; kept so a change to the
		// guard can never report a link that did not happen.
		return auth.OIDCLinkResult{}, fmt.Errorf("oidc link updated %d rows, want 1", n)
	}
	// The API tokens the account had go with its sessions, as when it is
	// deactivated: they were created by whoever held the password.
	revoked, err := qtx.RevokeUserAPITokens(ctx, queries.RevokeUserAPITokensParams{UserID: target.ID, TenantID: tid})
	if err != nil {
		return auth.OIDCLinkResult{}, fmt.Errorf("revoking api tokens on oidc link: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return auth.OIDCLinkResult{}, fmt.Errorf("committing oidc link tx: %w", err)
	}
	return auth.OIDCLinkResult{
		User:            &auth.User{ID: uuidToString(target.ID), TenantID: tenant, Email: target.Email, Roles: roles},
		PasswordCleared: target.HasPassword,
		TokensRevoked:   revoked,
	}, nil
}

// linkTarget picks the one account a link may bind, or names why none may.
func linkTarget(rows []queries.GetOIDCLinkCandidatesRow) (queries.GetOIDCLinkCandidatesRow, error) {
	switch {
	case len(rows) == 0:
		return queries.GetOIDCLinkCandidatesRow{}, auth.ErrUserNotFound
	case len(rows) > 1:
		return queries.GetOIDCLinkCandidatesRow{}, auth.ErrLinkAmbiguous
	}
	row := rows[0]
	switch {
	case !row.IsActive:
		return row, auth.ErrLinkInactive
	case row.Linked:
		return row, auth.ErrLinkAlreadyLinked
	}
	return row, nil
}
