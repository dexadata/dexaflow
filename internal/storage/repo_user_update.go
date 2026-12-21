package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// UpdateUser applies an admin's change to one user of the tenant (#2229), in
// one transaction with an audit entry per changed part: user.activate or
// user.deactivate, user.roles_set and user.password_set. actorUserID is the
// admin acting. An unknown user, a malformed id or a user of another tenant is
// domain.ErrNotFound; an unknown role is domain.ErrValidation.
//
// Roles and the password change only on a local password account: a single
// sign-on or trusted issuer user gets its roles from the identity provider at
// each sign-in, and has no password, so either is domain.ErrConflict there.
// A change that would leave a tenant that had an active admin with none is
// domain.ErrConflict too; the tenant's user changes are serialized so two
// admins demoting each other cannot both pass that check.
//
// Deactivating revokes the user's API tokens and ends its sessions, as
// SetUserActive does. Setting a password ends its sessions; its API tokens are
// not tied to the password and stay.
func (r *Repository) UpdateUser(ctx context.Context, tenant, actorUserID, userID string, change domain.UserChange) (domain.User, error) {
	notFound := domain.Safef(domain.ErrNotFound, "user %q not found", userID)
	id, err := parseUUID(userID)
	if err != nil {
		return domain.User{}, notFound
	}
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return domain.User{}, err
	}
	// The hash is slow on purpose: compute it before the tenant lock is held.
	var hash *string
	if change.Password != nil {
		h, herr := auth.HashPassword(*change.Password)
		if herr != nil {
			return domain.User{}, herr
		}
		hash = &h
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.User{}, fmt.Errorf("beginning update-user tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	qtx := r.q.WithTx(tx)
	target := userTarget{tenant: tenant, tid: tid, id: id, userID: userID, notFound: notFound}
	audits, err := target.apply(ctx, qtx, change, hash)
	if err != nil {
		return domain.User{}, err
	}
	if werr := writeUserAudits(ctx, qtx, tid, actorUserID, userID, audits); werr != nil {
		return domain.User{}, werr
	}
	row, err := qtx.GetTenantUser(ctx, queries.GetTenantUserParams{TenantID: tid, ID: id})
	if err != nil {
		return domain.User{}, fmt.Errorf("reloading user: %w", err)
	}
	if cerr := tx.Commit(ctx); cerr != nil {
		return domain.User{}, fmt.Errorf("committing update-user tx: %w", cerr)
	}
	return domain.User{
		ID:        uuidToString(row.ID),
		Email:     row.Email,
		Roles:     row.Roles,
		IsActive:  row.IsActive,
		CreatedAt: timeVal(row.CreatedAt),
	}, nil
}

// userTarget is the user UpdateUser changes.
type userTarget struct {
	tenant   string
	tid, id  pgtype.UUID
	userID   string
	notFound error
}

// apply makes the change under the tenant's user-admin lock and returns the
// audit entries it calls for. It refuses roles or a password on a user that
// is not local, and a change that leaves a tenant that had an active admin
// with none.
func (t userTarget) apply(ctx context.Context, qtx *queries.Queries, change domain.UserChange, hash *string) ([]userAudit, error) {
	if err := qtx.LockTenantUserAdmins(ctx, t.tid); err != nil {
		return nil, fmt.Errorf("locking the tenant's user changes: %w", err)
	}
	row, err := qtx.GetTenantUserForUpdate(ctx, queries.GetTenantUserForUpdateParams{TenantID: t.tid, ID: t.id})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, t.notFound
	}
	if err != nil {
		return nil, fmt.Errorf("loading user: %w", err)
	}
	if !row.Local && (change.Roles != nil || change.Password != nil) {
		return nil, domain.Safef(domain.ErrConflict,
			"user %q signs in through single sign-on or a trusted issuer: its roles come from the identity provider and it has no password", t.userID)
	}
	adminsBefore, err := qtx.CountActiveTenantAdmins(ctx, t.tid)
	if err != nil {
		return nil, fmt.Errorf("counting admins: %w", err)
	}
	audits, err := t.write(ctx, qtx, row.Email, change, hash)
	if err != nil {
		return nil, err
	}
	if adminsBefore == 0 {
		return audits, nil
	}
	adminsAfter, err := qtx.CountActiveTenantAdmins(ctx, t.tid)
	if err != nil {
		return nil, fmt.Errorf("counting admins: %w", err)
	}
	if adminsAfter == 0 {
		return nil, domain.Safef(domain.ErrConflict, "the tenant would have no active admin left")
	}
	return audits, nil
}

// write applies each part of the change that is set.
func (t userTarget) write(ctx context.Context, qtx *queries.Queries, email string, change domain.UserChange, hash *string) ([]userAudit, error) {
	audits := make([]userAudit, 0, 3)
	if change.Roles != nil {
		a, err := setUserRoles(ctx, qtx, t.tid, t.id, email, *change.Roles)
		if err != nil {
			return nil, err
		}
		audits = append(audits, a)
	}
	if change.IsActive != nil {
		a, err := setUserActive(ctx, qtx, t.tenant, t.tid, t.id, *change.IsActive)
		if err != nil {
			return nil, err
		}
		audits = append(audits, a)
	}
	if hash != nil {
		if err := qtx.SetUserPasswordByID(ctx, queries.SetUserPasswordByIDParams{ID: t.id, PasswordHash: hash}); err != nil {
			return nil, fmt.Errorf("setting password: %w", err)
		}
		audits = append(audits, userAudit{action: "user.password_set", metadata: map[string]any{"email": email}})
	}
	return audits, nil
}

// writeUserAudits writes one audit entry per changed part, by the acting
// admin.
func writeUserAudits(ctx context.Context, qtx *queries.Queries, tid pgtype.UUID, actorUserID, userID string, audits []userAudit) error {
	var actor pgtype.UUID
	if u, err := parseUUID(actorUserID); err == nil {
		actor = u
	}
	for _, a := range audits {
		meta, err := json.Marshal(a.metadata)
		if err != nil {
			return fmt.Errorf("encoding audit metadata: %w", err)
		}
		if err := qtx.CreateAuditLog(ctx, queries.CreateAuditLogParams{
			TenantID: tid, UserID: actor, Action: a.action,
			ResourceType: strPtr("user"), ResourceID: strPtr(userID), Metadata: meta,
		}); err != nil {
			return fmt.Errorf("writing %s audit: %w", a.action, err)
		}
	}
	return nil
}

// userAudit is one audit entry UpdateUser writes.
type userAudit struct {
	action   string
	metadata map[string]any
}

// setUserRoles replaces the user's roles with names, each resolved in the
// tenant before any write.
func setUserRoles(ctx context.Context, qtx *queries.Queries, tid, id pgtype.UUID, email string, names []string) (userAudit, error) {
	before, err := qtx.GetUserRoles(ctx, id)
	if err != nil {
		return userAudit{}, fmt.Errorf("loading roles: %w", err)
	}
	after := append([]string{}, names...)
	slices.Sort(after)
	after = slices.Compact(after)
	roleIDs := make([]pgtype.UUID, 0, len(after))
	for _, name := range after {
		roleID, rerr := qtx.GetRoleByName(ctx, queries.GetRoleByNameParams{TenantID: tid, Name: name})
		if rerr != nil {
			if errors.Is(rerr, pgx.ErrNoRows) {
				return userAudit{}, domain.Safef(domain.ErrValidation, "unknown role %q", name)
			}
			return userAudit{}, fmt.Errorf("looking up role: %w", rerr)
		}
		roleIDs = append(roleIDs, roleID)
	}
	if err := qtx.DeleteUserRoles(ctx, id); err != nil {
		return userAudit{}, fmt.Errorf("clearing user roles: %w", err)
	}
	for _, roleID := range roleIDs {
		if err := qtx.AssignUserRole(ctx, queries.AssignUserRoleParams{UserID: id, RoleID: roleID}); err != nil {
			return userAudit{}, fmt.Errorf("assigning role: %w", err)
		}
	}
	before = append([]string{}, before...)
	slices.Sort(before)
	return userAudit{action: "user.roles_set", metadata: map[string]any{"email": email, "roles_before": before, "roles_after": after}}, nil
}

// setUserActive activates or deactivates the user; deactivating also revokes
// its API tokens (SetUserActive stamps the session cutoff).
func setUserActive(ctx context.Context, qtx *queries.Queries, tenant string, tid, id pgtype.UUID, active bool) (userAudit, error) {
	row, err := qtx.SetUserActive(ctx, queries.SetUserActiveParams{Name: tenant, ID: id, IsActive: active})
	if err != nil {
		return userAudit{}, fmt.Errorf("setting user active: %w", err)
	}
	if active {
		return userAudit{action: "user.activate", metadata: map[string]any{"email": row.Email}}, nil
	}
	revoked, err := qtx.RevokeUserAPITokens(ctx, queries.RevokeUserAPITokensParams{UserID: id, TenantID: tid})
	if err != nil {
		return userAudit{}, fmt.Errorf("revoking api tokens of deactivated user: %w", err)
	}
	return userAudit{action: "user.deactivate", metadata: map[string]any{"email": row.Email, "revoked_api_tokens": revoked}}, nil
}
