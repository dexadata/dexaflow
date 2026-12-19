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
	if err := qtx.LockTenantUserAdmins(ctx, tid); err != nil {
		return domain.User{}, fmt.Errorf("locking the tenant's user changes: %w", err)
	}
	target, err := qtx.GetTenantUserForUpdate(ctx, queries.GetTenantUserForUpdateParams{TenantID: tid, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.User{}, notFound
		}
		return domain.User{}, fmt.Errorf("loading user: %w", err)
	}
	if !target.Local && (change.Roles != nil || change.Password != nil) {
		return domain.User{}, domain.Safef(domain.ErrConflict,
			"user %q signs in through single sign-on or a trusted issuer: its roles come from the identity provider and it has no password", userID)
	}
	adminsBefore, err := qtx.CountActiveTenantAdmins(ctx, tid)
	if err != nil {
		return domain.User{}, fmt.Errorf("counting admins: %w", err)
	}
	audits := make([]userAudit, 0, 3)
	if change.Roles != nil {
		a, rerr := setUserRoles(ctx, qtx, tid, id, target.Email, *change.Roles)
		if rerr != nil {
			return domain.User{}, rerr
		}
		audits = append(audits, a)
	}
	if change.IsActive != nil {
		a, aerr := setUserActive(ctx, qtx, tenant, tid, id, *change.IsActive)
		if aerr != nil {
			return domain.User{}, aerr
		}
		audits = append(audits, a)
	}
	if hash != nil {
		if err := qtx.SetUserPasswordByID(ctx, queries.SetUserPasswordByIDParams{ID: id, PasswordHash: hash}); err != nil {
			return domain.User{}, fmt.Errorf("setting password: %w", err)
		}
		audits = append(audits, userAudit{action: "user.password_set", metadata: map[string]any{"email": target.Email}})
	}
	if adminsBefore > 0 {
		adminsAfter, cerr := qtx.CountActiveTenantAdmins(ctx, tid)
		if cerr != nil {
			return domain.User{}, fmt.Errorf("counting admins: %w", cerr)
		}
		if adminsAfter == 0 {
			return domain.User{}, domain.Safef(domain.ErrConflict, "the tenant would have no active admin left")
		}
	}
	var actor pgtype.UUID
	if u, perr := parseUUID(actorUserID); perr == nil {
		actor = u
	}
	for _, a := range audits {
		meta, merr := json.Marshal(a.metadata)
		if merr != nil {
			return domain.User{}, fmt.Errorf("encoding audit metadata: %w", merr)
		}
		if err := qtx.CreateAuditLog(ctx, queries.CreateAuditLogParams{
			TenantID: tid, UserID: actor, Action: a.action,
			ResourceType: strPtr("user"), ResourceID: strPtr(userID), Metadata: meta,
		}); err != nil {
			return domain.User{}, fmt.Errorf("writing %s audit: %w", a.action, err)
		}
	}
	row, err := qtx.GetTenantUser(ctx, queries.GetTenantUserParams{TenantID: tid, ID: id})
	if err != nil {
		return domain.User{}, fmt.Errorf("reloading user: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.User{}, fmt.Errorf("committing update-user tx: %w", err)
	}
	return domain.User{
		ID:        uuidToString(row.ID),
		Email:     row.Email,
		Roles:     row.Roles,
		IsActive:  row.IsActive,
		CreatedAt: timeVal(row.CreatedAt),
	}, nil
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
