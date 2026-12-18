//go:build integration

package storage_test

import (
	"context"
	"errors"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// freshInstall opens a migrated database no other test writes to: these tests
// are about which tenants the whole database holds.
func freshInstall(t *testing.T) (*storage.Postgres, context.Context) {
	t.Helper()
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: freshKeyMigrationDB(t)})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	return pg, ctx
}

// TestSingleTenantRefusesASecondTenant covers #2762 on a database of its own,
// which starts as a fresh install does, with the one tenant the migrations
// seed: a second one is refused and leaves nothing behind, while the default
// tenant can still be updated.
func TestSingleTenantRefusesASecondTenant(t *testing.T) {
	pg, ctx := freshInstall(t)
	repo := storage.NewRepository(pg, storage.WithSingleTenant(true))

	created, err := repo.EnsureTenant(ctx, "acme", "Acme Corp", 0, domain.TenantLimitsUpdate{})

	if !errors.Is(err, domain.ErrSingleTenant) || created {
		t.Fatalf("EnsureTenant(acme) = %v, %v; want ErrSingleTenant", created, err)
	}
	if ok, xerr := repo.TenantExists(ctx, "acme"); xerr != nil || ok {
		t.Errorf("TenantExists(acme) = %v, %v; want false after the refusal", ok, xerr)
	}
	if several, herr := repo.HasOtherTenants(ctx); herr != nil || several {
		t.Errorf("HasOtherTenants = %v, %v; want false", several, herr)
	}
	maxDags := 7
	if _, err := repo.EnsureTenant(ctx, "default", "", 0, domain.TenantLimitsUpdate{MaxDags: &maxDags}); err != nil {
		t.Errorf("EnsureTenant(default) = %v, want the one tenant still updated", err)
	}
}

// TestSingleTenantKeepsAnInstallWithSeveralTenants is the upgrade of an
// install that already serves several tenants and sets nothing: its tenants
// are still updated and it can still add one, as before.
func TestSingleTenantKeepsAnInstallWithSeveralTenants(t *testing.T) {
	pg, ctx := freshInstall(t)
	if _, err := storage.NewRepository(pg).EnsureTenant(ctx, "acme", "", 0, domain.TenantLimitsUpdate{}); err != nil {
		t.Fatalf("EnsureTenant before the upgrade: %v", err)
	}
	repo := storage.NewRepository(pg, storage.WithSingleTenant(true))

	if several, err := repo.HasOtherTenants(ctx); err != nil || !several {
		t.Errorf("HasOtherTenants = %v, %v; want true", several, err)
	}
	if created, err := repo.EnsureTenant(ctx, "acme", "", 8, domain.TenantLimitsUpdate{}); err != nil || created {
		t.Errorf("EnsureTenant(acme) = %v, %v; want the existing tenant updated", created, err)
	}
	if created, err := repo.EnsureTenant(ctx, "globex", "", 0, domain.TenantLimitsUpdate{}); err != nil || !created {
		t.Errorf("EnsureTenant(globex) = %v, %v; want created", created, err)
	}
}

// TestMultiTenantCreatesTheFirstExtraTenant: tenancy.mode multi restores what
// every release before the setting did.
func TestMultiTenantCreatesTheFirstExtraTenant(t *testing.T) {
	pg, ctx := freshInstall(t)
	repo := storage.NewRepository(pg, storage.WithSingleTenant(false))

	if created, err := repo.EnsureTenant(ctx, "acme", "", 0, domain.TenantLimitsUpdate{}); err != nil || !created {
		t.Errorf("EnsureTenant(acme) = %v, %v; want created", created, err)
	}
}
