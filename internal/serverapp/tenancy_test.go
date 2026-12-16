package serverapp

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// The server hands tenancy.mode to the repository that creates tenants
// (#2762): one tenant by default, several when the operator says so.
func TestTenancyOptionPassesTheMode(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want bool
	}{{"", true}, {"single", true}, {"multi", false}} {
		if tc.env != "" {
			t.Setenv("DEXAFLOW_TENANCY_MODE", tc.env)
		}
		cfg, err := config.LoadServer("", nil)
		if err != nil {
			t.Fatal(err)
		}
		repo := storage.NewRepository(&storage.Postgres{}, storage.WithSingleTenant(!tc.want), tenancyOption(cfg))
		if got := repo.SingleTenant(); got != tc.want {
			t.Errorf("env %q: repository is single tenant = %v, want %v", tc.env, got, tc.want)
		}
	}
}

type nopXComValues struct{}

func (nopXComValues) Delete(context.Context, string) error { return nil }

// The repository the server really builds carries the mode, so a default
// install is single tenant.
func TestServerRepositoryFollowsTheTenancyMode(t *testing.T) {
	for mode, want := range map[domain.TenancyMode]bool{domain.TenancySingle: true, domain.TenancyMulti: false} {
		cfg, err := config.LoadServer("", nil)
		if err != nil {
			t.Fatal(err)
		}
		if mode != domain.TenancySingle { // single is the default under test
			cfg.Tenancy.Mode = mode
		}
		cfg.SecretKeyReencryptOnBoot = false // no database here
		repo, err := newServerRepository(context.Background(), cfg, &storage.Postgres{}, nopXComValues{}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		if got := repo.SingleTenant(); got != want {
			t.Errorf("tenancy.mode %s: server repository is single tenant = %v, want %v", mode, got, want)
		}
	}
}

type fakeTenantCounter struct {
	several bool
	err     error
}

func (f fakeTenantCounter) HasOtherTenants(context.Context) (bool, error) {
	return f.several, f.err
}

// An upgraded install that already has several tenants keeps working as it
// did, and the boot log says which setting makes that explicit. A fresh
// install and an explicit multi say nothing.
func TestNoteTenancy(t *testing.T) {
	for name, tc := range map[string]struct {
		mode domain.TenancyMode
		role string
		db   fakeTenantCounter
		want string
	}{
		"single with one tenant":        {domain.TenancySingle, "", fakeTenantCounter{}, ""},
		"single with several tenants":   {domain.TenancySingle, "", fakeTenantCounter{several: true}, "tenancy.mode: multi"},
		"multi with several tenants":    {domain.TenancyMulti, "", fakeTenantCounter{several: true}, ""},
		"could not ask":                 {domain.TenancySingle, "", fakeTenantCounter{err: errors.New("db down")}, "db down"},
		"a scheduler creates no tenant": {domain.TenancySingle, config.RoleScheduler, fakeTenantCounter{several: true}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			cfg := &config.ServerConfig{}
			cfg.Tenancy.Mode = tc.mode
			cfg.Server.Role = tc.role

			noteTenancy(context.Background(), tc.db, cfg, slog.New(slog.NewTextHandler(&buf, nil)))

			if tc.want == "" && buf.Len() > 0 {
				t.Errorf("logged %q, want nothing", buf.String())
			}
			if !strings.Contains(buf.String(), tc.want) {
				t.Errorf("logged %q, want it to contain %q", buf.String(), tc.want)
			}
		})
	}
}
