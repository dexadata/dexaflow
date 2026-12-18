package serverapp

import (
	"context"
	"log/slog"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// tenancyOption is the setting tenant creation reads: whether the service API
// may create a second tenant (tenancy.mode, #2762).
func tenancyOption(cfg *config.ServerConfig) storage.Option {
	return storage.WithSingleTenant(cfg.Tenancy.Mode != domain.TenancyMulti)
}

// tenancyCheckTimeout bounds the lookup of noteTenancy, which runs next to the
// boot and not in it.
const tenancyCheckTimeout = 5 * time.Second

// tenantCounter is the one lookup noteTenancy needs.
type tenantCounter interface {
	HasOtherTenants(ctx context.Context) (bool, error)
}

// noteTenancy logs that a database with several tenants keeps running as a
// multi-tenant install although tenancy.mode is single, so an operator who
// upgraded learns the setting that says so explicitly. Only the process that
// serves the service API creates tenants, so only it speaks.
func noteTenancy(ctx context.Context, db tenantCounter, cfg *config.ServerConfig, logger *slog.Logger) {
	if cfg.Tenancy.Mode == domain.TenancyMulti || !cfg.Server.ServesAPI() {
		return
	}
	checkCtx, cancel := context.WithTimeout(ctx, tenancyCheckTimeout)
	defer cancel()
	several, err := db.HasOtherTenants(checkCtx)
	switch {
	case ctx.Err() != nil: // shutting down
	case err != nil:
		logger.Warn("could not check whether the database holds several tenants", "error", err)
	case several:
		logger.Info("the database holds several tenants, so this install keeps working as a multi-tenant one; set tenancy.mode: multi to say so explicitly",
			"config_key", "tenancy.mode")
	}
}
