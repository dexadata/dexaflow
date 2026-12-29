package serverapp

import (
	"context"
	"log/slog"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/storage"
)

// secretScopingDefaultReader reads the install default migration 069
// recorded. A test replaces it.
type secretScopingDefaultReader func(ctx context.Context) (policy string, found bool, err error)

// resolveSecretScoping fills an unset auth.secret_scoping before anything
// reads it. A set value is kept. Lite takes permissive: one user, whose own
// DAGs declare nothing yet. A cluster server takes the default its database
// recorded at migration 069, enforce for an install that had registered no
// DAG version then and permissive for one that had, so an upgrade keeps
// delivering what it delivered and a new install starts scoped. A database
// older than 069 reads as permissive.
func resolveSecretScoping(ctx context.Context, cfg *config.ServerConfig, read secretScopingDefaultReader, logger *slog.Logger) error {
	if cfg.Auth.SecretScoping != "" {
		return nil
	}
	if cfg.LocalEdition() {
		cfg.Auth.SecretScoping = config.SecretScopingPermissive
		return nil
	}
	policy, found, err := read(ctx)
	if err != nil {
		return err
	}
	if !found || (policy != config.SecretScopingEnforce && policy != config.SecretScopingPermissive) {
		policy = config.SecretScopingPermissive
	}
	cfg.Auth.SecretScoping = policy
	if policy == config.SecretScopingPermissive {
		// An upgraded install keeps delivering the whole tenant vault to a DAG
		// that declares no variables or connections; say so where an operator
		// looks, with the value that ends it.
		logger.Warn("auth.secret_scoping is unset and this install's default is permissive (it had DAGs before 0.6.2): a DAG that declares no variables or connections receives every secret of its tenant. "+
			"Declare what each DAG uses, then set auth.secret_scoping: enforce (Helm: auth.secretScoping)",
			"config_key", "auth.secret_scoping", "value", policy)
		return nil
	}
	logger.Info("auth.secret_scoping is unset: using the install default", "secret_scoping", policy)
	return nil
}

// databaseSecretScopingDefault reads the install default from pg.
func databaseSecretScopingDefault(pg *storage.Postgres) secretScopingDefaultReader {
	return func(ctx context.Context) (string, bool, error) {
		return storage.SecretScopingDefault(ctx, pg)
	}
}
