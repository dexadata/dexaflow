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
// reads it. A set value is kept. Local takes permissive: one user, whose own
// DAGs declare nothing yet. A cluster server takes enforce (#3070, 0.7.0).
//
// From 0.6.2 to 0.6.x a cluster server took the default its database recorded
// at migration 069: permissive for an install that had registered DAG
// versions then. That record is now only read to warn such an install, once
// per boot, that its DAGs which read secrets without declaring them receive
// none, with the command that lists them and the value that keeps the old
// behavior. A failed read skips the warning; it never changes the policy.
func resolveSecretScoping(ctx context.Context, cfg *config.ServerConfig, read secretScopingDefaultReader, logger *slog.Logger) error {
	if cfg.Auth.SecretScoping != "" {
		return nil
	}
	if cfg.LocalEdition() {
		cfg.Auth.SecretScoping = config.SecretScopingPermissive
		return nil
	}
	cfg.Auth.SecretScoping = config.SecretScopingEnforce
	recorded, found, err := read(ctx)
	if err != nil {
		logger.WarnContext(ctx, "reading the secret scoping default migration 069 recorded; skipping the upgrade notice",
			"config_key", "auth.secret_scoping", "error", err)
		return nil
	}
	if found && recorded == config.SecretScopingEnforce {
		logger.InfoContext(ctx, "auth.secret_scoping is unset: using enforce", "secret_scoping", config.SecretScopingEnforce)
		return nil
	}
	logger.WarnContext(ctx, "auth.secret_scoping is unset and this install had DAGs before 0.6.2, which ran permissive: since 0.7.0 it runs enforce, so a task receives only the variables and connections its DAG declares and a DAG that declares none receives none. "+
		"List those DAGs with `dexaflow admin dags undeclared-secrets` and declare what each one uses, or set auth.secret_scoping: permissive (Helm: auth.secretScoping) to keep the old behavior",
		"config_key", "auth.secret_scoping", "value", config.SecretScopingEnforce)
	return nil
}

// databaseSecretScopingDefault reads the install default from pg.
func databaseSecretScopingDefault(pg *storage.Postgres) secretScopingDefaultReader {
	return func(ctx context.Context) (string, bool, error) {
		return storage.SecretScopingDefault(ctx, pg)
	}
}
