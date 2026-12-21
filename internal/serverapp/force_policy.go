package serverapp

import (
	"fmt"
	"log/slog"
	"slices"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/domain"
)

// forcePolicy parses executor.policy (ADR 0063) and checks it against the
// rest of the configuration. No policy is nil. An error stops the boot, so a
// policy is never silently left unenforced.
func forcePolicy(cfg *config.ServerConfig) (*dispatch.ForcePolicy, error) {
	p, err := dispatch.ParseForcePolicy(cfg.Executor.Policy)
	if err != nil || p == nil {
		return p, err
	}
	// Warm pods are built with what the policy forces (ADR 0063 Amendment A,
	// #1479, applyForcedWarmFields), so a policy and warm pools run together.
	// A forced service account obeys the allowlist like one a hook sets
	// (ADR 0100 §4), so the executor's re-check never refuses every task.
	if sa := p.ServiceAccount(); sa != "" && sa != cfg.Executor.TaskServiceAccount {
		allowed := cfg.Executor.Defaults.ExecutionAllowlist.ServiceAccounts
		if len(allowed) > 0 && !slices.Contains(allowed, sa) {
			return nil, fmt.Errorf("executor.policy force.service_account %q is not in executor.defaults.execution_allowlist.service_accounts", sa)
		}
		if err := forcedServiceAccountPassesTenants(cfg, sa); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// forcedServiceAccountPassesTenants refuses a forced service account that a
// tenant entry of the execution allowlist does not list (#2686): the
// executor re-checks the account against the run's tenant, so it would
// refuse every task of that tenant after its token was minted.
func forcedServiceAccountPassesTenants(cfg *config.ServerConfig, sa string) error {
	allow, err := domain.ParseExecutionPolicy(cfg.Executor.Defaults.ExecutionAllowlist.ExecutionPolicyConfig())
	if err != nil {
		return err
	}
	for _, tenant := range allow.TenantKeys() {
		if err := allow.ForTenant(tenant).CheckServiceAccount(sa); err != nil {
			return fmt.Errorf("executor.policy force.service_account: %w", err)
		}
	}
	return nil
}

// applyForcePolicy installs the executor policy on a pod dispatcher.
func applyForcePolicy(d *dispatch.Dispatcher, p *dispatch.ForcePolicy, logger *slog.Logger) {
	if p == nil {
		return
	}
	d.SetForcePolicy(p)
	logger.Info("executor policy installed", "forces", p.Summary())
}
