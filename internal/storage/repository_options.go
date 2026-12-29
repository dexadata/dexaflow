package storage

import (
	"errors"

	"github.com/dexadata/dexaflow/internal/secrets"
)

// Option configures a Repository at construction (#1949). Each option documents
// what a Repository built without it does.
type Option func(*repoConfig)

// repoConfig collects the options before they are applied, so a constructor
// can tell an option that was given its zero value from one never given.
type repoConfig struct {
	cipher           secrets.Cipher
	format           secrets.Format
	varEncryption    VariableEncryption
	extCoverage      externalSecretCoverage
	pausedAtCreation *bool
	clearKeeps       *bool
	singleTenant     *bool
	xcomValues       XComValueDeleter
}

// apply copies c onto r. An option never given leaves its field at the zero
// value, which is the documented default for each of them.
func (r *Repository) apply(c repoConfig) {
	r.cipher = c.cipher
	r.format = c.format
	r.varEncryption = c.varEncryption
	r.extCoverage = c.extCoverage
	r.pausedAtCreation = c.pausedAtCreation != nil && *c.pausedAtCreation
	r.singleTenant = c.singleTenant != nil && *c.singleTenant
	r.clearKeepsSchedule = c.clearKeeps != nil && *c.clearKeeps
	r.xcomValues = c.xcomValues
}

// WithCipher sets the encryption cipher used for connection secrets (ADR 0019)
// and sealed Variable values (#507). Without it, connection writes fail rather
// than storing plaintext.
func WithCipher(c secrets.Cipher) Option {
	return func(cfg *repoConfig) { cfg.cipher = c }
}

// WithCiphertextFormat sets the format secrets are written in and the boot
// sweep converges them to (#2808): v2, bound to their row, or v1, bound to
// nothing, which an operator sets before rolling back below the release that
// reads v2. Without it, v2.
func WithCiphertextFormat(f secrets.Format) Option {
	return func(cfg *repoConfig) { cfg.format = f }
}

// WithVariableEncryption sets how Variable values are written and which way the
// boot sweep converges them. The default is off.
func WithVariableEncryption(m VariableEncryption) Option {
	return func(cfg *repoConfig) { cfg.varEncryption = m }
}

// WithExternalSecretCoverage sets the operator-configured external-backend
// coverage used by the D6 registration check (ADR 0060 B1). Without it, the
// check is the pre-0060 vault-existence check (a declared name must exist in
// the vault). It must be wired from operator/Helm config, never from a DAG.
func WithExternalSecretCoverage(c externalSecretCoverage) Option {
	return func(cfg *repoConfig) { cfg.extCoverage = c }
}

// WithDagsArePausedAtCreation sets whether a DAG registered for the first time
// starts paused when its spec has no is_paused_upon_creation (the server's
// dags_are_paused_at_creation, #1705). It never affects a DAG that exists.
// Without it, new DAGs are registered active.
func WithDagsArePausedAtCreation(paused bool) Option {
	return func(cfg *repoConfig) { cfg.pausedAtCreation = &paused }
}

// WithClearKeepsSchedule sets whether a DAG history clear keeps the
// schedule's place by default (the server's dag_clear_keeps_schedule,
// #2872): the scheduler then continues after the newest cleared run instead
// of starting over. A request's reset_schedule overrides it. Without it, a
// clear starts the schedule over, as before.
func WithClearKeepsSchedule(keep bool) Option {
	return func(cfg *repoConfig) { cfg.clearKeeps = &keep }
}

// WithSingleTenant sets whether EnsureTenant refuses to create a second tenant
// (tenancy.mode single, #2762). It never affects a tenant that exists, nor a
// database that already holds several. Without it, tenants are created freely.
func WithSingleTenant(single bool) Option {
	return func(cfg *repoConfig) { cfg.singleTenant = &single }
}

// WithXComBackend sets the XCom value store, so a clear deletes the values of
// the attempts it clears and not only their index rows (#1131). Without it a
// clear removes only the index rows.
func WithXComBackend(b XComValueDeleter) Option {
	return func(cfg *repoConfig) { cfg.xcomValues = b }
}

// Errors NewServerRepository returns when a dependency the server must decide
// was not given.
var (
	ErrNoXComBackend      = errors.New("storage: server repository needs WithXComBackend")
	ErrNoPausedAtCreation = errors.New("storage: server repository needs WithDagsArePausedAtCreation")
	ErrNoTenancy          = errors.New("storage: server repository needs WithSingleTenant")
)

// NewServerRepository builds the control plane's Repository. Unlike
// NewRepository it refuses to build one whose missing options would silently
// change behavior: without an XCom backend a clear leaves the values of the
// cleared attempts behind, and without dags_are_paused_at_creation new DAGs
// start active where the server default pauses them, and without the tenancy
// mode any number of tenants can be created. The cipher, Variable
// encryption and external-secret coverage stay optional, because running
// without each is a supported configuration the server already reports.
func NewServerRepository(pg *Postgres, opts ...Option) (*Repository, error) {
	var c repoConfig
	for _, o := range opts {
		o(&c)
	}
	if c.xcomValues == nil {
		return nil, ErrNoXComBackend
	}
	if c.pausedAtCreation == nil {
		return nil, ErrNoPausedAtCreation
	}
	if c.singleTenant == nil {
		return nil, ErrNoTenancy
	}
	return NewRepository(pg, opts...), nil
}

// XComValues returns the XCom value store the repository deletes cleared and
// deleted runs' values from, nil when none was set, so the retention janitor
// purges the values of the runs it removes from the same store (#2360).
func (r *Repository) XComValues() XComValueDeleter {
	return r.xcomValues
}
