package storage

import (
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// DatabaseOptions configures the Postgres pools storage opens. It mirrors the
// server's database section field for field, so internal/serverapp maps one
// onto the other with a plain conversion, and storage does not read the
// server configuration (#2518). Each field is the database setting of the
// same name, documented in full on the server's database section
// (internal/config) and in the configuration reference.
type DatabaseOptions struct {
	// URL is the primary's DSN.
	URL string
	// ReadURL is a read replica's DSN; empty reads everything from URL.
	ReadURL string
	// MaxOpenConns and MaxIdleConns size the main pool.
	MaxOpenConns int
	MaxIdleConns int
	// SchedulerMaxConns, when positive, gives the scheduler its own pool.
	SchedulerMaxConns int
	// AgentMaxConns, when positive, gives the agent handlers' execution store
	// its own pool.
	AgentMaxConns int
	// StatementTimeoutMS, when positive, sets statement_timeout on the main
	// pool's connections.
	StatementTimeoutMS int
	// ConnMaxLifetimeJitterMS, when positive, spreads connection lifetimes.
	ConnMaxLifetimeJitterMS int
	// InstallationID, when set, is the installation id the database must carry.
	InstallationID string
	// MigrateOnBoot applies the embedded migrations at boot.
	MigrateOnBoot bool
	// RowLevelSecurity binds each main pool connection a request uses to the
	// request's tenant.
	RowLevelSecurity bool
}

// RedisOptions configures the Redis clients storage opens, mapped from the
// server's redis section in internal/serverapp (#2518). Each field is the
// redis setting of the same name, documented in full on the server's redis
// section (internal/config) and in the configuration reference.
type RedisOptions struct {
	// URL is the Redis URL; with Sentinel or Cluster it supplies only the
	// credentials, database and TLS.
	URL string
	// CAFile is a PEM CA bundle trusted for a rediss:// URL.
	CAFile string
	// RequireNoEviction refuses to boot unless Redis runs noeviction.
	RequireNoEviction bool
	// Sentinel reaches Redis through Sentinel when its master is set.
	Sentinel RedisSentinelOptions
	// Cluster reaches a Redis Cluster when it lists addresses.
	Cluster RedisClusterOptions
	// DialTimeout, ReadTimeout and WriteTimeout bound a connection attempt
	// and a command; zero keeps the client's defaults.
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	// PoolSize is the pool size per node; zero keeps the client's default.
	PoolSize int
	// XComFormat is how new XCom values are stored, "json" or "binary".
	XComFormat string
}

// RedisSentinelOptions reaches Redis through Sentinel when Master is set.
type RedisSentinelOptions struct {
	// Master is the name of the monitored master.
	Master string
	// Addrs are the sentinels' addresses.
	Addrs []string
	// Password authenticates to the sentinels.
	Password string
}

// RedisClusterOptions reaches a Redis Cluster through the seed nodes in Addrs.
type RedisClusterOptions struct {
	// Addrs are the seed nodes.
	Addrs []string
}

// WarmExecution is the operator's warm pool configuration that
// ActiveWarmTargets resolves each dag_version against, mapped from the
// server's execution section in internal/serverapp (#2518).
type WarmExecution struct {
	// Pools holds the operator's warm pool switch, idle floor and per
	// version ceiling.
	Pools domain.WarmPoolDefaults
	// SourceRuntimeImage is the source mode runtime image when source mode is
	// on, and empty when it is off.
	SourceRuntimeImage string
	// SourcePreviousRuntimeImages are the earlier runtime images source mode
	// still recognizes, when it is on.
	SourcePreviousRuntimeImages []string
	// SourceWarmPools is whether warm workers serve source mode versions
	// (execution.source_mode.warm_pools, ADR 0095).
	SourceWarmPools bool
}
