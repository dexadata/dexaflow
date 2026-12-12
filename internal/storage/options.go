package storage

import (
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// DatabaseOptions configures the Postgres pools storage opens. It mirrors the
// server's database section field for field, so internal/serverapp maps one
// onto the other with a plain conversion, and storage does not read the
// server configuration (#2518). The meaning of each field is documented on
// DatabaseOptions.
type DatabaseOptions struct {
	URL                     string
	ReadURL                 string
	MaxOpenConns            int
	MaxIdleConns            int
	SchedulerMaxConns       int
	AgentMaxConns           int
	StatementTimeoutMS      int
	ConnMaxLifetimeJitterMS int
	InstallationID          string
	MigrateOnBoot           bool
	RowLevelSecurity        bool
}

// RedisOptions configures the Redis clients storage opens, mapped from the
// server's redis section in internal/serverapp (#2518). The meaning of each
// field is documented on RedisOptions.
type RedisOptions struct {
	URL               string
	CAFile            string
	RequireNoEviction bool
	Sentinel          RedisSentinelOptions
	Cluster           RedisClusterOptions
	DialTimeout       time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	PoolSize          int
	XComFormat        string
}

// RedisSentinelOptions reaches Redis through Sentinel when Master is set.
type RedisSentinelOptions struct {
	Master   string
	Addrs    []string
	Password string
}

// RedisClusterOptions reaches a Redis Cluster through the seed nodes in Addrs.
type RedisClusterOptions struct {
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
