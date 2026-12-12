package serverapp

import (
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/storage"
)

// dbOptions maps the database section onto the options storage takes
// (#2518). The two types list the same fields, so this is a conversion: a
// field added to one and not the other stops it compiling.
func dbOptions(s config.DatabaseSection) storage.DatabaseOptions {
	return storage.DatabaseOptions(s)
}

// redisOptions maps the redis section onto the options storage takes
// (#2518). TestRedisOptionsMapEveryField keeps the two in step.
func redisOptions(s config.RedisSection) storage.RedisOptions {
	return storage.RedisOptions{
		URL:               s.URL,
		CAFile:            s.CAFile,
		RequireNoEviction: s.RequireNoEviction,
		Sentinel:          storage.RedisSentinelOptions(s.Sentinel),
		Cluster:           storage.RedisClusterOptions(s.Cluster),
		DialTimeout:       s.DialTimeout,
		ReadTimeout:       s.ReadTimeout,
		WriteTimeout:      s.WriteTimeout,
		PoolSize:          s.PoolSize,
		XComFormat:        s.XComFormat,
	}
}

// warmExecution maps the execution section onto the warm pool settings the
// scheduler store resolves warm targets with (#2518).
func warmExecution(s config.ExecutionSection) storage.WarmExecution {
	return storage.WarmExecution{
		Pools:                       s.WarmPoolDefaults(),
		SourceRuntimeImage:          s.SourceMode.RuntimeImage(),
		SourcePreviousRuntimeImages: s.SourceMode.PreviousRuntimeImages(),
		SourceWarmPools:             s.SourceMode.WarmPoolsOn(),
	}
}
