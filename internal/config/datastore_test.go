package config

import (
	"strings"
	"testing"
)

func TestDatastoreSelection(t *testing.T) {
	for _, tc := range []struct {
		name          string
		datastore     string
		redisURL      string
		wantPostgres  bool
		wantFallback  bool
		wantErrSubstr string
	}{
		{name: "unset without Redis is postgres", wantPostgres: true},
		{name: "unset with Redis is redis", redisURL: "redis://h/0"},
		{name: "redis with Redis", datastore: "redis", redisURL: "redis://h/0"},
		{name: "redis without Redis fails", datastore: "redis", wantErrSubstr: "no Redis is configured"},
		{name: "postgres alone", datastore: "postgres", wantPostgres: true},
		{name: "postgres with Redis falls back for XCom reads", datastore: "postgres", redisURL: "redis://h/0", wantPostgres: true, wantFallback: true},
		{name: "unknown value fails", datastore: "mysql", redisURL: "redis://h/0", wantErrSubstr: `unknown datastore "mysql"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &ServerConfig{Datastore: tc.datastore}
			c.Redis.URL = tc.redisURL
			err := c.validateDatastore()
			if tc.wantErrSubstr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
					t.Fatalf("validateDatastore() = %v, want an error with %q", err, tc.wantErrSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateDatastore() = %v", err)
			}
			if got := c.PostgresDatastore(); got != tc.wantPostgres {
				t.Errorf("PostgresDatastore() = %v, want %v", got, tc.wantPostgres)
			}
			if got := c.RedisXComFallback(); got != tc.wantFallback {
				t.Errorf("RedisXComFallback() = %v, want %v", got, tc.wantFallback)
			}
		})
	}
}

// TestDatastoreRedisWithSentinelOrCluster pins that any Redis topology, not
// only a URL, satisfies datastore: redis.
func TestDatastoreRedisWithSentinelOrCluster(t *testing.T) {
	c := &ServerConfig{Datastore: DatastoreRedis}
	c.Redis.Cluster.Addrs = []string{"c:6379"}
	if err := c.validateDatastore(); err != nil {
		t.Fatalf("cluster addrs: %v", err)
	}
	c = &ServerConfig{Datastore: DatastoreRedis}
	c.Redis.Sentinel.Master = "m"
	if err := c.validateDatastore(); err != nil {
		t.Fatalf("sentinel: %v", err)
	}
}

// TestLoadServerBindsDatastore pins the env binding the chart relies on: an
// unbound DEXAFLOW_DATASTORE would leave a datastore: postgres install picking
// its store from redis.* again.
func TestLoadServerBindsDatastore(t *testing.T) {
	t.Setenv("DEXAFLOW_DATASTORE", "postgres")
	t.Setenv("DEXAFLOW_REDIS_URL", "redis://h/0")
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer() error = %v", err)
	}
	if c.Datastore != DatastorePostgres || !c.RedisXComFallback() {
		t.Fatalf("Datastore = %q, RedisXComFallback = %v; want postgres with the fallback", c.Datastore, c.RedisXComFallback())
	}
}
