package serverapp

import (
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestRedisOptionsMapEveryField (#2518): redisOptions copies every field of
// the redis section. A field added to config.RedisSection and not mapped (or
// not added to storage.RedisOptions) fails here instead of being dropped.
func TestRedisOptionsMapEveryField(t *testing.T) {
	in := config.RedisSection{
		URL: "redis://r:6379/1", CAFile: "/ca.pem", RequireNoEviction: true,
		Sentinel:    config.RedisSentinelSection{Master: "m", Addrs: []string{"s:26379"}, Password: "p"},
		Cluster:     config.RedisClusterSection{Addrs: []string{"c:6379"}},
		DialTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 3 * time.Second,
		PoolSize: 7, XComFormat: "binary",
	}
	assertNoZeroField(t, reflect.ValueOf(in), "config.RedisSection")
	out := redisOptions(in)
	assertNoZeroField(t, reflect.ValueOf(out), "storage.RedisOptions")
	if a, b := reflect.TypeOf(in).NumField(), reflect.TypeOf(out).NumField(); a != b {
		t.Errorf("config.RedisSection has %d fields, storage.RedisOptions %d", a, b)
	}
}

// TestWarmExecutionMapsTheSourceMode: the warm targets read source mode
// through the same accessors the dispatcher uses, so an operator's source
// mode switch reaches both.
func TestWarmExecutionMapsTheSourceMode(t *testing.T) {
	in := config.ExecutionSection{WarmPoolsEnabled: true, MinIdleWorkers: 2, MaxPoolSize: 9,
		SourceMode: config.SourceModeSection{Enabled: true, Image: "rt:1", WarmPools: true, PreviousImages: []string{"rt:0"}}}
	got := warmExecution(in)
	want := storage.WarmExecution{
		Pools:                       domain.WarmPoolDefaults{Enabled: true, MinIdleWorkers: 2, MaxPoolSize: 9},
		SourceRuntimeImage:          in.SourceMode.RuntimeImage(),
		SourcePreviousRuntimeImages: in.SourceMode.PreviousRuntimeImages(),
		SourceWarmPools:             true,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("warmExecution = %+v, want %+v", got, want)
	}
	in.SourceMode.Enabled = false
	if len(got.SourcePreviousRuntimeImages) == 0 {
		t.Errorf("previous runtime images were not mapped: %+v", got)
	}
	if off := warmExecution(in); off.SourceRuntimeImage != "" || off.SourceWarmPools || off.SourcePreviousRuntimeImages != nil {
		t.Errorf("with source mode off: %+v, want no runtime image and no warm pools", off)
	}
}

func assertNoZeroField(t *testing.T, v reflect.Value, name string) {
	t.Helper()
	for i := range v.NumField() {
		if v.Field(i).IsZero() {
			t.Errorf("%s.%s is zero: set it in the test and map it", name, v.Type().Field(i).Name)
		}
	}
}
