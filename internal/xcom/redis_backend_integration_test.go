//go:build integration

package xcom_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/xcom"
)

func testClient(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("LEOFLOW_TEST_REDIS_URL")
	if url == "" {
		url = "redis://localhost:6379/0"
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(opts)
	if perr := c.Ping(context.Background()).Err(); perr != nil {
		t.Skipf("redis unavailable: %v", perr)
	}
	return c
}

func TestRedisBackendRoundTrip(t *testing.T) {
	ctx := context.Background()
	b := xcom.NewRedisBackend(testClient(t))
	key := "xcom:test:dag:run:task:return_value"
	t.Cleanup(func() { _ = b.Delete(ctx, key) })

	entry := xcom.Entry{Value: []byte(`{"rows":5}`), ContentType: "application/json", SizeBytes: 10, CreatedAt: time.Now()}
	if err := b.Push(ctx, key, entry, time.Minute); err != nil {
		t.Fatalf("Push: %v", err)
	}
	got, err := b.Fetch(ctx, key)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if string(got.Value) != `{"rows":5}` {
		t.Errorf("value = %s", got.Value)
	}
	// Without WithBinaryEnvelope the value keeps the JSON envelope every
	// release reads (#2360).
	if raw, rerr := testClient(t).Get(ctx, key).Bytes(); rerr != nil || len(raw) == 0 || raw[0] != '{' {
		t.Errorf("stored value = %q, %v; want the JSON envelope", raw, rerr)
	}

	keys, err := b.List(ctx, "xcom:test:dag:run:*")
	if err != nil || len(keys) != 1 {
		t.Errorf("List = %v, %v; want one key", keys, err)
	}

	if derr := b.Delete(ctx, key); derr != nil {
		t.Fatalf("Delete: %v", derr)
	}
	if _, ferr := b.Fetch(ctx, key); ferr != xcom.ErrNotFound {
		t.Errorf("Fetch after delete = %v, want ErrNotFound", ferr)
	}
}

func TestRedisBackendFetchMany(t *testing.T) {
	ctx := context.Background()
	b := xcom.NewRedisBackend(testClient(t))
	k1, k2 := "xcom:test:dag:many:a:return_value", "xcom:test:dag:many:b:return_value"
	t.Cleanup(func() { _ = b.Delete(ctx, k1); _ = b.Delete(ctx, k2) })
	if err := b.Push(ctx, k1, xcom.Entry{Value: []byte(`1`), ContentType: "application/json", SizeBytes: 1}, time.Minute); err != nil {
		t.Fatalf("Push: %v", err)
	}
	entries, found, err := b.FetchMany(ctx, []string{k1, k2})
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	if !found[0] || string(entries[0].Value) != `1` || found[1] {
		t.Errorf("FetchMany = %+v %v, want only the first key found", entries, found)
	}
}

// TestRedisBackendCorruptEntry (#1620): an entry Redis holds but no release
// can decode fails its own Fetch with ErrCorruptEntry, and an MGET over it
// says so, so the service can read the rest of the batch key by key.
func TestRedisBackendCorruptEntry(t *testing.T) {
	ctx := context.Background()
	c := testClient(t)
	b := xcom.NewRedisBackend(c)
	good, bad := "xcom:test:dag:corrupt:a:return_value", "xcom:test:dag:corrupt:b:return_value"
	t.Cleanup(func() { _ = b.Delete(ctx, good); _ = b.Delete(ctx, bad) })
	if err := b.Push(ctx, good, xcom.Entry{Value: []byte(`1`), ContentType: "application/json", SizeBytes: 1}, time.Minute); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if err := c.Set(ctx, bad, "not an envelope", time.Minute).Err(); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if _, err := b.Fetch(ctx, bad); !errors.Is(err, xcom.ErrCorruptEntry) {
		t.Errorf("Fetch of the corrupt entry = %v, want ErrCorruptEntry", err)
	}
	if _, _, err := b.FetchMany(ctx, []string{good, bad}); !errors.Is(err, xcom.ErrCorruptEntry) {
		t.Errorf("FetchMany over the corrupt entry = %v, want ErrCorruptEntry", err)
	}
	svc := xcom.NewService(b, nil, 0)
	keys := []xcom.Key{
		{TenantID: "test", DagID: "dag", RunID: "corrupt", TaskID: "a", Name: "return_value"},
		{TenantID: "test", DagID: "dag", RunID: "corrupt", TaskID: "b", Name: "return_value"},
	}
	got, err := svc.FetchMany(ctx, keys)
	if err != nil {
		t.Fatalf("Service.FetchMany: %v", err)
	}
	if !got[0].Found || string(got[0].Entry.Value) != `1` || !got[1].Found || !got[1].Unreadable {
		t.Errorf("Service.FetchMany = %+v, want the good value and the corrupt one unreadable", got)
	}
}

// DeleteMany removes every key, across more than one pipeline chunk, and an
// absent key is not an error (#2360).
func TestRedisBackendDeleteMany(t *testing.T) {
	ctx := context.Background()
	b := xcom.NewRedisBackend(testClient(t))
	keys := make([]string, 0, 1201)
	for i := range 1200 {
		k := fmt.Sprintf("xcom:test:dag:delmany:t%d:return_value", i)
		if err := b.Push(ctx, k, xcom.Entry{Value: []byte(`1`), ContentType: "application/json", SizeBytes: 1}, time.Minute); err != nil {
			t.Fatalf("Push: %v", err)
		}
		keys = append(keys, k)
	}
	keys = append(keys, "xcom:test:dag:delmany:absent:return_value")
	if err := b.DeleteMany(ctx, keys); err != nil {
		t.Fatalf("DeleteMany: %v", err)
	}
	_, found, err := b.FetchMany(ctx, keys)
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	for i, f := range found {
		if f {
			t.Fatalf("%s survived DeleteMany", keys[i])
		}
	}
}

// A 200 KiB push takes about 200 KiB in Redis, and a value pushed by an older
// release in the JSON envelope still reads, alone and in a batch (#2360).
func TestRedisBackendStoresTheRawValue(t *testing.T) {
	ctx := context.Background()
	c := testClient(t)
	b := xcom.NewRedisBackend(c, xcom.WithBinaryEnvelope(true))
	key, oldKey := "xcom:test:dag:run:task:big", "xcom:test:dag:run:task:old"
	t.Cleanup(func() { _ = b.Delete(ctx, key); _ = b.Delete(ctx, oldKey) })

	value := make([]byte, 200<<10)
	for i := range value {
		value[i] = byte(i * 7)
	}
	if err := b.Push(ctx, key, xcom.Entry{Value: value, ContentType: "application/json", SizeBytes: len(value), CreatedAt: time.Now()}, time.Minute); err != nil {
		t.Fatal(err)
	}
	used, err := c.MemoryUsage(ctx, key).Result()
	if err != nil {
		t.Fatal(err)
	}
	// The allocator rounds a 200 KiB string up to its size class (224 KiB on
	// jemalloc); the JSON envelope held 273 KB before that rounding.
	if used > int64(len(value))*5/4 {
		t.Errorf("MEMORY USAGE = %d for a %d byte value, want about the value", used, len(value))
	}

	old := xcom.Entry{Value: []byte(`{"a":1}`), ContentType: "application/json", SizeBytes: 7, CreatedAt: time.Now()}
	raw, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, oldKey, raw, time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	got, err := b.Fetch(ctx, oldKey)
	if err != nil || string(got.Value) != `{"a":1}` {
		t.Fatalf("Fetch of the JSON envelope = %s, %v", got.Value, err)
	}
	entries, found, err := b.FetchMany(ctx, []string{oldKey, key})
	if err != nil || !found[0] || !found[1] || string(entries[0].Value) != `{"a":1}` || len(entries[1].Value) != len(value) {
		t.Fatalf("FetchMany = %v, %v", found, err)
	}
}
