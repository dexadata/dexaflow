package aggcache

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// keyPrefix namespaces the cache's Redis keys; the version changes with the
// encoding of any value, so replicas of two releases never read each other's.
const keyPrefix = "dexaflow:agg:v1:"

// RedisStore keeps values in Redis with a TTL, shared by every API replica.
type RedisStore struct {
	client redis.UniversalClient
}

// NewRedisStore builds a Store over client.
func NewRedisStore(client redis.UniversalClient) *RedisStore {
	return &RedisStore{client: client}
}

// Get returns the value at key.
func (s *RedisStore) Get(ctx context.Context, key string) (val []byte, ok bool, err error) {
	v, err := s.client.Get(ctx, keyPrefix+key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return v, true, nil
}

// Set stores val at key for ttl.
func (s *RedisStore) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	return s.client.Set(ctx, keyPrefix+key, val, ttl).Err()
}

// memoryMaxEntries bounds a MemoryStore; past it, expired entries are swept
// and, if none was, the store is emptied.
const memoryMaxEntries = 4096

// memoryMaxBytes bounds the values a MemoryStore holds: a grid body can be
// megabytes (#2737), so the entry bound alone could keep gigabytes.
const memoryMaxBytes = 64 << 20

// memorySweepEvery is how often a Set sweeps expired entries at the latest,
// so keys that turn over (each new run shifts a grid's run set) do not stay
// in memory until a bound is reached.
const memorySweepEvery = 10 * time.Second

// MemoryStore keeps values in process memory, for a server without Redis
// (Lite), where one process serves every request.
type MemoryStore struct {
	mu        sync.Mutex
	entries   map[string]memoryEntry
	bytes     int
	lastSweep time.Time
	now       func() time.Time
}

type memoryEntry struct {
	val     []byte
	expires time.Time
}

// NewMemoryStore builds an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{entries: map[string]memoryEntry{}, now: time.Now}
}

// Get returns the value at key while it has not expired.
func (s *MemoryStore) Get(_ context.Context, key string) (val []byte, ok bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[key]
	if !ok || !s.now().Before(e.expires) {
		return nil, false, nil
	}
	return e.val, true, nil
}

// Set stores val at key for ttl.
func (s *MemoryStore) Set(_ context.Context, key string, val []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if old, ok := s.entries[key]; ok {
		s.bytes -= len(old.val)
		delete(s.entries, key)
	}
	full := len(s.entries) >= memoryMaxEntries || s.bytes+len(val) > memoryMaxBytes
	if full || now.Sub(s.lastSweep) >= memorySweepEvery {
		s.lastSweep = now
		for k, e := range s.entries {
			if !now.Before(e.expires) {
				s.bytes -= len(e.val)
				delete(s.entries, k)
			}
		}
		if len(s.entries) >= memoryMaxEntries || s.bytes+len(val) > memoryMaxBytes {
			clear(s.entries)
			s.bytes = 0
		}
	}
	if len(val) > memoryMaxBytes {
		return nil // never kept: the next read loads it again
	}
	s.entries[key] = memoryEntry{val: val, expires: now.Add(ttl)}
	s.bytes += len(val)
	return nil
}
