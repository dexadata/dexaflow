package aggcache

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestMemoryStoreSweepsExpiredKeysOverTime pins #2737: keys that turn over
// are dropped once they expire, not only when the entry bound is reached.
func TestMemoryStoreSweepsExpiredKeysOverTime(t *testing.T) {
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	ctx := context.Background()
	for i := range 100 {
		if err := s.Set(ctx, fmt.Sprintf("old%d", i), []byte("v"), time.Second); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(memorySweepEvery)
	if err := s.Set(ctx, "new", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if n := len(s.entries); n != 1 {
		t.Errorf("%d entries after the sweep, want only the new one", n)
	}
	if s.bytes != 1 {
		t.Errorf("bytes = %d, want 1", s.bytes)
	}
}

// TestMemoryStoreStaysUnderItsByteBound pins that large values cannot pile up
// past memoryMaxBytes, and that replacing a key does not count it twice.
func TestMemoryStoreStaysUnderItsByteBound(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	big := make([]byte, 4<<20)
	for i := range 40 {
		if err := s.Set(ctx, fmt.Sprintf("k%d", i), big, time.Hour); err != nil {
			t.Fatal(err)
		}
		if s.bytes > memoryMaxBytes {
			t.Fatalf("after %d sets the store holds %d bytes, over %d", i+1, s.bytes, memoryMaxBytes)
		}
	}
	s = NewMemoryStore()
	for range 3 {
		if err := s.Set(ctx, "same", big, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	if s.bytes != len(big) {
		t.Errorf("bytes = %d after replacing one key, want %d", s.bytes, len(big))
	}
	if err := s.Set(ctx, "huge", make([]byte, memoryMaxBytes+1), time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Get(ctx, "huge"); ok {
		t.Error("a value over the byte bound must not be kept")
	}
}
