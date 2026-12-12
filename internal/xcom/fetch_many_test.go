package xcom

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// batchingBackend is a fakeBackend that also reads several keys in one call.
type batchingBackend struct {
	*fakeBackend
	batches int
	fetches int
	err     error
}

func (b *batchingBackend) Fetch(ctx context.Context, key string) (Entry, error) {
	b.fetches++
	return b.fakeBackend.Fetch(ctx, key)
}

func (b *batchingBackend) FetchMany(_ context.Context, keys []string) (entries []Entry, found []bool, err error) {
	b.batches++
	if b.err != nil {
		return nil, nil, b.err
	}
	entries = make([]Entry, len(keys))
	found = make([]bool, len(keys))
	for i, k := range keys {
		entries[i], found[i] = b.entries[k]
	}
	return entries, found, nil
}

func manyKeys() []Key {
	a, b, c := testKey(), testKey(), testKey()
	b.TaskID = "transform"
	c.TaskID = "missing"
	return []Key{a, b, c}
}

func checkMany(t *testing.T, got []Result) {
	t.Helper()
	if len(got) != 3 {
		t.Fatalf("got %d results, want 3", len(got))
	}
	if !got[0].Found || string(got[0].Entry.Value) != `1` {
		t.Errorf("result 0 = %+v, want found 1", got[0])
	}
	if !got[1].Found || string(got[1].Entry.Value) != `2` {
		t.Errorf("result 1 = %+v, want found 2", got[1])
	}
	if got[2].Found {
		t.Errorf("result 2 = %+v, want not found", got[2])
	}
}

func seed(b *fakeBackend) {
	keys := manyKeys()
	b.entries[keys[0].String()] = Entry{Value: []byte(`1`)}
	b.entries[keys[1].String()] = Entry{Value: []byte(`2`)}
}

// TestFetchManyUsesOneBackendRead: a backend that can read several keys at
// once (Redis MGET, one Postgres query) is asked once for the whole batch.
func TestFetchManyUsesOneBackendRead(t *testing.T) {
	b := &batchingBackend{fakeBackend: newFakeBackend()}
	seed(b.fakeBackend)
	got, err := newService(b, &fakeIndex{}).FetchMany(context.Background(), manyKeys())
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	checkMany(t, got)
	if b.batches != 1 || b.fetches != 0 {
		t.Errorf("backend reads = %d batches + %d single, want 1 + 0", b.batches, b.fetches)
	}
}

// TestFetchManyFallsBackToFetch: a backend without a batch read is read one
// key at a time with the same results.
func TestFetchManyFallsBackToFetch(t *testing.T) {
	b := newFakeBackend()
	seed(b)
	got, err := newService(b, &fakeIndex{}).FetchMany(context.Background(), manyKeys())
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	checkMany(t, got)
}

func TestFetchManyPropagatesBackendErrors(t *testing.T) {
	b := &batchingBackend{fakeBackend: newFakeBackend(), err: errors.New("redis down")}
	if _, err := newService(b, &fakeIndex{}).FetchMany(context.Background(), manyKeys()); err == nil {
		t.Fatal("FetchMany hid a backend error")
	}
}

// corruptBackend is a batchingBackend whose entry at bad cannot be decoded:
// the batch read fails with ErrCorruptEntry, as RedisBackend's MGET does, and
// so does a single Fetch of bad.
type corruptBackend struct {
	*batchingBackend
	bad string
}

func (b *corruptBackend) Fetch(ctx context.Context, key string) (Entry, error) {
	if key == b.bad {
		b.fetches++
		return Entry{}, fmt.Errorf("%w: bad envelope", ErrCorruptEntry)
	}
	return b.batchingBackend.Fetch(ctx, key)
}

func (b *corruptBackend) FetchMany(ctx context.Context, keys []string) (entries []Entry, found []bool, err error) {
	for _, k := range keys {
		if k == b.bad {
			b.batches++
			return nil, nil, fmt.Errorf("decoding xcom entry: %w", ErrCorruptEntry)
		}
	}
	return b.batchingBackend.FetchMany(ctx, keys)
}

// TestFetchManyIsolatesACorruptEntry (#1620): one entry that cannot be decoded
// used to fail the whole batch, so every value of the pull failed with it. The
// batch now reads key by key after such a failure and marks only that entry
// unreadable, for the caller to read alone and report on its own.
func TestFetchManyIsolatesACorruptEntry(t *testing.T) {
	keys := manyKeys()
	b := &corruptBackend{batchingBackend: &batchingBackend{fakeBackend: newFakeBackend()}, bad: keys[1].String()}
	seed(b.fakeBackend)
	got, err := newService(b, &fakeIndex{}).FetchMany(context.Background(), keys)
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	if !got[0].Found || got[0].Unreadable || string(got[0].Entry.Value) != `1` {
		t.Errorf("result 0 = %+v, want found 1", got[0])
	}
	if !got[1].Found || !got[1].Unreadable || got[1].Entry.Value != nil {
		t.Errorf("result 1 = %+v, want found but unreadable, with no value", got[1])
	}
	if got[2].Found || got[2].Unreadable {
		t.Errorf("result 2 = %+v, want not found", got[2])
	}
	if b.batches != 1 || b.fetches != 3 {
		t.Errorf("batches=%d fetches=%d, want one batch then one read per key", b.batches, b.fetches)
	}
}

// TestFetchManyFailsWholeOnAReadError: any other failure of the batch read (a
// lost connection) still fails the batch, without a retry key by key that
// would multiply the load on a backend that is down.
func TestFetchManyFailsWholeOnAReadError(t *testing.T) {
	boom := errors.New("connection refused")
	b := &batchingBackend{fakeBackend: newFakeBackend(), err: boom}
	seed(b.fakeBackend)
	if _, err := newService(b, &fakeIndex{}).FetchMany(context.Background(), manyKeys()); !errors.Is(err, boom) {
		t.Fatalf("FetchMany error = %v, want %v", err, boom)
	}
	if b.fetches != 0 {
		t.Errorf("fetches = %d after a failed batch, want 0", b.fetches)
	}
}

// TestFetchManyKeyByKeyMarksACorruptEntry: a backend without batch reads gets
// the same answer, the corrupt entry unreadable and the rest served.
func TestFetchManyKeyByKeyMarksACorruptEntry(t *testing.T) {
	keys := manyKeys()
	inner := &corruptBackend{batchingBackend: &batchingBackend{fakeBackend: newFakeBackend()}, bad: keys[0].String()}
	seed(inner.fakeBackend)
	got, err := newService(fetchOnly{inner}, &fakeIndex{}).FetchMany(context.Background(), keys)
	if err != nil {
		t.Fatalf("FetchMany: %v", err)
	}
	if !got[0].Found || !got[0].Unreadable {
		t.Errorf("result 0 = %+v, want found but unreadable", got[0])
	}
	if !got[1].Found || got[1].Unreadable || string(got[1].Entry.Value) != `2` {
		t.Errorf("result 1 = %+v, want found 2", got[1])
	}
}

// fetchOnly hides FetchMany, so the service reads key by key.
type fetchOnly struct{ *corruptBackend }

func (fetchOnly) FetchMany() {}
