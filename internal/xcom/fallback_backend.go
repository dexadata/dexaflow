package xcom

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// FallbackBackend serves an install moving its XCom from one store to another
// (ADR 0117: from Redis to Postgres). Pushes go to the primary only. Reads go
// to the primary first and, for a key it does not hold, to the previous
// store, so a value pushed before the move is still read until its TTL ends.
// Deletes and lists reach both stores.
//
// A failure of the previous store fails the read rather than returning not
// found: a task that read "no value" would run on with a wrong input, while a
// failed read is retried.
//
// The previous store stays on the path of deletes: a run delete or a task
// clear that could not reach it would leave its old value readable.
type FallbackBackend struct {
	primary  Backend
	previous Backend
}

var (
	_ BatchBackend = (*FallbackBackend)(nil)
	_ batchDeleter = (*FallbackBackend)(nil)
)

// NewFallbackBackend returns a backend that writes to primary and reads from
// primary, then previous. When primary stores a value and its index row in one
// transaction (IndexedPusher, the Postgres backend), so does the returned
// backend: wrapping it must not split that write in two.
func NewFallbackBackend(primary, previous Backend) Backend {
	b := &FallbackBackend{primary: primary, previous: previous}
	if ip, ok := primary.(IndexedPusher); ok {
		return &indexedFallbackBackend{FallbackBackend: b, indexed: ip}
	}
	return b
}

// indexedFallbackBackend is a FallbackBackend whose primary is an
// IndexedPusher; it forwards PushIndexed to it.
type indexedFallbackBackend struct {
	*FallbackBackend
	indexed IndexedPusher
}

var _ IndexedPusher = (*indexedFallbackBackend)(nil)

// PushIndexed stores the entry and its index row in the primary store, in
// one transaction.
func (b *indexedFallbackBackend) PushIndexed(ctx context.Context, key string, entry Entry, ttl time.Duration, record func(ctx context.Context, tx pgx.Tx) error) error {
	return b.indexed.PushIndexed(ctx, key, entry, ttl, record)
}

// Push stores the entry in the primary store only.
func (b *FallbackBackend) Push(ctx context.Context, key string, entry Entry, ttl time.Duration) error {
	return b.primary.Push(ctx, key, entry, ttl)
}

// Fetch reads the primary store and, when it does not hold the key, the
// previous one.
func (b *FallbackBackend) Fetch(ctx context.Context, key string) (Entry, error) {
	e, err := b.primary.Fetch(ctx, key)
	if !errors.Is(err, ErrNotFound) {
		return e, err
	}
	return b.previous.Fetch(ctx, key)
}

// FetchMany reads every key from the primary store, then the keys it did not
// hold from the previous one.
func (b *FallbackBackend) FetchMany(ctx context.Context, keys []string) (entries []Entry, found []bool, err error) {
	entries, found, err = fetchMany(ctx, b.primary, keys)
	if err != nil {
		return nil, nil, err
	}
	var missing []string
	var at []int
	for i, ok := range found {
		if !ok {
			missing = append(missing, keys[i])
			at = append(at, i)
		}
	}
	if len(missing) == 0 {
		return entries, found, nil
	}
	prevEntries, prevFound, err := fetchMany(ctx, b.previous, missing)
	if err != nil {
		return nil, nil, err
	}
	for j, i := range at {
		entries[i], found[i] = prevEntries[j], prevFound[j]
	}
	return entries, found, nil
}

// Delete removes the key from both stores.
func (b *FallbackBackend) Delete(ctx context.Context, key string) error {
	return errors.Join(b.primary.Delete(ctx, key), b.previous.Delete(ctx, key))
}

// DeleteMany removes the keys from both stores, in one call per store when
// the store deletes in batches.
func (b *FallbackBackend) DeleteMany(ctx context.Context, keys []string) error {
	return errors.Join(deleteMany(ctx, b.primary, keys), deleteMany(ctx, b.previous, keys))
}

// List returns the keys matching pattern in either store, each once.
func (b *FallbackBackend) List(ctx context.Context, pattern string) ([]string, error) {
	keys, err := b.primary.List(ctx, pattern)
	if err != nil {
		return nil, err
	}
	prev, err := b.previous.List(ctx, pattern)
	if err != nil {
		return nil, err
	}
	keys = append(keys, prev...)
	slices.Sort(keys)
	return slices.Compact(keys), nil
}

// batchDeleter is the optional batch delete of a backend (#2360).
type batchDeleter interface {
	DeleteMany(ctx context.Context, keys []string) error
}

func deleteMany(ctx context.Context, b Backend, keys []string) error {
	if bd, ok := b.(batchDeleter); ok {
		return bd.DeleteMany(ctx, keys)
	}
	var errs []error
	for _, k := range keys {
		errs = append(errs, b.Delete(ctx, k))
	}
	return errors.Join(errs...)
}

func fetchMany(ctx context.Context, b Backend, keys []string) (entries []Entry, found []bool, err error) {
	if bb, ok := b.(BatchBackend); ok {
		return bb.FetchMany(ctx, keys)
	}
	entries = make([]Entry, len(keys))
	found = make([]bool, len(keys))
	for i, k := range keys {
		e, ferr := b.Fetch(ctx, k)
		if errors.Is(ferr, ErrNotFound) {
			continue
		}
		if ferr != nil {
			return nil, nil, ferr
		}
		entries[i], found[i] = e, true
	}
	return entries, found, nil
}
