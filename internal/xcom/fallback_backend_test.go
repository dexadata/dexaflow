package xcom

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// mapBackend is a Backend over a map, with an optional failure on reads.
type mapBackend struct {
	m       map[string]Entry
	failGet error
	pushes  int
}

func newMapBackend(kv ...string) *mapBackend {
	b := &mapBackend{m: map[string]Entry{}}
	for i := 0; i+1 < len(kv); i += 2 {
		b.m[kv[i]] = Entry{Value: []byte(kv[i+1])}
	}
	return b
}

func (b *mapBackend) Push(_ context.Context, key string, e Entry, _ time.Duration) error {
	b.pushes++
	b.m[key] = e
	return nil
}

func (b *mapBackend) Fetch(_ context.Context, key string) (Entry, error) {
	if b.failGet != nil {
		return Entry{}, b.failGet
	}
	e, ok := b.m[key]
	if !ok {
		return Entry{}, ErrNotFound
	}
	return e, nil
}

func (b *mapBackend) Delete(_ context.Context, key string) error {
	delete(b.m, key)
	return nil
}

func (b *mapBackend) List(_ context.Context, pattern string) ([]string, error) {
	prefix := strings.TrimSuffix(pattern, "*")
	var out []string
	for k := range b.m {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out, nil
}

// newFallback builds a FallbackBackend over two map backends, which are not
// IndexedPushers, so the plain type comes back.
func newFallback(t *testing.T, primary, previous Backend) *FallbackBackend {
	t.Helper()
	b, ok := NewFallbackBackend(primary, previous).(*FallbackBackend)
	if !ok {
		t.Fatalf("NewFallbackBackend over %T returned %T, want *FallbackBackend", primary, b)
	}
	return b
}

// indexedMapBackend is a mapBackend that is also an IndexedPusher.
type indexedMapBackend struct {
	*mapBackend
	indexed int
}

func (b *indexedMapBackend) PushIndexed(ctx context.Context, key string, e Entry, ttl time.Duration, record func(context.Context, pgx.Tx) error) error {
	b.indexed++
	if err := b.Push(ctx, key, e, ttl); err != nil {
		return err
	}
	if record == nil {
		return nil
	}
	return record(ctx, nil)
}

// A Postgres primary writes the value and its index row in one transaction
// (#2732); the fallback wrapper keeps that, so Service still takes the
// IndexedPusher path and never writes the value before the index.
func TestFallbackBackendKeepsThePrimarysIndexedPush(t *testing.T) {
	ctx := context.Background()
	pg, rd := &indexedMapBackend{mapBackend: newMapBackend()}, newMapBackend()
	ip, ok := NewFallbackBackend(pg, rd).(IndexedPusher)
	if !ok {
		t.Fatal("the fallback over an IndexedPusher is not one")
	}
	recorded := false
	if err := ip.PushIndexed(ctx, "k", Entry{Value: []byte("v")}, time.Minute, func(context.Context, pgx.Tx) error {
		recorded = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if pg.indexed != 1 || !recorded || rd.pushes != 0 {
		t.Errorf("indexed pushes = %d, recorded = %v, previous pushes = %d; want 1, true, 0", pg.indexed, recorded, rd.pushes)
	}
}

func TestFallbackBackendPushesToThePrimaryOnly(t *testing.T) {
	ctx := context.Background()
	pg, rd := newMapBackend(), newMapBackend()
	b := newFallback(t, pg, rd)
	if err := b.Push(ctx, "k", Entry{Value: []byte("v")}, time.Hour); err != nil {
		t.Fatal(err)
	}
	if pg.pushes != 1 || rd.pushes != 0 {
		t.Fatalf("pushes primary=%d previous=%d, want 1 and 0", pg.pushes, rd.pushes)
	}
}

func TestFallbackBackendReadsThePreviousStoreForMissingKeys(t *testing.T) {
	ctx := context.Background()
	pg := newMapBackend("both", "new", "pg", "p")
	rd := newMapBackend("both", "old", "rd", "r")
	b := newFallback(t, pg, rd)

	for key, want := range map[string]string{"both": "new", "pg": "p", "rd": "r"} {
		e, err := b.Fetch(ctx, key)
		if err != nil || string(e.Value) != want {
			t.Errorf("Fetch(%q) = %q, %v; want %q", key, e.Value, err, want)
		}
	}
	if _, err := b.Fetch(ctx, "none"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Fetch(none) err = %v, want ErrNotFound", err)
	}

	keys := []string{"rd", "both", "none", "pg"}
	entries, found, err := b.FetchMany(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"r", "new", "", "p"}
	for i := range keys {
		if found[i] != (want[i] != "") || string(entries[i].Value) != want[i] {
			t.Errorf("FetchMany[%s] = %q found=%v, want %q", keys[i], entries[i].Value, found[i], want[i])
		}
	}
}

// A previous store that cannot be reached fails the read: reporting the key
// missing would let a downstream task run with no input.
func TestFallbackBackendFailsWhenThePreviousStoreFails(t *testing.T) {
	ctx := context.Background()
	down := errors.New("redis down")
	pg := newMapBackend("pg", "p")
	rd := newMapBackend()
	rd.failGet = down
	b := newFallback(t, pg, rd)

	if e, err := b.Fetch(ctx, "pg"); err != nil || string(e.Value) != "p" {
		t.Errorf("a key the primary holds must not touch the previous store: %q, %v", e.Value, err)
	}
	if _, err := b.Fetch(ctx, "rd"); !errors.Is(err, down) {
		t.Errorf("Fetch err = %v, want the previous store's error", err)
	}
	if _, _, err := b.FetchMany(ctx, []string{"pg", "rd"}); !errors.Is(err, down) {
		t.Errorf("FetchMany err = %v, want the previous store's error", err)
	}
	if _, _, err := b.FetchMany(ctx, []string{"pg"}); err != nil {
		t.Errorf("FetchMany of primary keys only must not read the previous store: %v", err)
	}
}

func TestFallbackBackendDeletesAndListsBoth(t *testing.T) {
	ctx := context.Background()
	pg := newMapBackend("x:1", "a", "x:2", "b")
	rd := newMapBackend("x:2", "b", "x:3", "c", "y:1", "d")
	b := newFallback(t, pg, rd)

	got, err := b.List(ctx, "x:*")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"x:1", "x:2", "x:3"}; !slices.Equal(got, want) {
		t.Errorf("List = %v, want %v", got, want)
	}
	if err := b.DeleteMany(ctx, []string{"x:2", "x:3"}); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, "x:1"); err != nil {
		t.Fatal(err)
	}
	if len(pg.m) != 0 || len(rd.m) != 1 {
		t.Errorf("after deletes primary=%v previous=%v, want only y:1 left", pg.m, rd.m)
	}
}

// batchMapBackend adds the batch read and delete, so the wrapper's use of
// them is exercised.
type batchMapBackend struct {
	*mapBackend
	batchReads, batchDeletes int
}

func (b *batchMapBackend) FetchMany(ctx context.Context, keys []string) (entries []Entry, found []bool, err error) {
	b.batchReads++
	entries, found = make([]Entry, len(keys)), make([]bool, len(keys))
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

func (b *batchMapBackend) DeleteMany(_ context.Context, keys []string) error {
	b.batchDeletes++
	for _, k := range keys {
		delete(b.m, k)
	}
	return nil
}

func TestFallbackBackendUsesTheBatchCallsOfEachStore(t *testing.T) {
	ctx := context.Background()
	pg := &batchMapBackend{mapBackend: newMapBackend("a", "1")}
	rd := &batchMapBackend{mapBackend: newMapBackend("b", "2", "c", "3")}
	b := newFallback(t, pg, rd)
	_, found, err := b.FetchMany(ctx, []string{"a", "b", "c"})
	if err != nil || !found[0] || !found[1] || !found[2] {
		t.Fatalf("FetchMany found=%v err=%v", found, err)
	}
	if pg.batchReads != 1 || rd.batchReads != 1 {
		t.Errorf("batch reads primary=%d previous=%d, want one each", pg.batchReads, rd.batchReads)
	}
	if err := b.DeleteMany(ctx, []string{"a", "b", "c"}); err != nil {
		t.Fatal(err)
	}
	if pg.batchDeletes != 1 || rd.batchDeletes != 1 || len(pg.m)+len(rd.m) != 0 {
		t.Errorf("batch deletes primary=%d previous=%d, left %v %v", pg.batchDeletes, rd.batchDeletes, pg.m, rd.m)
	}
}
