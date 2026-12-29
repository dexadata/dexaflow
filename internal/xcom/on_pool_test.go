package xcom

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// poolStub is a pgxQuerier that only marks which pool a backend holds.
type poolStub struct{ name string }

func (poolStub) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}
func (poolStub) QueryRow(context.Context, string, ...any) pgx.Row        { return nil }
func (poolStub) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, errStub }
func (poolStub) Begin(context.Context) (pgx.Tx, error)                   { return nil, errStub }

// errStub answers every call a test never makes.
var errStub = errors.New("poolStub: not a database")

// TestOnPoolMovesOnlyThePostgresStore: the agent handlers' XCom moves to the
// agent pool (Redis review R-06) by rebuilding the Postgres store over that
// pool. A fallback keeps its previous store and reads through to it as
// before; a store that keeps its values elsewhere is returned unchanged.
func TestOnPoolMovesOnlyThePostgresStore(t *testing.T) {
	main, agent := poolStub{"main"}, poolStub{"agent"}

	pgb := NewPostgresBackend(main)
	moved, ok := OnPool(pgb, agent).(*PostgresBackend)
	if !ok || moved.db != agent {
		t.Fatalf("OnPool(postgres) = %#v, want a PostgresBackend on the agent pool", moved)
	}
	if pgb.db != main {
		t.Error("OnPool changed the backend it was given")
	}

	previous := newMapBackend()
	fb := NewFallbackBackend(NewPostgresBackend(main), previous)
	got, ok := OnPool(fb, agent).(*indexedFallbackBackend)
	if !ok {
		t.Fatalf("OnPool(fallback) = %T, want an indexed fallback", OnPool(fb, agent))
	}
	if p, _ := got.primary.(*PostgresBackend); p == nil || p.db != agent {
		t.Errorf("fallback primary = %#v, want a PostgresBackend on the agent pool", got.primary)
	}
	if got.previous != previous {
		t.Error("the fallback lost its previous store")
	}

	other := newMapBackend()
	if OnPool(other, agent) != Backend(other) {
		t.Error("a store that is not Postgres was replaced")
	}
}

// TestServiceWithStoresKeepsItsTTL: the agent handlers' service is the
// server's with other stores, so it keeps the TTL values are stored with.
func TestServiceWithStoresKeepsItsTTL(t *testing.T) {
	svc := NewService(newMapBackend(), nil, 42)
	other := newMapBackend()
	moved := svc.WithStores(other, nil)
	if moved.ttl != 42 || moved.backend != Backend(other) {
		t.Errorf("WithStores = ttl %v backend %T, want ttl 42 and the new store", moved.ttl, moved.backend)
	}
	if svc.backend == Backend(other) {
		t.Error("WithStores changed the service it was called on")
	}
}
