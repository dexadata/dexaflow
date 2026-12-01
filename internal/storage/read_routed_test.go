package storage

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// Only a replica that cannot be reached sends a read to the primary; a query
// that failed on the replica fails as it would on the primary (#2331).
func TestReplicaUnreachable(t *testing.T) {
	if !replicaUnreachable(fmt.Errorf("listing: %w", &pgconn.ConnectError{})) {
		t.Error("a connect error must fall back to the primary")
	}
	if replicaUnreachable(&pgconn.PgError{Code: "42P01"}) {
		t.Error("a query error must not fall back to the primary")
	}
	if replicaUnreachable(errors.New("boom")) {
		t.Error("an unknown error must not fall back to the primary")
	}
}
