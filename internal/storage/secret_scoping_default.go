package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// SecretScopingDefault returns the scoping policy the database recorded as
// its install default at migration 069: enforce for a database that held no
// DAG version then, permissive for one that did. found is false on a
// database without the row (a schema older than 069).
func SecretScopingDefault(ctx context.Context, pg *Postgres) (policy string, found bool, err error) {
	row := pg.Pool.QueryRow(ctx, `SELECT policy FROM secret_scoping_default WHERE singleton`)
	if err := row.Scan(&policy); err != nil {
		var pgErr *pgconn.PgError
		if errors.Is(err, pgx.ErrNoRows) || (errors.As(err, &pgErr) && pgErr.Code == "42P01") {
			return "", false, nil
		}
		return "", false, fmt.Errorf("reading the secret scoping install default: %w", err)
	}
	return policy, true, nil
}
