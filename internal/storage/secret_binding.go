package storage

import (
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/secrets"
)

// The columns a secret is bound to (#2808), as in encryptedColumns.
const (
	colPassword = "password"
	colExtra    = "extra"
	colValue    = "value"
)

// connAt is where a connection secret is stored: column of connection connID
// in tenant tid.
func connAt(tid pgtype.UUID, connID, column string) secrets.Binding {
	return secrets.Binding{Table: "connections", Column: column, Tenant: uuidToString(tid), Key: connID}
}

// varAt is where the value of variable key in tenant tid is stored.
func varAt(tid pgtype.UUID, key string) secrets.Binding {
	return secrets.Binding{Table: "variables", Column: colValue, Tenant: uuidToString(tid), Key: key}
}

// ciphertextFormat is the format writes produce: v2 unless
// WithCiphertextFormat chose v1.
func (r *Repository) ciphertextFormat() secrets.Format {
	if r.format == secrets.FormatV1 {
		return secrets.FormatV1
	}
	return secrets.FormatV2
}

// seal encrypts plain for b in the configured format.
func (r *Repository) seal(plain string, b secrets.Binding) (string, error) {
	return secrets.Seal(r.cipher, r.ciphertextFormat(), plain, b)
}
