package auth

import (
	"fmt"
	"sync"

	"golang.org/x/crypto/bcrypt"
)

// bcryptCost is the bcrypt work factor for password hashing (ADR 0008).
const bcryptCost = 12

// MaxPasswordBytes is the longest password bcrypt hashes: it refuses a longer
// one rather than cutting it.
const MaxPasswordBytes = 72

// HashPassword hashes a plaintext password with bcrypt.
func HashPassword(password string) (string, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(password), bcryptCost)
	if err != nil {
		return "", fmt.Errorf("hashing password: %w", err)
	}
	return string(b), nil
}

// VerifyPassword reports whether password matches the stored bcrypt hash.
func VerifyPassword(hash, password string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

// dummyHash is a bcrypt hash of a random-looking constant, at the same cost as
// every stored hash, computed once on first use.
var dummyHash = sync.OnceValue(func() string {
	h, err := bcrypt.GenerateFromPassword([]byte("dexaflow-timing-equalizer"), bcryptCost)
	if err != nil {
		return ""
	}
	return string(h)
})

// SpendPasswordCheck runs one password comparison that always fails, against a
// hash of the same cost as a real one. A login for an address with no usable
// password calls it, so it takes as long as a wrong password for a real
// account and the time does not tell which addresses exist (#2690).
func SpendPasswordCheck(password string) {
	_ = bcrypt.CompareHashAndPassword([]byte(dummyHash()), []byte(password)) //nolint:errcheck // the check always fails; only its time matters
}
