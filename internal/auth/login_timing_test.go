package auth

import (
	"context"
	"errors"
	"testing"
	"time"
)

// refusingStore refuses every login the way the user store does for an
// unknown or inactive address, or returns hash for a known one.
type refusingStore struct {
	hash  string
	known bool
}

func (s refusingStore) FindUserByLogin(context.Context, string, string) (found *User, passwordHash string, err error) {
	if !s.known {
		return nil, "", ErrInvalidCredentials
	}
	return &User{ID: "u1", TenantID: "acme"}, s.hash, nil
}

func (refusingStore) FindUserByID(context.Context, string) (found *User, active bool, err error) {
	return nil, false, ErrUserNotFound
}

// TestRefusedLoginSpendsAPasswordCheck (#2690): a login for an address that
// does not exist, or that has no password, takes as long as checking a
// password, so the answer time does not tell which addresses exist.
func TestRefusedLoginSpendsAPasswordCheck(t *testing.T) {
	stored, err := HashPassword("right")
	if err != nil {
		t.Fatal(err)
	}
	dummyHash() // computed once, outside the timings
	timed := func(s refusingStore) time.Duration {
		a := NewJWTAuthenticator(s, "secret-0123456789abcdef0123456789ab", time.Hour)
		start := time.Now()
		_, err := a.IssueToken(context.Background(), Credentials{Tenant: "acme", Username: "x@example.com", Password: "wrong"})
		if !errors.Is(err, ErrInvalidCredentials) {
			t.Fatalf("login = %v, want ErrInvalidCredentials", err)
		}
		return time.Since(start)
	}
	wrongPassword := timed(refusingStore{known: true, hash: stored})
	for name, s := range map[string]refusingStore{"unknown address": {}, "no password": {known: true}} {
		if d := timed(s); d < wrongPassword/4 {
			t.Errorf("%s answered in %v, a wrong password in %v: it must spend a password check", name, d, wrongPassword)
		}
	}
}

// TestSpendPasswordCheckUsesTheStoredCost: the dummy hash has the cost of a
// stored one, so it costs the same to check.
func TestSpendPasswordCheckUsesTheStoredCost(t *testing.T) {
	h := dummyHash()
	if len(h) < 7 || h[4:6] != "12" {
		t.Errorf("dummy hash %q, want bcrypt cost 12", h)
	}
	if VerifyPassword(h, "") || VerifyPassword(h, "wrong") {
		t.Error("the dummy hash verified a password")
	}
}
