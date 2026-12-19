package auth

import (
	"context"
	"testing"
	"time"
)

// TestSSOSessionRenewsUnderItsOwnCeiling (#2687): a session that began with
// single sign-on stops renewing at the SSO ceiling, while a password session
// of the same age still renews up to the general one; the mark survives a
// renewal, and the shorter of the two ceilings wins.
func TestSSOSessionRenewsUnderItsOwnCeiling(t *testing.T) {
	t0 := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	now := t0
	a := NewJWTAuthenticator(nil, "secret", time.Hour)
	a.now = func() time.Time { return now }
	a.SetSSOMaxLifetime(8 * time.Hour)
	user := User{ID: "u1", TenantID: "default", Email: "a@example.com"}

	sso, err := a.mintUserToken(&user, 48*time.Hour, t0, true)
	if err != nil {
		t.Fatal(err)
	}
	password, err := a.mintUserToken(&user, 48*time.Hour, t0, false)
	if err != nil {
		t.Fatal(err)
	}
	renew := func(tok string, maxLifetime time.Duration) (string, bool) {
		t.Helper()
		out, ok, rerr := a.RenewUserToken(context.Background(), tok, time.Hour, maxLifetime)
		if rerr != nil {
			t.Fatalf("RenewUserToken: %v", rerr)
		}
		return out, ok
	}

	now = t0.Add(7*time.Hour + 30*time.Minute)
	renewed, ok := renew(sso, 24*time.Hour)
	if !ok {
		t.Fatal("an SSO session within its ceiling must renew")
	}
	if !userClaimsOf(t, a, renewed).SSO {
		t.Fatal("a renewal dropped the SSO mark")
	}
	now = t0.Add(8*time.Hour + time.Minute)
	if _, again := renew(renewed, 24*time.Hour); again {
		t.Error("an SSO session past auth.jwt.sso_max_lifetime_seconds renewed")
	}
	password, ok = renew(password, 24*time.Hour)
	if !ok {
		t.Error("a password session of the same age must still renew under the general ceiling")
	}
	if userClaimsOf(t, a, password).SSO {
		t.Error("a password session gained the SSO mark")
	}
	if _, again := renew(sso, 0); again {
		t.Error("with no general ceiling the SSO ceiling still applies")
	}

	now = t0.Add(3 * time.Hour)
	if _, again := renew(sso, 2*time.Hour); again {
		t.Error("a general ceiling shorter than the SSO one must win")
	}
	a.SetSSOMaxLifetime(0)
	if _, again := renew(sso, 4*time.Hour); !again {
		t.Error("without an SSO ceiling an SSO session renews under the general one")
	}
	now = t0.Add(5 * time.Hour)
	if _, again := renew(sso, 4*time.Hour); again {
		t.Error("without an SSO ceiling the general one must still bound an SSO session")
	}
}

// TestMintSSOUserTokenIsMarked (#2687): the single sign-on mint marks the
// token, the general one does not.
func TestMintSSOUserTokenIsMarked(t *testing.T) {
	a := NewJWTAuthenticator(nil, "secret", time.Hour)
	user := User{ID: "u1", TenantID: "default"}
	sso, err := MintSSOUserToken("secret", time.Hour, user)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := MintUserToken("secret", time.Hour, user)
	if err != nil {
		t.Fatal(err)
	}
	if !userClaimsOf(t, a, sso).SSO || userClaimsOf(t, a, plain).SSO {
		t.Error("only MintSSOUserToken marks the session as single sign-on")
	}
}
