package auth

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestRefuseLoginStillMatchesInvalidCredentials (#655): a refusal carrying a
// reason is still ErrInvalidCredentials to every caller, and gives its
// reason back; a bare ErrInvalidCredentials carries none.
func TestRefuseLoginStillMatchesInvalidCredentials(t *testing.T) {
	err := RefuseLogin(LoginUserInactive)
	if !errors.Is(err, ErrInvalidCredentials) {
		t.Fatal("a refusal must match ErrInvalidCredentials")
	}
	if got := LoginRefusalReason(err); got != LoginUserInactive {
		t.Errorf("reason = %q, want %q", got, LoginUserInactive)
	}
	if got := LoginRefusalReason(ErrInvalidCredentials); got != "" {
		t.Errorf("a bare ErrInvalidCredentials has reason %q, want none", got)
	}
	if errors.Is(err, ErrInvalidToken) {
		t.Error("a refused login must not match ErrInvalidToken")
	}
}

// TestIssueTokenNamesTheRefusal (#655): IssueToken says why a password sign-in
// was refused, and passes the store's own reason through.
func TestIssueTokenNamesTheRefusal(t *testing.T) {
	user := &User{ID: "u1", TenantID: "default"}
	cases := map[string]*fakeStore{
		LoginWrongPassword: {user: user, hash: must(HashPassword("right"))},
		LoginNoPassword:    {user: user, hash: ""},
		LoginUnknownUser:   {err: RefuseLogin(LoginUnknownUser)},
	}
	for want, store := range cases {
		a := NewJWTAuthenticator(store, "0123456789abcdef0123456789abcdef", time.Hour)
		_, err := a.IssueToken(context.Background(), Credentials{Tenant: "default", Username: "x", Password: "wrong"})
		if !errors.Is(err, ErrInvalidCredentials) || LoginRefusalReason(err) != want {
			t.Errorf("%s: err = %v (reason %q)", want, err, LoginRefusalReason(err))
		}
	}
}

// TestAuthenticateNamesTheRefusal (#655): a valid token whose user was
// deactivated, or whose session was revoked by a later deactivation, is
// refused as ErrInvalidToken joined with the cause.
func TestAuthenticateNamesTheRefusal(t *testing.T) {
	user := &User{ID: "u1", TenantID: "default", Email: "a@example.com"}
	store := &fakeStore{user: user}
	a := NewJWTAuthenticator(store, "0123456789abcdef0123456789abcdef", time.Hour)
	tok, err := a.sign(user)
	if err != nil {
		t.Fatal(err)
	}
	store.inactive = true
	if _, err = a.Authenticate(context.Background(), tok); !errors.Is(err, ErrInvalidToken) || !errors.Is(err, ErrUserInactive) {
		t.Errorf("inactive user: err = %v, want ErrInvalidToken and ErrUserInactive", err)
	}
	store.inactive = false
	store.byIDUser = &User{ID: "u1", TenantID: "default", SessionsValidAfter: time.Now().Add(time.Hour)}
	if _, err = a.Authenticate(context.Background(), tok); !errors.Is(err, ErrInvalidToken) || !errors.Is(err, ErrSessionRevoked) {
		t.Errorf("revoked session: err = %v, want ErrInvalidToken and ErrSessionRevoked", err)
	}
}

// TestRenewalNamesTheRefusal (#655): a renewal refused because the user was
// deactivated, or the session revoked, says which, as Authenticate does.
func TestRenewalNamesTheRefusal(t *testing.T) {
	user := &User{ID: "u1", TenantID: "default", Email: "a@example.com"}
	store := &fakeStore{user: user}
	a := NewJWTAuthenticator(store, "0123456789abcdef0123456789abcdef", time.Hour)
	tok, err := a.sign(user)
	if err != nil {
		t.Fatal(err)
	}
	store.inactive = true
	if _, _, err = a.RenewUserToken(context.Background(), tok, time.Hour, 24*time.Hour); !errors.Is(err, ErrInvalidToken) || !errors.Is(err, ErrUserInactive) {
		t.Errorf("inactive user: err = %v, want ErrInvalidToken and ErrUserInactive", err)
	}
	store.inactive = false
	store.byIDUser = &User{ID: "u1", TenantID: "default", SessionsValidAfter: time.Now().Add(time.Hour)}
	if _, _, err = a.RenewUserToken(context.Background(), tok, time.Hour, 24*time.Hour); !errors.Is(err, ErrInvalidToken) || !errors.Is(err, ErrSessionRevoked) {
		t.Errorf("revoked session: err = %v, want ErrInvalidToken and ErrSessionRevoked", err)
	}
}
