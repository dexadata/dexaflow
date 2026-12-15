package auth

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestRefuseDevSubjectRejectsTheDevToken: once RefuseDevSubject is called (the
// cluster edition), a token for the dev subject with no user row is refused
// on authentication and on renewal instead of trusted from its claims.
func TestRefuseDevSubjectRejectsTheDevToken(t *testing.T) {
	const secret = "minted-secret"
	tok, err := MintUserToken(secret, time.Hour, User{ID: DevTokenSubject, TenantID: "acme", Roles: []string{"admin"}})
	if err != nil {
		t.Fatal(err)
	}
	a := NewJWTAuthenticator(&fakeStore{byIDErr: ErrUserNotFound}, secret, time.Hour)
	a.RefuseDevSubject()
	if _, err := a.Authenticate(context.Background(), tok); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("the dev subject must be refused once RefuseDevSubject is set, got %v", err)
	}
	if _, ok, _ := a.RenewUserToken(context.Background(), tok, time.Hour, 24*time.Hour); ok {
		t.Fatal("renewing a dev-subject token must be refused once RefuseDevSubject is set")
	}
}
