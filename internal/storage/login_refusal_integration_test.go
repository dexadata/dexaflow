//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
)

// TestFindUserByLoginNamesTheRefusalIntegration (#655): the credential store
// says whether a refused address is unknown or deactivated, while both stay
// ErrInvalidCredentials to the caller.
func TestFindUserByLoginNamesTheRefusalIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	stamp := time.Now().UnixNano()
	actor, err := repo.CreateUser(ctx, "default", fmt.Sprintf("refusal-actor-%d@example.com", stamp), "s3cret-password", []string{"admin"})
	if err != nil {
		t.Fatal(err)
	}
	off, err := repo.CreateUser(ctx, "default", fmt.Sprintf("refusal-off-%d@example.com", stamp), "s3cret-password", []string{"viewer"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.SetUserActive(ctx, "default", actor.ID, off.ID, false); err != nil {
		t.Fatalf("SetUserActive: %v", err)
	}
	for email, want := range map[string]string{
		fmt.Sprintf("refusal-nobody-%d@example.com", stamp): auth.LoginUnknownUser,
		off.Email: auth.LoginUserInactive,
	} {
		_, _, err := repo.FindUserByLogin(ctx, "default", email)
		if !errors.Is(err, auth.ErrInvalidCredentials) || auth.LoginRefusalReason(err) != want {
			t.Errorf("%s: err = %v (reason %q), want %q", email, err, auth.LoginRefusalReason(err), want)
		}
	}
}
