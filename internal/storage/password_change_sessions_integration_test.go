//go:build integration

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
)

// TestPasswordChangeEndsEarlierSessionsIntegration (#2684): a token issued
// before a password change is refused after it, for requests and for renewal,
// while a sign-in with the new password works. Reconciling the bootstrap admin
// with the password it already has, as every restart does, ends nothing.
func TestPasswordChangeEndsEarlierSessionsIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	email := fmt.Sprintf("pw-change-%d@leoflow.local", time.Now().UnixNano())
	const oldPW, newPW = "old-secret-2684", "new-secret-2684"

	if _, err := repo.BootstrapAdmin(ctx, "default", email, oldPW); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	authn := auth.NewJWTAuthenticator(repo, "password-change-test-secret-0123456789", time.Hour)
	login := func(pw string) string {
		t.Helper()
		tok, err := authn.IssueToken(ctx, auth.Credentials{Tenant: "default", Username: email, Password: pw})
		if err != nil {
			t.Fatalf("login: %v", err)
		}
		return tok
	}
	before := login(oldPW)

	// A restart reconciles the admin with the same plaintext: a new bcrypt salt
	// must not count as a password change.
	if _, err := repo.BootstrapAdmin(ctx, "default", email, oldPW); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if _, err := authn.Authenticate(ctx, before); err != nil {
		t.Fatalf("a restart with the same password ended the session: %v", err)
	}

	newHash, err := auth.HashPassword(newPW)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := repo.SetUserPassword(ctx, "default", email, newHash); err != nil || !ok {
		t.Fatalf("change password: ok=%v err=%v", ok, err)
	}
	if _, err := authn.Authenticate(ctx, before); err == nil {
		t.Error("a token issued before the password change still authenticates")
	}
	if _, ok, err := authn.RenewUserToken(ctx, before, time.Hour, 24*time.Hour); ok || err == nil {
		t.Errorf("a token issued before the password change renewed: ok=%v err=%v", ok, err)
	}

	// Writing the same hash again (Lite reconciling its config hash) keeps the
	// cutoff where it is, so a session opened after the change survives it.
	waitForNextSecond()
	after := login(newPW)
	if ok, err := repo.SetUserPassword(ctx, "default", email, newHash); err != nil || !ok {
		t.Fatalf("rewrite the same hash: ok=%v err=%v", ok, err)
	}
	if _, err := authn.Authenticate(ctx, after); err != nil {
		t.Errorf("a session opened after the change was ended by rewriting the same hash: %v", err)
	}

	// A plaintext bootstrap with a new password is a change too.
	waitForNextSecond()
	if _, err := repo.BootstrapAdmin(ctx, "default", email, "third-secret-2684"); err != nil {
		t.Fatalf("bootstrap with a new password: %v", err)
	}
	if _, err := authn.Authenticate(ctx, after); err == nil {
		t.Error("a bootstrap that changed the password left the earlier session valid")
	}
}

// waitForNextSecond sleeps into the next wall-clock second. JWT times have
// whole seconds and a session from the cutoff's own second is refused, so a
// sign-in meant to postdate a cutoff must happen in a later second.
func waitForNextSecond() {
	now := time.Now()
	time.Sleep(now.Truncate(time.Second).Add(time.Second).Sub(now) + 10*time.Millisecond)
}
