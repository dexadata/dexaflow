//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// TestLinkOIDCIdentityByEmailIntegration pins the link of an SSO identity to an
// account an operator pre-created (#1166): the identity is bound, the local
// password removed, the roles held before the link reported, and the account
// then resolves by the identity alone.
func TestLinkOIDCIdentityByEmailIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	stamp := time.Now().UnixNano()
	email := fmt.Sprintf("link-%d@example.com", stamp)
	subject := fmt.Sprintf("sub-link-%d", stamp)
	created, err := repo.CreateUser(ctx, "default", email, "s3cret-password", []string{"viewer"})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// The IdP sends the address in another case: the link still finds it.
	got, err := repo.LinkOIDCIdentityByEmail(ctx, "default", strings.ToUpper(email), "https://idp.example", subject)
	if err != nil {
		t.Fatalf("LinkOIDCIdentityByEmail: %v", err)
	}
	if got.User.ID != created.ID || got.User.TenantID != "default" || got.User.Email != email {
		t.Errorf("linked user = %+v, want id %s in default with %s", got.User, created.ID, email)
	}
	if !got.PasswordCleared {
		t.Error("PasswordCleared = false for an account that had a password")
	}
	if len(got.User.Roles) != 1 || got.User.Roles[0] != "viewer" {
		t.Errorf("roles before the link = %v, want [viewer]", got.User.Roles)
	}

	found, active, err := repo.FindUserByOIDCSubject(ctx, "https://idp.example", subject)
	if err != nil || !active || found.ID != created.ID {
		t.Fatalf("FindUserByOIDCSubject after link = %+v, %v, %v; want the linked account, active", found, active, err)
	}
	has, err := repo.LocalPasswordUserExists(ctx, "default", email)
	if err != nil {
		t.Fatal(err)
	}
	if has {
		t.Error("the local password still works after the link")
	}

	// A second link of the same account, by any identity, is refused.
	if _, err := repo.LinkOIDCIdentityByEmail(ctx, "default", email, "https://idp.example", subject+"-other"); !errors.Is(err, auth.ErrLinkAlreadyLinked) {
		t.Errorf("relink err = %v, want ErrLinkAlreadyLinked", err)
	}
}

// TestLinkOIDCIdentityByEmailRefusalsIntegration pins every case the rows
// themselves rule out, and that a refusal writes nothing.
func TestLinkOIDCIdentityByEmailRefusalsIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	stamp := time.Now().UnixNano()
	addr := func(tag string) string { return fmt.Sprintf("link-%s-%d@example.com", tag, stamp) }
	mustCreate := func(email string, roles ...string) domain.User {
		t.Helper()
		u, err := repo.CreateUser(ctx, "default", email, "s3cret-password", roles)
		if err != nil {
			t.Fatalf("CreateUser %s: %v", email, err)
		}
		return u
	}

	mustCreate(addr("amb"))
	mustCreate(strings.ToUpper(addr("amb")))
	actor := mustCreate(addr("actor"), "admin")
	inactive := mustCreate(addr("off"), "viewer")
	if _, err := repo.SetUserActive(ctx, "default", actor.ID, inactive.ID, false); err != nil {
		t.Fatalf("SetUserActive: %v", err)
	}
	mustCreate(addr("admin"), "admin")
	taken := fmt.Sprintf("sub-taken-%d", stamp)
	if _, err := repo.CreateOIDCUser(ctx, "default", addr("sso"), "https://idp.example", taken, []string{"viewer"}); err != nil {
		t.Fatalf("CreateOIDCUser: %v", err)
	}
	mustCreate(addr("free"), "viewer")
	other := secondTenant(t, ctx, repo)

	for _, tc := range []struct {
		name, tenant, email, subject string
		want                         error
	}{
		{"no account holds the address", "default", addr("absent"), fmt.Sprintf("s1-%d", stamp), auth.ErrUserNotFound},
		{"two spellings of the address", "default", addr("amb"), fmt.Sprintf("s2-%d", stamp), auth.ErrLinkAmbiguous},
		{"an inactive account", "default", addr("off"), fmt.Sprintf("s3-%d", stamp), auth.ErrLinkInactive},
		{"an account with an OIDC identity", "default", addr("sso"), fmt.Sprintf("s4-%d", stamp), auth.ErrLinkAlreadyLinked},
		{"an administrator", "default", addr("admin"), fmt.Sprintf("s5-%d", stamp), auth.ErrLinkPrivileged},
		{"another tenant's account", other, addr("free"), fmt.Sprintf("s6-%d", stamp), auth.ErrUserNotFound},
		{"a subject bound to another account", "default", addr("free"), taken, domain.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := repo.LinkOIDCIdentityByEmail(ctx, tc.tenant, tc.email, "https://idp.example", tc.subject)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if tc.subject == taken {
				return
			}
			if _, _, ferr := repo.FindUserByOIDCSubject(ctx, "https://idp.example", tc.subject); !errors.Is(ferr, auth.ErrUserNotFound) {
				t.Errorf("a refused link bound the subject (lookup err = %v)", ferr)
			}
		})
	}

	// The refused conflict left the free account untouched: password intact,
	// still linkable.
	has, err := repo.LocalPasswordUserExists(ctx, "default", addr("free"))
	if err != nil || !has {
		t.Errorf("free account lost its password after a refused link (has=%v, err=%v)", has, err)
	}
}
