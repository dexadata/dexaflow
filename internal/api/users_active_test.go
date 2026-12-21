package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// fakeActivatorStore is a UserStore that can also change accounts, and
// records each call.
type fakeActivatorStore struct {
	fakeUserStore
	calls []activeCall
	err   error
}

type activeCall struct {
	tenant, actor, user string
	active              bool
	change              domain.UserChange
}

func (f *fakeActivatorStore) UpdateUser(_ context.Context, tenant, actorUserID, userID string, change domain.UserChange) (domain.User, error) {
	call := activeCall{tenant: tenant, actor: actorUserID, user: userID, change: change}
	active := true
	if change.IsActive != nil {
		active = *change.IsActive
		call.active = active
	}
	f.calls = append(f.calls, call)
	if f.err != nil {
		return domain.User{}, f.err
	}
	roles := []string{"viewer"}
	if change.Roles != nil {
		roles = *change.Roles
	}
	return domain.User{ID: userID, Email: "bob@example.com", Roles: roles, IsActive: active}, nil
}

func TestPatchUserDeactivatesInTheCallersTenant(t *testing.T) {
	store := &fakeActivatorStore{}
	rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/u-2", `{"is_active":false}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("deactivate = %d (%s)", rec.Code, rec.Body.String())
	}
	if len(store.calls) != 1 {
		t.Fatalf("store calls = %+v, want one", store.calls)
	}
	got := store.calls[0]
	if got.tenant != "default" || got.actor != "admin-1" || got.user != "u-2" || got.change.IsActive == nil || *got.change.IsActive ||
		got.change.Roles != nil || got.change.Password != nil {
		t.Errorf("store call = %+v", got)
	}
	if !strings.Contains(rec.Body.String(), `"is_active":false`) {
		t.Errorf("response does not show the account inactive: %s", rec.Body.String())
	}
}

func TestPatchUserReactivates(t *testing.T) {
	store := &fakeActivatorStore{}
	rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/u-2", `{"is_active":true}`)

	if rec.Code != http.StatusOK || len(store.calls) != 1 || !store.calls[0].active {
		t.Fatalf("reactivate = %d, calls %+v (%s)", rec.Code, store.calls, rec.Body.String())
	}
}

func TestPatchUserRefusesToDeactivateTheCaller(t *testing.T) {
	store := &fakeActivatorStore{}
	rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/admin-1", `{"is_active":false}`)

	if rec.Code != http.StatusConflict {
		t.Errorf("self deactivation = %d, want 409 (%s)", rec.Code, rec.Body.String())
	}
	if len(store.calls) != 0 {
		t.Errorf("the store was called: %+v", store.calls)
	}
}

func TestPatchUserRefusesOtherFieldsAndEmptyBodies(t *testing.T) {
	for name, body := range map[string]string{
		"unknown field":   `{"is_active":true,"email":"x@example.com"}`,
		"short password":  `{"password":"short"}`,
		"long password":   `{"password":"` + strings.Repeat("p", auth.MaxPasswordBytes+1) + `"}`,
		"empty role":      `{"roles":["viewer",""]}`,
		"roles not list":  `{"roles":"admin"}`,
		"nothing to do":   `{}`,
		"not a boolean":   `{"is_active":"false"}`,
		"two objects":     `{"is_active":true}{"is_active":false}`,
		"not json at all": `deactivate`,
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeActivatorStore{}
			rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/u-2", body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("PATCH %s = %d, want 400 (%s)", body, rec.Code, rec.Body.String())
			}
			if len(store.calls) != 0 {
				t.Errorf("the store was called: %+v", store.calls)
			}
		})
	}
}

func TestPatchUserUnknownUserIsNotFound(t *testing.T) {
	store := &fakeActivatorStore{err: domain.Safef(domain.ErrNotFound, "user %q not found", "u-9")}
	rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/u-9", `{"is_active":false}`)

	if rec.Code != http.StatusNotFound {
		t.Errorf("unknown user = %d, want 404 (%s)", rec.Code, rec.Body.String())
	}
}

func TestPatchUserNeedsWriteUser(t *testing.T) {
	store := &fakeActivatorStore{}
	viewer := &auth.User{ID: "v-1", TenantID: "default", Roles: []string{"viewer"}, Permissions: []auth.Permission{{Action: "read", Resource: "user"}}}
	rec := authGet(userServer(store, viewer), http.MethodPatch, "/api/v2/users/u-2", `{"is_active":false}`)

	if rec.Code != http.StatusForbidden {
		t.Errorf("viewer PATCH = %d, want 403 (%s)", rec.Code, rec.Body.String())
	}
	if len(store.calls) != 0 {
		t.Errorf("the store was called: %+v", store.calls)
	}
}

func TestPatchUserIsNotMountedWithoutAnUpdater(t *testing.T) {
	rec := authGet(userServer(&fakeUserStore{}, adminUser()), http.MethodPatch, "/api/v2/users/u-2", `{"is_active":false}`)

	if rec.Code == http.StatusOK {
		t.Errorf("PATCH answered 200 with a store that cannot deactivate (%s)", rec.Body.String())
	}
}

func TestPatchUserSetsRolesAndPassword(t *testing.T) {
	store := &fakeActivatorStore{}
	rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/u-2",
		`{"roles":["editor","operator"],"password":"a-new-password"}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH = %d (%s)", rec.Code, rec.Body.String())
	}
	if len(store.calls) != 1 {
		t.Fatalf("store calls = %+v", store.calls)
	}
	ch := store.calls[0].change
	if ch.IsActive != nil || ch.Roles == nil || strings.Join(*ch.Roles, ",") != "editor,operator" ||
		ch.Password == nil || *ch.Password != "a-new-password" {
		t.Errorf("change = %+v", ch)
	}
	if strings.Contains(rec.Body.String(), "a-new-password") {
		t.Errorf("the answer echoes the password: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"roles":["editor","operator"]`) {
		t.Errorf("the answer does not show the new roles: %s", rec.Body.String())
	}
}

func TestPatchUserEmptyRolesRemovesEveryRole(t *testing.T) {
	store := &fakeActivatorStore{}
	rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/u-2", `{"roles":[]}`)

	if rec.Code != http.StatusOK || len(store.calls) != 1 {
		t.Fatalf("PATCH = %d, calls %+v (%s)", rec.Code, store.calls, rec.Body.String())
	}
	if r := store.calls[0].change.Roles; r == nil || len(*r) != 0 {
		t.Errorf("roles = %v, want an empty set", r)
	}
}

func TestPatchUserMapsStoreRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want int
	}{
		"unknown role":   {domain.Safef(domain.ErrValidation, "unknown role %q", "boss"), http.StatusBadRequest},
		"last admin":     {domain.Safef(domain.ErrConflict, "the tenant would have no active admin left"), http.StatusConflict},
		"sso user roles": {domain.Safef(domain.ErrConflict, "user signs in through single sign-on"), http.StatusConflict},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeActivatorStore{err: tc.err}
			rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/u-2", `{"roles":["boss"]}`)
			if rec.Code != tc.want {
				t.Errorf("PATCH = %d, want %d (%s)", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}

func TestPatchUserLetsTheCallerChangeTheirOwnRolesAndPassword(t *testing.T) {
	store := &fakeActivatorStore{}
	rec := authGet(userServer(store, adminUser()), http.MethodPatch, "/api/v2/users/admin-1", `{"password":"a-new-password"}`)

	if rec.Code != http.StatusOK || len(store.calls) != 1 {
		t.Errorf("own password = %d, calls %+v (%s)", rec.Code, store.calls, rec.Body.String())
	}
}
