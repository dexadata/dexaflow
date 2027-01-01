package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// The Airflow edit form opens a connection from GET, then PATCHes every field
// back with update_mask naming only the fields the user changed. Before this
// fix the read API omitted the password, so the form opened with a blank
// password field and the PATCH wrote that blank over the stored secret: a user
// who only pasted a new host lost the password without touching it.

func formStore() *fakeConnStore {
	return &fakeConnStore{conns: map[string]domain.Connection{
		"hook": {ConnID: "hook", ConnType: "http", Host: "old.example", Login: "bot", Password: "PW-REAL", Description: "on call"},
		"anon": {ConnID: "anon", ConnType: "http", Host: "h.example"},
	}}
}

func TestConnectionReadMasksAStoredPassword(t *testing.T) {
	srv := connServer(formStore())
	for _, tc := range []struct {
		id   string
		want *string
	}{{"hook", strPtrOrNil(secretMask)}, {"anon", nil}} {
		rec := authGet(srv, http.MethodGet, "/api/v2/connections/"+tc.id, "")
		var raw map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		got, present := raw["password"]
		if !present {
			t.Fatalf("%s: GET has no password key: %s", tc.id, rec.Body.String())
		}
		if tc.want == nil && got != nil || tc.want != nil && got != *tc.want {
			t.Errorf("%s: password = %v, want %v", tc.id, got, tc.want)
		}
	}
	rec := authGet(srv, http.MethodGet, "/api/v2/connections", "")
	var list struct {
		Connections []map[string]any `json:"connections"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	for _, c := range list.Connections {
		masked := c["password"] == secretMask
		if masked != (c["connection_id"] == "hook") {
			t.Errorf("list %v: password = %v", c["connection_id"], c["password"])
		}
	}
}

func TestConnectionEditFormKeepsThePassword(t *testing.T) {
	cases := map[string]struct {
		path, body string
	}{
		// The host keeps its server (a new path), so the stored password may
		// stay; a new server needs it again (ui_connections_reentry_test.go).
		// What the form sent before the fix: the password field opened blank.
		"blank password outside the mask": {
			"/api/v2/connections/hook?update_mask=host",
			`{"connection_id":"hook","conn_type":"http","host":"https://old.example/v1/spaces/x","login":"bot","password":"","description":"on call"}`,
		},
		// What the form sends now that the read API masks the password.
		"masked password outside the mask": {
			"/api/v2/connections/hook?update_mask=host",
			`{"connection_id":"hook","conn_type":"http","host":"https://old.example/v1/spaces/x","login":"bot","password":"***","description":"on call"}`,
		},
		// A blank password on an edit never wipes the stored one, mask or not.
		"blank password without a mask": {
			"/api/v2/connections/hook",
			`{"conn_type":"http","host":"https://old.example/v1/spaces/x","password":""}`,
		},
		"blank password inside the mask": {
			"/api/v2/connections/hook?update_mask=host,password",
			`{"conn_type":"http","host":"https://old.example/v1/spaces/x","password":""}`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := formStore()
			rec := authGet(connServer(store), http.MethodPatch, tc.path, tc.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("patch = %d (%s)", rec.Code, rec.Body.String())
			}
			got := store.conns["hook"]
			if got.Password != "PW-REAL" {
				t.Errorf("the edit wiped the stored password: %q", got.Password)
			}
			if got.Host != "https://old.example/v1/spaces/x" {
				t.Errorf("the host edit did not land: %q", got.Host)
			}
		})
	}
}

func TestConnectionPatchHonorsUpdateMask(t *testing.T) {
	store := formStore()
	rec := authGet(connServer(store), http.MethodPatch, "/api/v2/connections/hook?update_mask=description",
		`{"conn_type":"http","host":"","login":"","description":"paging"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch = %d (%s)", rec.Code, rec.Body.String())
	}
	got := store.conns["hook"]
	if got.Description != "paging" {
		t.Errorf("masked-in description did not land: %q", got.Description)
	}
	if got.Host != "old.example" || got.Login != "bot" {
		t.Errorf("fields outside update_mask were written: %+v", got)
	}

	// conn_type outside the mask keeps the stored type, even when the body omits it.
	rec = authGet(connServer(store), http.MethodPatch, "/api/v2/connections/hook?update_mask=login", `{"login":"ops"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch without conn_type = %d (%s)", rec.Code, rec.Body.String())
	}
	if got := store.conns["hook"]; got.ConnType != "http" || got.Login != "ops" {
		t.Errorf("masked patch without conn_type = %+v", got)
	}
}

// Setting a connection again (`dexaflow connections set`, POST) is the
// deliberate way to replace it, so an explicit empty password still clears.
func TestConnectionSetCanStillClearThePassword(t *testing.T) {
	store := formStore()
	rec := authGet(connServer(store), http.MethodPost, "/api/v2/connections",
		`{"connection_id":"hook","conn_type":"http","host":"old.example","password":""}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("set = %d (%s)", rec.Code, rec.Body.String())
	}
	if got := store.conns["hook"].Password; got != "" {
		t.Errorf("POST with an empty password should clear it, got %q", got)
	}
}
