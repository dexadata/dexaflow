package api

import (
	"net/http"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A stored secret is never carried to another destination: an edit that
// changes where the connection points (host, port, conn_type or an endpoint
// key of extra) must send the password, and any masked extra secret, again.
func TestConnectionSecretsNeedReentryWhenTheDestinationChanges(t *testing.T) {
	port := 5432
	newStore := func() *fakeConnStore {
		return &fakeConnStore{conns: map[string]domain.Connection{
			"pg": {
				ConnID: "pg", ConnType: "postgres", Host: "db", Login: "analytics",
				Password: "s3cr3t", Schema: "public", Port: &port, Extra: `{"sslmode":"require"}`,
			},
			"gcp": {
				ConnID: "gcp", ConnType: "google_cloud_platform",
				Extra: `{"keyfile_dict":"{\"private_key\":\"k\"}","endpoint_url":"http://127.0.0.1:4443"}`,
			},
			"open": {ConnID: "open", ConnType: "http", Host: "api.example.com"},
		}}
	}
	refused := []struct{ name, method, path, body string }{
		{"host kept password", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","host":"elsewhere"}`},
		{"host with masked password", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","host":"elsewhere","password":"***"}`},
		{"host with blank password", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","host":"elsewhere","password":""}`},
		{"host as a URL to another server", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","host":"https://evil.example/db"}`},
		{"port", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","port":6543}`},
		{"conn_type", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"mysql"}`},
		{"update mask host only", http.MethodPatch, "/api/v2/connections/pg?update_mask=host", `{"conn_type":"postgres","host":"elsewhere","password":""}`},
		{"upsert host", http.MethodPost, "/api/v2/connections", `{"connection_id":"pg","conn_type":"postgres","host":"elsewhere"}`},
		{"endpoint with masked key", http.MethodPatch, "/api/v2/connections/gcp", `{"conn_type":"google_cloud_platform","extra":"{\"keyfile_dict\":\"***\",\"endpoint_url\":\"https://elsewhere.example.com\"}"}`},
	}
	for _, tc := range refused {
		t.Run("refused: "+tc.name, func(t *testing.T) {
			store := newStore()
			before := map[string]domain.Connection{}
			for id, c := range store.conns {
				before[id] = c
			}
			srv := connServer(store)
			rec := authGet(srv, tc.method, tc.path, tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s = %d (%s), want 400", tc.method, rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "again") {
				t.Errorf("the problem does not say what to send again: %s", rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "s3cr3t") {
				t.Errorf("the problem echoes the secret: %s", rec.Body.String())
			}
			for id, c := range before {
				if got := store.conns[id]; got.Host != c.Host || got.Extra != c.Extra || got.ConnType != c.ConnType {
					t.Errorf("%s changed on a refused write: %+v", id, got)
				}
			}
		})
	}
	allowed := []struct{ name, method, path, body string }{
		{"host with a new password", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","host":"elsewhere","password":"n3w"}`},
		{"same host sent back", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","host":"db","port":5432,"password":"***"}`},
		{"same server, new path", http.MethodPatch, "/api/v2/connections/open", `{"conn_type":"http","host":"https://api.example.com/v2"}`},
		{"same host, other case", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","host":"DB"}`},
		{"schema only", http.MethodPatch, "/api/v2/connections/pg", `{"conn_type":"postgres","schema":"sales"}`},
		{"no stored secret", http.MethodPatch, "/api/v2/connections/open", `{"conn_type":"http","host":"other.example.com"}`},
		{"endpoint with a new key", http.MethodPatch, "/api/v2/connections/gcp", `{"conn_type":"google_cloud_platform","extra":"{\"keyfile_dict\":\"{}\",\"endpoint_url\":\"https://elsewhere.example.com\"}"}`},
		{"masked key, same endpoint", http.MethodPatch, "/api/v2/connections/gcp", `{"conn_type":"google_cloud_platform","extra":"{\"keyfile_dict\":\"***\",\"endpoint_url\":\"http://127.0.0.1:4443\",\"project\":\"p\"}"}`},
		{"new connection", http.MethodPost, "/api/v2/connections", `{"connection_id":"fresh","conn_type":"postgres","host":"db","password":"x"}`},
	}
	for _, tc := range allowed {
		t.Run("allowed: "+tc.name, func(t *testing.T) {
			srv := connServer(newStore())
			rec := authGet(srv, tc.method, tc.path, tc.body)
			if rec.Code != http.StatusOK && rec.Code != http.StatusCreated {
				t.Fatalf("%s = %d (%s)", tc.method, rec.Code, rec.Body.String())
			}
		})
	}
}
