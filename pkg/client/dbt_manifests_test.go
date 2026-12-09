package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDbtManifestRoutes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		switch r.URL.Path + "?" + r.URL.RawQuery {
		case "/api/v2/dags/shop/dbtManifests?version=v3":
			_, _ = io.WriteString(w, `{"dbt_manifests":[{"version":"v3","group":"marts","sha256":"ab","size_bytes":7}],"total_entries":1}`)
		case "/api/v2/dags/shop/dbtManifest?group=marts&version=v3":
			_, _ = io.WriteString(w, "gzip bytes")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	c, err := NewClient(srv.URL+"/", WithRequestEditorFn(bearerAuth("tok")))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	list, err := c.ListDbtManifests(ctx, "shop", "v3")
	if err != nil || len(list) != 1 || list[0] != (DbtManifestInfo{Version: "v3", Group: "marts", SHA256: "ab", SizeBytes: 7}) {
		t.Fatalf("list = %+v %v", list, err)
	}
	body, err := c.GetDbtManifest(ctx, "shop", "v3", "marts")
	if err != nil || string(body) != "gzip bytes" {
		t.Fatalf("body = %q %v", body, err)
	}
	var se *StatusError
	if _, err := c.GetDbtManifest(ctx, "shop", "v9", ""); !errors.As(err, &se) || se.StatusCode != http.StatusNotFound {
		t.Errorf("a version without a manifest: %v, want a 404 StatusError", err)
	}
}
