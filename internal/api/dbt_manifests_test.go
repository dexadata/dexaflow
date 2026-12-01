package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

type storedManifest struct {
	info domain.DbtManifestInfo
	gz   []byte
}

// fakeDbtManifests keeps manifests by version and group; version "" reads
// current.
type fakeDbtManifests struct {
	current string
	byKey   map[string]storedManifest
}

func (f *fakeDbtManifests) key(version, group string) string { return version + "|" + group }

func (f *fakeDbtManifests) PutDbtManifest(_ context.Context, _, _, version, group string, info domain.DbtManifestInfo, gz []byte) error {
	if version == "missing" {
		return domain.ErrNotFound
	}
	if f.byKey == nil {
		f.byKey = map[string]storedManifest{}
	}
	f.byKey[f.key(version, group)] = storedManifest{info, gz}
	return nil
}

func (f *fakeDbtManifests) ListDbtManifests(_ context.Context, _, _, version string) ([]domain.DbtManifestInfo, error) {
	if version == "" {
		version = f.current
	}
	var out []domain.DbtManifestInfo
	for k, m := range f.byKey {
		if strings.HasPrefix(k, version+"|") {
			out = append(out, m.info)
		}
	}
	return out, nil
}

func (f *fakeDbtManifests) DbtManifestBody(_ context.Context, _, _, version, group string) ([]byte, error) {
	m, ok := f.byKey[f.key(version, group)]
	if !ok {
		return nil, domain.ErrNotFound
	}
	return m.gz, nil
}

func dbtManifestRouter(store DbtManifestStore) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.PUT("/api/v2/dags/:dag_id/versions/:version/dbtManifest", putDbtManifestHandler(store))
	r.GET("/api/v2/dags/:dag_id/dbtManifests", listDbtManifestsHandler(store))
	r.GET("/api/v2/dags/:dag_id/dbtManifest", getDbtManifestHandler(store))
	return r
}

func gzipped(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func serveDbt(r http.Handler, method, path string, body []byte, gz bool) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, bytes.NewReader(body))
	if gz {
		req.Header.Set("Content-Encoding", "gzip")
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

// A manifest pushed plain or gzip-compressed is stored compressed and served
// back as stored, and the only one of a version is served without a group
// (#570).
func TestDbtManifestRoundTrip(t *testing.T) {
	store := &fakeDbtManifests{current: "v1"}
	r := dbtManifestRouter(store)
	manifest := []byte(`{"nodes":{}}`)
	if w := serveDbt(r, http.MethodPut, "/api/v2/dags/shop/versions/v1/dbtManifest?group=staging", gzipped(t, manifest), true); w.Code != http.StatusOK {
		t.Fatalf("put gzip: %d %s", w.Code, w.Body)
	}
	w := serveDbt(r, http.MethodGet, "/api/v2/dags/shop/dbtManifest", nil, false)
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/gzip" {
		t.Fatalf("get: %d %q %s", w.Code, w.Header().Get("Content-Type"), w.Body)
	}
	zr, err := gzip.NewReader(w.Body)
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if _, err := got.ReadFrom(zr); err != nil {
		t.Fatal(err)
	}
	if got.String() != string(manifest) {
		t.Errorf("served %q, want %q", got.String(), manifest)
	}
	if w.Header().Get("X-Dag-Version") != "v1" || len(w.Header().Get("X-Dbt-Manifest-Sha256")) != 64 {
		t.Errorf("headers = %v", w.Header())
	}

	if w := serveDbt(r, http.MethodPut, "/api/v2/dags/shop/versions/v1/dbtManifest?group=marts", manifest, false); w.Code != http.StatusOK {
		t.Fatalf("put plain: %d %s", w.Code, w.Body)
	}
	if w := serveDbt(r, http.MethodGet, "/api/v2/dags/shop/dbtManifest", nil, false); w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "several") {
		t.Errorf("two manifests and no group must ask for one: %d %s", w.Code, w.Body)
	}
	if w := serveDbt(r, http.MethodGet, "/api/v2/dags/shop/dbtManifest?group=marts", nil, false); w.Code != http.StatusOK {
		t.Errorf("get by group: %d %s", w.Code, w.Body)
	}
	if w := serveDbt(r, http.MethodGet, "/api/v2/dags/shop/dbtManifests", nil, false); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"total_entries":2`) {
		t.Errorf("list: %d %s", w.Code, w.Body)
	}
}

func TestDbtManifestRefusals(t *testing.T) {
	r := dbtManifestRouter(&fakeDbtManifests{current: "v1"})
	cases := []struct {
		name string
		path string
		body []byte
		gz   bool
		want int
	}{
		{"not JSON", "/api/v2/dags/shop/versions/v1/dbtManifest", []byte("nope"), false, http.StatusBadRequest},
		{"not gzip", "/api/v2/dags/shop/versions/v1/dbtManifest", []byte(`{}`), true, http.StatusBadRequest},
		{"unknown version", "/api/v2/dags/shop/versions/missing/dbtManifest", []byte(`{}`), false, http.StatusNotFound},
	}
	for _, c := range cases {
		if w := serveDbt(r, http.MethodPut, c.path, c.body, c.gz); w.Code != c.want {
			t.Errorf("%s: %d, want %d (%s)", c.name, w.Code, c.want, w.Body)
		}
	}
	if w := serveDbt(r, http.MethodGet, "/api/v2/dags/shop/dbtManifest", nil, false); w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "push it again") {
		t.Errorf("a version without a manifest: %d %s", w.Code, w.Body)
	}
}
