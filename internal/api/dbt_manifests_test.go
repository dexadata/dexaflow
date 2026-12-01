package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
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
	slots := make(chan struct{}, dbtManifestSlots)
	r.PUT("/api/v2/dags/:dag_id/versions/:version/dbtManifest", putDbtManifestHandler(store, slots))
	r.GET("/api/v2/dags/:dag_id/dbtManifests", listDbtManifestsHandler(store))
	r.GET("/api/v2/dags/:dag_id/dbtManifest", getDbtManifestHandler(store, slots))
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
		{"not an object", "/api/v2/dags/shop/versions/v1/dbtManifest", []byte(`[1, 2]`), false, http.StatusBadRequest},
		{"data after the object", "/api/v2/dags/shop/versions/v1/dbtManifest", []byte(`{} {}`), false, http.StatusBadRequest},
		{"truncated", "/api/v2/dags/shop/versions/v1/dbtManifest", []byte(`{"nodes": {`), false, http.StatusBadRequest},
		{"truncated gzip", "/api/v2/dags/shop/versions/v1/dbtManifest", gzipped(t, []byte(`{"a": 1}`))[:12], true, http.StatusBadRequest},
	}
	for _, c := range cases {
		if w := serveDbt(r, http.MethodPut, c.path, c.body, c.gz); w.Code != c.want {
			t.Errorf("%s: %d, want %d (%s)", c.name, w.Code, c.want, w.Body)
		}
	}
	if w := serveDbt(r, http.MethodGet, "/api/v2/dags/shop/dbtManifest", nil, false); w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "Push the version again") {
		t.Errorf("a version without a manifest: %d %s", w.Code, w.Body)
	}
}

// TestDbtManifestUploadIsBounded: the control plane never holds more than the
// compressed body (#570 review). A small gzip body that inflates past
// MaxDbtManifestBytes is refused without being kept, and a body past
// MaxDbtManifestBodyBytes answers 413.
func TestDbtManifestUploadIsBounded(t *testing.T) {
	r := dbtManifestRouter(&fakeDbtManifests{current: "v1"})
	var bomb bytes.Buffer
	zw, err := gzip.NewWriterLevel(&bomb, gzip.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := zw.Write([]byte(`{"a": "`)); err != nil {
		t.Fatal(err)
	}
	chunk := bytes.Repeat([]byte("x"), 1<<20)
	for range (MaxDbtManifestBytes >> 20) + 1 {
		if _, err := zw.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if bomb.Len() > 2<<20 {
		t.Fatalf("the bomb is %d bytes compressed; the test wants a small body", bomb.Len())
	}
	w := serveDbt(r, http.MethodPut, "/api/v2/dags/shop/versions/v1/dbtManifest", bomb.Bytes(), true)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "uncompressed") {
		t.Errorf("a %d byte body inflating past the cap: %d %s", bomb.Len(), w.Code, w.Body)
	}

	big := append([]byte(`{"a": "`), bytes.Repeat([]byte("x"), MaxDbtManifestBodyBytes)...)
	w = serveDbt(r, http.MethodPut, "/api/v2/dags/shop/versions/v1/dbtManifest", big, false)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("a body past %d MiB: %d %s, want 413", MaxDbtManifestBodyBytes>>20, w.Code, w.Body)
	}
}

// TestDbtManifestUploadKeepsTheCompressedBody: a gzip upload is stored as
// sent and a plain one is compressed, with the sha256 and size of the
// uncompressed manifest either way.
func TestDbtManifestUploadKeepsTheCompressedBody(t *testing.T) {
	manifest := []byte(`{"nodes": {"model.shop.mart": {"name": "mart", "depends_on": [1, 2.5, true, null]}}}`)
	sum := sha256.Sum256(manifest)
	for _, gz := range []bool{true, false} {
		body := manifest
		if gz {
			body = gzipped(t, manifest)
		}
		info, stored, err := readDbtManifest(bytes.NewReader(body), gz)
		if err != nil {
			t.Fatalf("gzip=%v: %v", gz, err)
		}
		if info.SHA256 != hex.EncodeToString(sum[:]) || info.SizeBytes != int64(len(manifest)) {
			t.Errorf("gzip=%v: info = %+v", gz, info)
		}
		if gz && !bytes.Equal(stored, body) {
			t.Errorf("a gzip upload was not stored as sent")
		}
		zr, err := gzip.NewReader(bytes.NewReader(stored))
		if err != nil {
			t.Fatal(err)
		}
		back, err := io.ReadAll(zr)
		if err != nil || !bytes.Equal(back, manifest) {
			t.Errorf("gzip=%v: stored body inflates to %q %v", gz, back, err)
		}
	}
}
