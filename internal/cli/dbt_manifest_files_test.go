package cli

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The compile keeps one gzip file per dbt project next to dag.json, the same
// bytes for the same manifest, and a later compile removes what it no longer
// writes (#570).
func TestKeptDbtManifests(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "dag.json")
	if err := keepDbtManifest(out, "", []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := keepDbtManifest(out, "marts", []byte(`{"b":2}`)); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(dbtManifestPath(out, ""))
	if err != nil {
		t.Fatal(err)
	}
	if kerr := keepDbtManifest(out, "", []byte(`{"a":1}`)); kerr != nil {
		t.Fatal(kerr)
	}
	again, _ := os.ReadFile(dbtManifestPath(out, "")) //nolint:errcheck // compared below
	if !bytes.Equal(first, again) {
		t.Error("the same manifest made a different file")
	}
	files, err := dbtManifestFiles(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 || files[""] == "" || files["marts"] == "" {
		t.Fatalf("files = %v", files)
	}
	if filepath.Base(files["marts"]) != "dag.dbt-manifest.marts.json.gz" {
		t.Errorf("group file = %s", files["marts"])
	}
	if err := clearDbtManifests(out); err != nil {
		t.Fatal(err)
	}
	if files, _ := dbtManifestFiles(out); len(files) != 0 { //nolint:errcheck // checked by length
		t.Errorf("left after clear: %v", files)
	}
}

// Push sends each kept manifest gzip-compressed to the registered version,
// and a server without the route is a warning.
func TestUploadDbtManifests(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "dag.json")
	if err := keepDbtManifest(out, "", []byte(`{"nodes":{}}`)); err != nil {
		t.Fatal(err)
	}
	var gotPath, gotEnc, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotEnc = r.URL.Path, r.Header.Get("Content-Encoding")
		zr, err := gzip.NewReader(r.Body)
		if err == nil {
			b, _ := io.ReadAll(zr) //nolint:errcheck // compared below
			gotBody = string(b)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	var warn bytes.Buffer
	uploadDbtManifests(context.Background(), &warn, srv.URL, "tok", "shop", out, []byte(`{"version":"v7"}`))
	if gotPath != "/api/v2/dags/shop/versions/v7/dbtManifest" || gotEnc != "gzip" || gotBody != `{"nodes":{}}` {
		t.Errorf("sent path=%s encoding=%s body=%s", gotPath, gotEnc, gotBody)
	}
	if warn.Len() != 0 {
		t.Errorf("warned: %s", warn.String())
	}

	old := httptest.NewServer(http.NotFoundHandler())
	defer old.Close()
	warn.Reset()
	uploadDbtManifests(context.Background(), &warn, old.URL, "tok", "shop", out, []byte(`{"version":"v7"}`))
	if !strings.Contains(warn.String(), "older than 0.6.1") {
		t.Errorf("an older server must be a warning, got %q", warn.String())
	}
}

// An upload that fails in a way a moment can fix is tried again: an older
// replica answering 404 during a rolling upgrade, or a 5xx. A 413 is not, and
// says which proxy setting usually causes it (#570 review).
func TestUploadDbtManifestRetriesAndExplains413(t *testing.T) {
	saved := dbtManifestUploadWaits
	dbtManifestUploadWaits = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { dbtManifestUploadWaits = saved })
	dir := t.TempDir()
	out := filepath.Join(dir, "dag.json")
	if err := keepDbtManifest(out, "", []byte(`{"nodes":{}}`)); err != nil {
		t.Fatal(err)
	}
	var calls int
	flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		if calls == 1 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if calls == 2 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer flaky.Close()
	var warn bytes.Buffer
	uploadDbtManifests(context.Background(), &warn, flaky.URL, "tok", "shop", out, []byte(`{"version":"v7"}`))
	if calls != 3 || warn.Len() != 0 {
		t.Errorf("calls = %d, warning %q; want the third try to store it", calls, warn.String())
	}

	calls = 0
	tooLarge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	defer tooLarge.Close()
	warn.Reset()
	uploadDbtManifests(context.Background(), &warn, tooLarge.URL, "tok", "shop", out, []byte(`{"version":"v7"}`))
	if calls != 1 || !strings.Contains(warn.String(), "proxy-body-size") {
		t.Errorf("413: calls = %d, warning %q", calls, warn.String())
	}
}

// dags dbt-manifest writes the decompressed manifest of the current version.
func TestDagsDbtManifestCommand(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write([]byte(`{"nodes":{"model.shop.a":{}}}`)) //nolint:errcheck // test server
		_ = zw.Close()                                           //nolint:errcheck // test server
		w.Header().Set("Content-Type", "application/gzip")
		_, _ = w.Write(buf.Bytes()) //nolint:errcheck // test server
	}))
	defer srv.Close()
	out := filepath.Join(t.TempDir(), "manifest.json")
	if _, _, err := run(t, "dags", "dbt-manifest", "shop", "--server", srv.URL, "--token", "t", "--group", "marts", "-o", out); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(out)
	if err != nil || string(got) != `{"nodes":{"model.shop.a":{}}}` {
		t.Errorf("wrote %q %v", got, err)
	}
	if gotQuery != "group=marts" {
		t.Errorf("query = %q", gotQuery)
	}
}
