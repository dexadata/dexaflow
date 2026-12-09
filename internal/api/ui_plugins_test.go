package api

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
)

// writePlugin writes files, by path relative to dir/<plugin>, under a plugin
// directory.
func writePlugin(t *testing.T, dir, plugin string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, plugin, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

const runNotesManifest = `react_apps:
  - name: Run notes
    bundle: dist/run-notes.js
    destination: task_instance
    url_route: run-notes
    icon: notes.svg
external_views:
  - name: Grafana
    href: https://grafana.example.com/d/abc?var-dag={DAG_ID}
    destination: nav
    category: browse
    url_route: grafana
`

// pluginFixture is a plugins directory with one good plugin and one of each
// way a plugin fails to load.
func pluginFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	writePlugin(t, dir, "run-notes", map[string]string{
		"plugin.yaml":       runNotesManifest,
		"dist/run-notes.js": "globalThis.AirflowPlugin = () => null;\n",
		"notes.svg":         "<svg/>",
		".env":              "SECRET=1",
	})
	writePlugin(t, dir, "bad-destination", map[string]string{
		"plugin.yaml": "react_apps:\n  - name: X\n    bundle: x.js\n    destination: sidebar\n",
		"x.js":        "",
	})
	writePlugin(t, dir, "takes-tokens", map[string]string{
		"plugin.yaml": "external_views:\n  - name: Mine\n    href: https://example.com\n    url_route: api-tokens\n",
	})
	writePlugin(t, dir, "missing-bundle", map[string]string{
		"plugin.yaml": "react_apps:\n  - name: X\n    bundle: nope.js\n",
	})
	writePlugin(t, dir, "escapes", map[string]string{
		"plugin.yaml": "react_apps:\n  - name: X\n    bundle: ../run-notes/dist/run-notes.js\n",
	})
	writePlugin(t, dir, "typo", map[string]string{
		"plugin.yaml": "react_app:\n  - name: X\n",
	})
	writePlugin(t, dir, "javascript-href", map[string]string{
		"plugin.yaml": "external_views:\n  - name: X\n    href: javascript:alert(1)\n",
	})
	writePlugin(t, dir, "backslash-url", map[string]string{
		"plugin.yaml": "react_apps:\n  - name: X\n    bundle: /\\evil.example/x.js\n",
	})
	writePlugin(t, dir, ".hidden", map[string]string{"plugin.yaml": "react_apps: []\n"})
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("not a plugin"), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func pluginServer(t *testing.T, dir string) http.Handler {
	t.Helper()
	plugins, err := LoadUIPlugins(dir)
	if err != nil {
		t.Fatal(err)
	}
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: viewerUser()},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{APITokens: &fakeAPITokens{}},
		UI:     UIDeps{Plugins: plugins},
	})
}

// airflowPluginFields are the required properties of Airflow 3.2's
// PluginResponse; the UI's generated client reads every one.
var airflowPluginFields = []string{"name", "macros", "flask_blueprints", "fastapi_apps", "fastapi_root_middlewares",
	"external_views", "react_apps", "appbuilder_views", "appbuilder_menu_items", "global_operator_extra_links",
	"operator_extra_links", "source", "listeners", "timetables"}

// TestUIPluginsAreListedInAirflowsShape: a plugin under ui.plugins_dir is
// listed at /api/v2/plugins after the built-in one, in Airflow 3's
// PluginCollectionResponse shape: every PluginResponse field, a react_app with
// name and bundle_url, an external_view with name and href, files of the
// plugin resolved to where the server serves them and URLs kept as written.
func TestUIPluginsAreListedInAirflowsShape(t *testing.T) {
	srv := pluginServer(t, pluginFixture(t))
	rec := pageGet(t, srv, "/api/v2/plugins", "session-jwt")
	if rec.Code != http.StatusOK {
		t.Fatalf("plugins = %d %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Plugins      []map[string]json.RawMessage `json:"plugins"`
		TotalEntries int                          `json:"total_entries"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.TotalEntries != 2 || len(body.Plugins) != 2 {
		t.Fatalf("plugins = %s, want the built-in one and run-notes", rec.Body.String())
	}
	for _, p := range body.Plugins {
		for _, f := range airflowPluginFields {
			if _, ok := p[f]; !ok {
				t.Errorf("plugin %s has no %q", p["name"], f)
			}
		}
	}
	p := body.Plugins[1]
	if string(p["name"]) != `"run-notes"` || string(p["source"]) != `"run-notes/plugin.yaml"` {
		t.Errorf("name/source = %s/%s", p["name"], p["source"])
	}
	var apps, views []map[string]any
	if err := json.Unmarshal(p["react_apps"], &apps); err != nil || len(apps) != 1 {
		t.Fatalf("react_apps = %s", p["react_apps"])
	}
	wantApp := map[string]any{"name": "Run notes", "bundle_url": "/ui/plugins/run-notes/dist/run-notes.js",
		"destination": "task_instance", "url_route": "run-notes", "category": nil,
		"icon": "/ui/plugins/run-notes/notes.svg", "icon_dark_mode": nil}
	assertView(t, "react_app", apps[0], wantApp)
	if err := json.Unmarshal(p["external_views"], &views); err != nil || len(views) != 1 {
		t.Fatalf("external_views = %s", p["external_views"])
	}
	wantView := map[string]any{"name": "Grafana", "href": "https://grafana.example.com/d/abc?var-dag={DAG_ID}",
		"destination": "nav", "url_route": "grafana", "category": "browse", "icon": nil, "icon_dark_mode": nil}
	assertView(t, "external_view", views[0], wantView)
}

func assertView(t *testing.T, kind string, got, want map[string]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s = %v, want %v", kind, got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s %s = %v, want %v", kind, k, got[k], v)
		}
	}
}

// TestUIPluginImportErrors: a plugin that does not validate is not listed and
// is reported at /api/v2/plugins/importErrors with its plugin.yaml and why,
// the way Airflow reports a plugin that fails to import. Hidden directories
// and plain files are not plugins.
func TestUIPluginImportErrors(t *testing.T) {
	srv := pluginServer(t, pluginFixture(t))
	rec := pageGet(t, srv, "/api/v2/plugins/importErrors", "session-jwt")
	if rec.Code != http.StatusOK {
		t.Fatalf("importErrors = %d %s", rec.Code, rec.Body.String())
	}
	var body struct {
		ImportErrors []UIPluginImportError `json:"import_errors"`
		TotalEntries int                   `json:"total_entries"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"bad-destination/plugin.yaml": `destination "sidebar" is not one of`,
		"escapes/plugin.yaml":         "is not a file of the plugin",
		"javascript-href/plugin.yaml": "must be an http(s) URL",
		"backslash-url/plugin.yaml":   "backslash",
		"missing-bundle/plugin.yaml":  `"nope.js"`,
		"takes-tokens/plugin.yaml":    `url_route "api-tokens" is already used by plugin "dexaflow"`,
		"typo/plugin.yaml":            "field react_app not found",
	}
	if body.TotalEntries != len(want) || len(body.ImportErrors) != len(want) {
		t.Fatalf("import errors = %s, want %d", rec.Body.String(), len(want))
	}
	for _, e := range body.ImportErrors {
		if frag, ok := want[e.Source]; !ok || !strings.Contains(e.Error, frag) {
			t.Errorf("import error %s: %q, want it to contain %q", e.Source, e.Error, frag)
		}
	}
}

// TestUIPluginFilesAreServedToSignedInUsers: a plugin's files are served
// under /ui/plugins/<plugin>/, a bundle as JavaScript (a module import refuses
// anything else), only to a signed-in user, and nothing else is: not
// plugin.yaml, not a hidden file, not a file outside the plugin through ".."
// or a symbolic link, and not a plugin that did not load.
func TestUIPluginFilesAreServedToSignedInUsers(t *testing.T) {
	dir := pluginFixture(t)
	secret := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(secret, []byte("s3cret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(dir, "run-notes", "link.txt")); err != nil {
		t.Fatal(err)
	}
	srv := pluginServer(t, dir)

	rec := pageGet(t, srv, "/ui/plugins/run-notes/dist/run-notes.js", "session-jwt")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "AirflowPlugin") {
		t.Fatalf("bundle = %d %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/javascript; charset=utf-8" {
		t.Errorf("Content-Type = %q", ct)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "private, no-cache" {
		t.Errorf("Cache-Control = %q", got)
	}
	if anon := pageGet(t, srv, "/ui/plugins/run-notes/dist/run-notes.js", ""); anon.Code != http.StatusUnauthorized {
		t.Errorf("bundle without a session = %d, want 401", anon.Code)
	}
	for _, path := range []string{
		"/ui/plugins/run-notes/plugin.yaml",
		"/ui/plugins/run-notes/.env",
		"/ui/plugins/run-notes/link.txt",
		"/ui/plugins/run-notes/../bad-destination/x.js",
		"/ui/plugins/run-notes/%2e%2e/bad-destination/x.js",
		"/ui/plugins/run-notes/dist",
		"/ui/plugins/run-notes/",
		"/ui/plugins/bad-destination/x.js",
		"/ui/plugins/nope/x.js",
	} {
		if rec := pageGet(t, srv, path, "session-jwt"); rec.Code == http.StatusOK || strings.Contains(rec.Body.String(), "s3cret") {
			t.Errorf("%s = %d %q, want it refused", path, rec.Code, rec.Body.String())
		}
	}
}

// TestUIPluginsDirMustBeReadable: a ui.plugins_dir that does not exist fails
// boot rather than serving no plugins in silence. No directory lists only the
// built-in plugin and no import errors.
func TestUIPluginsDirMustBeReadable(t *testing.T) {
	if _, err := LoadUIPlugins(filepath.Join(t.TempDir(), "missing")); err == nil || !strings.Contains(err.Error(), "ui.plugins_dir") {
		t.Errorf("missing dir: err = %v, want a ui.plugins_dir error", err)
	}
	srv := pluginServer(t, "")
	rec := pageGet(t, srv, "/api/v2/plugins", "session-jwt")
	var body struct {
		Plugins []struct {
			Name string `json:"name"`
		} `json:"plugins"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(body.Plugins))
	for _, p := range body.Plugins {
		names = append(names, p.Name)
	}
	if !slices.Equal(names, []string{"dexaflow"}) {
		t.Errorf("plugins = %v, want only the built-in one", names)
	}
	if errs := pageGet(t, srv, "/api/v2/plugins/importErrors", "session-jwt"); !strings.Contains(errs.Body.String(), `"import_errors":[]`) {
		t.Errorf("importErrors = %s, want an empty list", errs.Body.String())
	}
}

// TestUIPluginsFromAConfigMapVolume: the kubelet lays a ConfigMap volume out
// as a "..<timestamp>" directory, a "..data" link to it, and one link per
// top-level entry. A plugin directory reached through such a link loads, and
// when the ConfigMap changes and the kubelet swaps "..data", the server serves
// the new files without a restart. A page named index.html is served as
// itself, not redirected to its directory.
func TestUIPluginsFromAConfigMapVolume(t *testing.T) {
	dir := t.TempDir()
	writePlugin(t, dir, "..2026_12_01_1", map[string]string{
		"run-notes/plugin.yaml":  "react_apps:\n  - name: Run notes\n    bundle: run-notes.js\nexternal_views:\n  - name: Page\n    href: index.html\n",
		"run-notes/run-notes.js": "// v1\n",
		"run-notes/index.html":   "<p>v1</p>",
	})
	if err := os.Symlink("..2026_12_01_1", filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..data", "run-notes"), filepath.Join(dir, "run-notes")); err != nil {
		t.Fatal(err)
	}
	srv := pluginServer(t, dir)
	if rec := pageGet(t, srv, "/api/v2/plugins", "session-jwt"); !strings.Contains(rec.Body.String(), "/ui/plugins/run-notes/run-notes.js") {
		t.Fatalf("plugins = %s, want run-notes listed", rec.Body.String())
	}
	if rec := pageGet(t, srv, "/ui/plugins/run-notes/run-notes.js", "session-jwt"); rec.Code != http.StatusOK || rec.Body.String() != "// v1\n" {
		t.Fatalf("bundle = %d %q", rec.Code, rec.Body.String())
	}
	if rec := pageGet(t, srv, "/ui/plugins/run-notes/index.html", "session-jwt"); rec.Code != http.StatusOK || rec.Body.String() != "<p>v1</p>" {
		t.Errorf("index.html = %d %q", rec.Code, rec.Body.String())
	}

	writePlugin(t, dir, "..2026_12_01_2", map[string]string{
		"run-notes/plugin.yaml":  "react_apps:\n  - name: Run notes\n    bundle: run-notes.js\n",
		"run-notes/run-notes.js": "// v2\n",
	})
	if err := os.Symlink("..2026_12_01_2", filepath.Join(dir, "..data_tmp")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "..data_tmp"), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(dir, "..2026_12_01_1")); err != nil {
		t.Fatal(err)
	}
	if rec := pageGet(t, srv, "/ui/plugins/run-notes/run-notes.js", "session-jwt"); rec.Code != http.StatusOK || rec.Body.String() != "// v2\n" {
		t.Errorf("bundle after the ConfigMap changed = %d %q, want v2", rec.Code, rec.Body.String())
	}
}
