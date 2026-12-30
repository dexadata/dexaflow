package api

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"gopkg.in/yaml.v3"
)

// UI plugins (#1456): the Airflow 3 UI asks GET /api/v2/plugins for the
// plugins that add screens to it. A react_app is a JavaScript module the UI
// imports and renders as a page or a tab; an external_view is a link or an
// iframe. Dexaflow cannot run Airflow's Python plugins, so an operator
// declares them instead: one directory per plugin under ui.plugins_dir, each
// with a plugin.yaml and the files it serves.
//
//	<ui.plugins_dir>/
//	  run-notes/
//	    plugin.yaml
//	    run-notes.js
//
// The files are served at /ui/plugins/<plugin>/<file>, behind the same sign-in
// as every /ui route, so a bundle can be private. Plugins are read once at
// boot; a plugin.yaml that does not validate is skipped and reported at
// GET /api/v2/plugins/importErrors, as Airflow reports a plugin that fails to
// import.

// uiPluginsPrefix is where a plugin's own files are served.
const uiPluginsPrefix = "/ui/plugins/"

// uiPluginManifest is the name of the file that declares a plugin.
const uiPluginManifest = "plugin.yaml"

// uiPluginName is a plugin directory name, and a url_route: lowercase, so it
// is a safe path segment and a stable route.
var uiPluginName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// reactAppDestinations and externalViewDestinations are the places the
// Airflow 3.2 UI renders a plugin view.
var (
	reactAppDestinations     = map[string]bool{"nav": true, "dag": true, "dag_run": true, "task": true, "task_instance": true, "base": true}
	externalViewDestinations = map[string]bool{"nav": true, "dag": true, "dag_run": true, "task": true, "task_instance": true}
)

// uiPluginSpec is plugin.yaml.
type uiPluginSpec struct {
	ReactApps     []uiPluginView `yaml:"react_apps"`
	ExternalViews []uiPluginView `yaml:"external_views"`
}

// uiPluginView is one react_app or external_view. A react_app sets bundle; an
// external_view sets href. bundle, href, icon and icon_dark_mode are either a
// file of the plugin (a relative path) or a URL (http(s) or root-relative).
type uiPluginView struct {
	Name         string `yaml:"name"`
	Bundle       string `yaml:"bundle"`
	Href         string `yaml:"href"`
	Destination  string `yaml:"destination"`
	URLRoute     string `yaml:"url_route"`
	Category     string `yaml:"category"`
	Icon         string `yaml:"icon"`
	IconDarkMode string `yaml:"icon_dark_mode"`
}

// uiPluginImportError is one entry of /api/v2/plugins/importErrors.
type uiPluginImportError struct {
	Source string `json:"source"`
	Error  string `json:"error"`
}

// UIPlugins is what ui.plugins_dir declared: the plugins that validated, in
// Airflow's PluginResponse shape, and one import error per plugin that did not.
type UIPlugins struct {
	plugins []gin.H
	errors  []uiPluginImportError
	// dirs maps a plugin that loaded to its directory. A request opens it as
	// an os.Root, so it can never leave it through ".." or a symbolic link,
	// and opens it by name each time, so a ConfigMap volume that the kubelet
	// swaps to a new directory serves the new files.
	dirs map[string]string
}

// LoadUIPlugins reads every plugin under dir. An empty dir loads none. A dir
// that cannot be read is an error, so a typo in ui.plugins_dir fails boot
// instead of serving no plugins in silence; a single plugin that does not
// validate only becomes an import error.
func LoadUIPlugins(dir string) (*UIPlugins, error) {
	out := &UIPlugins{dirs: map[string]string{}}
	if dir == "" {
		return out, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("ui.plugins_dir: %w", err)
	}
	routes := map[string]string{apiTokensURLRoute: "dexaflow"}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") || !isDirEntry(dir, e) {
			continue
		}
		source := path.Join(name, uiPluginManifest)
		plugin, err := loadUIPluginDir(filepath.Join(dir, name), name, routes)
		if err != nil {
			out.errors = append(out.errors, uiPluginImportError{Source: source, Error: err.Error()})
			continue
		}
		plugin["source"] = source
		out.plugins = append(out.plugins, plugin)
		out.dirs[name] = filepath.Join(dir, name)
	}
	return out, nil
}

// isDirEntry says whether a ui.plugins_dir entry is a directory, following a
// symbolic link: a ConfigMap or Secret volume lays each top-level directory
// out as a link into its current "..data" directory.
func isDirEntry(dir string, e fs.DirEntry) bool {
	if e.IsDir() {
		return true
	}
	if e.Type()&fs.ModeSymlink == 0 {
		return false
	}
	info, err := os.Stat(filepath.Join(dir, e.Name()))
	return err == nil && info.IsDir()
}

// loadUIPluginDir opens one plugin directory and validates it.
func loadUIPluginDir(dir, name string, routes map[string]string) (gin.H, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	plugin, err := loadUIPlugin(name, root.FS(), routes)
	return plugin, errors.Join(err, root.Close())
}

// BaseBundleURLs are the bundle URLs of the react_apps whose destination is
// "base": the apps that render on every page, which the UI shell preloads
// (Airflow 3.4 base_react_app_bundle_urls).
func (p *UIPlugins) BaseBundleURLs() []string {
	var out []string
	for _, plugin := range p.plugins {
		apps, ok := plugin["react_apps"].([]gin.H)
		if !ok {
			continue
		}
		for _, app := range apps {
			if app["destination"] != "base" {
				continue
			}
			if u, ok := app["bundle_url"].(string); ok {
				out = append(out, u)
			}
		}
	}
	return out
}

// Len is the number of plugins that loaded.
func (p *UIPlugins) Len() int { return len(p.plugins) }

// UIPluginImportError is a plugin that did not load: its plugin.yaml, relative
// to ui.plugins_dir, and why.
type UIPluginImportError = uiPluginImportError

// ImportErrors are the plugins that did not load.
func (p *UIPlugins) ImportErrors() []UIPluginImportError { return p.errors }

// loadUIPlugin validates one plugin directory and renders its PluginResponse.
// routes holds the url_routes already taken, by plugin, and gains this one's.
func loadUIPlugin(name string, fsys fs.FS, routes map[string]string) (gin.H, error) {
	if !uiPluginName.MatchString(name) || name == "dexaflow" {
		return nil, fmt.Errorf("plugin directory %q: the name must be lowercase letters, digits, - and _, and not \"dexaflow\"", name)
	}
	raw, err := fs.ReadFile(fsys, uiPluginManifest)
	if err != nil {
		return nil, err
	}
	var spec uiPluginSpec
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if derr := dec.Decode(&spec); derr != nil {
		return nil, fmt.Errorf("%s: %w", uiPluginManifest, derr)
	}
	if len(spec.ReactApps)+len(spec.ExternalViews) == 0 {
		return nil, fmt.Errorf("%s declares no react_apps and no external_views", uiPluginManifest)
	}
	taken := map[string]bool{}
	reactApps, err := renderUIPluginViews(name, fsys, spec.ReactApps, true, routes, taken)
	if err != nil {
		return nil, err
	}
	externalViews, err := renderUIPluginViews(name, fsys, spec.ExternalViews, false, routes, taken)
	if err != nil {
		return nil, err
	}
	// Only a plugin that loads claims its routes.
	for route := range taken {
		routes[route] = name
	}
	none := []any{}
	return gin.H{
		"name": name, "macros": none, "flask_blueprints": none, "fastapi_apps": none, "fastapi_root_middlewares": none,
		"react_apps": reactApps, "appbuilder_views": none, "appbuilder_menu_items": none,
		"global_operator_extra_links": none, "operator_extra_links": none, "listeners": none, "timetables": none,
		"external_views": externalViews,
	}, nil
}

// renderUIPluginViews validates and renders a plugin's react_apps (react) or
// external_views.
func renderUIPluginViews(plugin string, fsys fs.FS, views []uiPluginView, react bool, routes map[string]string, taken map[string]bool) ([]gin.H, error) {
	kind, destinations := "external_views", externalViewDestinations
	if react {
		kind, destinations = "react_apps", reactAppDestinations
	}
	out := make([]gin.H, 0, len(views))
	for i, v := range views {
		where := fmt.Sprintf("%s[%d]", kind, i)
		view, err := renderUIPluginView(plugin, fsys, v, react, destinations)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", where, err)
		}
		if v.URLRoute != "" {
			if owner, ok := routes[v.URLRoute]; ok || taken[v.URLRoute] {
				if owner == "" {
					owner = plugin
				}
				return nil, fmt.Errorf("%s: url_route %q is already used by plugin %q", where, v.URLRoute, owner)
			}
			taken[v.URLRoute] = true
		}
		out = append(out, view)
	}
	return out, nil
}

// renderUIPluginView checks one view and renders it in the shape of Airflow's
// ReactAppResponse or ExternalViewResponse.
func renderUIPluginView(plugin string, fsys fs.FS, v uiPluginView, react bool, destinations map[string]bool) (gin.H, error) {
	if strings.TrimSpace(v.Name) == "" {
		return nil, errors.New("name is required")
	}
	if v.Destination == "" {
		v.Destination = "nav"
	}
	if !destinations[v.Destination] {
		return nil, fmt.Errorf("destination %q is not one of %s", v.Destination, strings.Join(sortedKeys(destinations), ", "))
	}
	if v.URLRoute != "" && !uiPluginName.MatchString(v.URLRoute) {
		return nil, fmt.Errorf("url_route %q must be lowercase letters, digits, - and _", v.URLRoute)
	}
	target, field, stray := v.Href, "href", v.Bundle != ""
	if react {
		target, field, stray = v.Bundle, "bundle", v.Href != ""
	}
	if stray {
		return nil, errors.New("a react_app sets bundle and an external_view sets href, not both")
	}
	if target == "" {
		return nil, fmt.Errorf("%s is required", field)
	}
	resolved, err := uiPluginAsset(plugin, fsys, target, react)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", field, err)
	}
	icon, err := uiPluginOptionalAsset(plugin, fsys, v.Icon)
	if err != nil {
		return nil, fmt.Errorf("icon: %w", err)
	}
	iconDark, err := uiPluginOptionalAsset(plugin, fsys, v.IconDarkMode)
	if err != nil {
		return nil, fmt.Errorf("icon_dark_mode: %w", err)
	}
	view := gin.H{
		"name": v.Name, "destination": v.Destination, "url_route": nilIfEmpty(v.URLRoute),
		"category": nilIfEmpty(v.Category), "icon": nilIfEmpty(icon), "icon_dark_mode": nilIfEmpty(iconDark),
	}
	if react {
		view["bundle_url"] = resolved
	} else {
		view["href"] = resolved
	}
	return view, nil
}

// uiPluginAsset resolves a bundle, href or icon: an absolute http(s) URL or a
// root-relative path is kept as written, any other URL is refused, and anything else is a file of the
// plugin, which must exist and is served under /ui/plugins/<plugin>/. A
// bundle that is a file must be JavaScript, the only thing the UI imports.
func uiPluginAsset(plugin string, fsys fs.FS, ref string, bundle bool) (string, error) {
	// A colon marks a URL, so "javascript:..." is refused as a URL rather than
	// looked up as a file.
	if strings.Contains(ref, ":") || strings.HasPrefix(ref, "/") {
		if err := checkPluginURL(ref); err != nil {
			return "", err
		}
		return ref, nil
	}
	if !fs.ValidPath(ref) || ref == uiPluginManifest || hiddenPath(ref) {
		return "", fmt.Errorf("%q is not a file of the plugin", ref)
	}
	if bundle && !isJavaScript(ref) {
		return "", fmt.Errorf("%q must be a .js or .mjs module", ref)
	}
	info, err := fs.Stat(fsys, ref)
	if err != nil {
		return "", fmt.Errorf("%q: %w", ref, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%q is not a regular file", ref)
	}
	return uiPluginsPrefix + plugin + "/" + ref, nil
}

// uiPluginOptionalAsset is uiPluginAsset for an optional icon: empty stays
// empty.
func uiPluginOptionalAsset(plugin string, fsys fs.FS, ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	return uiPluginAsset(plugin, fsys, ref, false)
}

// checkPluginURL accepts an absolute http(s) URL with a host or a
// root-relative path, as ui.theme's icons do; never another scheme, and never
// the protocol-relative "//host" form. Airflow's href placeholders ({DAG_ID},
// {RUN_ID} and the like) are left for the UI to fill.
func checkPluginURL(ref string) error {
	if strings.ContainsRune(ref, '\\') {
		return fmt.Errorf("%q must not contain a backslash, which a browser reads as a slash", ref)
	}
	if strings.HasPrefix(ref, "/") && !strings.HasPrefix(ref, "//") {
		return nil
	}
	u, err := url.Parse(ref)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%q must be an http(s) URL with a host or a root-relative path", ref)
	}
	return nil
}

func hiddenPath(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if strings.HasPrefix(seg, ".") {
			return true
		}
	}
	return false
}

func isJavaScript(p string) bool {
	return strings.HasSuffix(p, ".js") || strings.HasSuffix(p, ".mjs")
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// registerUIPlugins mounts GET /api/v2/plugins, GET /api/v2/plugins/importErrors
// and the plugins' own files. tokens adds the built-in plugin that carries the
// API tokens screen (#1886). Any signed-in user may read them, as in Airflow.
// They check no permission of their own, so a scoped API token cannot call
// them: they are UI routes.
func registerUIPlugins(r gin.IRouter, plugins *UIPlugins, tokens bool) {
	if plugins == nil {
		plugins = &UIPlugins{}
	}
	list := []gin.H{}
	if tokens {
		list = append(list, dexaflowPlugin())
	}
	list = append(list, plugins.plugins...)
	body := gin.H{"plugins": list, "total_entries": len(list)}
	// Under server.base_path the server's own URLs carry the prefix (#1145).
	// The prefix is fixed for the process, so the body is built once.
	var underOnce sync.Once
	var under gin.H
	r.GET("/api/v2/plugins", func(c *gin.Context) {
		prefix := basePath(c.Request.Context())
		if prefix == "" {
			c.JSON(http.StatusOK, body)
			return
		}
		underOnce.Do(func() {
			under = gin.H{"plugins": pluginsUnder(prefix, list), "total_entries": len(list)}
		})
		c.JSON(http.StatusOK, under)
	})

	importErrors := plugins.errors
	if importErrors == nil {
		importErrors = []uiPluginImportError{}
	}
	errBody := gin.H{"import_errors": importErrors, "total_entries": len(importErrors)}
	r.GET("/api/v2/plugins/importErrors", func(c *gin.Context) { c.JSON(http.StatusOK, errBody) })

	if len(plugins.dirs) == 0 {
		return
	}
	serve := uiPluginFileHandler(plugins.dirs)
	r.GET(uiPluginsPrefix+":plugin/*filepath", serve)
	r.HEAD(uiPluginsPrefix+":plugin/*filepath", serve)
}

// uiPluginFileHandler serves a plugin's files from its directory. plugin.yaml
// and hidden files are not served, and nothing outside the directory can be:
// the os.Root refuses "..", absolute paths and symbolic links that leave it.
// http.ServeContent rather than ServeFileFS, which redirects a file named
// index.html to its directory.
func uiPluginFileHandler(dirs map[string]string) gin.HandlerFunc {
	return func(c *gin.Context) {
		dir, ok := dirs[c.Param("plugin")]
		file := strings.TrimPrefix(c.Param("filepath"), "/")
		if !ok || !fs.ValidPath(file) || file == "." || file == uiPluginManifest || hiddenPath(file) {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		f, info, err := openUIPluginFile(dir, file)
		if err != nil {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		defer func() { _ = f.Close() }() //nolint:errcheck // read-only
		if isJavaScript(file) {
			// A module import refuses any other type.
			c.Header("Content-Type", "text/javascript; charset=utf-8")
		}
		c.Header("X-Content-Type-Options", "nosniff")
		// Served only to a signed-in user, so not to a shared cache.
		c.Header("Cache-Control", "private, no-cache")
		http.ServeContent(c.Writer, c.Request, path.Base(file), info.ModTime(), f)
	}
}

// openUIPluginFile opens a regular file of a plugin through an os.Root of its
// directory. The root is closed before returning; the open file stays valid.
func openUIPluginFile(dir, file string) (*os.File, fs.FileInfo, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = root.Close() }() //nolint:errcheck // the file opened through it stays valid
	f, err := root.Open(file)
	if err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close() //nolint:errcheck // read-only
		return nil, nil, errors.New("not a regular file")
	}
	return f, info, nil
}

// pluginURLFields are the view fields that hold a URL.
var pluginURLFields = []string{"href", "bundle_url", "icon", "icon_dark_mode"}

// pluginsUnder copies list with the URLs the server serves itself (plugin
// files and the API tokens screen) under prefix. A URL the operator wrote
// to somewhere else is kept. list is not changed.
func pluginsUnder(prefix string, list []gin.H) []gin.H {
	out := make([]gin.H, len(list))
	for i, p := range list {
		cp := make(gin.H, len(p))
		for k, v := range p {
			cp[k] = v
		}
		for _, kind := range []string{"react_apps", "external_views"} {
			views, ok := p[kind].([]gin.H)
			if !ok {
				continue
			}
			moved := make([]gin.H, len(views))
			for j, view := range views {
				mv := make(gin.H, len(view))
				for k, v := range view {
					mv[k] = v
				}
				for _, f := range pluginURLFields {
					if s, ok := view[f].(string); ok && (strings.HasPrefix(s, uiPluginsPrefix) || s == apiTokensPagePath) {
						mv[f] = prefix + s
					}
				}
				moved[j] = mv
			}
			cp[kind] = moved
		}
		out[i] = cp
	}
	return out
}
