package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// UISection configures the embedded Airflow UI.
type UISection struct {
	// InstanceName is shown in the UI navbar (Airflow's instance_name). Empty
	// falls back to "Dexaflow"; `dexaflow lite` sets it to mark the environment.
	InstanceName string `mapstructure:"instance_name"`
	// AutoRefreshIntervalSeconds is the SPA's polling cadence for DAG /
	// DagRun / task-instance state refresh (Airflow's auto_refresh_interval).
	// Zero (the default) falls back to api.DefaultUIAutoRefreshIntervalSeconds
	// (5s; 30s before v0.5.9). `dexaflow lite` sets it to 1s for a snappy inner
	// loop so the SPA reflects state changes almost immediately during dev.
	AutoRefreshIntervalSeconds int `mapstructure:"auto_refresh_interval_seconds"`
	// Edition marks the running edition (ADR 0027): EditionCluster for the Helm
	// chart, EditionLocal for the binary; EditionProAlias and EditionLite are
	// the earlier names of the two and mean the same. Local shows the silver
	// LOCAL badge and
	// cluster the gold CLUSTER badge (independent of the auth mode). Empty or
	// any other value shows no badge; Demo intentionally renders without one.
	Edition string `mapstructure:"edition"`
	// Workspace is the DAG project directory the Lite web editor edits (ADR 0025).
	// Empty disables the editor (Production, or Lite without one).
	Workspace string `mapstructure:"workspace"`
	// MonacoDir is where the pinned Monaco bundle was fetched by `dexaflow setup`;
	// the editor page is served Monaco from it. Empty shows a setup hint.
	MonacoDir string `mapstructure:"monaco_dir"`
	// HomeLink is an optional, persistent link from the UI back to the platform
	// the operator serves Dexaflow from (#1290). Empty shows no link.
	HomeLink HomeLinkSection `mapstructure:"home_link"`
	// Theme is a JSON object in the shape of Airflow's `[api] theme` (#1289):
	// `tokens` (Chakra design tokens, such as colors.brand and fonts),
	// `globalCss`, `icon` and `icon_dark_mode`. The UI applies it through its
	// own theming. Empty keeps the stock look.
	Theme string `mapstructure:"theme"`
	// FaviconURL replaces the UI's favicon. It must be http(s) or root-relative.
	FaviconURL string `mapstructure:"favicon_url"`
	// StylesheetURLs are extra stylesheets loaded by every UI page, typically
	// the web fonts a theme's fonts tokens name. Each must be http(s) or
	// root-relative.
	StylesheetURLs []string `mapstructure:"stylesheet_urls"`
	// ETagRevalidation lets the browser revalidate the UI routes that compute
	// an ETag (the grid's task summaries) with "private, no-cache" instead of
	// no-store, so an unchanged grid poll is answered 304. The browser then
	// keeps the last grid body in its private cache after logout, revalidated
	// before any use. Off by default (ADR 0062 gate): every UI route keeps
	// no-store.
	ETagRevalidation bool `mapstructure:"etag_revalidation"`
	// DashboardCacheTTL is how long the home dashboard's aggregates are shared
	// across requests and API replicas (#2359): in Redis when the server has
	// one, in process memory otherwise. Keep it below the UI's refresh
	// interval; 0 reads the database on every request.
	DashboardCacheTTL time.Duration `mapstructure:"dashboard_cache_ttl"`
	// GridCacheTTL is how long the grid's task summaries of one DAG and run
	// set are shared by every open grid (#2737), in the same store as the
	// dashboard's aggregates. Other viewers see a state change about this
	// late; the browser that made it reads past the cache. 0 reads the
	// database on every poll.
	GridCacheTTL time.Duration `mapstructure:"grid_cache_ttl"`
	// PluginsDir is a directory of UI plugins (#1456): one subdirectory per
	// plugin, each with a plugin.yaml that declares react_apps and
	// external_views, and the files they load. The server lists them at
	// /api/v2/plugins, where the Airflow 3 UI discovers them, and serves the
	// files at /ui/plugins/<plugin>/ to signed-in users. Read once at boot.
	// Empty serves no plugins besides the built-in one.
	PluginsDir string `mapstructure:"plugins_dir"`
	// HidePausedDagsByDefault makes the DAG list hide paused DAGs until the
	// user shows them (Airflow's [webserver] hide_paused_dags_by_default).
	HidePausedDagsByDefault bool `mapstructure:"hide_paused_dags_by_default"`
	// RequireConfirmationDagChange makes the UI ask before it pauses,
	// unpauses or triggers a DAG (Airflow's require_confirmation_dag_change).
	RequireConfirmationDagChange bool `mapstructure:"require_confirmation_dag_change"`
	// DefaultWrap wraps long log lines by default in the log view.
	DefaultWrap bool `mapstructure:"default_wrap"`
	// DashboardAlert is a JSON array of banners the home page shows, each an
	// object with text and category (info, warning or error), as Airflow's
	// dashboard_alert. Empty shows none.
	DashboardAlert string `mapstructure:"dashboard_alert"`
	// RerunWithLatestVersion sets the default of the "run on the latest
	// version" switch in the clear and backfill dialogs: true or false. Empty
	// keeps each dialog's own default.
	RerunWithLatestVersion string `mapstructure:"rerun_with_latest_version"`
	// ExternalLogURL is a URL template for an attempt's logs in another system
	// (Kibana, Grafana, Datadog): the log view then shows a button that opens
	// it. Placeholders {dag_id}, {run_id}, {task_id}, {try_number} and
	// {map_index} are replaced, escaped. Empty shows no button.
	ExternalLogURL string `mapstructure:"external_log_url"`
	// ExternalLogName labels that button, such as "Kibana".
	ExternalLogName string `mapstructure:"external_log_name"`
}

// dashboardAlertCategories are the categories Airflow's UIAlert takes.
var dashboardAlertCategories = map[string]bool{"info": true, "warning": true, "error": true}

// validateUIBehavior checks the #1930 settings, so a typo fails boot instead
// of a UI that ignores it in silence.
func validateUIBehavior(u UISection) error {
	if u.DashboardAlert != "" {
		var alerts []map[string]json.RawMessage
		if err := json.Unmarshal([]byte(u.DashboardAlert), &alerts); err != nil {
			return fmt.Errorf("ui.dashboard_alert must be a JSON array of {text, category} objects: %w", err)
		}
		if alerts == nil {
			// JSON null decodes to a nil slice; the UI iterates the list.
			return errors.New("ui.dashboard_alert must be a JSON array of {text, category} objects, not null")
		}
		for i, alert := range alerts {
			if err := checkDashboardAlert(alert); err != nil {
				return fmt.Errorf("ui.dashboard_alert[%d]: %w", i, err)
			}
		}
	}
	switch u.RerunWithLatestVersion {
	case "", "true", "false":
	default:
		return fmt.Errorf("ui.rerun_with_latest_version must be true, false or empty (got %q)", u.RerunWithLatestVersion)
	}
	if u.ExternalLogURL == "" {
		if u.ExternalLogName != "" {
			return errors.New("ui.external_log_name is set but ui.external_log_url is not: the button needs a URL")
		}
		return nil
	}
	return checkExternalLogURL(u.ExternalLogURL)
}

func checkDashboardAlert(alert map[string]json.RawMessage) error {
	for key := range alert {
		if key != "text" && key != "category" {
			return fmt.Errorf("unknown key %q (an alert has text and category)", key)
		}
	}
	var text, category string
	if err := json.Unmarshal(alert["text"], &text); err != nil || strings.TrimSpace(text) == "" {
		return errors.New("text must be a non-empty string")
	}
	if err := json.Unmarshal(alert["category"], &category); err != nil || !dashboardAlertCategories[category] {
		return errors.New("category must be info, warning or error")
	}
	return nil
}

// externalLogPlaceholder finds the {name} placeholders of a URL template.
var externalLogPlaceholder = regexp.MustCompile(`\{([^{}]*)\}`)

// externalLogNames are the placeholders ui.external_log_url may use; the API
// fills the same set (serveExternalLogURL in internal/api).
var externalLogNames = map[string]bool{
	"dag_id": true, "run_id": true, "task_id": true, "try_number": true, "map_index": true,
}

// checkExternalLogURL accepts an absolute http(s) URL template whose
// placeholders are all known: an unknown one would reach the browser as is.
func checkExternalLogURL(raw string) error {
	for _, m := range externalLogPlaceholder.FindAllStringSubmatch(raw, -1) {
		if !externalLogNames[m[1]] {
			return fmt.Errorf("ui.external_log_url has unknown placeholder {%s} (use dag_id, run_id, task_id, try_number, map_index)", m[1])
		}
	}
	u, err := url.Parse(externalLogPlaceholder.ReplaceAllString(raw, "x"))
	if err != nil {
		return fmt.Errorf("ui.external_log_url is not a valid URL: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("ui.external_log_url must be an absolute http(s) URL (got %q)", raw)
	}
	return nil
}

// HomeLinkSection is the operator's way back from the UI: a label and the
// absolute http(s) URL it opens, in the same tab. Both are set or neither.
type HomeLinkSection struct {
	// Label is the link text, for example the operator's portal name.
	Label string `mapstructure:"label"`
	// URL is where the link goes. It must be an absolute http:// or https:// URL.
	URL string `mapstructure:"url"`
}

// validateHomeLink checks ui.home_link (#1290): both fields or neither, and an
// absolute http(s) URL with a host, so a typo fails boot instead of rendering a
// dead link and no other scheme (javascript:, data:) can reach the page.
func validateHomeLink(l HomeLinkSection) error {
	if l == (HomeLinkSection{}) {
		return nil
	}
	if l.URL == "" {
		return errors.New("ui.home_link.url is required when ui.home_link.label is set")
	}
	if strings.TrimSpace(l.Label) == "" {
		return errors.New("ui.home_link.label is required when ui.home_link.url is set")
	}
	u, err := url.Parse(l.URL)
	if err != nil {
		return fmt.Errorf("ui.home_link.url must be a valid URL (got %q): %w", l.URL, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("ui.home_link.url must start with http:// or https:// (got %q)", l.URL)
	}
	if u.Host == "" {
		return fmt.Errorf("ui.home_link.url must include a host (got %q)", l.URL)
	}
	return nil
}

// themeKeys are the top-level keys of a theme the Airflow 3.2.1 UI reads.
var themeKeys = map[string]bool{"tokens": true, "globalCss": true, "icon": true, "icon_dark_mode": true}

// validateBranding checks the #1289 settings: ui.theme is a JSON object with
// only the keys the UI reads (an unknown key is almost always a typo the UI
// would ignore in silence), and every URL, the theme's icons included, is
// http(s) or root-relative.
func validateBranding(u UISection) error {
	if u.Theme != "" {
		var theme map[string]json.RawMessage
		if err := json.Unmarshal([]byte(u.Theme), &theme); err != nil {
			return fmt.Errorf("ui.theme must be a JSON object: %w", err)
		}
		for key, raw := range theme {
			if !themeKeys[key] {
				return fmt.Errorf("ui.theme has unknown key %q (the UI reads tokens, globalCss, icon, icon_dark_mode)", key)
			}
			if key != "icon" && key != "icon_dark_mode" {
				continue
			}
			var icon string
			if err := json.Unmarshal(raw, &icon); err != nil {
				return fmt.Errorf("ui.theme icon %q must be a string URL", key)
			}
			if err := checkAssetURL(icon); err != nil {
				return fmt.Errorf("ui.theme icon %q: %w", key, err)
			}
		}
	}
	if u.FaviconURL != "" {
		if err := checkAssetURL(u.FaviconURL); err != nil {
			return fmt.Errorf("ui.favicon_url: %w", err)
		}
	}
	for _, sheet := range u.StylesheetURLs {
		if err := checkAssetURL(sheet); err != nil {
			return fmt.Errorf("ui.stylesheet_urls: %w", err)
		}
	}
	return nil
}

// checkAssetURL accepts an absolute http(s) URL with a host or a root-relative
// path ("/brand/logo.svg"). It refuses every other scheme and the
// protocol-relative "//host" form, which would load from a host nobody named,
// also when spelled "/\\host".
func checkAssetURL(raw string) error {
	if strings.ContainsRune(raw, '\\') {
		return fmt.Errorf("%q must not contain a backslash, which a browser reads as a slash", raw)
	}
	if strings.HasPrefix(raw, "/") && !strings.HasPrefix(raw, "//") {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%q is not a valid URL: %w", raw, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%q must be an http(s) URL or a root-relative path", raw)
	}
	return nil
}
