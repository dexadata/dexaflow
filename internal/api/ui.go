package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"

	"github.com/dexadata/dexaflow/internal/auth"
)

// supportedMenuItems are the Airflow 3.2.1 UI menu sections Dexaflow backs. The
// UI renders only the sections /ui/auth/menus authorizes, so omitting the rest
// (Assets, Pools, Providers, Jobs, XComs, ...) hides them without modifying the
// SPA. Each value must be a real 3.2.1 MenuItem enum member (validMenuItems).
// The set is widened as sections gain real backing: Variables and Connections
// (the Admin panel, #45) and Audit Log (Browse, #37) are implemented, so they
// are advertised; still-stubbed sections stay hidden. See docs/ui-compatibility.md.
var supportedMenuItems = []string{"Dags", "Variables", "Connections", "Pools", "Audit Log", "Docs"}

// menuItemPermission maps an advertised menu section to the RBAC permission the
// caller needs to use it, so /ui/auth/menus advertises only the sections the
// caller can actually reach. Each mapping mirrors the RequirePermission gate on
// that section's data routes, so the menu never advertises a section that would
// 403 on click. Sections with no backing resource (Docs) are omitted from the
// map and stay baseline-visible to any authenticated user.
var menuItemPermission = map[string]auth.Permission{
	"Dags":        {Action: "read", Resource: "dag"},
	"Variables":   {Action: "read", Resource: "variable"},
	"Connections": {Action: "read", Resource: "connection"},
	"Pools":       {Action: "read", Resource: "pool"},
	"Audit Log":   {Action: "read", Resource: "audit_log"},
}

// proOnlyMenuItems are advertised only when the server backs them: Pools has
// real CRUD in the cluster edition with a pool store (ADR 0053, #1930).
var proOnlyMenuItems = map[string]bool{"Pools": true}

// authorizedMenuItems filters supportedMenuItems to those the user may use,
// preserving the advertised order. An item with no permission mapping is
// baseline-visible. The advertised SET is unchanged, so an admin (whose
// permission checks short-circuit) still sees every section. pools says
// whether the server serves real pools; without them Pools stays hidden.
func authorizedMenuItems(user *auth.User, pools bool) []string {
	items := make([]string, 0, len(supportedMenuItems))
	for _, item := range supportedMenuItems {
		if proOnlyMenuItems[item] && !pools {
			continue
		}
		perm, gated := menuItemPermission[item]
		if !gated || user.HasPermission(perm.Action, perm.Resource) {
			items = append(items, item)
		}
	}
	return items
}

// validMenuItems is the Airflow 3.2.1 MenuItem string enum. /ui/auth/menus may
// only advertise values from this set; the SPA ignores unknown items.
var validMenuItems = map[string]bool{
	"Required Actions": true, "Assets": true, "Audit Log": true, "Config": true,
	"Connections": true, "Dags": true, "Docs": true, "Jobs": true,
	"Plugins": true, "Pools": true, "Providers": true, "Variables": true,
	"XComs": true,
}

// uiConfigRequiredFields mirrors the fields the Airflow 3.2.1 ConfigResponse
// schema marks required. The UI may silently misrender if any is absent, so the
// /ui/config payload must always carry every one. The browser E2E is the real
// validation; this list is the cheap unit-test guard. See docs/ui-compatibility.md.
var uiConfigRequiredFields = []string{
	"fallback_page_limit", "auto_refresh_interval", "hide_paused_dags_by_default",
	"instance_name", "enable_swagger_ui", "require_confirmation_dag_change",
	"default_wrap", "test_connection", "dashboard_alert", "show_external_log_redirect",
	"theme", "multi_team",
}

// DefaultUIAutoRefreshIntervalSeconds is the value returned by /ui/config when
// no explicit override is configured. Lite overrides it to 1s for a snappy
// inner loop. 5s is what a team watching runs progress expects, and one api
// process serves about 1,400 open tabs of a page with a run in progress at that
// rate (Experiment 4, #1196); it was 30s before v0.5.9.
const DefaultUIAutoRefreshIntervalSeconds = 5

// registerUI mounts the Airflow 3.2.1 internal UI API (/ui/*) that the bundled
// React app calls. Unimplemented /ui paths degrade gracefully via uiNoRoute.
// tokenTTLSecs feeds the expires_in_seconds field of /ui/auth/token, and
// autoRefreshIntervalSecs is the SPA's polling cadence for DAG / DagRun /
// task-instance state refresh (non-positive values fall back to the
// production default).
func registerUI(r gin.IRouter, a AuthDeps, ui UIDeps, pools bool, session sessionCookieSpec) {
	r.GET("/ui/config", uiConfigHandler(ui))
	r.GET("/ui/auth/me", uiMeHandler())
	r.GET("/ui/auth/menus", uiMenusHandler(pools))
	r.POST("/ui/auth/token", uiTokenHandler(uiTokenMinter{
		renewer:     a.TokenRenewer,
		ttlSecs:     a.TokenTTLSecs,
		maxLifetime: time.Duration(a.TokenMaxLifetimeSecs) * time.Second,
		devNoAuth:   a.DevNoAuth,
	}, session))
}

// uiTokenMinter is what POST /ui/auth/token needs to hand out a token of its
// own: the renewer that re-mints a still-valid user token (as
// /api/v2/auth/token/renew does), the access token TTL and the session
// ceiling, and whether authentication is off.
type uiTokenMinter struct {
	renewer     TokenRenewer
	ttlSecs     int
	maxLifetime time.Duration
	devNoAuth   bool
}

// uiTokenRefusalNoAuth is the answer of the Generate Token dialog when
// authentication is off: there is no token to hand out, and none is needed.
const uiTokenRefusalNoAuth = "authentication is off on this server (dexaflow local), so API and CLI calls need no token"

// uiConfigHandler returns the UI ConfigResponse (Airflow 3.2.1 shape). It keeps
// every spec-required field present, with Dexaflow's values where it has one and
// the spec's defaults otherwise. theme is the operator's Chakra theme (#1289), or null when none
// is configured: required-but-nullable in the spec, read as "no custom
// theme". is_db_isolation_mode is intentionally absent: it is not
// part of the 3.2.1 ConfigResponse.
//
// autoRefreshIntervalSecs controls the SPA's polling cadence for DAG / DagRun
// state. A non-positive value falls back to DefaultUIAutoRefreshIntervalSeconds
// so a misconfigured env var cannot accidentally drop it to 0 (which would
// hammer the DB). See docs/configuration.md.
func uiConfigHandler(ui UIDeps) gin.HandlerFunc {
	instanceName, autoRefreshIntervalSecs := ui.InstanceName, ui.AutoRefreshIntervalSeconds
	if instanceName == "" {
		instanceName = "Dexaflow"
	}
	if autoRefreshIntervalSecs <= 0 {
		autoRefreshIntervalSecs = DefaultUIAutoRefreshIntervalSeconds
	}
	var alerts any = []any{}
	if len(ui.DashboardAlert) > 0 {
		alerts = ui.DashboardAlert
	}
	var externalLogName any
	if ui.ExternalLogURL != "" {
		externalLogName = ui.ExternalLogName
	}
	body := gin.H{
		"fallback_page_limit":             50,
		"auto_refresh_interval":           autoRefreshIntervalSecs,
		"hide_paused_dags_by_default":     ui.HidePausedDagsByDefault,
		"instance_name":                   instanceName,
		"enable_swagger_ui":               true,
		"require_confirmation_dag_change": ui.RequireConfirmationDagChange,
		"default_wrap":                    ui.DefaultWrap,
		"test_connection":                 "Enabled",
		"dashboard_alert":                 alerts,
		"show_external_log_redirect":      ui.ExternalLogURL != "",
		"external_log_name":               externalLogName,
		"theme":                           themeOrNull(ui.Theme),
		"multi_team":                      false,
	}
	if ui.RerunWithLatestVersion != nil {
		body["rerun_with_latest_version"] = *ui.RerunWithLatestVersion
	}
	return func(c *gin.Context) {
		c.JSON(http.StatusOK, body)
	}
}

// themeOrNull renders an unset theme as JSON null rather than as an empty
// raw message, which would not be valid JSON.
func themeOrNull(theme json.RawMessage) any {
	if len(theme) == 0 {
		return nil
	}
	return theme
}

// uiTokenHandler implements POST /ui/auth/token, the Generate Token dialog: it
// mints a new bearer token for an already-authenticated principal, as Airflow
// mints a new JWT. Per the spec the body carries no credentials (only an
// optional token_type, echoed back), so this is NOT the login endpoint:
// credential login is POST /auth/token. The new token is the renewal of the
// caller's own (the session cookie or the bearer), so it is a different token
// from the session, with the access token TTL, and refused past the session
// ceiling like any renewal; the session cookie is left as it is. Without a
// valid bearer or session cookie it answers 401, and with authentication off
// 409, since no token exists or is needed. Without a renewer wired (tests) it
// hands back the caller's own token with its remaining lifetime. The response
// is GenerateTokenResponse (access_token, token_type, expires_in_seconds).
// See docs/ui-compatibility.md.
func uiTokenHandler(m uiTokenMinter, session sessionCookieSpec) gin.HandlerFunc {
	ttl := time.Duration(m.ttlSecs) * time.Second
	return func(c *gin.Context) {
		if m.devNoAuth {
			AbortProblem(c, http.StatusConflict, "conflict", uiTokenRefusalNoAuth)
			return
		}
		if _, ok := UserFromContext(c); !ok {
			AbortProblem(c, http.StatusUnauthorized, "unauthorized", "no authenticated user")
			return
		}
		tokenType, ok := uiTokenType(c)
		if !ok {
			return
		}
		var token string
		for _, cand := range candidateTokens(c, session.readNames()...) {
			if cand != "" {
				token = cand
				break
			}
		}
		if token == "" {
			AbortProblem(c, http.StatusUnauthorized, "unauthorized", "no bearer token")
			return
		}
		if m.renewer != nil {
			minted, ok := m.mint(c, token, ttl)
			if !ok {
				return
			}
			token = minted
		}
		c.JSON(http.StatusOK, gin.H{
			"access_token":       token,
			"token_type":         tokenType,
			"expires_in_seconds": remainingSecs(token, m.ttlSecs),
		})
	}
}

// remainingSecs is the time left before token expires, read from its own exp
// claim (a renewal near the session ceiling ends before a full TTL), or
// fallback when the token carries none.
func remainingSecs(token string, fallback int) int {
	var claims jwt.RegisteredClaims
	if _, _, err := jwt.NewParser().ParseUnverified(token, &claims); err == nil && claims.ExpiresAt != nil {
		return max(int(time.Until(claims.ExpiresAt.Time).Seconds()), 0)
	}
	return fallback
}

// uiTokenType reads the Generate Token body: an optional token_type, api (the
// default) or cli. It answers 422 itself for anything else.
func uiTokenType(c *gin.Context) (string, bool) {
	var body struct {
		TokenType string `json:"token_type"`
	}
	if c.Request.ContentLength != 0 {
		if err := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 1<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", "the body must be a JSON object with an optional token_type, api or cli")
			return "", false
		}
	}
	switch body.TokenType {
	case "":
		return "api", true
	case "api", "cli":
		return body.TokenType, true
	}
	AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", "token_type must be api or cli")
	return "", false
}

// mint renews token into a new one, answering the refusal itself when the
// session cannot give one: 503 when the store could not judge it, 401 when it
// is invalid or past the session ceiling.
func (m uiTokenMinter) mint(c *gin.Context, token string, ttl time.Duration) (string, bool) {
	minted, ok, err := m.renewer.RenewUserToken(c.Request.Context(), token, ttl, m.maxLifetime)
	switch {
	case err != nil && authUnavailable(err):
		abortAuthUnavailable(c, err)
	case err != nil:
		abortAuth(c, http.StatusUnauthorized, tokenRefusalReason(err), "unauthorized", "a token cannot be made from this session; log in again", err)
	case !ok:
		abortAuth(c, http.StatusUnauthorized, reasonSessionLifetime, "unauthorized", "session lifetime exceeded; log in again", nil)
	default:
		return minted, true
	}
	return "", false
}

// uiMeHandler returns the authenticated user (AuthenticatedMeResponse).
func uiMeHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		user, ok := UserFromContext(c)
		if !ok {
			AbortProblem(c, http.StatusUnauthorized, "unauthorized", "no authenticated user")
			return
		}
		roles := user.Roles
		if roles == nil {
			roles = []string{}
		}
		// display_name is the Airflow 3.4 user menu label.
		c.JSON(http.StatusOK, gin.H{"id": user.ID, "username": user.Email, "display_name": user.Email, "roles": roles})
	}
}

// uiMenusHandler returns the menu sections Dexaflow backs, filtered to those the
// current user is authorized for, so the UI hides both unbacked sections and
// sections the caller lacks permission to use (MenuItemCollectionResponse).
func uiMenusHandler(pools bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		user, ok := UserFromContext(c)
		if !ok {
			AbortProblem(c, http.StatusUnauthorized, "unauthorized", "no authenticated user")
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"authorized_menu_items": authorizedMenuItems(user, pools),
			"extra_menu_items":      []any{},
		})
	}
}

// uiNoRoute is the engine's NoRoute handler, mirroring Airflow's catch-all. An
// unimplemented /ui path degrades gracefully (empty body for reads, 501 hint for
// writes). An unmatched /api path is a 404. Any other GET falls back to the SPA
// shell so the React router can handle client-side routes; without a UI server,
// or for non-GET, it is a 404.
func uiNoRoute(uiSrv UIServer, authn auth.Authenticator, devNoAuth bool, session sessionCookieSpec, hosts *hostBinding) gin.HandlerFunc {
	return func(c *gin.Context) {
		path := c.Request.URL.Path
		switch {
		case strings.HasPrefix(path, "/ui/"):
			if c.Request.Method == http.MethodGet {
				c.JSON(http.StatusOK, gin.H{})
				return
			}
			AbortProblem(c, http.StatusNotImplemented, "not implemented",
				"this action is not available in Dexaflow yet")
			return
		case strings.HasPrefix(path, "/api/"):
			AbortProblem(c, http.StatusNotFound, "not found", "API route not found")
			return
		}
		if uiSrv != nil && c.Request.Method == http.MethodGet {
			// Gate the SPA shell: an unauthenticated visitor must NOT see the
			// app rendered behind the login screen. Without this, the SPA shell
			// loads, mounts the authenticated layout, and fires its data calls
			// (which 401) before redirecting: flashing the whole UI and lighting
			// the log with 401s. Redirecting here keeps the shell off-screen until
			// there is a valid session. Skipped under dev no-auth.
			//
			// Fail-closed: only a verified session reaches the shell. A session
			// that could not be checked because the store was unreachable gets a
			// static outage page instead of the login redirect (#1099), since the
			// login cannot work during the outage either.
			if !devNoAuth {
				if verdict := shellSession(c, authn, session, hosts); verdict != shellVerified {
					refuseShell(c, verdict, session, hosts, path)
					return
				}
			}
			uiSrv.Index(c.Writer, basePath(c.Request.Context())+"/")
			return
		}
		AbortProblem(c, http.StatusNotFound, "not found", "no such resource")
	}
}

// shellVerdict is what the SPA shell gate learned about a request's session.
type shellVerdict int

const (
	// shellNoSession: no candidate token authenticated, and none failed for
	// want of the store. The visitor signs in.
	shellNoSession shellVerdict = iota
	// shellUnverified: no candidate authenticated, and at least one could not
	// be checked because the store was unreachable (authUnavailable).
	shellUnverified
	// shellVerified: a candidate authenticated. Only this serves the shell.
	shellVerified
)

// refuseShell answers a SPA route whose session was not verified: the outage
// page when it could not be checked, the login redirect otherwise.
func refuseShell(c *gin.Context, verdict shellVerdict, session sessionCookieSpec, hosts *hostBinding, path string) {
	if verdict == shellUnverified {
		// The cookie is kept: it was never judged, and clearing it would
		// sign out a session that may be valid once the store answers.
		serveOutagePage(c)
		return
	}
	if hosts != nil {
		// The cookie may be a valid session of another tenant
		// than this host's (#1463); it can never work here.
		clearSessionCookie(c, session)
	}
	// next is the browser's own path (#1145).
	c.Redirect(http.StatusFound, "/api/v2/auth/login?next="+url.QueryEscape(withBasePath(c.Request.Context(), path)))
}

// shellSession reports what the request's tokens (bearer or the session cookie
// named cookieName) say about its session: the same check JWTAuth applies to
// data routes, reused to gate the SPA shell so the gate and the data plane
// agree on what "logged in" means. That includes the host binding (#1463): a
// session cookie of another tenant than the host's does not count. And, like
// JWTAuth, a candidate that could not be checked decides the answer only when
// no other candidate authenticates.
func shellSession(c *gin.Context, authn auth.Authenticator, session sessionCookieSpec, hosts *hostBinding) shellVerdict {
	if authn == nil {
		return shellNoSession
	}
	verdict := shellNoSession
	fromHeader := bearerToken(c.GetHeader("Authorization")) != ""
	for i, token := range candidateTokens(c, session.readNames()...) {
		u, err := authn.Authenticate(c.Request.Context(), token)
		if err != nil {
			if authUnavailable(err) {
				verdict = shellUnverified
			}
			continue
		}
		// Same rule as JWTAuth: a principal with no tenant is no session, so
		// the shell gate and the data plane never disagree about it.
		if u.TenantID == "" {
			continue
		}
		if (fromHeader && i == 0) || hosts.allows(c, u.TenantID) {
			return shellVerified
		}
	}
	return verdict
}
