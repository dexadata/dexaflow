package api

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// prefixed sends a request to h mounted under /dexaflow.
func prefixed(h http.Handler, method, path string, cookie *http.Cookie) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, http.NoBody)
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	MountAtBasePath("/dexaflow", h).ServeHTTP(rec, req)
	return rec
}

// TestMountAtBasePathRoutesUnderThePrefix (#1145): a request under the prefix
// reaches the handler with the prefix stripped; the probes answer at the
// root; the bare prefix redirects to its slash form; anything else is 404.
func TestMountAtBasePathRoutesUnderThePrefix(t *testing.T) {
	var seen string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.URL.Path + "|" + basePath(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	cases := []struct {
		path, seen string
		code       int
	}{
		{"/dexaflow/api/v2/dags", "/api/v2/dags|/dexaflow", http.StatusOK},
		{"/dexaflow/", "/|/dexaflow", http.StatusOK},
		{"/healthz", "/healthz|", http.StatusOK},
		{"/readyz", "/readyz|", http.StatusOK},
		{"/api/v2/dags", "", http.StatusNotFound},
		{"/dexaflowx/api", "", http.StatusNotFound},
	}
	for _, tc := range cases {
		seen = ""
		rec := prefixed(h, http.MethodGet, tc.path, nil)
		if rec.Code != tc.code || seen != tc.seen {
			t.Errorf("%s: %d, handler saw %q; want %d, %q", tc.path, rec.Code, seen, tc.code, tc.seen)
		}
	}
	if rec := prefixed(h, http.MethodGet, "/dexaflow?x=1", nil); rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "/dexaflow/?x=1" {
		t.Errorf("bare prefix = %d to %q, want 301 to /dexaflow/?x=1", rec.Code, rec.Header().Get("Location"))
	}
	if got := MountAtBasePath("", h); got == nil {
		t.Fatal("an empty prefix must return the handler")
	}
}

// TestMountAtBasePathRewritesRedirectsAndCookies (#1145): the root-relative
// Location and cookie Path the handler writes are put under the prefix,
// always: the handler only sees the stripped path space, so a route that
// itself starts with the prefix (/dexaflow/api-tokens under /dexaflow) is
// prefixed too. An absolute or protocol-relative URL is kept.
func TestMountAtBasePathRewritesRedirectsAndCookies(t *testing.T) {
	for loc, want := range map[string]string{
		"/dags":                    "/dexaflow/dags",
		"/dexaflow/api-tokens":     "/dexaflow/dexaflow/api-tokens",
		"/dexaflow?a=1":            "/dexaflow/dexaflow?a=1",
		"https://idp.example/auth": "https://idp.example/auth",
		"//evil.example/x":         "//evil.example/x",
		"/dexaflowx":               "/dexaflow/dexaflowx",
	} {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.SetCookie(w, &http.Cookie{Name: "_token", Value: "v", Path: "/", HttpOnly: true})
			http.SetCookie(w, &http.Cookie{Name: "_oidc_state", Value: "s", Path: "/api/v2/auth/"})
			http.Redirect(w, r, loc, http.StatusFound)
		})
		rec := prefixed(h, http.MethodGet, "/dexaflow/api/v2/auth/login", nil)
		if got := rec.Header().Get("Location"); got != want {
			t.Errorf("Location %q became %q, want %q", loc, got, want)
		}
		cookies := strings.Join(rec.Header().Values("Set-Cookie"), "\n")
		if !strings.Contains(cookies, "_token=v; Path=/dexaflow;") || !strings.Contains(cookies, "_oidc_state=s; Path=/dexaflow/api/v2/auth/") {
			t.Errorf("cookies = %q, want their paths under /dexaflow", cookies)
		}
	}
}

// TestMountAtBasePathKeepsStreaming: a streamed response (a live log tail)
// still flushes through the wrapper.
func TestMountAtBasePathKeepsStreaming(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("Flush through the base path writer: %v", err)
		}
	})
	prefixed(h, http.MethodGet, "/dexaflow/x", nil)
}

// TestLoginPageUnderABasePath (#1145): the sign-in page served under a prefix
// posts to the prefixed /auth/token, returns to a prefixed page, and its SSO
// control starts the prefixed flow, while at the root it is unchanged.
func TestLoginPageUnderABasePath(t *testing.T) {
	body := prefixed(loginServer(), http.MethodGet, "/dexaflow/api/v2/auth/login", nil).Body.String()
	for _, want := range []string{`fetch('/dexaflow/auth/token'`, `const next = '/dexaflow/'`} {
		if !strings.Contains(body, want) {
			t.Errorf("prefixed login page lacks %s", want)
		}
	}
	body = anonGet(loginServer(), "/api/v2/auth/login").Body.String()
	if !strings.Contains(body, `fetch('/auth/token'`) || !strings.Contains(body, `const next = '/'`) {
		t.Error("the login page at the root changed")
	}
	// next arrives in the browser's path space and is written back in it.
	for next, want := range map[string]string{
		"/dexaflow/dags":                "/dexaflow/dags",
		"/dexaflow/dexaflow/api-tokens": "/dexaflow/dexaflow/api-tokens",
		"/elsewhere":                    "/dexaflow/",
	} {
		body = prefixed(loginServer(), http.MethodGet, "/dexaflow/api/v2/auth/login?next="+url.QueryEscape(next), nil).Body.String()
		if !strings.Contains(body, "const next = '"+want+"'") {
			t.Errorf("next %q: the page does not return to %q", next, want)
		}
	}
}

// TestRequestNextUnderABasePath (#1145): a next the browser sent is moved
// into the server's path space; one outside the prefix goes to the root.
func TestRequestNextUnderABasePath(t *testing.T) {
	for next, want := range map[string]string{
		"/dexaflow/dags?x=1":            "/dags?x=1",
		"/dexaflow":                     "/",
		"/dexaflow/":                    "/",
		"/dexaflow/dexaflow/api-tokens": "/dexaflow/api-tokens",
		"/dexaflowx":                    "/",
		"/dags":                         "/",
		"https://evil.example/x":        "/",
	} {
		if got := appNext("/dexaflow", next); got != want {
			t.Errorf("appNext(%q) = %q, want %q", next, got, want)
		}
	}
	if got := appNext("", "/dags"); got != "/dags" {
		t.Errorf("without a prefix next became %q", got)
	}
}

// TestSPAShellUnderABasePath (#1145): the SPA shell's base href is the
// prefix, so the bundle's API client and router live under it.
func TestSPAShellUnderABasePath(t *testing.T) {
	rec := prefixed(uiServer(), http.MethodGet, "/dexaflow/dags", &http.Cookie{Name: authTokenCookie, Value: "valid"})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `<base href="/dexaflow/"`) {
		t.Errorf("prefixed shell = %d, want base href /dexaflow/", rec.Code)
	}
	rec = prefixed(uiServer(), http.MethodGet, "/dexaflow/dags", nil)
	if loc := rec.Header().Get("Location"); rec.Code != http.StatusFound || loc != "/dexaflow/api/v2/auth/login?next=%2Fdexaflow%2Fdags" {
		t.Errorf("anonymous prefixed shell = %d to %q, want the prefixed sign-in returning to /dexaflow/dags", rec.Code, loc)
	}
}

// TestIDEPageUnderABasePath (#1145): the editor's API and Monaco URLs follow
// the prefix.
func TestIDEPageUnderABasePath(t *testing.T) {
	page := string(idePageUnder("/dexaflow"))
	if strings.Contains(page, `"/api/`) || strings.Contains(page, `"/ide/`) || !strings.Contains(page, `"/dexaflow/api/v2/ide/tree"`) || !strings.Contains(page, `"/dexaflow/ide/vs/loader.js"`) {
		t.Error("the prefixed editor page still calls root URLs")
	}
	if !bytes.Equal(idePageUnder(""), idePageHTML) {
		t.Error("the editor page at the root changed")
	}
}

// TestMountAtBasePathKeepsRawPathConsistent (#1145): an escaped path keeps a
// RawPath that matches the stripped Path, or none at all.
func TestMountAtBasePathKeepsRawPathConsistent(t *testing.T) {
	var path, raw string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, raw = r.URL.Path, r.URL.RawPath
		w.WriteHeader(http.StatusOK)
	})
	for in, want := range map[string][2]string{
		"/dexaflow/a%2Fb": {"/a/b", "/a%2Fb"},
		"/dexa%66low/x":   {"/x", ""},
	} {
		path, raw = "", ""
		prefixed(h, http.MethodGet, in, nil)
		if path != want[0] || raw != want[1] {
			t.Errorf("%s: handler saw %q (raw %q), want %q (%q)", in, path, raw, want[0], want[1])
		}
	}
}

// TestDeviceVerifyURIUnderABasePath (#1145): the device verification page
// keeps the path the OIDC callback is served under.
func TestDeviceVerifyURIUnderABasePath(t *testing.T) {
	for redirect, want := range map[string]string{
		"https://h.example/api/v2/auth/oidc/callback":          "https://h.example/api/v2/auth/device",
		"https://h.example/dexaflow/api/v2/auth/oidc/callback": "https://h.example/dexaflow/api/v2/auth/device",
		"https://h.example/custom/callback":                    "https://h.example/api/v2/auth/device",
	} {
		if got := deviceVerifyURI(redirect); got != want {
			t.Errorf("deviceVerifyURI(%q) = %q, want %q", redirect, got, want)
		}
	}
}

// TestPluginsUnderABasePath (#1145): the URLs the server gives the SPA for
// its own plugin files and the API tokens screen carry the prefix; a URL the
// operator wrote is kept.
func TestPluginsUnderABasePath(t *testing.T) {
	list := []gin.H{dexaflowPlugin(), {
		"name":           "p",
		"react_apps":     []gin.H{{"bundle_url": "/ui/plugins/p/app.js", "icon": nil}},
		"external_views": []gin.H{{"href": "https://docs.example/x", "icon": "/ui/plugins/p/i.svg", "icon_dark_mode": "/static/i.svg"}},
	}}
	got := pluginsUnder("/dexaflow", list)
	if href := got[0]["external_views"].([]gin.H)[0]["href"]; href != "/dexaflow"+apiTokensPagePath {
		t.Errorf("API tokens href = %v", href)
	}
	if b := got[1]["react_apps"].([]gin.H)[0]["bundle_url"]; b != "/dexaflow/ui/plugins/p/app.js" {
		t.Errorf("bundle_url = %v", b)
	}
	v := got[1]["external_views"].([]gin.H)[0]
	if v["href"] != "https://docs.example/x" || v["icon"] != "/dexaflow/ui/plugins/p/i.svg" || v["icon_dark_mode"] != "/static/i.svg" {
		t.Errorf("external view = %v", v)
	}
	if list[0]["external_views"].([]gin.H)[0]["href"] != apiTokensPagePath {
		t.Error("pluginsUnder changed the list it was given")
	}
	r := gin.New()
	registerUIPlugins(r, nil, true)
	body := prefixed(r, http.MethodGet, "/dexaflow/api/v2/plugins", nil).Body.String()
	if !strings.Contains(body, `"href":"/dexaflow`+apiTokensPagePath+`"`) {
		t.Errorf("prefixed /api/v2/plugins = %s", body)
	}
	body = anonGet(r, "/api/v2/plugins").Body.String()
	if !strings.Contains(body, `"href":"`+apiTokensPagePath+`"`) {
		t.Errorf("/api/v2/plugins at the root = %s", body)
	}
}

// TestSignOutUnderABasePathClearsTheRootCookie (#1145): an install moved
// under a prefix may still hold a session cookie set at "/" before the move.
// Signing out clears it too, or that cookie keeps the browser signed in.
func TestSignOutUnderABasePathClearsTheRootCookie(t *testing.T) {
	r := gin.New()
	r.GET("/api/v2/auth/logout", logoutHandler(sessionCookieSpec{}, "", nil))
	cookies := prefixed(r, http.MethodGet, "/dexaflow/api/v2/auth/logout", nil).Header().Values("Set-Cookie")
	var under, root bool
	for _, c := range cookies {
		if !strings.HasPrefix(c, authTokenCookie+"=;") || !strings.Contains(c, "Max-Age=0") {
			continue
		}
		under = under || strings.Contains(c, "Path=/dexaflow;")
		root = root || strings.Contains(c, "Path=/;")
	}
	if !under || !root {
		t.Errorf("sign-out cookies = %q, want the session cleared at /dexaflow and at /", cookies)
	}
	cookies = anonGet(r, "/api/v2/auth/logout").Header().Values("Set-Cookie")
	n := 0
	for _, c := range cookies {
		if strings.HasPrefix(c, authTokenCookie+"=;") {
			n++
		}
	}
	if n != 1 {
		t.Errorf("at the root sign-out sets %d session cookies, want 1: %q", n, cookies)
	}
}
