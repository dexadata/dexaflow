package api

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
// Location and cookie Path the handler writes are put under the prefix; an
// absolute or already prefixed URL is kept.
func TestMountAtBasePathRewritesRedirectsAndCookies(t *testing.T) {
	for loc, want := range map[string]string{
		"/dags":                    "/dexaflow/dags",
		"/dexaflow/dags/etl":       "/dexaflow/dags/etl",
		"/dexaflow?a=1":            "/dexaflow?a=1",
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
	if got := underBasePath("/dexaflow", "/dexaflow/dags"); got != "/dexaflow/dags" {
		t.Errorf("a next already under the prefix became %q", got)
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
	if loc := rec.Header().Get("Location"); rec.Code != http.StatusFound || !strings.HasPrefix(loc, "/dexaflow/api/v2/auth/login") {
		t.Errorf("anonymous prefixed shell = %d to %q, want the prefixed sign-in", rec.Code, loc)
	}
}

// TestIDEPageUnderABasePath (#1145): the editor's API and Monaco URLs follow
// the prefix.
func TestIDEPageUnderABasePath(t *testing.T) {
	page := string(idePageUnder("/dexaflow"))
	if strings.Contains(page, `"/api/v2/`) || strings.Contains(page, `"/ide/vs"`) || !strings.Contains(page, `"/dexaflow/api/v2/ide/tree"`) {
		t.Error("the prefixed editor page still calls root URLs")
	}
	if !bytes.Equal(idePageUnder(""), idePageHTML) {
		t.Error("the editor page at the root changed")
	}
}
