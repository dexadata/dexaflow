package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

// TestDevLoopbackOnly: in dev no-auth mode a request must be addressed to
// this machine, and a state-changing one must not come from another site, or
// a web page could drive the unauthenticated API through DNS rebinding or a
// cross-site form post.
func TestDevLoopbackOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(DevLoopbackOnly())
	r.Any("/x", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	for _, tc := range []struct {
		name, method, host string
		headers            map[string]string
		want               int
	}{
		{"localhost with port", http.MethodGet, "localhost:8088", nil, http.StatusNoContent},
		{"ipv4 loopback", http.MethodPost, "127.0.0.1:8088", nil, http.StatusNoContent},
		{"ipv6 loopback", http.MethodPost, "[::1]:8088", nil, http.StatusNoContent},
		{"name under localhost", http.MethodGet, "app.localhost:8088", nil, http.StatusNoContent},
		{"rebound name", http.MethodGet, "attacker.example:8088", nil, http.StatusForbidden},
		{"private address", http.MethodGet, "192.168.1.5:8088", nil, http.StatusForbidden},
		{"same-origin post", http.MethodPost, "localhost:8088", map[string]string{"Sec-Fetch-Site": "same-origin", "Origin": "http://localhost:8088"}, http.StatusNoContent},
		{"cross-site post", http.MethodPost, "localhost:8088", map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusForbidden},
		{"foreign origin post", http.MethodPost, "localhost:8088", map[string]string{"Origin": "https://attacker.example"}, http.StatusForbidden},
		{"null origin put", http.MethodPut, "localhost:8088", map[string]string{"Origin": "null"}, http.StatusForbidden},
		{"other local port", http.MethodPost, "localhost:8088", map[string]string{"Sec-Fetch-Site": "same-site", "Origin": "http://localhost:5173"}, http.StatusNoContent},
		{"cross-site get", http.MethodGet, "localhost:8088", map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusNoContent},
		{"uppercase trailing dot", http.MethodGet, "LOCALHOST.:8088", nil, http.StatusNoContent},
		{"ipv4-mapped loopback", http.MethodGet, "[::ffff:127.0.0.1]:8088", nil, http.StatusNoContent},
		{"name ending in localhost", http.MethodGet, "evillocalhost:8088", nil, http.StatusForbidden},
		{"localhost as a subdomain", http.MethodGet, "localhost.attacker.example:8088", nil, http.StatusForbidden},
		{"unspecified address", http.MethodGet, "0.0.0.0:8088", nil, http.StatusForbidden},
		{"foreign origin patch", http.MethodPatch, "localhost:8088", map[string]string{"Origin": "http://localhost.attacker.example"}, http.StatusForbidden},
		{"foreign origin delete", http.MethodDelete, "localhost:8088", map[string]string{"Origin": "http://evillocalhost"}, http.StatusForbidden},
		{"head from another site", http.MethodHead, "localhost:8088", map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(context.Background(), tc.method, "/x", http.NoBody)
			req.Host = tc.host
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Fatalf("got %d, want %d (%s)", w.Code, tc.want, w.Body.String())
			}
		})
	}
}

// TestDevNoAuthServerRefusesARebound: the server built in dev no-auth mode
// runs the guard, so a request addressed to another name never reaches the
// bypass that would answer it as an admin.
func TestDevNoAuthServerRefusesARebound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Auth:          AuthDeps{Authenticator: credAuthn{}, DevNoAuth: true, TokenTTLSecs: 900},
	})
	for host, want := range map[string]int{"attacker.example:8088": http.StatusForbidden, "localhost:8088": http.StatusOK} {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", http.NoBody)
		req.Host = host
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != want {
			t.Errorf("GET /healthz addressed to %s = %d, want %d (%s)", host, w.Code, want, w.Body.String())
		}
	}
}
