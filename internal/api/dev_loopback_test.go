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
