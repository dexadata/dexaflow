package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

// TestCookieChangeFromAnotherOriginIsRefused: a state-changing request the
// session cookie alone authorizes is refused with 403 when the browser says it
// came from another origin, a sibling subdomain (same-site) included; the
// same request with the token in the Authorization header, a read, and a
// same-origin or header-less change all pass (#2680).
func TestCookieChangeFromAnotherOriginIsRefused(t *testing.T) {
	gin.SetMode(gin.TestMode)
	authn := &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}}
	r := gin.New()
	r.Use(JWTAuth(authn))
	r.POST("/api/v2/x", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	r.DELETE("/api/v2/x", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	r.GET("/api/v2/x", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	for _, tc := range []struct {
		name, method, site string
		bearer             bool
		want               int
	}{
		{"cookie post from a sibling subdomain", http.MethodPost, "same-site", false, http.StatusForbidden},
		{"cookie post from another site", http.MethodPost, "cross-site", false, http.StatusForbidden},
		{"cookie delete from a sibling subdomain", http.MethodDelete, "same-site", false, http.StatusForbidden},
		{"bearer post from a sibling subdomain", http.MethodPost, "same-site", true, http.StatusNoContent},
		{"cookie post from the same origin", http.MethodPost, "same-origin", false, http.StatusNoContent},
		{"cookie post typed by the user", http.MethodPost, "none", false, http.StatusNoContent},
		{"cookie post without fetch metadata", http.MethodPost, "", false, http.StatusNoContent},
		{"cookie read from another site", http.MethodGet, "cross-site", false, http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(context.Background(), tc.method, "/api/v2/x", http.NoBody)
			if tc.bearer {
				req.Header.Set("Authorization", "Bearer tok")
			} else {
				req.AddCookie(&http.Cookie{Name: authTokenCookie, Value: "tok"})
			}
			if tc.site != "" {
				req.Header.Set("Sec-Fetch-Site", tc.site)
			}
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Fatalf("got %d, want %d (%s)", w.Code, tc.want, w.Body.String())
			}
		})
	}
}
