package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/readroute"
)

// A request that writes, and a read that carries the recent-write cookie,
// read the primary; a plain read does not (#2331).
func TestPrimaryReadsAfterWrites(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var primary bool
	r := gin.New()
	r.Use(PrimaryReadsAfterWrites(false))
	h := func(c *gin.Context) {
		primary = readroute.IsPrimary(c.Request.Context())
		c.Status(http.StatusNoContent)
	}
	r.GET("/x", h)
	r.PATCH("/x", h)

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/x", http.NoBody))
	if primary {
		t.Error("a plain GET must read the replica")
	}

	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodPatch, "/x", http.NoBody))
	if !primary {
		t.Error("a PATCH must read the primary")
	}
	cookies := w.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != recentWriteCookie || cookies[0].MaxAge != recentWriteSeconds {
		t.Fatalf("a write must set the recent-write cookie, got %v", cookies)
	}

	w = httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/x", http.NoBody)
	req.AddCookie(cookies[0])
	r.ServeHTTP(w, req)
	if !primary {
		t.Error("a GET right after a write must read the primary")
	}
}
