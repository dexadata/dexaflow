package api

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// TestWarnIgnoredForwardedForOnce: an X-Forwarded-For from a private peer the
// server does not trust is warned about once, however many requests carry it;
// a trusted proxy's header and a public peer's header are never warned about.
func TestWarnIgnoredForwardedForOnce(t *testing.T) {
	gin.SetMode(gin.TestMode)
	serve := func(trusted []string, requests ...[2]string) string {
		var buf bytes.Buffer
		r := gin.New()
		if err := r.SetTrustedProxies(trusted); err != nil {
			t.Fatal(err)
		}
		r.Use(WarnIgnoredForwardedFor(slog.New(slog.NewTextHandler(&buf, nil)), trusted))
		r.GET("/x", func(c *gin.Context) { c.Status(http.StatusNoContent) })
		for _, rq := range requests {
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/x", http.NoBody)
			req.RemoteAddr = rq[0]
			if rq[1] != "" {
				req.Header.Set("X-Forwarded-For", rq[1])
			}
			r.ServeHTTP(httptest.NewRecorder(), req)
		}
		return buf.String()
	}

	got := serve(nil, [2]string{"10.4.0.7:1234", "203.0.113.5"}, [2]string{"10.4.0.8:1234", "203.0.113.6"})
	if n := strings.Count(got, "ignoring X-Forwarded-For"); n != 1 {
		t.Fatalf("two ignored headers from private peers must warn once, warned %d times:\n%s", n, got)
	}
	if !strings.Contains(got, "peer=10.4.0.7") {
		t.Errorf("the warning must name the peer:\n%s", got)
	}
	for name, out := range map[string]string{
		"trusted proxy":                    serve([]string{"10.0.0.0/8"}, [2]string{"10.4.0.7:1234", "203.0.113.5"}),
		"trusted proxy, unparsable header": serve([]string{"10.4.0.7"}, [2]string{"10.4.0.7:1234", "203.0.113.5:443"}),
		"public peer":                      serve(nil, [2]string{"198.51.100.9:1234", "203.0.113.5"}),
		"no forwarded header":              serve(nil, [2]string{"10.4.0.7:1234", ""}),
	} {
		if strings.Contains(out, "ignoring X-Forwarded-For") {
			t.Errorf("%s: must not warn:\n%s", name, out)
		}
	}
}
