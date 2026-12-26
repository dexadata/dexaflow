package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

func uiTokenServer(renewer TokenRenewer, devNoAuth bool) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator:        &fakeAuthn{user: &auth.User{ID: "u1", Email: "admin@leoflow.local", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:          auth.NewRateLimiter(100, time.Minute),
			TokenRenewer:         renewer,
			TokenTTLSecs:         900,
			TokenMaxLifetimeSecs: 3600,
			DevNoAuth:            devNoAuth,
		},
	})
}

func postUIToken(srv *gin.Engine, body string, cookie string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/ui/auth/token", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if cookie != "" {
		req.AddCookie(&http.Cookie{Name: "_token", Value: cookie})
	}
	req.Host = "localhost:8080"
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// The Generate Token dialog gets a token of its own, as Airflow mints a new
// JWT, never the session cookie's value (#2915).
func TestUITokenMintsANewTokenFromTheSession(t *testing.T) {
	renewer := &fakeRenewer{renewed: "minted-jwt", ok: true}
	srv := uiTokenServer(renewer, false)
	for _, kind := range []string{"api", "cli"} {
		rec := postUIToken(srv, `{"token_type":"`+kind+`"}`, "session-jwt")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s token = %d (%s)", kind, rec.Code, rec.Body.String())
		}
		var got struct {
			AccessToken string `json:"access_token"`
			TokenType   string `json:"token_type"`
			ExpiresIn   int    `json:"expires_in_seconds"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.AccessToken != "minted-jwt" || got.TokenType != kind || got.ExpiresIn != 900 {
			t.Errorf("%s token answer = %+v, want minted-jwt, %s, 900", kind, got, kind)
		}
		if renewer.gotToken != "session-jwt" || renewer.gotTTL != 900*time.Second || renewer.gotMax != time.Hour {
			t.Errorf("renewer got %q ttl %v max %v", renewer.gotToken, renewer.gotTTL, renewer.gotMax)
		}
		for _, ck := range rec.Result().Cookies() {
			if ck.Name == "_token" {
				t.Errorf("the session cookie must stay as it is, got Set-Cookie %q", ck.Value)
			}
		}
	}
}

func TestUITokenRefusals(t *testing.T) {
	cases := []struct {
		name     string
		renewer  *fakeRenewer
		noAuth   bool
		body     string
		cookie   string
		want     int
		inDetail string
	}{
		{"authentication off", &fakeRenewer{renewed: "x", ok: true}, true, `{"token_type":"api"}`, "", http.StatusConflict, "need no token"},
		{"past the session ceiling", &fakeRenewer{ok: false}, false, `{}`, "session-jwt", http.StatusUnauthorized, "lifetime"},
		{"invalid session", &fakeRenewer{err: fmt.Errorf("bad signature: %w", auth.ErrInvalidToken)}, false, `{}`, "session-jwt", http.StatusUnauthorized, "log in again"},
		{"unknown token type", &fakeRenewer{renewed: "x", ok: true}, false, `{"token_type":"forever"}`, "session-jwt", http.StatusUnprocessableEntity, "api or cli"},
	}
	for _, tc := range cases {
		rec := postUIToken(uiTokenServer(tc.renewer, tc.noAuth), tc.body, tc.cookie)
		if rec.Code != tc.want || !strings.Contains(rec.Body.String(), tc.inDetail) {
			t.Errorf("%s: = %d %s, want %d with %q", tc.name, rec.Code, rec.Body.String(), tc.want, tc.inDetail)
		}
	}
}
