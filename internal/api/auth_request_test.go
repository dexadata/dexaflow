package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
)

// auditedLoginServer is a server whose password sign-ins are audited.
func auditedLoginServer(audit *fakeAuthAudit) http.Handler {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Auth: AuthDeps{
			Authenticator: credAuthn{},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
			TokenTTLSecs:  3600,
			AuthAudit:     audit,
		},
	})
}

func postLogin(h http.Handler, body, userAgent string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/auth/token", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)
	req.RemoteAddr = "203.0.113.9:4000"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestLoginAuditRecordsTheClient (#2690): a sign-in's audit record carries the
// client address and a bounded User-Agent, and a long username is cut to the
// length an address can have.
func TestLoginAuditRecordsTheClient(t *testing.T) {
	audit := &fakeAuthAudit{}
	h := auditedLoginServer(audit)
	longUser := strings.Repeat("u", 400) + "@example.com"
	ua := "curl/8 " + strings.Repeat("é", 300)
	if rec := postLogin(h, `{"username":"`+longUser+`","password":"wrong"}`, ua); rec.Code != http.StatusUnauthorized {
		t.Fatalf("login = %d %s, want 401", rec.Code, rec.Body.String())
	}
	if len(audit.events) != 1 {
		t.Fatalf("audit events = %+v, want one", audit.events)
	}
	ev := audit.events[0]
	if ev.extra["client_ip"] != "203.0.113.9" {
		t.Errorf("client_ip = %q, want 203.0.113.9", ev.extra["client_ip"])
	}
	if got := ev.extra["user_agent"]; len(got) > maxAuditUserAgent || !strings.HasPrefix(got, "curl/8 é") || !strings.HasSuffix(got, "é") {
		t.Errorf("user_agent = %q (%d bytes), want the start cut at a character within %d bytes", got, len(got), maxAuditUserAgent)
	}
	if len(ev.email) != maxAuditEmail || !strings.HasPrefix(ev.email, "uuu") {
		t.Errorf("email kept %d bytes, want %d", len(ev.email), maxAuditEmail)
	}
}

// TestLoginRefusesALargeBody: a sign-in body over 8 KiB is refused with 413
// before the handler reads it, and nothing is audited.
func TestLoginRefusesALargeBody(t *testing.T) {
	audit := &fakeAuthAudit{}
	h := auditedLoginServer(audit)
	big := `{"username":"a@example.com","password":"` + strings.Repeat("p", maxAuthRequestBody) + `"}`
	if rec := postLogin(h, big, "ua"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("large login body = %d, want 413", rec.Code)
	}
	if len(audit.events) != 0 {
		t.Errorf("a refused body was audited: %+v", audit.events)
	}
	if rec := postLogin(h, `{"username":"a@example.com","password":"right"}`, "ua"); rec.Code != http.StatusOK {
		t.Errorf("a normal login = %d %s, want 200", rec.Code, rec.Body.String())
	}
	prefix := `{"username":"a@example.com","password":"right","pad":"`
	exact := prefix + strings.Repeat("p", maxAuthRequestBody-len(prefix)-2) + `"}`
	if len(exact) != maxAuthRequestBody {
		t.Fatalf("test body is %d bytes, want %d", len(exact), maxAuthRequestBody)
	}
	if rec := postLogin(h, exact, "ua"); rec.Code != http.StatusOK {
		t.Errorf("a login body of exactly the limit = %d, want 200", rec.Code)
	}
}

// TestLoginCutsAChunkedBodyAtTheLimit: a body without a Content-Length is
// read at most up to the limit and refused with 413, like a declared one.
func TestLoginCutsAChunkedBodyAtTheLimit(t *testing.T) {
	h := auditedLoginServer(&fakeAuthAudit{})
	big := `{"username":"a@example.com","password":"` + strings.Repeat("p", maxAuthRequestBody) + `"}`
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/auth/token", strings.NewReader(big))
	req.ContentLength = -1
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("chunked large login body = %d, want 413", rec.Code)
	}
}

// TestClientAuditWriterKeepsCallerValues: values the handler set win, a nil
// writer stays nil, and a context without a client adds nothing.
func TestClientAuditWriterKeepsCallerValues(t *testing.T) {
	if withClientAudit(nil) != nil {
		t.Error("a nil writer must stay nil")
	}
	audit := &fakeAuthAudit{}
	w := withClientAudit(withClientAudit(audit))
	if _, twice := w.(clientAuditWriter).next.(clientAuditWriter); twice {
		t.Error("wrapping twice nested the writer")
	}
	ctx := context.WithValue(context.Background(), auditClientKey{}, auditClient{ip: "10.0.0.1", userAgent: "ua"})
	extra := map[string]string{"client_ip": "set-by-handler"}
	if err := w.RecordAuthEvent(ctx, "t", "", "a", "e", "o", extra); err != nil {
		t.Fatal(err)
	}
	if audit.events[0].extra["client_ip"] != "set-by-handler" || audit.events[0].extra["user_agent"] != "ua" {
		t.Errorf("extra = %v", audit.events[0].extra)
	}
	if extra["user_agent"] != "" {
		t.Error("the caller's map was changed")
	}
	if err := w.RecordAuthEvent(context.Background(), "t", "", "a", "e", "o", nil); err != nil {
		t.Fatal(err)
	}
	if audit.events[1].extra != nil {
		t.Errorf("extra without a client = %v, want nil", audit.events[1].extra)
	}
}

func TestIdPErrorCode(t *testing.T) {
	for in, want := range map[string]string{
		"access_denied":                 "access_denied",
		"interaction_required":          "interaction_required",
		"<script>alert(1)</script>":     "scriptalert1script",
		"\x1b[31mred\n":                 "31mred",
		"":                              "invalid",
		"!!!":                           "invalid",
		strings.Repeat("a", 200):        strings.Repeat("a", maxIDPErrorCode),
		"server_error description=oops": "server_errordescriptionoops",
		"azAZ09_-.":                     "azAZ09_-.",
		"`{@[/:~":                       "invalid",
		strings.Repeat("b", maxIDPErrorCode-1) + "!c": strings.Repeat("b", maxIDPErrorCode-1) + "c",
	} {
		if got := idpErrorCode(in); got != want {
			t.Errorf("idpErrorCode(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTruncateUTF8(t *testing.T) {
	for _, c := range []struct {
		in   string
		n    int
		want string
	}{
		{"abc", 5, "abc"},
		{"abc", 3, "abc"},
		{"abcd", 3, "abc"},
		{"aé", 2, "a"},
		{"éé", 3, "é"},
		{"a\xffbcdef", 4, "a\xffbc"},
		{"a\x80\x80\x80\x80\x80", 5, "a\x80"},
		{"\x80\x80", 1, ""},
		{"ab€", 4, "ab"},
		{"", 0, ""},
	} {
		if got := truncateUTF8(c.in, c.n); got != c.want {
			t.Errorf("truncateUTF8(%q, %d) = %q, want %q", c.in, c.n, got, c.want)
		}
	}
}
