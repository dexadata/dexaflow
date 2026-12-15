package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

// maxAuthRequestBody caps the body of a sign-in or renewal request (#2690).
// Credentials and a renewal fit in far less; a larger body is refused before
// any of it is read.
const maxAuthRequestBody = 8 << 10

// Limits on what an auth audit record keeps of values the client chose.
const (
	// maxAuditEmail is the longest address an auth audit record stores: an
	// email address is at most 254 characters, so longer input is not one.
	maxAuditEmail = 254
	// maxAuditUserAgent is how much of the User-Agent a record keeps.
	maxAuditUserAgent = 256
)

// auditClientKey keys the caller's address and User-Agent in a request
// context, for the auth audit records the request writes.
type auditClientKey struct{}

// auditClient is who sent a sign-in request.
type auditClient struct{ ip, userAgent string }

// authRequest guards the sign-in and renewal routes: it refuses a request
// body over maxAuthRequestBody with 413, whether or not the client declared
// its length, before the handler parses any of it (#2690).
func authRequest() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.ContentLength > maxAuthRequestBody {
			AbortProblem(c, http.StatusRequestEntityTooLarge, "Request body too large", bodyTooLargeDetail(maxAuthRequestBody))
			return
		}
		if c.Request.Body != nil && c.Request.Body != http.NoBody {
			body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxAuthRequestBody))
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				AbortProblem(c, http.StatusRequestEntityTooLarge, "Request body too large", bodyTooLargeDetail(maxAuthRequestBody))
				return
			}
			if err != nil {
				AbortProblem(c, http.StatusBadRequest, "bad request", "the request body could not be read")
				return
			}
			c.Request.Body = io.NopCloser(bytes.NewReader(body))
		}
		c.Next()
	}
}

// auditClientContext records the client address and User-Agent in the
// request context, for the auth audit records any route writes: sign-in, the
// CLI and device sign-in, the CI exchange, an issuer's handoff (#2690).
func auditClientContext() gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := context.WithValue(c.Request.Context(), auditClientKey{}, auditClient{ip: c.ClientIP(), userAgent: c.Request.UserAgent()})
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

// clientAuditWriter adds the caller's address and User-Agent, when the
// request recorded them, to every auth audit record, and cuts the values the
// client chose to a bounded length.
type clientAuditWriter struct{ next AuthAuditWriter }

// withClientAudit wraps w; a nil w stays nil, so callers keep their nil check.
func withClientAudit(w AuthAuditWriter) AuthAuditWriter {
	if w == nil {
		return nil
	}
	if _, done := w.(clientAuditWriter); done {
		return w
	}
	return clientAuditWriter{next: w}
}

// RecordAuthEvent records the event through the wrapped writer.
func (w clientAuditWriter) RecordAuthEvent(ctx context.Context, tenant, actorUserID, action, email, outcome string, extra map[string]string) error {
	if cl, ok := ctx.Value(auditClientKey{}).(auditClient); ok {
		extra = maps.Clone(extra)
		if extra == nil {
			extra = map[string]string{}
		}
		if _, set := extra["client_ip"]; !set && cl.ip != "" {
			extra["client_ip"] = cl.ip
		}
		if _, set := extra["user_agent"]; !set && cl.userAgent != "" {
			extra["user_agent"] = truncateUTF8(cl.userAgent, maxAuditUserAgent)
		}
	}
	return w.next.RecordAuthEvent(ctx, tenant, actorUserID, action, truncateUTF8(email, maxAuditEmail), outcome, extra)
}

// truncateUTF8 cuts s to at most n bytes without splitting a character: it
// backs off at most utf8.UTFMax-1 bytes to the start of the character the cut
// falls in, so an invalid byte earlier in s does not shorten it further.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && n-cut < utf8.UTFMax-1 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// maxIDPErrorCode bounds the error code an identity provider sends back.
const maxIDPErrorCode = 64

// idpErrorCode keeps the part of the IdP's error parameter that can be an
// OAuth error code (letters, digits, '_', '-', '.'), at most maxIDPErrorCode
// of them, so whatever the redirect carried never reaches the audit log or
// the server log as it was (#2690). Anything else becomes "invalid".
func idpErrorCode(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		if b.Len() >= maxIDPErrorCode {
			break
		}
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "invalid"
	}
	return b.String()
}
