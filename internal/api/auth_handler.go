package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

// TokenRenewer re-mints a still-valid user bearer with a fresh short TTL, bounded
// by max_lifetime since first login. *auth.JWTAuthenticator implements it via
// RenewUserToken; the handler depends on this narrow interface so the renew route
// can be tested without a real signing key. It takes a context because renewal
// re-proves the principal against the user store, so it must be canceled with
// the request.
type TokenRenewer interface {
	RenewUserToken(ctx context.Context, token string, ttl, maxLifetime time.Duration) (renewed string, ok bool, err error)
}

// breakGlass gates the credential path when the provider is OIDC (D8): only the
// designated local admin email(s) may log in with a password; every other
// password login is rejected, and each attempt is audited (H5). It is nil in
// JWT mode, where the credential path is ungated and unchanged.
type breakGlass struct {
	list  auth.BreakGlassList
	audit AuthAuditWriter
}

// newBreakGlass builds the gate from the allowlist. In JWT mode (oidcEnabled
// false) the credential path is the primary auth, so an empty allowlist returns
// nil (ungated): break-glass is an OIDC concept. Under OIDC it ALWAYS gates: an
// empty allowlist yields a gate that admits no one, i.e. SSO-only (every password
// login rejected). Returning nil for OIDC + empty was the bypass: POST
// /auth/token stayed fully open for every password user (e.g. the seeded admin).
func newBreakGlass(emails []string, audit AuthAuditWriter, oidcEnabled bool) *breakGlass {
	if len(emails) == 0 && !oidcEnabled {
		return nil
	}
	return &breakGlass{list: auth.NewBreakGlassList(emails), audit: audit}
}

// allows reports whether the email may use the credential path of tenant: an
// entry "tenant/address" admits it in its tenant only, a bare address in
// every tenant (#2690).
func (b *breakGlass) allows(tenant, email string) bool {
	return b.list.Allows(tenant, email)
}

// lists reports whether the email is on the allowlist in any tenant.
func (b *breakGlass) lists(email string) bool {
	return b.list.Lists(email)
}

// rateLimitByIP is a gin middleware that caps requests per client IP against its
// own limiter. It backs the OIDC login/callback endpoints (which otherwise had no
// rate limit), on a limiter separate from the /auth/token one so OIDC traffic and
// password-login lockouts never contaminate each other's budget.
func rateLimitByIP(limiter *auth.RateLimiter) gin.HandlerFunc {
	return rateLimitByIPWith(limiter, func(c *gin.Context) {
		AbortProblem(c, http.StatusTooManyRequests, "rate limited", rateLimitedDetail)
	})
}

// setRetryAfter tells a caller over limiter's budget for key how many
// seconds remain until it is whole again (RFC 9110 section 10.2.3).
func setRetryAfter(c *gin.Context, limiter *auth.RateLimiter, key string) {
	c.Header("Retry-After", strconv.Itoa(int(limiter.RetryAfter(key)/time.Second)))
}

// rateLimitedDetail is what a caller over a per-IP limit is told.
const rateLimitedDetail = "too many requests; wait about a minute and try again"

// rateLimitByIPWith is rateLimitByIP with the refusal left to the route:
// blocked answers a caller over the limit and must abort the chain.
func rateLimitByIPWith(limiter *auth.RateLimiter, blocked gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		// Allow checks and spends in one step, so concurrent requests cannot
		// all pass a peek before the first is counted (#2681). An IPv6 client
		// is keyed by its /64, so rotating addresses buys no fresh budget.
		key := auth.AddressBucket(c.ClientIP())
		if !limiter.Allow(key) {
			setRetryAfter(c, limiter, key)
			blocked(c)
			c.Abort() // a refusal must stop the chain even if blocked forgets to
			return
		}
		c.Next()
	}
}

type tokenRequest struct {
	Username string `json:"username" binding:"required"`
	Password string `json:"password" binding:"required"`
	Tenant   string `json:"tenant"`
}

type tokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
}

// authTokenHandler issues a JWT for valid credentials, rate-limited per client IP.
// When bg is non-nil (OIDC mode, D8) only the break-glass allowlist may use the
// credential path; every other password login is rejected and audited, so
// enabling SSO does not silently leave a full password bypass open.
//
// On success it does two things with the token, for two different callers. It
// returns it in the body, which is the contract the CLI, the SPA and every API
// client read. And, for a request the browser reports as same-origin, it sets
// it as that browser's session cookie, server-side, with the attributes
// setSessionCookie describes: the login page used to write that cookie itself
// from JavaScript, which could neither replace an existing HttpOnly session nor
// keep a script from reading the new one.
//
// The cookie on a CLI response is inert: nothing there keeps a cookie jar, and
// the body is unchanged. A cross-origin caller gets the body and no cookie at
// all; see browserMaySetSession for why setting one there would be a login-CSRF
// hole that this endpoint did not have while it answered with a body only.
//
// With OIDC off (bg nil) every password sign-in that reaches the credential
// check is recorded as auth.login with its outcome through audit (#2228); under
// OIDC the break-glass entries record it instead.
func authTokenHandler(authn auth.Authenticator, limiter *auth.RateLimiter, ttlSeconds int, bg *breakGlass, audit AuthAuditWriter, session sessionCookieSpec) gin.HandlerFunc {
	checks := newPasswordCheckSlots()
	return func(c *gin.Context) {
		// Spend one attempt of the address's budget before the password check,
		// in one step with the limit check, so concurrent attempts cannot all
		// pass before the first failure is counted (#2681). Only a failure keeps
		// it: every other outcome below gives it back, so a user who mistypes a
		// couple of times, or whose SPA fetches a token again, is not locked out
		// the moment they get it right.
		// The body is parsed first: a malformed one costs no password check, so
		// it spends nothing and needs no refund.
		var req tokenRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		key := auth.AddressBucket(c.ClientIP())
		if !limiter.Allow(key) {
			setRetryAfter(c, limiter, key)
			AbortProblem(c, http.StatusTooManyRequests, "rate limited",
				"too many failed login attempts; wait about a minute and try again")
			return
		}
		tenant := strings.TrimSpace(req.Tenant)
		if tenant == "" {
			tenant = "default"
		}
		username := strings.TrimSpace(req.Username)
		// Break-glass gate (D8): under OIDC, reject any password login that is not
		// on the designated local-admin allowlist, before touching the credential
		// store. Audited either way.
		if bg != nil && !bg.allows(tenant, username) {
			recordBreakGlass(c, bg, tenant, username, "denied", reasonBreakGlassNotAllowed)
			abortAuth(c, http.StatusUnauthorized, reasonBreakGlassNotAllowed, "unauthorized", "invalid credentials", nil)
			return
		}
		// Trim the username/tenant (emails carry no meaningful surrounding space and
		// autofill/paste often add one), but NEVER the password: trailing/leading
		// spaces are valid password characters, and silently trimming them is unsafe.
		if !checks.acquire(c.Request.Context()) {
			// The client went away while every password check slot was busy.
			limiter.Refund(key)
			abortAuthUnavailable(c, nil)
			return
		}
		// The slot is released even if the check panics, so a panic recovered
		// upstream cannot leave the server with fewer slots.
		token, err := func() (string, error) {
			defer checks.release()
			return authn.IssueToken(c.Request.Context(), auth.Credentials{
				Tenant:   tenant,
				Username: username,
				Password: req.Password,
			})
		}()
		if err != nil {
			if errors.Is(err, auth.ErrInvalidCredentials) {
				// The attempt spent above stays counted toward the lockout. The
				// client hears "invalid credentials" whatever the reason; the
				// audit row and the log say which (#655).
				reason := loginRefusalReason(err)
				if bg != nil {
					recordBreakGlass(c, bg, tenant, username, "bad_credentials", reason)
				} else {
					recordPasswordLogin(c, audit, tenant, username, "bad_credentials", reason)
				}
				abortAuth(c, http.StatusUnauthorized, reason, "unauthorized", "invalid credentials", nil)
				return
			}
			// A non-credential error means the backend (DB) could not be reached, not
			// that the credentials are wrong. Answer 503 so operators/monitoring see an
			// outage rather than a wall of "invalid credentials" (#843). It leaks
			// nothing: it is returned regardless of whether the account exists.
			// Retry-After tells the client how long to back off (#1100).
			limiter.Refund(key)
			abortAuthUnavailable(c, nil)
			return
		}
		limiter.Refund(key)
		if bg != nil {
			recordBreakGlass(c, bg, tenant, username, "success", "")
		} else {
			recordPasswordLogin(c, audit, tenant, username, "success", "")
		}
		// Only a login that actually issued a token writes the cookie: every
		// rejection above returns before this point, so a refused attempt can never
		// disturb a session that is already there. And only a request the browser
		// calls same-origin writes it, so a page on another origin cannot sign this
		// browser in as an account it holds credentials for; see
		// browserMaySetSession. The body is unchanged either way.
		if browserMaySetSession(c) {
			setSessionCookie(c, token, time.Duration(ttlSeconds)*time.Second, session)
		}
		c.JSON(http.StatusOK, tokenResponse{AccessToken: token, TokenType: "bearer", ExpiresIn: ttlSeconds})
	}
}

// renewRateLimitPerMinute caps POST /api/v2/auth/token/renew per client IP
// (#801). A client renews about once per token TTL, so the budget is far above
// legitimate traffic even for many users behind one proxy, while still bounding
// how fast one address can drive the store reload each renewal performs. It
// counts on its own limiter: sharing the login limiter would let renewal traffic
// lock an address out of password login.
const renewRateLimitPerMinute = 60

// renewTokenHandler re-mints the caller's still-valid user bearer into a fresh
// access token, so a long CLI/dev session never has to `dexaflow auth login` again
// on the hour (EKS validation aresta #5). It is the server half of transparent
// renewal: the short access-token TTL is unchanged (a stolen token still lapses
// quickly), while max_lifetime bounds how long a session may keep renewing before
// the user must re-authenticate.
//
// The route sits under the public /api/v2/auth/ prefix (like login/logout), so the
// handler is self-gating: it re-mints ONLY from a cryptographically valid,
// unexpired, correct-audience bearer whose user is still active in the store (the
// renewer enforces all of that), and answers 401 when the token is
// invalid/expired, when its user has been deactivated or deleted, and when it is
// past max_lifetime, so the CLI falls back to login in every case. You cannot
// renew without already holding a valid token for a live account. The response
// mirrors /auth/token so the same client decoder handles both.
func renewTokenHandler(renewer TokenRenewer, ttlSeconds, maxLifetimeSeconds int, session sessionCookieSpec) gin.HandlerFunc {
	ttl := time.Duration(ttlSeconds) * time.Second
	maxLifetime := time.Duration(maxLifetimeSeconds) * time.Second
	return func(c *gin.Context) {
		// The session cookie renews only on a same-origin request: a same-site
		// sibling or cross-site page may make the browser send it, and must not
		// keep that session alive. Such a request can still renew a bearer.
		var tokens []string
		if browserMaySetSession(c) {
			tokens = candidateTokens(c, session.readNames()...)
		} else if t := bearerToken(c.GetHeader("Authorization")); t != "" {
			tokens = []string{t}
		}
		cookieToken := ""
		for _, name := range session.readNames() {
			if ck, err := c.Request.Cookie(name); err == nil && ck.Value != "" {
				cookieToken = ck.Value
				break
			}
		}
		if len(tokens) == 0 {
			abortAuth(c, http.StatusUnauthorized, reasonMissingCredentials, "unauthorized", "missing bearer token", nil)
			return
		}
		// Renewal re-proves the principal against the user store, so it fails for
		// two unrelated reasons: the token was judged and rejected, or the store
		// could not be reached to judge it. Only the first is a statement about
		// the caller. Answering 401 for the second sends the client to log in
		// against the database that is already down and reads to whoever is on
		// call as an auth incident (#1087). Either way the renewal is refused; the
		// cause goes to the log, never to the body, and Retry-After tells the
		// client how long to wait (#1100).
		var unavailable, invalidErr error
		lifetimeExceeded := false
		for _, token := range tokens {
			renewed, ok, err := renewer.RenewUserToken(c.Request.Context(), token, ttl, maxLifetime)
			if err != nil {
				if authUnavailable(err) {
					unavailable = err
				} else {
					invalidErr = err
				}
				continue
			}
			if !ok {
				lifetimeExceeded = true
				continue
			}
			// Rewrite the cookie only with its own renewal: a bearer sent by a
			// script must not replace the browser's session with another one.
			if token == cookieToken && browserMaySetSession(c) {
				setSessionCookie(c, renewed, ttl, session)
			}
			c.JSON(http.StatusOK, tokenResponse{AccessToken: renewed, TokenType: "bearer", ExpiresIn: ttlSeconds})
			return
		}
		if unavailable != nil {
			abortAuthUnavailable(c, unavailable)
			return
		}
		if lifetimeExceeded {
			abortAuth(c, http.StatusUnauthorized, reasonSessionLifetime, "unauthorized", "session lifetime exceeded; log in again", nil)
			return
		}
		abortAuth(c, http.StatusUnauthorized, tokenRefusalReason(invalidErr), "unauthorized", "token cannot be renewed; log in again", invalidErr)
	}
}

// auditPasswordLogin is the audit action of a password sign-in while OIDC is
// off (#2228).
const auditPasswordLogin = "auth.login"

// recordPasswordLogin audits a password sign-in with OIDC off, best-effort like
// recordBreakGlass. It records the username and the outcome, never the
// password.
func recordPasswordLogin(c *gin.Context, audit AuthAuditWriter, tenant, username, outcome, reason string) {
	if audit == nil {
		return
	}
	if err := audit.RecordAuthEvent(c.Request.Context(), tenant, "", auditPasswordLogin, username, outcome, auditReasonFields(c, reason)); err != nil {
		slog.Warn("recording password sign-in audit", "outcome", outcome, "error", logSafe(err.Error()))
	}
}

// recordBreakGlass audits a break-glass credential-path attempt (H5),
// best-effort so a flaky audit sink never changes the login outcome.
func recordBreakGlass(c *gin.Context, bg *breakGlass, tenant, email, outcome, reason string) {
	if bg == nil || bg.audit == nil {
		return
	}
	//nolint:errcheck // best-effort audit; a sink error must never fail the login
	_ = bg.audit.RecordAuthEvent(c.Request.Context(), tenant, "", auditBreakGlass, email, outcome, auditReasonFields(c, reason))
}

// auditReasonFields are the fields of a sign-in audit row (#655): the
// refusal reason, when there is one, and the request id the log line and
// the client's error carry. nil when there is neither.
func auditReasonFields(c *gin.Context, reason string) map[string]string {
	f := map[string]string{}
	if reason != "" {
		f["reason"] = reason
	}
	if id := c.GetString(contextKeyRequestID); id != "" {
		f["request_id"] = id
	}
	if len(f) == 0 {
		return nil
	}
	return f
}
