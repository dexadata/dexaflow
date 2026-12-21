package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/iap"
	"github.com/dexadata/dexaflow/internal/oidc"
)

// iapLoginPath is where the sign-in page sends the browser under
// auth.provider: iap (ADR 0120).
const iapLoginPath = "/api/v2/auth/iap/login"

// Audit actions of the IAP sign-in.
const (
	auditIAPLoginSuccess = "iap.login.success"
	auditIAPLoginFailure = "iap.login.failure"
	auditIAPRequestDeny  = "iap.request.denied"
	auditIAPJITProvision = "iap.jit_provision"
)

// viaIAP marks oidcDeps used by the IAP sign-in.
const viaIAP = "iap"

// contextKeyMachineCredential records whether jwtAuth authenticated the
// request with a machine credential in the Authorization header: an API token
// (ADR 0074) or a CI session (ADR 0092). A session JWT is a person's
// credential wherever it is sent, cookie or header.
const contextKeyMachineCredential = "leoflow.machine_credential"

// isMachineCredential reports whether token, authenticated from the
// Authorization header when header is true, is a machine credential.
func isMachineCredential(header bool, token string) bool {
	return header && (auth.IsAPIToken(token) || auth.IsCISession(token))
}

// registerIAPSignIn sends the sign-in page straight to the IAP sign-in and
// registers that route, when d is set (ADR 0120): the person already
// authenticated at IAP, so there is nothing to ask.
func registerIAPSignIn(r *gin.Engine, deps Dependencies, d *iapDeps, page *loginPageOpts) {
	if d == nil {
		return
	}
	page.sso, page.ssoPath, page.autoRedirect = true, iapLoginPath, true
	limiter := deps.rateLimiter(oidcRateLimitPerMinute, "iap")
	r.GET(iapLoginPath, authRequest(), rateLimitByIP(limiter), iapLoginHandler(*d))
}

// breakGlassTenant is the only tenant a password login lands in (the sign-in
// page sends none and authTokenHandler defaults it), so it is the only tenant
// whose users the break-glass list names.
const breakGlassTenant = "default"

// bypassesIAP reports whether a session of email in tenant is a break-glass
// session, which needs no IAP assertion: a bare entry counts in the default
// tenant only, as before #2690, and a "tenant/address" entry in its tenant.
func (b *breakGlass) bypassesIAP(tenant, email string) bool {
	if tenant == breakGlassTenant && b.allows(tenant, email) {
		return true
	}
	return b.list.Names(tenant, email)
}

// IAPVerifier verifies the signed assertion of Google Identity-Aware Proxy.
// *iap.Verifier implements it; the interface lives with its consumer.
type IAPVerifier interface {
	// VerifyRequest verifies the assertion r carries under the sign-in
	// policy (tenant, domains), iap.ErrMissingAssertion when it carries none.
	VerifyRequest(ctx context.Context, r *http.Request) (*iap.Identity, error)
	// VerifyPassage verifies only that r passed through IAP for this backend
	// (signature, issuer, audience, time, subject, email).
	VerifyPassage(ctx context.Context, r *http.Request) (*iap.Identity, error)
}

// iapDeps is what the IAP sign-in and the request gate need.
type iapDeps struct {
	verifier IAPVerifier
	oidc     oidcDeps
	// require refuses an authenticated request without a valid assertion
	// unless its user is a break-glass account (auth.iap.require_assertion).
	require bool
	// breakGlass lists the local accounts that keep their password login. The
	// IAP sign-in refuses them, so a session of a break-glass address, which
	// iapGate lets through without an assertion, can only come from the
	// password login.
	breakGlass *breakGlass
}

// requireAssertion reports whether d is set and gates every request.
func (d *iapDeps) requireAssertion() bool { return d != nil && d.require }

// iapLoginHandler implements GET /api/v2/auth/iap/login: it verifies the
// assertion IAP added to this request, resolves or creates the user exactly
// like an OIDC sign-in (tenant, default role, JIT, inactive and tenant
// checks), mints the session cookie and redirects to next. Nothing but the
// signed assertion is read, and every refusal is audited and sends the
// browser to the sign-in page marked as refused, never back here.
func iapLoginHandler(d iapDeps) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, err := d.verifier.VerifyRequest(c.Request.Context(), c.Request)
		if err != nil {
			d.oidc.denyWithCause(c, auditIAPLoginFailure, "", "", "", iapReason(err), err)
			return
		}
		if d.breakGlass != nil && d.breakGlass.lists(id.Email) {
			d.oidc.deny(c, auditIAPLoginFailure, id.Tenant, "", id.Email, "break_glass_account")
			return
		}
		identity := &oidc.VerifiedIdentity{
			Provider: id.Provider, Subject: id.Subject, Email: id.Email,
			EmailVerified: true, Tenant: id.Tenant,
		}
		user, err := d.oidc.resolveUser(c, identity)
		if err != nil {
			return // resolveUser audited and answered the refusal
		}
		token, err := auth.MintSSOUserToken(d.oidc.jwtSecret, d.oidc.tokenTTL, *user)
		if err != nil {
			abortSSOServerFailure(c, d.oidc.logger, "minting session token", err)
			return
		}
		setSessionCookie(c, token, d.oidc.tokenTTL, d.oidc.session)
		d.oidc.record(c, auditIAPLoginSuccess, id.Tenant, user.ID, id.Email, "success",
			map[string]string{"subject": id.Subject, "provider": id.Provider, "roles": strings.Join(user.Roles, ",")})
		c.Redirect(http.StatusFound, requestNext(c.Request.Context(), c.Query("next"), c.Request.Host))
	}
}

// returningIAPUser signs in a user the IAP identity already has a row for.
// Its roles are left as they are: the assertion carries no groups, so it has
// nothing to reconcile them with, and default_role is granted only when the
// user is created. The stored address must still be the assertion's, because
// iapGate binds every later request to it; a changed address is refused with
// its own reason, which an administrator fixes on the user, rather than a
// session the gate would then refuse on every request.
func (d oidcDeps) returningIAPUser(c *gin.Context, id *oidc.VerifiedIdentity, user *auth.User) (*auth.User, error) {
	if !strings.EqualFold(strings.TrimSpace(user.Email), strings.TrimSpace(id.Email)) {
		d.deny(c, d.loginFailureAction(), id.Tenant, user.ID, id.Email, "email_changed")
		return nil, errRejected
	}
	return &auth.User{ID: user.ID, TenantID: user.TenantID, Email: user.Email, Roles: user.Roles}, nil
}

// iapReason is the audited reason of a refused assertion.
func iapReason(err error) string {
	switch {
	case errors.Is(err, iap.ErrMissingAssertion):
		return "missing_assertion"
	case errors.Is(err, iap.ErrExpired):
		return "token_expired"
	case errors.Is(err, iap.ErrNoSubject):
		return "token_no_subject"
	case errors.Is(err, iap.ErrNoEmail):
		return "token_no_email"
	case errors.Is(err, iap.ErrTenantNotAllowed):
		return "tenant_not_allowed"
	case errors.Is(err, iap.ErrEmailDomainNotAllowed):
		return "email_domain_not_allowed"
	case errors.Is(err, iap.ErrNotGoogleAccount):
		return "not_google_account"
	default:
		return reasonTokenInvalid
	}
}

// iapGate runs after jwtAuth under auth.iap.require_assertion. A request
// jwtAuth authenticated passes only when it carries a valid assertion, and,
// when the session cookie authenticated it, only when the assertion names the
// same person as the session. A break-glass account passes without one, so
// the escape hatch still works when IAP is what is broken. Requests to public
// routes (no user) are left to their handlers.
//
// It closes two paths: a request that reaches the server without passing
// through IAP (a port-forward, a Service exposed by mistake), and a session
// cookie carried by someone other than the person it was minted for.
func iapGate(d iapDeps) gin.HandlerFunc {
	bg := d.breakGlass
	return func(c *gin.Context) {
		v, ok := c.Get(contextKeyUser)
		if !ok {
			c.Next()
			return
		}
		user, isUser := v.(*auth.User)
		if !isUser || user == nil {
			// Never set by jwtAuth; fail closed rather than let it through.
			AbortProblem(c, http.StatusUnauthorized, "unauthorized", "unrecognized principal")
			return
		}
		machine, _ := c.Get(contextKeyMachineCredential)
		if isMachine, ok := machine.(bool); ok && isMachine {
			// An API token or CI session is its own credential: the caller
			// only has to have come through IAP, as whoever IAM admits (a CI
			// service account has no Workspace domain and is not the token's
			// owner).
			if _, err := d.verifier.VerifyPassage(c.Request.Context(), c.Request); err != nil {
				d.refuse(c, user, iapReason(err), err, false)
				return
			}
			c.Next()
			return
		}
		// A person's session, from the cookie or sent as a bearer. A
		// break-glass account needs no assertion, so it still works when IAP
		// is what is broken: a bare entry in the password login's default
		// tenant, or an entry scoped to the session's own tenant (#2690).
		if bg != nil && bg.bypassesIAP(user.TenantID, user.Email) {
			c.Next()
			return
		}
		// Anyone else's session must belong to the person IAP names now,
		// under the sign-in policy as it stands now.
		id, err := d.verifier.VerifyRequest(c.Request.Context(), c.Request)
		if err != nil {
			d.refuse(c, user, iapReason(err), err, true)
			return
		}
		if !strings.EqualFold(strings.TrimSpace(user.Email), strings.TrimSpace(id.Email)) {
			d.refuse(c, user, "session_identity_mismatch", nil, true)
			return
		}
		c.Next()
	}
}

// iapRenewGate runs in front of the token renewal route under
// require_assertion. That route authenticates its own token and is public to
// jwtAuth, so without this a session could be kept alive from outside IAP.
// It asks only that the request came through IAP: the renewed token is
// checked against the person on every later request by iapGate. A
// break-glass account signs in again with its password when IAP is down.
func iapRenewGate(d iapDeps) gin.HandlerFunc {
	return func(c *gin.Context) {
		if _, err := d.verifier.VerifyPassage(c.Request.Context(), c.Request); err != nil {
			d.refuse(c, &auth.User{}, iapReason(err), err, false)
			return
		}
		c.Next()
	}
}

// refuse answers 401 and audits the refusal. With clearCookie, which a
// person's session gets, it also clears the session cookie so the browser
// signs in again through IAP.
func (d iapDeps) refuse(c *gin.Context, user *auth.User, reason string, cause error, clearCookie bool) {
	fields := map[string]string{"reason": reason, "path": c.FullPath()}
	requestID := c.GetString(contextKeyRequestID)
	if requestID != "" {
		fields["request_id"] = requestID
	}
	d.oidc.recordCtx(c.Request.Context(), auditIAPRequestDeny, user.TenantID, user.ID, user.Email, "denied", fields)
	setAuthReason(c, reason)
	if d.oidc.logger != nil {
		attrs := []any{"reason", reason, "user", user.ID, "tenant", user.TenantID, "request_id", requestID}
		if cause != nil {
			attrs = append(attrs, "error", cause.Error())
		}
		d.oidc.logger.Warn("iap: request denied", attrs...)
	}
	if clearCookie {
		clearSessionCookie(c, d.oidc.session)
	}
	AbortProblem(c, http.StatusUnauthorized, "unauthorized", "this request must come through Identity-Aware Proxy as the signed-in user")
}

// newIAPDeps wires the IAP sign-in from deps, or returns nil when
// auth.provider is not iap.
func newIAPDeps(deps Dependencies, bg *breakGlass) *iapDeps {
	if deps.Auth.IAPVerifier == nil {
		return nil
	}
	return &iapDeps{
		verifier:   deps.Auth.IAPVerifier,
		require:    deps.Auth.IAPRequireAssertion,
		breakGlass: bg,
		oidc: oidcDeps{
			users:     deps.Auth.OIDCUsers,
			audit:     deps.Auth.AuthAudit,
			cfg:       deps.Auth.OIDCSettings,
			jwtSecret: deps.Auth.JWTSecret,
			tokenTTL:  time.Duration(deps.Auth.TokenTTLSecs) * time.Second,
			logger:    deps.Observability.Logger,
			session:   deps.sessionCookie(),
			via:       viaIAP,
		},
	}
}
