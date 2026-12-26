package api

import (
	"errors"
	"regexp"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"

	"github.com/dexadata/dexaflow/internal/auth"
)

// contextKeyAuthReason carries the machine-readable reason an authentication
// or authorization refusal was given (#655). StructuredLogger logs it as
// auth_reason beside the request id, so an operator can find the exact
// cause of the refusal a user reports, while the client is told only the
// generic answer.
const contextKeyAuthReason = "leoflow.auth_reason"

// The reasons the request path refuses a principal with (#655). They are
// listed for operators in website/content/operate/auth-troubleshooting.md;
// keep that table in step.
const (
	reasonMissingCredentials   = "missing_credentials"
	reasonTokenExpired         = "token_expired"
	reasonTokenTenantless      = "token_tenantless"
	reasonTokenUserInactive    = "token_user_inactive"
	reasonTokenUserNotFound    = "token_user_not_found"
	reasonTokenSessionRevoked  = "token_session_revoked"
	reasonSessionWrongHost     = "session_wrong_host"
	reasonCookieCrossOrigin    = "cookie_cross_origin"
	reasonScopedRoute          = "scoped_token_route"
	reasonNoPrincipal          = "no_principal"
	reasonMissingPermission    = "missing_permission"
	reasonMissingScope         = "missing_scope"
	reasonDeployViaIssuer      = "deploy_requires_issuer"
	reasonDAGOutsideCredential = "dag_outside_credential"
	reasonBreakGlassNotAllowed = "break_glass_not_allowed"
	reasonLoginRefused         = "bad_credentials"
	reasonSessionLifetime      = "session_lifetime_exceeded"
	reasonAPITokenUnknown      = "api_token_unknown"
	reasonAPITokenRevoked      = "api_token_revoked"
	reasonAPITokenExpired      = "api_token_expired"
	reasonAPITokenTenant       = "api_token_tenant_mismatch"
)

// setAuthReason records why the request is refused, for StructuredLogger.
func setAuthReason(c *gin.Context, reason string) {
	c.Set(contextKeyAuthReason, reason)
}

// abortAuth is AbortProblemCause for an authentication or authorization
// refusal: it records reason for the request log first.
func abortAuth(c *gin.Context, status int, reason, title, detail string, cause error) {
	setAuthReason(c, reason)
	AbortProblemCause(c, status, title, detail, cause)
}

// tokenRefusalReason is the reason a bearer token or session cookie did not
// authenticate, from the error the authenticator returned.
func tokenRefusalReason(err error) string {
	if r := apiTokenRefusalReason(err); r != "" {
		return r
	}
	switch {
	case errors.Is(err, jwt.ErrTokenExpired):
		return reasonTokenExpired
	case errors.Is(err, auth.ErrTenantlessToken):
		return reasonTokenTenantless
	case errors.Is(err, auth.ErrUserInactive):
		return reasonTokenUserInactive
	case errors.Is(err, auth.ErrUserNotFound):
		return reasonTokenUserNotFound
	case errors.Is(err, auth.ErrSessionRevoked):
		return reasonTokenSessionRevoked
	default:
		return reasonTokenInvalid
	}
}

// apiTokenRefusalReason is the reason an API token was refused, or "" for
// a refusal of anything else.
func apiTokenRefusalReason(err error) string {
	switch {
	case errors.Is(err, auth.ErrAPITokenNotFound):
		return reasonAPITokenUnknown
	case errors.Is(err, auth.ErrAPITokenRevoked):
		return reasonAPITokenRevoked
	case errors.Is(err, auth.ErrAPITokenExpired):
		return reasonAPITokenExpired
	case errors.Is(err, auth.ErrAPITokenTenantMismatch):
		return reasonAPITokenTenant
	}
	return ""
}

// loginRefusalReason is the reason a password sign-in was refused, for the
// log and the audit row: the specific one the credential store gave, or the
// generic bad_credentials when it gave none.
func loginRefusalReason(err error) string {
	if r := auth.LoginRefusalReason(err); r != "" {
		return r
	}
	return reasonLoginRefused
}

// requestIDPattern is what an inbound X-Request-Id must look like to be
// kept. The id is echoed in responses, logs and the sign-in page a refused
// single sign-on lands on, so anything else is replaced with a fresh one.
var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// validRequestID reports whether id may be used as a request id.
func validRequestID(id string) bool {
	return requestIDPattern.MatchString(id)
}
