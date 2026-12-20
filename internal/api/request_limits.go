package api

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/reqlimit"
)

// RequestLimits are the per-tenant and per-token request budgets of the API
// (server.rate_limit, #2739). A zero Budget is off.
type RequestLimits struct {
	Limiter   reqlimit.Limiter
	PerTenant reqlimit.Budget
	PerToken  reqlimit.Budget
	Writes    reqlimit.Budget
	// Recorder counts refusals; nil skips it.
	Recorder RequestLimitRecorder
}

// RequestLimitRecorder counts the requests a limit refused.
type RequestLimitRecorder interface {
	RecordRequestLimited(tenant, limit string)
}

func (l RequestLimits) on() bool {
	return l.Limiter != nil && (l.PerTenant.On() || l.PerToken.On() || l.Writes.On())
}

// limitedPath reports whether a request path spends the budgets: the API and
// UI data routes. Sign-in has its own per-address limits, and the health
// routes must answer whatever a tenant does.
func limitedPath(p string) bool {
	switch {
	case strings.HasPrefix(p, "/api/v2/auth/"), p == "/api/v2/monitor/health":
		return false
	case strings.HasPrefix(p, "/api/"), strings.HasPrefix(p, "/ui/"):
		return true
	default:
		return false
	}
}

// contextKeyCredential holds the token that authenticated the request
// (jwtAuth): a bearer or a session cookie value.
const contextKeyCredential = "dexaflow.credential"

// credentialKey names the credential that authenticated the request without
// keeping it: a hash of it. Empty when none did (dev mode).
func credentialKey(c *gin.Context) string {
	cred := c.GetString(contextKeyCredential)
	if cred == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(cred))
	return hex.EncodeToString(sum[:16])
}

// requestChecks are the buckets a request spends from. The tenant is the
// Redis hash tag of every key, so one request's keys share a slot on a Redis
// Cluster.
func (l RequestLimits) requestChecks(c *gin.Context, tenant string) []reqlimit.Check {
	tag := "{" + tenant + "}"
	checks := []reqlimit.Check{{Name: "per_tenant", Key: tag + ":t", Budget: l.PerTenant}}
	if cred := credentialKey(c); cred != "" {
		checks = append(checks, reqlimit.Check{Name: "per_token", Key: tag + ":k:" + cred, Budget: l.PerToken})
	}
	switch c.Request.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
	default:
		checks = append(checks, reqlimit.Check{Name: "writes", Key: tag + ":w", Budget: l.Writes})
	}
	return checks
}

// requestLimitsMiddleware refuses with 429 and Retry-After a request over
// one of its budgets: the tenant's, the credential's, and for a request that
// is not a GET, HEAD or OPTIONS the tenant's write budget. A refused request
// spends nothing. It runs after authentication; a request with no user is
// left to the route. A limiter that fails lets the request through
// (reqlimit.Fallback keeps a per-replica limit in that case).
func requestLimitsMiddleware(l RequestLimits) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !limitedPath(c.Request.URL.Path) {
			c.Next()
			return
		}
		u, ok := UserFromContext(c)
		if !ok || u.TenantID == "" {
			c.Next()
			return
		}
		d, err := l.Limiter.Allow(c.Request.Context(), l.requestChecks(c, u.TenantID))
		if err != nil || d.Allowed {
			c.Next()
			return
		}
		if l.Recorder != nil {
			l.Recorder.RecordRequestLimited(u.TenantID, d.Refused)
		}
		c.Header("Retry-After", strconv.Itoa(retryAfterSeconds(d.RetryAfter)))
		AbortProblem(c, http.StatusTooManyRequests, "rate limited",
			"too many requests for this "+limitSubject(d.Refused)+"; retry after the Retry-After delay")
	}
}

func limitSubject(limit string) string {
	switch limit {
	case "per_token":
		return "credential"
	case "writes":
		return "tenant's changes"
	default:
		return "tenant"
	}
}

// retryAfterSeconds rounds a wait up to whole seconds, at least one.
func retryAfterSeconds(d time.Duration) int {
	return max(1, int(math.Ceil(d.Seconds())))
}
