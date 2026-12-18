package api

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/readroute"
)

// recentWriteCookie marks a browser that wrote a moment ago, so its next
// reads see the write (#2331).
const recentWriteCookie = "dexaflow_recent_write"

// recentWriteSeconds is how long after a write a browser keeps reading the
// primary: longer than a replica's usual lag, short enough that the list
// pages are back on the replica by the next poll or two.
const recentWriteSeconds = 5

// PrimaryReadsAfterWrites sends to the primary the reads of a request that
// writes (anything but GET, HEAD and OPTIONS), which must see its own write
// (the task instance a mark-state PATCH returns, the runs a clear picks), and
// the reads of a browser for a few seconds after it wrote, so a list refetched
// right after a pause toggle or a trigger shows the change. Installed when
// database.read_url is set, and when the grid's summaries are cached (#2737),
// which a browser that just wrote reads past the cache.
//
// insecure is auth.session_cookie_insecure.
func PrimaryReadsAfterWrites(insecure bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		switch c.Request.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			if v, err := c.Cookie(recentWriteCookie); err != nil || v == "" {
				c.Next()
				return
			}
		default:
			// Secure as the session cookie is (cookieSecure): an install that
			// serves the UI over plain http sets auth.session_cookie_insecure,
			// and a Secure mark would be dropped there.
			c.SetSameSite(http.SameSiteLaxMode)
			c.SetCookie(recentWriteCookie, "1", recentWriteSeconds, "/", "", cookieSecure(insecure), true)
		}
		c.Request = c.Request.WithContext(readroute.Primary(c.Request.Context()))
		c.Next()
	}
}
