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
// right after a pause toggle or a trigger shows the change. Installed only when
// database.read_url is set.
func PrimaryReadsAfterWrites() gin.HandlerFunc {
	return func(c *gin.Context) {
		switch c.Request.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			if v, err := c.Cookie(recentWriteCookie); err != nil || v == "" {
				c.Next()
				return
			}
		default:
			http.SetCookie(c.Writer, &http.Cookie{
				Name: recentWriteCookie, Value: "1", Path: "/", MaxAge: recentWriteSeconds,
				HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode,
			})
		}
		c.Request = c.Request.WithContext(readroute.Primary(c.Request.Context()))
		c.Next()
	}
}
