package api

import (
	"log/slog"
	"net"
	"sync/atomic"

	"github.com/gin-gonic/gin"
)

// WarnIgnoredForwardedFor logs one WARN, the first time a request from a
// private, loopback or link-local peer carries an X-Forwarded-For header the
// server ignores because that peer is not in server.trusted_proxies (#2682).
// That is the shape of an ingress the setting does not list: every client then
// shares the ingress address, so the per-address login limits lock everyone
// out after a few failed logins. A public peer's header is ignored silently:
// it is the spoofing the empty default is there to stop. trusted is
// server.trusted_proxies as the router uses it: a peer it lists is never
// warned about, even when its header did not parse.
func WarnIgnoredForwardedFor(logger *slog.Logger, trusted []string) gin.HandlerFunc {
	var warned atomic.Bool
	nets := parseTrustedProxies(trusted)
	return func(c *gin.Context) {
		if !warned.Load() && c.GetHeader("X-Forwarded-For") != "" {
			if peer := remotePeer(c); peer != nil && privatePeer(peer) && !inNets(peer, nets) &&
				warned.CompareAndSwap(false, true) && logger != nil {
				logger.Warn("ignoring X-Forwarded-For from a private address that server.trusted_proxies does not list: "+
					"behind an ingress every client then shares its address, and the per-address login limits lock everyone out; "+
					"set server.trusted_proxies (Helm config.trustedProxies) to the ingress pod CIDR",
					"peer", peer.String())
			}
		}
		c.Next()
	}
}

// remotePeer is the IP of the request's direct peer, or nil.
func remotePeer(c *gin.Context) net.IP {
	host, _, err := net.SplitHostPort(c.Request.RemoteAddr)
	if err != nil {
		host = c.Request.RemoteAddr
	}
	return net.ParseIP(host)
}

// privatePeer reports whether ip is a private, loopback or link-local address,
// where an ingress or a sidecar proxy sits.
func privatePeer(ip net.IP) bool {
	return ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast()
}
