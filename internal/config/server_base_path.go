package config

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// basePathPattern is a path prefix of one or more segments of letters,
// digits, '.', '_', '~' and '-', with a leading slash and no trailing one.
var basePathPattern = regexp.MustCompile(`^(/[A-Za-z0-9._~-]+)+$`)

// validateBasePath refuses a server.base_path that is not a clean path
// prefix (#1145): it is joined onto every redirect, cookie path and page
// link the server writes, so a trailing slash, a "//" or a "." segment would
// produce URLs the browser reads another way.
func (c *ServerConfig) validateBasePath() error {
	p := c.Server.BasePath
	if p == "" {
		return nil
	}
	if !basePathPattern.MatchString(p) {
		return fmt.Errorf("server.base_path %q must be a path such as /dexaflow: a leading slash, no trailing one, segments of letters, digits, '.', '_', '~' or '-'", p)
	}
	for seg := range strings.SplitSeq(p[1:], "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("server.base_path %q must not have a %q segment", p, seg)
		}
	}
	return c.validateBasePathURLs()
}

// validateBasePathURLs refuses public URLs that leave server.base_path: the
// links built from server.public_url and the sign-in that returns to
// auth.oidc.redirect_url would land outside the prefix, where the server
// answers 404 (#1145).
func (c *ServerConfig) validateBasePathURLs() error {
	p := c.Server.BasePath
	if raw := c.Server.PublicURL; raw != "" {
		if u, err := url.Parse(raw); err == nil && strings.TrimSuffix(u.Path, "/") != p {
			return fmt.Errorf("server.public_url %q must end in server.base_path %q, such as https://host%s", raw, p, p)
		}
	}
	if raw := c.Auth.OIDC.RedirectURL; raw != "" {
		if u, err := url.Parse(raw); err == nil && !strings.HasPrefix(u.Path, p+"/") {
			return fmt.Errorf("auth.oidc.redirect_url %q must be under server.base_path %q, such as https://host%s/api/v2/auth/oidc/callback", raw, p, p)
		}
	}
	return nil
}
