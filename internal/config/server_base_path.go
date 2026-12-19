package config

import (
	"fmt"
	"regexp"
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
	for _, seg := range regexp.MustCompile(`/`).Split(p[1:], -1) {
		if seg == "." || seg == ".." {
			return fmt.Errorf("server.base_path %q must not have a %q segment", p, seg)
		}
	}
	return nil
}
