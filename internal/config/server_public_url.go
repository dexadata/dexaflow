package config

import (
	"fmt"
	"net/url"
)

// validatePublicURL refuses a server.public_url that cannot prefix a link: it
// must be an absolute http or https URL with a host and no query or fragment
// (#2565). Empty is valid and builds no links.
func (c *ServerConfig) validatePublicURL() error {
	raw := c.Server.PublicURL
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("server.public_url %q: %w", raw, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("server.public_url %q must be an absolute http or https URL, such as https://dexaflow.example.com", raw)
	}
	if u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return fmt.Errorf("server.public_url %q must not carry a query, a fragment or credentials", raw)
	}
	return nil
}
