package config

import (
	"fmt"
	"net/url"
	"time"
)

// LineageSection configures OpenLineage emission (ADR 0059): the control plane
// posts a RunEvent for each DAG run and task it settles to an OpenLineage
// HTTP endpoint, such as OpenMetadata's or Marquez's. Off by default.
type LineageSection struct {
	// Enabled turns emission on; URL is then required.
	Enabled bool `mapstructure:"enabled"`
	// URL is the endpoint each event is POSTed to, for example
	// http://openmetadata:8585/api/v1/openlineage/lineage.
	URL string `mapstructure:"url"`
	// APIKey, when set, is sent as a bearer token.
	APIKey string `mapstructure:"api_key"`
	// Namespace is the OpenLineage job namespace of every event.
	Namespace string `mapstructure:"namespace"`
	// Timeout bounds one POST. Emission never holds the scheduler.
	Timeout time.Duration `mapstructure:"timeout"`
}

// Validate refuses an enabled section without a usable endpoint.
func (l LineageSection) Validate() error {
	if !l.Enabled {
		return nil
	}
	u, err := url.Parse(l.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("lineage.url %q must be an absolute http or https URL when lineage.enabled is true", l.URL)
	}
	if u.User != nil {
		return fmt.Errorf("lineage.url must not carry credentials; set lineage.api_key")
	}
	if l.Namespace == "" {
		return fmt.Errorf("lineage.namespace must not be empty")
	}
	if l.Timeout <= 0 || l.Timeout > time.Minute {
		return fmt.Errorf("lineage.timeout must be between 1ms and 1m, got %s", l.Timeout)
	}
	return nil
}
