package serverapp

import "github.com/dexadata/dexaflow/internal/config"

// otelEndpointWarnings names a tracing setup that exports to the default
// endpoint. An empty observability.otel.endpoint from the environment, which
// the chart renders when otel.endpoint is left empty, does not override the
// default, so the empty-endpoint check of observability.Setup never sees it
// and spans go to localhost:4317 (#3051). Every role exports spans, so every
// role warns.
func otelEndpointWarnings(sec config.OTelSection) []configWarning {
	if !sec.Enabled || sec.Endpoint != config.DefaultOTelEndpoint {
		return nil
	}
	return []configWarning{{
		Msg: "observability.otel.enabled is true and observability.otel.endpoint is the default " + config.DefaultOTelEndpoint +
			": spans go to a collector in this pod, and with none there the exporter keeps retrying; set the collector address (with the Helm chart, observability.otel.endpoint)",
		Key:   "observability.otel.endpoint",
		Value: sec.Endpoint,
	}}
}
