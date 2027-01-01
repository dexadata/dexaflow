// Package otelscope holds the OpenTelemetry instrumentation scope of the
// server's spans. It imports nothing from the repository, so any package can
// open a span under it without an import cycle through observability.
package otelscope

// Name is the instrumentation scope of every span the server opens (request,
// scheduler.tick, scheduler.dispatch). It names the library, not the process,
// so it stays the same whatever OTEL_SERVICE_NAME says (#3057).
const Name = "dexaflow"
