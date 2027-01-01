---
title: Tracing
weight: 61
description: "What the control plane traces with OpenTelemetry today, how to export it, and what is not traced yet."
---

The control plane can export traces with OpenTelemetry. Tracing is off by
default; metrics ([Metrics](/reference/metrics/)) and structured logs are
always on.

## Turning it on

With the Helm chart:

```yaml
observability:
  otel:
    enabled: true
    endpoint: otel-collector.monitoring:4317
    sampleRatio: 0.1      # optional, keep 10% of request traces
    skipProbeSpans: true  # optional, no spans for /healthz, /readyz, /static/*
```

Without the chart, set `DEXAFLOW_OBSERVABILITY_OTEL_ENABLED=true` and
`DEXAFLOW_OBSERVABILITY_OTEL_ENDPOINT`, and optionally
`DEXAFLOW_OBSERVABILITY_OTEL_SAMPLE_RATIO` and
`DEXAFLOW_OBSERVABILITY_OTEL_SKIP_PROBE_SPANS` (see
[Configuration](/reference/configuration/)).

The endpoint is required. Since 0.7.0 tracing turned on without one fails:
the chart refuses to render and the server refuses to boot, both naming
`observability.otel.endpoint`. For a collector in the same pod, set
`localhost:4317`.

## Where spans go

The exporter speaks OTLP over plaintext gRPC and sends no headers, so it needs a
collector inside the cluster, such as the OpenTelemetry Collector or Grafana
Alloy. The collector then forwards to your backend, with TLS and the API key a
hosted backend asks for. Exporting straight to a hosted endpoint, and the
standard `OTEL_EXPORTER_OTLP_*` variables, are tracked in #3061.

Spans carry `service.name=dexaflow-server` and the instrumentation scope
`dexaflow`. Set the standard `OTEL_SERVICE_NAME` variable on the control plane
to report another service name, for example to tell several installs apart in
one backend; the scope stays `dexaflow`. Before 0.7.0 the service name was
`leoflow-server` and the scope `leoflow`
([the 0.7.0 notes](/operate/upgrades/version-notes/#upgrading-to-070-traces-report-dexaflow-server)).

## What is traced

| Span | Kind | When | Attributes |
|---|---|---|---|
| `<METHOD> <route>` | server | Every API request | `http.request.method`, `http.route`, `http.response.status_code`. The older `http.method` and `http.status_code` are gone since 0.7.0. A 5xx marks the span failed. |
| `scheduler.tick` | internal | Each scheduler tick that has active runs | `dexaflow.active_runs`. An idle tick opens no span. |
| `scheduler.dispatch` | internal | Each task dispatch of the buffered dispatcher, under the tick that decided it | `dexaflow.run_id`, `dexaflow.dag_id`, `dexaflow.task_id`, `dexaflow.disposition` on failure |

An incoming `traceparent` header is not propagated: every request starts its
own trace and is sampled at `sampleRatio`.

## Not traced yet

- Calls to Postgres, Redis, the Kubernetes API and the agent gRPC server (#3062).
- The task attempt in its pod: no trace context reaches the agent, so a trace
  ends in the control plane (#3066).
- Log lines carry no `trace_id` (#3063).

Until these land, use the metrics and the request id that every API log line
and error response carries to follow a problem across components.
