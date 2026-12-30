//! Traces of the engine, on the contract every component outside the Go
//! server follows: the parent comes from `TRACEPARENT` (and `TRACESTATE`),
//! the spans go over OTLP with the standard `OTEL_*` variables, and nothing
//! is exported, nor any thread started, when no endpoint is set.
//!
//! Spans are named `<component>.<operation>`: `engine.<role>` for the task,
//! `source.plan` and `source.read` (client spans to the database),
//! `sink.read_cursor`, `sink.stage` and `sink.publish`. Our attributes are
//! `dexaflow.*`; the database ones follow the stable semantic conventions.
//! No attribute carries a credential: only connection ids, hosts, ports and
//! database names.

use std::collections::HashMap;
use std::fmt::Display;

use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer};
use opentelemetry::{Context, KeyValue, global};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;

/// The instrumentation scope and the default `service.name`.
pub const SERVICE: &str = "dexaflow-engine";

/// The installed exporter, if any. [`Telemetry::shutdown`] flushes it.
pub struct Telemetry {
    provider: Option<SdkTracerProvider>,
}

/// Whether the variables ask for an exporter: an OTLP endpoint is set, and
/// neither `OTEL_SDK_DISABLED=true` nor `OTEL_TRACES_EXPORTER=none` turns it
/// off.
#[must_use]
pub fn wanted(env: &dyn Fn(&str) -> Option<String>) -> bool {
    let set = |k: &str| env(k).is_some_and(|v| !v.trim().is_empty());
    let off = env("OTEL_SDK_DISABLED").is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        || env("OTEL_TRACES_EXPORTER").is_some_and(|v| v.trim().eq_ignore_ascii_case("none"));
    !off && (set("OTEL_EXPORTER_OTLP_ENDPOINT") || set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
}

impl Telemetry {
    /// No exporter: spans go to the default no-op provider.
    #[must_use]
    pub const fn off() -> Self {
        Self { provider: None }
    }

    /// Installs the OTLP exporter as the global tracer provider when
    /// [`wanted`] says so. Call it outside an async runtime: the exporter's
    /// HTTP client is a blocking one, run on the batch processor's thread.
    ///
    /// # Errors
    ///
    /// Why the exporter could not be built. The task runs untraced then.
    pub fn init(env: &dyn Fn(&str) -> Option<String>) -> Result<Self, String> {
        if !wanted(env) {
            return Ok(Self { provider: None });
        }
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .build()
            .map_err(|e| format!("building the OTLP exporter: {e}"))?;
        // Resource::builder reads OTEL_SERVICE_NAME and
        // OTEL_RESOURCE_ATTRIBUTES; the engine names itself only when the
        // variables do not.
        let mut resource = Resource::builder();
        if env("OTEL_SERVICE_NAME").is_none_or(|v| v.trim().is_empty()) {
            resource = resource.with_service_name(SERVICE);
        }
        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(resource.build())
            .build();
        global::set_tracer_provider(provider.clone());
        Ok(Self {
            provider: Some(provider),
        })
    }

    /// Exports what is buffered and stops the exporter.
    pub fn shutdown(self) {
        if let Some(p) = self.provider {
            let _ = p.shutdown();
        }
    }
}

/// The context the agent's `TRACEPARENT` and `TRACESTATE` name, or an empty
/// one, which makes the task's span a root.
#[must_use]
pub fn parent(env: &dyn Fn(&str) -> Option<String>) -> Context {
    if env("TRACEPARENT").is_none_or(|v| v.trim().is_empty()) {
        return Context::new();
    }
    let mut carrier = HashMap::new();
    for (var, key) in [("TRACEPARENT", "traceparent"), ("TRACESTATE", "tracestate")] {
        if let Some(v) = env(var) {
            carrier.insert(key.to_owned(), v);
        }
    }
    TraceContextPropagator::new().extract(&carrier)
}

/// Starts the span `name` as a child of `parent` and returns the context
/// that holds it. The span ends with [`end`], or when the last clone of the
/// context is dropped.
#[must_use]
pub fn start(
    parent: &Context,
    name: &'static str,
    kind: SpanKind,
    attrs: Vec<KeyValue>,
) -> Context {
    let tracer = global::tracer(SERVICE);
    let span = tracer
        .span_builder(name)
        .with_kind(kind)
        .with_attributes(attrs)
        .start_with_context(&tracer, parent);
    parent.with_span(span)
}

/// Marks the span of `cx` failed: the error status with its message, and an
/// `exception` event, as the semantic conventions record one.
pub fn fail(cx: &Context, err: &dyn Display) {
    let msg = err.to_string();
    let span = cx.span();
    span.add_event(
        "exception",
        vec![KeyValue::new("exception.message", msg.clone())],
    );
    span.set_status(Status::error(msg));
}

/// Ends the span of `cx` with `result`: the attributes on success, the error
/// otherwise.
pub fn end<T, E: Display>(cx: &Context, result: &Result<T, E>, attrs: Vec<KeyValue>) {
    let span = cx.span();
    match result {
        Ok(_) => {
            for kv in attrs {
                span.set_attribute(kv);
            }
        }
        Err(e) => fail(cx, e),
    }
    span.end();
}

#[cfg(test)]
mod tests;
