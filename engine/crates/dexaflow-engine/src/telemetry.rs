//! Traces of the engine, on the contract every component outside the Go
//! server follows: the parent comes from `TRACEPARENT` (and `TRACESTATE`),
//! the spans go over OTLP with the standard `OTEL_*` variables, and nothing
//! is exported, nor any thread started, when no endpoint is set.
//!
//! Spans are named `<component>.<operation>`: `engine.<role>` for the task,
//! `source.plan` and `source.read` (client spans to the database),
//! `sink.stage` and `sink.publish`. Our attributes are
//! `dexaflow.*`; the database ones follow the stable semantic conventions.
//! No attribute carries a credential: only connection ids, hosts, ports and
//! database names. A failed span carries a fixed class of the failure
//! (`error.type`, and `db.response.status_code` with the SQLSTATE of a
//! database error), never the error's text, which can hold row values; the
//! text stays in the task log.

use std::collections::HashMap;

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

/// A failure as a span records it. A span leaves the pod for the trace
/// backend, and a database message can carry row values, so the span holds
/// a fixed class of the failure and, for a database error, its status code;
/// the message itself stays in the task log.
pub trait ErrorClass {
    /// The `error.type` of the span: a short, fixed name.
    fn error_type(&self) -> String;

    /// The `db.response.status_code`, when the database sent one.
    fn status_code(&self) -> Option<String>;
}

impl ErrorClass for dexaflow_source_postgres::Error {
    fn error_type(&self) -> String {
        // The semantic conventions name a database failure by its code.
        self.sqlstate()
            .map_or_else(|| self.kind().to_owned(), ToOwned::to_owned)
    }

    fn status_code(&self) -> Option<String> {
        self.sqlstate().map(ToOwned::to_owned)
    }
}

impl ErrorClass for dexaflow_source_mysql::Error {
    fn error_type(&self) -> String {
        use dexaflow_source_mysql::Error as E;
        match self {
            E::Server { state, .. } => state.clone(),
            E::Io(_) => "connection".to_owned(),
            E::Protocol(_) => "protocol".to_owned(),
            E::Auth(_) => "auth".to_owned(),
            E::Refused { .. } => "refused_type".to_owned(),
            E::Value { .. } => "invalid_value".to_owned(),
            E::SchemaChanged { .. } => "schema_changed".to_owned(),
            E::DefinitionChanged { .. } => "definition_changed".to_owned(),
            E::OpenTransactions { .. } => "open_transactions".to_owned(),
            E::SnapshotTooLong { .. } => "snapshot_too_long".to_owned(),
            E::InvalidRequest(_) => "invalid_request".to_owned(),
        }
    }

    fn status_code(&self) -> Option<String> {
        match self {
            dexaflow_source_mysql::Error::Server { state, .. } => Some(state.clone()),
            _ => None,
        }
    }
}

impl ErrorClass for dexaflow_source_object_store::Error {
    fn error_type(&self) -> String {
        use dexaflow_source_object_store::Error as E;
        let kind = match self {
            E::Store(e) => match e {
                object_store::Error::NotFound { .. } => "not_found",
                object_store::Error::PermissionDenied { .. } => "permission_denied",
                object_store::Error::Unauthenticated { .. } => "unauthenticated",
                object_store::Error::Precondition { .. } => "precondition",
                _ => "object_store",
            },
            E::ObjectChanged { .. } => "object_changed",
            E::Format { .. } => "invalid_format",
            E::Refused { .. } => "refused_type",
            E::Value { .. } => "invalid_value",
            E::SchemaChanged { .. } => "schema_changed",
            E::InvalidRequest(_) => "invalid_request",
        };
        kind.to_owned()
    }

    /// A store has no status code of the database conventions.
    fn status_code(&self) -> Option<String> {
        None
    }
}

/// The source error a core store error wraps, if it is one this build
/// knows.
fn source_class<'a>(
    inner: &'a (dyn std::error::Error + Send + Sync + 'static),
) -> Option<&'a dyn ErrorClass> {
    if let Some(e) = inner.downcast_ref::<dexaflow_source_postgres::Error>() {
        return Some(e);
    }
    if let Some(e) = inner.downcast_ref::<dexaflow_source_mysql::Error>() {
        return Some(e);
    }
    inner
        .downcast_ref::<dexaflow_source_object_store::Error>()
        .map(|e| e as &dyn ErrorClass)
}

impl ErrorClass for dexaflow_engine_core::Error {
    fn error_type(&self) -> String {
        use dexaflow_engine_core::Error as E;
        match self {
            E::Store(inner) => source_class(inner.as_ref())
                .map_or_else(|| "store".to_owned(), ErrorClass::error_type),
            E::Invalid(_) => "invalid".to_owned(),
            E::SchemaMismatch(_) => "schema_mismatch".to_owned(),
            E::Conflict => "conflict".to_owned(),
            E::Stale(_) => "stale".to_owned(),
            E::NotLive => "not_live".to_owned(),
            E::Stopped => "stopped".to_owned(),
            E::LogGap(_) => "log_gap".to_owned(),
        }
    }

    fn status_code(&self) -> Option<String> {
        match self {
            dexaflow_engine_core::Error::Store(inner) => {
                source_class(inner.as_ref()).and_then(ErrorClass::status_code)
            }
            _ => None,
        }
    }
}

/// Marks the span of `cx` failed with `err`'s class: `error.type`, the
/// error status, and an `exception` event with the type only.
pub fn fail(cx: &Context, err: &dyn ErrorClass) {
    fail_as(cx, err.error_type(), err.status_code());
}

/// Marks the span of `cx` failed with the class `error_type`.
pub fn fail_as(cx: &Context, error_type: String, status_code: Option<String>) {
    let span = cx.span();
    span.set_attribute(KeyValue::new("error.type", error_type.clone()));
    if let Some(code) = status_code {
        span.set_attribute(KeyValue::new("db.response.status_code", code));
    }
    span.add_event(
        "exception",
        vec![KeyValue::new("exception.type", error_type.clone())],
    );
    span.set_status(Status::error(error_type));
}

/// Ends the span of `cx` with `result`: the attributes on success, the error
/// class otherwise.
pub fn end<T, E: ErrorClass>(cx: &Context, result: &Result<T, E>, attrs: Vec<KeyValue>) {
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
