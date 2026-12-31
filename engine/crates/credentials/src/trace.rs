//! The span of a fetch.

use opentelemetry::trace::{Span, SpanKind, Status, Tracer};
use opentelemetry::{KeyValue, global};

use crate::Error;

/// The tracer name, the engine's service.
const TRACER: &str = "dexaflow-engine";

/// Records one fetch as the span `credentials.fetch`: the fetcher's kind,
/// why it fetched and, on failure, the error class and message (which hold
/// no secret).
pub(crate) fn record(kind: &'static str, reason: &'static str, result: Result<(), &Error>) {
    let tracer = global::tracer(TRACER);
    let mut span = tracer
        .span_builder("credentials.fetch")
        .with_kind(SpanKind::Client)
        .with_attributes(vec![
            KeyValue::new("dexaflow.credential.kind", kind),
            KeyValue::new("dexaflow.credential.reason", reason),
        ])
        .start(&tracer);
    if let Err(e) = result {
        span.set_attribute(KeyValue::new("error.type", e.class()));
        span.set_status(Status::error(e.to_string()));
    }
    span.end();
}
