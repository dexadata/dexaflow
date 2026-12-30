#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use std::sync::{Arc, Mutex};

use opentelemetry::trace::{Status, TraceContextExt, Tracer, TracerProvider};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};

use super::*;

/// Keeps every span it is given.
#[derive(Debug, Clone, Default)]
struct Kept(Arc<Mutex<Vec<SpanData>>>);

impl SpanExporter for Kept {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        self.0.lock().unwrap().extend(batch);
        std::future::ready(Ok(()))
    }
}

/// Ends a fresh span with `result` while its context is still held, so only
/// `end` can end it, and returns the span as exported.
fn ended(result: &Result<(), dexaflow_engine_core::Error>) -> SpanData {
    let kept = Kept::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(kept.clone())
        .build();
    let tracer = provider.tracer("test");
    let cx = Context::new().with_span(tracer.start("sink.stage"));
    end(&cx, result, vec![KeyValue::new("dexaflow.rows", 3)]);
    let spans = kept.0.lock().unwrap().clone();
    drop(cx);
    assert_eq!(
        spans.len(),
        1,
        "end exports the span before its context drops"
    );
    spans.into_iter().next().unwrap()
}

#[test]
fn a_span_that_succeeds_ends_with_its_attributes() {
    let span = ended(&Ok(()));
    assert_eq!(span.status, Status::Unset);
    assert!(
        span.attributes
            .iter()
            .any(|kv| kv.key.as_str() == "dexaflow.rows")
    );
}

#[test]
fn a_span_that_fails_ends_with_its_error_type_and_never_the_error_text() {
    let span = ended(&Err(dexaflow_engine_core::Error::Invalid(
        "row 7 holds secretvalue".to_owned(),
    )));
    assert_eq!(span.status, Status::error("invalid"));
    let attr = |k: &str| {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == k)
            .map(|kv| kv.value.to_string())
    };
    assert_eq!(attr("error.type").as_deref(), Some("invalid"));
    assert_eq!(
        attr("dexaflow.rows"),
        None,
        "the success attributes are left out"
    );
    let event = span.events.iter().next().unwrap();
    assert_eq!(event.name, "exception");
    let dump = format!("{span:?}");
    assert!(!dump.contains("secretvalue"), "{dump}");
}

#[test]
fn errors_are_classed_through_the_layers_they_cross() {
    use dexaflow_engine_core::Error as Core;
    use dexaflow_source_postgres::Error as Pg;
    let value = || Pg::Value {
        column: "c".into(),
        row: 1,
        reason: "secretvalue".into(),
    };
    assert_eq!(value().error_type(), "invalid_value");
    assert_eq!(Core::store(value()).error_type(), "invalid_value");
    assert_eq!(Core::store("plain").error_type(), "store");
    assert_eq!(Core::Conflict.error_type(), "conflict");
    assert_eq!(Core::Stale(String::new()).error_type(), "stale");
    assert_eq!(Core::NotLive.error_type(), "not_live");
    assert_eq!(Core::Stopped.error_type(), "stopped");
    assert_eq!(
        Core::SchemaMismatch(String::new()).error_type(),
        "schema_mismatch"
    );
    assert_eq!(value().status_code(), None);
}

#[test]
fn an_endpoint_asks_for_an_exporter_unless_the_sdk_or_traces_are_off() {
    let with = |vars: &[(&str, &str)]| {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        wanted(&|k: &str| vars.get(k).cloned())
    };
    let ep = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318");
    assert!(!with(&[]));
    assert!(!with(&[("OTEL_EXPORTER_OTLP_ENDPOINT", " ")]));
    assert!(with(&[ep]));
    assert!(with(&[(
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "http://c:4318"
    )]));
    assert!(!with(&[ep, ("OTEL_SDK_DISABLED", " TRUE")]));
    assert!(with(&[ep, ("OTEL_SDK_DISABLED", "false")]));
    assert!(!with(&[ep, ("OTEL_TRACES_EXPORTER", "none")]));
    assert!(with(&[ep, ("OTEL_TRACES_EXPORTER", "otlp")]));
    assert!(!with(&[("OTEL_SDK_DISABLED", "true")]));
}

#[test]
fn a_database_failure_carries_its_status_code() {
    let kept = Kept::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(kept.clone())
        .build();
    let cx = Context::new().with_span(provider.tracer("test").start("source.read"));
    fail_as(&cx, "22P02".to_owned(), Some("22P02".to_owned()));
    cx.span().end();
    let span = kept.0.lock().unwrap()[0].clone();
    assert!(
        span.attributes
            .iter()
            .any(|kv| kv.key.as_str() == "db.response.status_code"
                && kv.value.to_string() == "22P02")
    );
}
