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
    assert_eq!(Core::LogGap(String::new()).error_type(), "log_gap");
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

/// A real server error with the SQLSTATE 22P02, from the test server of
/// `DEXAFLOW_ENGINE_TEST_PG`, or `None` outside CI when it is not set.
fn server_error() -> Option<tokio_postgres::Error> {
    let Ok(conn) = std::env::var("DEXAFLOW_ENGINE_TEST_PG") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "DEXAFLOW_ENGINE_TEST_PG is required under CI"
        );
        return None;
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    Some(rt.block_on(async {
        let (client, connection) = tokio_postgres::connect(&conn, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        client
            .query("SELECT 'secretvalue'::int", &[])
            .await
            .unwrap_err()
    }))
}

#[test]
fn a_server_error_keeps_its_sqlstate_through_every_layer() {
    use dexaflow_engine_core::Error as Core;
    use dexaflow_source_postgres::Error as Pg;
    let Some(raw) = server_error() else { return };
    let code = Some("22P02".to_owned());
    let pg = Pg::Postgres(raw);
    assert_eq!(pg.error_type(), "22P02");
    assert_eq!(pg.status_code(), code);
    let stored = Core::store(pg);
    assert_eq!(stored.error_type(), "22P02");
    assert_eq!(stored.status_code(), code);
    let run = crate::stream::etl::RunError::Failed(stored);
    assert_eq!(run.error_type(), "22P02");
    assert_eq!(run.status_code(), code);
}

#[test]
fn an_error_the_database_did_not_send_has_no_status_code() {
    use dexaflow_engine_core::Error as Core;
    use dexaflow_source_postgres::Error as Pg;
    assert_eq!(Pg::Protocol(String::new()).status_code(), None);
    assert_eq!(Core::store(Pg::Protocol(String::new())).status_code(), None);
    assert_eq!(Core::store("plain").status_code(), None);
    assert_eq!(Core::Conflict.status_code(), None);
    let run = crate::stream::etl::RunError::Contract(String::new());
    assert_eq!(run.status_code(), None);
    assert_eq!(run.error_type(), "contract");
    let failed = crate::stream::etl::RunError::Failed(Core::Conflict);
    assert_eq!(failed.status_code(), None);
    assert_eq!(failed.error_type(), "conflict");
}

#[test]
fn a_mysql_error_is_classed_by_its_sqlstate_without_its_text() {
    use dexaflow_engine_core::Error as Core;
    use dexaflow_source_mysql::Error as My;
    let server = || My::Server {
        code: 1366,
        state: "HY000".to_owned(),
        message: "Incorrect integer value: 'secretvalue'".to_owned(),
    };
    assert_eq!(server().error_type(), "HY000");
    assert_eq!(server().status_code().as_deref(), Some("HY000"));
    assert_eq!(Core::store(server()).error_type(), "HY000");
    assert_eq!(
        Core::store(server()).status_code().as_deref(),
        Some("HY000")
    );
    let cases = [
        (My::Io(std::io::Error::other("x")), "connection"),
        (My::Protocol(String::new()), "protocol"),
        (My::Auth(String::new()), "auth"),
        (My::InvalidRequest(String::new()), "invalid_request"),
    ];
    for (e, kind) in cases {
        assert_eq!(e.status_code(), None, "{e}");
        assert_eq!(Core::store(e).error_type(), kind);
    }
}

#[test]
fn an_object_store_error_is_classed_by_kind_without_its_path() {
    use dexaflow_engine_core::Error as Core;
    use dexaflow_source_object_store::Error as Obj;
    let cases = [
        (
            Obj::Store(object_store::Error::NotFound {
                path: "secret/path".to_owned(),
                source: "x".into(),
            }),
            "not_found",
        ),
        (
            Obj::Store(object_store::Error::PermissionDenied {
                path: "secret/path".to_owned(),
                source: "x".into(),
            }),
            "permission_denied",
        ),
        (
            Obj::Store(object_store::Error::Unauthenticated {
                path: "secret/path".to_owned(),
                source: "x".into(),
            }),
            "unauthenticated",
        ),
        (
            Obj::Store(object_store::Error::Precondition {
                path: "secret/path".to_owned(),
                source: "x".into(),
            }),
            "precondition",
        ),
        (
            Obj::Store(object_store::Error::NotImplemented {
                operation: "secret".to_owned(),
                implementer: String::new(),
            }),
            "object_store",
        ),
        (
            Obj::ObjectChanged {
                path: "secret/path".to_owned(),
            },
            "object_changed",
        ),
        (
            Obj::Format {
                path: "secret/path".to_owned(),
                reason: String::new(),
            },
            "invalid_format",
        ),
        (Obj::InvalidRequest(String::new()), "invalid_request"),
    ];
    for (e, kind) in cases {
        assert_eq!(e.status_code(), None, "{e}");
        assert_eq!(Core::store(e).error_type(), kind);
    }
}
