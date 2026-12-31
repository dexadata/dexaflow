//! The span of a fetch: kind, reason, error class, and no secret.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::{Arc, Mutex};

use dexaflow_engine_credentials::{ClientCredentials, Refreshing, SecretSource, SecretString};
use opentelemetry::trace::Status;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};

#[derive(Debug, Clone, Default)]
struct Kept(Arc<Mutex<Vec<SpanData>>>);

impl SpanExporter for Kept {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        self.0.lock().unwrap().extend(batch);
        std::future::ready(Ok(()))
    }
}

const SECRET: &str = "client-secret-in-span-test";

fn attr(s: &SpanData, key: &str) -> Option<String> {
    s.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
}

// One test in this binary: it sets the global tracer provider.
#[tokio::test]
async fn each_fetch_is_a_span_with_its_reason_and_error_class() {
    let kept = Kept::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(kept.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider);

    let srv = common::start().await;
    srv.reply(200, r#"{"access_token":"tok-1","expires_in":3600}"#);
    srv.reply(401, r#"{"error":"invalid_client"}"#);
    let f =
        ClientCredentials::databricks("h", "sp", SecretSource::Inline(SecretString::new(SECRET)))
            .unwrap()
            .with_token_url(&srv.url);
    let cache = Refreshing::new(f);
    let lease = cache.get().await.unwrap();
    cache.get().await.unwrap();
    cache.invalidate(lease.generation).await;
    cache.get().await.unwrap_err();

    let spans = kept.0.lock().unwrap().clone();
    assert_eq!(
        spans.len(),
        2,
        "one span per fetch, none for a cached credential"
    );
    assert!(spans.iter().all(|s| s.name == "credentials.fetch"));
    assert_eq!(
        attr(&spans[0], "dexaflow.credential.kind").as_deref(),
        Some("databricks_oauth_m2m")
    );
    assert_eq!(
        attr(&spans[0], "dexaflow.credential.reason").as_deref(),
        Some("initial")
    );
    assert_eq!(spans[0].status, Status::Unset);
    assert_eq!(
        attr(&spans[1], "dexaflow.credential.reason").as_deref(),
        Some("invalidated")
    );
    assert_eq!(
        attr(&spans[1], "error.type").as_deref(),
        Some("credentials_refused")
    );
    assert!(matches!(spans[1].status, Status::Error { .. }));
    for s in &spans {
        let all = format!("{:?} {:?} {:?}", s.attributes, s.status, s.events);
        assert!(!all.contains(SECRET) && !all.contains("tok-1"), "{all}");
    }
}
