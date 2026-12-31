//! What the object store clients do with their credentials when a custom
//! endpoint answers with a redirect to another host. The endpoint rule of
//! `stream::endpoint` relies on these: a Cloud Storage client drops its
//! bearer token on a redirect to another host, and an S3 client keeps the
//! session token header, which is why S3 with the pod's session credentials
//! takes no custom endpoint at all.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use object_store::aws::AmazonS3Builder;
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use object_store::path::Path;
use object_store::{ObjectStoreExt, StaticCredentialProvider};

/// The credential header names of each request a server saw.
type Seen = Arc<Mutex<Vec<Vec<String>>>>;

/// A server on a loopback port that records the credential headers of each
/// request and answers with a redirect to `to`, or 404 without one.
fn server(to: Option<String>) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let mut socket = socket.unwrap();
            let mut buf = vec![0; 16 * 1024];
            let n = socket.read(&mut buf).unwrap();
            let request = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
            let headers = request
                .lines()
                .filter_map(|l| l.split_once(':').map(|(name, _)| name.trim().to_owned()))
                .filter(|name| name == "authorization" || name == "x-amz-security-token")
                .collect();
            log.lock().unwrap().push(headers);
            let reply = match &to {
                Some(url) => format!(
                    "HTTP/1.1 307 Temporary Redirect\r\nlocation: {url}\r\ncontent-length: 0\r\n\r\n"
                ),
                None => "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n".to_owned(),
            };
            let _ = socket.write_all(reply.as_bytes());
        }
    });
    (format!("http://127.0.0.1:{port}"), seen)
}

/// A loopback endpoint that redirects to another host (`localhost` on
/// another port), and what that other host saw.
fn redirecting() -> (String, Seen, Seen) {
    let (other, other_seen) = server(None);
    let other = other.replace("127.0.0.1", "localhost");
    let (endpoint, seen) = server(Some(format!("{other}/b/x")));
    (endpoint, seen, other_seen)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn a_gcs_client_drops_its_token_on_a_redirect_to_another_host() {
    let (endpoint, seen, other) = redirecting();
    let store = GoogleCloudStorageBuilder::new()
        .with_bucket_name("b")
        .with_base_url(&endpoint)
        .with_credentials(Arc::new(StaticCredentialProvider::new(GcpCredential {
            bearer: "token".into(),
        })))
        .build()
        .unwrap();
    let _ = runtime().block_on(store.head(&Path::from("x")));
    assert_eq!(
        *seen.lock().unwrap(),
        vec![vec!["authorization".to_owned()]]
    );
    let other = other.lock().unwrap();
    assert!(!other.is_empty(), "the redirect was not followed");
    assert!(other.iter().all(Vec::is_empty), "{other:?}");
}

#[test]
fn an_s3_client_keeps_its_session_token_on_a_redirect_to_another_host() {
    let (endpoint, _, other) = redirecting();
    let store = AmazonS3Builder::new()
        .with_bucket_name("b")
        .with_region("us-east-1")
        .with_endpoint(&endpoint)
        .with_allow_http(true)
        .with_access_key_id("AKID")
        .with_secret_access_key("secret")
        .with_token("session")
        .build()
        .unwrap();
    let _ = runtime().block_on(store.head(&Path::from("x")));
    let other = other.lock().unwrap();
    assert!(!other.is_empty(), "the redirect was not followed");
    assert!(
        other
            .iter()
            .all(|h| h == &vec!["x-amz-security-token".to_owned()]),
        "{other:?}"
    );
}
