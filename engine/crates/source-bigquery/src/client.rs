//! The two calls of the Storage Read API the source makes, behind
//! [`ReadApi`] so the tests drive the source with recorded sessions.

use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt};
use object_store::gcp::GcpCredentialProvider;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::proto::storage::big_query_read_client::BigQueryReadClient;
use crate::proto::storage::{
    CreateReadSessionRequest, ReadRowsRequest, ReadRowsResponse, ReadSession,
};
use crate::{Error, Result};

/// The public service.
pub const DEFAULT_ENDPOINT: &str = "https://bigquerystorage.googleapis.com";

/// A boxed future of the API.
pub type ApiFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// The responses of one `ReadRows` call.
pub type RowsStream = BoxStream<'static, Result<ReadRowsResponse>>;

/// The calls the source makes.
pub trait ReadApi: Send + Sync {
    /// `CreateReadSession`.
    fn create_read_session(&self, request: CreateReadSessionRequest) -> ApiFuture<'_, ReadSession>;

    /// `ReadRows` of one stream from a row offset.
    fn read_rows(&self, stream: &str, offset: i64) -> ApiFuture<'_, RowsStream>;
}

/// Percent-encodes a routing header value, keeping `/` as the Google
/// clients do.
fn routing(key: &str, value: &str) -> String {
    let mut out = format!("{key}=");
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// The Storage Read API over gRPC, authorized by the same Google
/// credentials as the connection's Cloud Storage client (workload identity,
/// a service account key or application default credentials), whose
/// `cloud-platform` scope covers BigQuery: one identity for the BigQuery
/// sink, its staging bucket and this source.
pub struct GrpcReadApi {
    client: BigQueryReadClient<Channel>,
    tokens: GcpCredentialProvider,
}

impl std::fmt::Debug for GrpcReadApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcReadApi").finish_non_exhaustive()
    }
}

impl GrpcReadApi {
    /// A client of `endpoint` (TLS with the `WebPKI` roots for `https://`,
    /// plain HTTP/2 for `http://`, as an emulator serves). It connects on
    /// first use.
    ///
    /// It connects on first use, so it is made inside a Tokio runtime.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] for an endpoint that is not a URL.
    pub fn new(endpoint: &str, tokens: GcpCredentialProvider) -> Result<Self> {
        let bad = |e: tonic::transport::Error| {
            Error::InvalidRequest(format!("endpoint {endpoint:?}: {e}"))
        };
        let mut ep = Endpoint::from_shared(endpoint.to_owned())
            .map_err(bad)?
            .connect_timeout(Duration::from_secs(30))
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_while_idle(true);
        if endpoint.starts_with("https://") {
            ep = ep
                .tls_config(ClientTlsConfig::new().with_webpki_roots())
                .map_err(bad)?;
        }
        // A response holds up to 128 MiB of rows.
        let client = BigQueryReadClient::new(ep.connect_lazy())
            .max_decoding_message_size(crate::MAX_MESSAGE_BYTES);
        Ok(Self { client, tokens })
    }

    /// Refuses a response larger than `bytes` as sent, before it is held
    /// whole: the wire share of [`crate::ReadMemory`]. The call fails with
    /// `OUT_OF_RANGE`, which no retry passes.
    #[must_use]
    pub fn with_max_message_bytes(mut self, bytes: usize) -> Self {
        self.client = self.client.max_decoding_message_size(bytes);
        self
    }

    async fn request<T>(&self, message: T, params: String) -> Result<tonic::Request<T>> {
        let token = self
            .tokens
            .get_credential()
            .await
            .map_err(|e| Error::Credentials(e.to_string()))?;
        let mut req = tonic::Request::new(message);
        let auth = MetadataValue::try_from(format!("Bearer {}", token.bearer))
            .map_err(|e| Error::Credentials(e.to_string()))?;
        req.metadata_mut().insert("authorization", auth);
        let params =
            MetadataValue::try_from(params).map_err(|e| Error::InvalidRequest(e.to_string()))?;
        req.metadata_mut().insert("x-goog-request-params", params);
        Ok(req)
    }
}

impl ReadApi for GrpcReadApi {
    fn create_read_session(&self, request: CreateReadSessionRequest) -> ApiFuture<'_, ReadSession> {
        Box::pin(async move {
            let table = request
                .read_session
                .as_ref()
                .map_or_else(String::new, |s| s.table.clone());
            let req = self
                .request(request, routing("read_session.table", &table))
                .await?;
            let mut client = self.client.clone();
            Ok(client.create_read_session(req).await?.into_inner())
        })
    }

    fn read_rows(&self, stream: &str, offset: i64) -> ApiFuture<'_, RowsStream> {
        let stream = stream.to_owned();
        Box::pin(async move {
            let message = ReadRowsRequest {
                read_stream: stream.clone(),
                offset,
                output_format_serialization_options: None,
            };
            let req = self
                .request(message, routing("read_stream", &stream))
                .await?;
            let mut client = self.client.clone();
            Ok(rows(client.read_rows(req).await?.into_inner()))
        })
    }
}

/// The responses of a call as the source reads them. A stream the server
/// ends with an OK status ends; one cut before its trailers, or ended
/// without a `grpc-status`, yields an error (tonic reports `UNKNOWN` or
/// `INTERNAL`), which the reader treats as transient and reopens at its
/// offset, so a cut stream never reads as a complete one.
fn rows(s: tonic::codec::Streaming<ReadRowsResponse>) -> RowsStream {
    s.map(|r| r.map_err(Error::from)).boxed()
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use bytes::Bytes;
    use futures_util::StreamExt;
    use http_body::Frame;
    use http_body_util::StreamBody;
    use prost::Message;
    use tonic::codec::Codec;

    use super::{ReadRowsResponse, routing, rows};
    use crate::Error;

    /// One gRPC message frame: uncompressed flag, length, bytes.
    fn message(row_count: i64) -> Bytes {
        let body = ReadRowsResponse {
            row_count,
            ..ReadRowsResponse::default()
        }
        .encode_to_vec();
        let mut out = vec![0u8];
        out.extend_from_slice(&u32::try_from(body.len()).unwrap().to_be_bytes());
        out.extend_from_slice(&body);
        Bytes::from(out)
    }

    fn trailers(status: &str) -> http::HeaderMap {
        let mut t = http::HeaderMap::new();
        t.insert("grpc-status", status.parse().unwrap());
        t
    }

    async fn read(frames: Vec<Frame<Bytes>>) -> Vec<Result<i64, Error>> {
        let body = StreamBody::new(futures_util::stream::iter(
            frames.into_iter().map(Ok::<_, Infallible>),
        ));
        let decoder =
            tonic_prost::ProstCodec::<ReadRowsResponse, ReadRowsResponse>::default().decoder();
        let s =
            tonic::codec::Streaming::new_response(decoder, body, http::StatusCode::OK, None, None);
        rows(s).map(|r| r.map(|m| m.row_count)).collect().await
    }

    #[tokio::test]
    async fn a_stream_with_an_ok_status_ends() {
        let got = read(vec![
            Frame::data(message(3)),
            Frame::trailers(trailers("0")),
        ])
        .await;
        assert_eq!(got.len(), 1);
        assert_eq!(*got[0].as_ref().unwrap(), 3);
    }

    #[tokio::test]
    async fn a_stream_cut_before_its_trailers_fails_and_may_be_reopened() {
        let got = read(vec![Frame::data(message(3))]).await;
        assert_eq!(got.len(), 2, "{got:?}");
        let err = got[1].as_ref().unwrap_err();
        assert!(err.is_transient(), "{err}");
    }

    #[tokio::test]
    async fn a_stream_cut_inside_a_message_fails() {
        let whole = message(3);
        let cut = whole.slice(..whole.len() - 1);
        let got = read(vec![Frame::data(cut)]).await;
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(got[0].as_ref().unwrap_err().is_transient());
    }

    #[tokio::test]
    async fn a_stream_the_server_failed_reports_its_status() {
        let got = read(vec![
            Frame::data(message(1)),
            Frame::trailers(trailers("9")),
        ])
        .await;
        let err = got[1].as_ref().unwrap_err();
        assert!(
            matches!(err, Error::Api { code, transient: false, .. } if code == "FailedPrecondition"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn the_client_shows_no_credentials() {
        let tokens: object_store::gcp::GcpCredentialProvider = std::sync::Arc::new(
            object_store::StaticCredentialProvider::new(object_store::gcp::GcpCredential {
                bearer: "secret-token".into(),
            }),
        );
        let api =
            super::GrpcReadApi::new("http://127.0.0.1:1", std::sync::Arc::clone(&tokens)).unwrap();
        assert_eq!(format!("{api:?}"), "GrpcReadApi { .. }");
        assert!(super::GrpcReadApi::new("not a url", tokens).is_err());
    }

    #[test]
    fn routing_values_are_encoded_but_keep_slashes() {
        assert_eq!(
            routing(
                "read_session.table",
                "projects/p/datasets/d/tables/my table"
            ),
            "read_session.table=projects/p/datasets/d/tables/my%20table"
        );
    }
}
