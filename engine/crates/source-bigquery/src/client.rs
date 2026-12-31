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
        let client =
            BigQueryReadClient::new(ep.connect_lazy()).max_decoding_message_size(129 * 1024 * 1024);
        Ok(Self { client, tokens })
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
            let rows = client.read_rows(req).await?.into_inner();
            Ok(rows.map(|r| r.map_err(Error::from)).boxed())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::routing;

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
