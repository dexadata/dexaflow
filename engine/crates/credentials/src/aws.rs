//! AWS: the `SigV4` signature of a JSON API request (the Redshift Data API),
//! with keys from `object_store`'s credential chain.

use std::fmt;

use http::{HeaderMap, Method};
use object_store::aws::{AwsAuthorizer, AwsCredentialProvider};
use object_store::client::HttpRequest;

use crate::Error;

const KIND: &str = "aws_sigv4";

/// Signs requests to an AWS JSON API with `SigV4`.
///
/// The keys come from an [`AwsCredentialProvider`], the chain the S3 store
/// already builds from the connection (static keys, EKS web identity, the
/// container endpoint, the instance metadata) and refreshes before they
/// expire. A loader that stages on S3 takes the provider of its staging
/// store, `AmazonS3::credentials()`, so both use the same identity and
/// there is one AWS credential chain in the engine.
pub struct AwsSigner {
    credentials: AwsCredentialProvider,
    region: String,
    service: String,
}

impl fmt::Debug for AwsSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsSigner")
            .field("region", &self.region)
            .field("service", &self.service)
            .finish_non_exhaustive()
    }
}

impl AwsSigner {
    /// Signs for `service` (`redshift-data`) in `region`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty region or service.
    pub fn new(
        credentials: AwsCredentialProvider,
        region: &str,
        service: &str,
    ) -> Result<Self, Error> {
        if region.is_empty() {
            return Err(Error::invalid(KIND, "the region is empty"));
        }
        if service.is_empty() {
            return Err(Error::invalid(KIND, "the service is empty"));
        }
        Ok(Self {
            credentials,
            region: region.to_owned(),
            service: service.to_owned(),
        })
    }

    /// The headers that sign a request: `authorization`, `x-amz-date`,
    /// `x-amz-content-sha256` and, for temporary keys,
    /// `x-amz-security-token`. `headers` are the request's own headers
    /// that must be signed with it (`content-type`, `x-amz-target`); the
    /// `host` header is taken from `url`. The `authorization` and token
    /// values come back marked sensitive.
    ///
    /// # Errors
    ///
    /// [`Error::Unavailable`] when the chain cannot give keys now,
    /// [`Error::Invalid`] for a URL or a header the request cannot carry.
    pub async fn sign(
        &self,
        method: Method,
        url: &str,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<HeaderMap, Error> {
        let credential = self
            .credentials
            .get_credential()
            .await
            .map_err(|_| Error::unavailable(KIND, "the AWS credential chain gave no keys"))?;
        let mut req: HttpRequest = http::Request::builder()
            .method(method)
            .uri(url)
            .body(body.to_vec().into())
            .map_err(|_| Error::invalid(KIND, "the request URL is not valid"))?;
        for (k, v) in headers {
            req.headers_mut().insert(k, v.clone());
        }
        AwsAuthorizer::new(&credential, &self.service, &self.region)
            .try_authorize(&mut req, None)
            .map_err(|_| Error::invalid(KIND, "the request cannot be signed"))?;
        let mut out = HeaderMap::new();
        for (k, v) in req.headers() {
            if headers.contains_key(k) {
                continue;
            }
            let mut v = v.clone();
            if k == http::header::AUTHORIZATION || k.as_str() == "x-amz-security-token" {
                v.set_sensitive(true);
            }
            out.insert(k, v);
        }
        Ok(out)
    }
}
