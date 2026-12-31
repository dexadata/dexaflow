//! Credentials of the warehouse and catalog connectors of Dexa Engine
//! (#3205).
//!
//! Every credential a connector sends goes through one cache,
//! [`Refreshing`]: it fetches on first use, fetches again before the
//! credential expires, lets one caller fetch while the others wait for the
//! result (single flight), and drops the credential when the service
//! answers 401 so the next call fetches a fresh one. A service that refuses
//! the fresh credential too fails with [`Error::Refused`], which a retry of
//! the task repeats; nothing loops on a revoked secret.
//!
//! What fetches a credential:
//!
//! | Service | Fetcher | Expiry |
//! |---|---|---|
//! | Snowflake, key pair | [`SnowflakeKeyPair`]: an RS256 JWT signed locally | the JWT's `exp`, one hour at most |
//! | Snowflake, programmatic access token | [`StaticToken`] | none, or a re-read interval |
//! | Snowflake, OAuth | [`SnowflakeOAuth`]: the refresh token grant | the token's `expires_in` |
//! | Databricks, OAuth M2M | [`ClientCredentials::databricks`] | the token's `expires_in` |
//! | Microsoft Entra service principal | [`ClientCredentials::entra`] | the token's `expires_in` |
//! | AWS (Redshift Data API) | [`AwsSigner`] over `object_store`'s credential chain | refreshed by `object_store` |
//! | Iceberg REST catalog vended credentials | the catalog connector's own fetcher, with [`vended_expiry`] | the catalog's `*expires-at-ms` |
//!
//! AWS keys come from the same chain the S3 store already uses (static
//! keys, EKS web identity, the container endpoint, the instance metadata),
//! so there is one AWS credential chain in the engine; this crate adds the
//! `SigV4` signature of a Data API request on top of it. Google service
//! accounts stay with the stores and the `BigQuery` sink.
//!
//! # Rotation
//!
//! A secret can name a file instead of holding a value ([`SecretSource`]).
//! The file is read again at every fetch, so a rotated secret (a Kubernetes
//! secret volume, a new key pair) is picked up at the next refresh or after
//! the next 401, without restarting the stream. A refresh token the
//! identity provider rotates is kept for the next grant.
//!
//! # Secrets stay out of output
//!
//! [`SecretString`] has no `Display` and a redacted `Debug`; every fetcher's
//! `Debug` shows no secret; an [`Error`] carries a status and the identity
//! provider's error code, never a response body, a header or a secret. The
//! span of a fetch, `credentials.fetch`, carries the fetcher's kind, why it
//! fetched and the error class. The tests check each of these.
//!
//! # Known limits
//!
//! - A secret stays in memory until the process ends; it is not zeroed.
//! - A secret file path comes from the connection, so it can name any file
//!   the task's pod can read.
//! - Encrypted PKCS#8 keys are refused; the secret must hold the key
//!   unencrypted.
//! - AWS role assumption is what `object_store`'s chain does (web identity,
//!   container and instance roles); `AssumeRole` with source keys is not
//!   done here.
//!
//! Experimental: no connector in this build calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod aws;
mod cache;
mod error;
mod oauth;
mod secret;
mod snowflake;
mod trace;
mod vended;

pub use aws::AwsSigner;
pub use cache::{
    Attempt, DEFAULT_FETCH_TIMEOUT, DEFAULT_SKEW, Expiring, Fetch, FetchFuture, Lease, Refreshing,
};
pub use error::Error;
pub use oauth::{
    Bearer, ClientAuth, ClientCredentials, StaticToken, TOKEN_CONNECT_TIMEOUT,
    TOKEN_REQUEST_TIMEOUT,
};
pub use secret::{SecretSource, SecretString};
pub use snowflake::{
    MAX_JWT_LIFETIME, SnowflakeKeyPair, SnowflakeOAuth, TOKEN_TYPE_HEADER, TokenType,
    normalize_account,
};
pub use vended::vended_expiry;
