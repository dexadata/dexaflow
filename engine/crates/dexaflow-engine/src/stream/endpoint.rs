//! The rule for a connection that names its own service endpoint
//! (`endpoint_url`, `bigquery_endpoint` and the like), applied by every
//! client the engine builds from a connection.
//!
//! A custom endpoint is meant for an emulator or a compatible store. The
//! credentials a client attaches to its requests are what decides where it
//! may point:
//!
//! - [`Credentials::None`]: the client signs nothing (`anonymous`), so any
//!   `http` or `https` endpoint is allowed.
//! - [`Credentials::Static`]: credentials that belong to the connection
//!   itself and are never sent as such, like an S3 access key pair (each
//!   request carries a signature, not the secret). Any endpoint is allowed:
//!   S3 compatible stores are the use.
//! - [`Credentials::Bearer`]: a token the client sends as is, in the
//!   `Authorization` header (a Google service account key or the metadata
//!   server). The endpoint must be a loopback address. The HTTP client
//!   drops that header when an endpoint redirects to another host
//!   (`tests/endpoint_redirects.rs`), so a loopback emulator cannot pass
//!   the token on.
//! - [`Credentials::Session`]: a session token in a header of its own (the
//!   pod's AWS web identity, container or instance credentials send
//!   `x-amz-security-token`), which the S3 client keeps across a redirect to
//!   another host. No custom endpoint is allowed, loopback included: an S3
//!   compatible store takes an access key pair or `anonymous`.
//! - [`Credentials::Vended`]: storage credentials that a catalog issued
//!   together with this endpoint, in the same response (an Iceberg REST
//!   `loadTable` or credentials answer). They were issued for that store, so
//!   any host is allowed, over `https`, or over `http` to a loopback
//!   address only ([`check_tls`]): the keys sign requests whose data would
//!   cross the network in clear. The caller passes this kind only
//!   when both come from one catalog response; an endpoint from the
//!   connection's extras, or the pod's own session, is [`Credentials::Session`].
//!
//! Every client the engine builds from a connection that takes an endpoint
//! from it calls [`check`] with the kind of credentials it sends. A service
//! that a connection names as its host and that gets a secret or a token
//! as is (an Iceberg REST catalog and its token endpoint) calls
//! [`check_tls`] instead.
//!
//! Loopback is decided from the endpoint text alone, never by a name
//! lookup: an IPv4 address in 127.0.0.0/8 or `::1`, as the URL parser the
//! HTTP clients share reads them (so `127.1` is 127.0.0.1), or the exact
//! name `localhost`. Any other name, even one that resolves to a loopback
//! address, is not loopback.

use std::net::IpAddr;

use url::{Host, Url};

use super::etl::RunError;

/// What a client attaches to the requests it sends to an endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Credentials {
    /// Nothing: the requests are not signed.
    None,
    /// The connection's own key, which requests carry only as a signature.
    Static,
    /// A token that every request carries as is, in `Authorization`.
    Bearer,
    /// A session token in a header the client keeps across redirects.
    Session,
    /// Storage credentials a catalog issued together with this endpoint.
    Vended,
}

/// Checks the endpoint `url` that the `name` extra of connection
/// `conn_id` sets, for a client that sends `credentials`.
///
/// # Errors
///
/// [`RunError::Contract`] when `url` is not an `http` or `https` URL with a
/// host, when the client sends a bearer token and the host is not
/// loopback, or when it sends a session token header at all. The message names the connection, the extra and the rule,
/// never a credential.
pub fn check(
    conn_id: &str,
    name: &str,
    url: &str,
    credentials: Credentials,
) -> Result<(), RunError> {
    let parsed = Url::parse(url.trim()).map_err(|e| {
        RunError::Contract(format!(
            "connection {conn_id}: the {name} extra is not a URL: {e}"
        ))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(RunError::Contract(format!(
            "connection {conn_id}: the {name} extra must be an http or https URL"
        )));
    }
    let Some(host) = parsed.host() else {
        return Err(RunError::Contract(format!(
            "connection {conn_id}: the {name} extra names no host"
        )));
    };
    match credentials {
        Credentials::None | Credentials::Static => return Ok(()),
        Credentials::Vended => return tls(conn_id, name, &parsed, &host),
        Credentials::Bearer if is_loopback(&host) => return Ok(()),
        Credentials::Bearer => {}
        Credentials::Session => {
            return Err(RunError::Contract(format!(
                "connection {conn_id}: the {name} extra needs the connection's own \
                 access key pair or \"anonymous\": true; the pod's session credentials \
                 are not sent to a custom endpoint"
            )));
        }
    }
    Err(RunError::Contract(format!(
        "connection {conn_id}: the {name} extra may name another host only for an \
         anonymous connection (\"anonymous\": true); with credentials it must be a \
         loopback address (127.0.0.0/8, ::1 or localhost), for an emulator"
    )))
}

/// Checks that `url`, which the `name` field of connection `conn_id` sets
/// and which a client sends a secret, a token or signed data to, is an
/// `https` URL, or an `http` one to a loopback address (an emulator).
///
/// # Errors
///
/// [`RunError::Contract`] when `url` is not a URL with a host, or is plain
/// `http` to another host. The message never holds a credential.
pub fn check_tls(conn_id: &str, name: &str, url: &str) -> Result<(), RunError> {
    let parsed = Url::parse(url.trim()).map_err(|e| {
        RunError::Contract(format!(
            "connection {conn_id}: the {name} is not a URL: {e}"
        ))
    })?;
    let Some(host) = parsed.host() else {
        return Err(RunError::Contract(format!(
            "connection {conn_id}: the {name} names no host"
        )));
    };
    tls(conn_id, name, &parsed, &host)
}

fn tls(conn_id: &str, name: &str, url: &Url, host: &Host<&str>) -> Result<(), RunError> {
    match url.scheme() {
        "https" => Ok(()),
        "http" if is_loopback(host) => Ok(()),
        _ => Err(RunError::Contract(format!(
            "connection {conn_id}: the {name} must be an https URL; plain http is \
             allowed to a loopback address (127.0.0.0/8, ::1 or localhost) only, for \
             an emulator, since credentials or data would cross the network in clear"
        ))),
    }
}

fn is_loopback(host: &Host<&str>) -> bool {
    match host {
        Host::Domain(d) => *d == "localhost",
        Host::Ipv4(ip) => IpAddr::V4(*ip).is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use super::*;

    fn refused(url: &str, c: Credentials) -> String {
        match check("lake", "endpoint_url", url, c) {
            Ok(()) => panic!("{url} was allowed with {c:?}"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn a_bearer_token_goes_only_to_a_loopback_endpoint() {
        for url in [
            "http://127.0.0.1:4443",
            "http://127.9.8.7/storage",
            "http://127.1:9000",
            "http://0x7f.0.0.1:9000",
            "http://2130706433",
            "http://[::1]:9050/bigquery/v2",
            "http://localhost:4443",
            "https://LOCALHOST",
        ] {
            check("lake", "endpoint_url", url, Credentials::Bearer)
                .unwrap_or_else(|e| panic!("{url}: {e}"));
        }
        for url in [
            "https://storage.example.com",
            "http://10.0.0.5:4443",
            "http://169.254.169.254",
            "http://[::ffff:127.0.0.1]",
            "http://localhost.:4443",
            "http://localhost.example.com",
            "http://localtest.me",
            "http://128.0.0.1",
            "http://0.0.0.0:4443",
        ] {
            let e = refused(url, Credentials::Bearer);
            assert!(e.contains("connection lake"), "{e}");
            assert!(e.contains("endpoint_url"), "{e}");
            assert!(e.contains("anonymous"), "{e}");
        }
    }

    #[test]
    fn without_a_bearer_token_any_host_is_allowed() {
        for c in [Credentials::None, Credentials::Static] {
            for url in [
                "https://storage.example.com",
                "http://minio:9000",
                "http://127.0.0.1",
            ] {
                check("lake", "endpoint_url", url, c)
                    .unwrap_or_else(|e| panic!("{url} {c:?}: {e}"));
            }
        }
    }

    #[test]
    fn an_endpoint_must_be_an_http_url_with_a_host() {
        for c in [Credentials::None, Credentials::Static, Credentials::Bearer] {
            assert!(refused("storage.example.com", c).contains("not a URL"));
            assert!(refused("file:///tmp/x", c).contains("http or https"));
            assert!(refused("ftp://127.0.0.1", c).contains("http or https"));
        }
    }

    #[test]
    fn a_session_header_takes_no_custom_endpoint_even_on_loopback() {
        for url in [
            "http://127.0.0.1:9000",
            "http://localhost:9000",
            "https://s3.example.com",
        ] {
            let e = refused(url, Credentials::Session);
            assert!(e.contains("connection lake: the endpoint_url extra"), "{e}");
            assert!(e.contains("access key"), "{e}");
        }
    }

    #[test]
    fn credentials_a_catalog_vended_with_its_endpoint_go_to_that_endpoint() {
        for url in [
            "https://minio.example.com:9000",
            "http://127.0.0.1:9000",
            "http://localhost:9000",
            "http://[::1]:9000",
        ] {
            check("catalog", "s3.endpoint", url, Credentials::Vended)
                .unwrap_or_else(|e| panic!("{url}: {e}"));
        }
        // Signed requests and their data cross the network in clear.
        for url in ["http://lakekeeper-minio:9000", "http://10.0.0.5:9000"] {
            assert!(refused(url, Credentials::Vended).contains("https"), "{url}");
        }
        assert!(
            check("catalog", "s3.endpoint", "ftp://minio", Credentials::Vended)
                .unwrap_err()
                .to_string()
                .contains("http or https")
        );
    }

    #[test]
    fn a_secret_goes_over_tls_unless_to_a_loopback_emulator() {
        for url in [
            "https://catalog.example.com/api",
            "http://127.0.0.1:8181/catalog",
            "http://localhost:8181",
            "http://[::1]:8181",
        ] {
            check_tls("cat", "host", url).unwrap_or_else(|e| panic!("{url}: {e}"));
        }
        for url in [
            "http://catalog.example.com/api",
            "http://127.0.0.1.example.com",
        ] {
            let e = check_tls("cat", "host", url).unwrap_err().to_string();
            assert!(
                e.contains("connection cat: the host must be an https URL"),
                "{e}"
            );
        }
        for url in ["ftp://catalog.example.com", "file:///tmp/x"] {
            assert!(check_tls("cat", "host", url).is_err(), "{url}");
        }
        assert!(
            check_tls("cat", "host", "not a url")
                .unwrap_err()
                .to_string()
                .contains("is not a URL")
        );
    }

    #[test]
    fn the_message_names_the_extra_it_checked() {
        let e = check(
            "wh",
            "bigquery_endpoint",
            "https://bq.example.com",
            Credentials::Bearer,
        )
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("connection wh: the bigquery_endpoint extra"),
            "{e}"
        );
    }
}
