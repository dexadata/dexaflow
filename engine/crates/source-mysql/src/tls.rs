//! TLS for the connections of the source, with rustls.
//!
//! TLS is required unless the connection says `ssl-mode=DISABLED`: the
//! server's certificate must chain to a trusted root (the Mozilla set, or
//! the roots of `ssl-ca`) and name the host, which is MySQL's
//! `VERIFY_IDENTITY`. The weaker modes (`PREFERRED`, `REQUIRED`,
//! `VERIFY_CA`) are refused: each leaves a way for someone on the path to
//! read or change the rows.
//!
//! # Passwords
//!
//! Over TLS, `caching_sha2_password` sends the password inside the TLS
//! session when the server has no cached hash for the user. On a plain
//! connection the plugins never send it in clear: `mysql_native_password`
//! sends a scramble, and `caching_sha2_password` encrypts it with the
//! server's RSA key, which it asks the server for. That key is not
//! authenticated, so whoever can change the traffic of a plain connection
//! can read the password: `ssl-mode=DISABLED` is for a network you trust.
//! `mysql_clear_password`, which sends the password as is, is refused on a
//! plain connection.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::error::{Error, Result};

/// How the source protects its connections.
#[derive(Clone)]
pub struct Tls {
    /// `None` for a plain connection; the roots to check the server with
    /// otherwise.
    roots: Option<Arc<RootCertStore>>,
}

impl Tls {
    /// Plain text, for a server on a network you trust.
    #[must_use]
    pub fn disabled() -> Self {
        Self { roots: None }
    }

    /// TLS required; the server's certificate must chain to a public root
    /// (the Mozilla set) and name the host.
    #[must_use]
    pub fn verify_identity() -> Self {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        Self {
            roots: Some(Arc::new(roots)),
        }
    }

    /// TLS required; the server's certificate must chain to one of the
    /// certificates of `pem` and name the host.
    ///
    /// # Errors
    ///
    /// Fails when `pem` holds no certificate, or one that is malformed.
    pub fn verify_identity_with_roots(pem: &[u8]) -> Result<Self> {
        let certs = CertificateDer::pem_slice_iter(pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::InvalidRequest(format!("ssl-ca: {e}")))?;
        if certs.is_empty() {
            return Err(Error::InvalidRequest(
                "ssl-ca: no certificate in the file".into(),
            ));
        }
        let mut roots = RootCertStore::empty();
        for cert in certs {
            roots
                .add(cert)
                .map_err(|e| Error::InvalidRequest(format!("ssl-ca: {e}")))?;
        }
        Ok(Self {
            roots: Some(Arc::new(roots)),
        })
    }

    /// Whether connections use TLS.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.roots.is_some()
    }

    /// Runs the TLS handshake on `tcp` for `host`.
    pub(crate) async fn upgrade(&self, tcp: TcpStream, host: &str) -> Result<Transport> {
        let Some(roots) = &self.roots else {
            return Ok(Transport::Plain(tcp));
        };
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InvalidRequest(format!("TLS: {e}")))?
            .with_root_certificates(Arc::clone(roots))
            .with_no_client_auth();
        let name = ServerName::try_from(host.to_owned())
            .map_err(|e| Error::InvalidRequest(format!("TLS server name {host:?}: {e}")))?;
        let stream = TlsConnector::from(Arc::new(config))
            .connect(name, tcp)
            .await?;
        Ok(Transport::Tls(Box::new(stream)))
    }
}

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.roots {
            None => f.write_str("Tls::Disabled"),
            Some(r) => write!(f, "Tls::VerifyIdentity({} roots)", r.len()),
        }
    }
}

/// The byte stream of a connection.
pub(crate) enum Transport {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
    /// Between the plain greeting and the TLS session.
    Upgrading,
}

impl Transport {
    pub(crate) fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }
}

fn upgrading() -> std::io::Error {
    std::io::Error::other("the connection is being upgraded to TLS")
}

impl AsyncRead for Transport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            Self::Upgrading => Poll::Ready(Err(upgrading())),
        }
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            Self::Upgrading => Poll::Ready(Err(upgrading())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            Self::Upgrading => Poll::Ready(Err(upgrading())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            Self::Upgrading => Poll::Ready(Err(upgrading())),
        }
    }
}
