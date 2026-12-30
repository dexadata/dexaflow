//! The Iceberg REST catalog a sink publishes through (ADR 0127, amendment
//! of 2026-12-30): a typed connection of `conn_type` `iceberg_rest`.
//!
//! - The host is the catalog's base URI, a whole URL (`https://catalog/api`)
//!   or a host name, which gets `https://` and the port.
//! - The login and password are an `OAuth2` client id and secret (client
//!   credentials grant), or the `token` extra is a bearer token used as is.
//! - Extras: `warehouse` (asked for in the configuration call), `scope`
//!   (the `OAuth2` scope, `catalog` when absent), `oauth2_server_uri` (a token
//!   endpoint that is not the catalog's), `sslrootcert` (roots to trust, as
//!   PEM text, the same name and form as the Postgres source) and
//!   `maintenance` (`engine`, the default, or `catalog`: who expires
//!   snapshots and removes files). Any other extra is refused, so a typo
//!   never changes what a load does quietly.
//!
//! No credential reaches a log line, a span attribute or an error.

use std::time::Duration;

use dexaflow_sink_parquet::{CatalogAuth, CatalogConfig, Maintenance};
use serde_json::Value;

use super::etl::RunError;
use super::{Connection, SinkCatalog};

/// The connection types of an Iceberg REST catalog.
pub const ICEBERG_REST_TYPES: &[&str] = &["iceberg_rest"];

/// The extras a catalog connection may carry.
const KNOWN_EXTRAS: &[&str] = &[
    "warehouse",
    "token",
    "scope",
    "oauth2_server_uri",
    "sslrootcert",
    "maintenance",
];

fn text<'a>(conn: &'a Connection, name: &str) -> Option<&'a str> {
    conn.extras
        .get(name)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

/// The catalog configuration for the table `catalog` names, from its
/// connection `conn`.
///
/// # Errors
///
/// [`RunError::Unsupported`] for a connection type that is not a REST
/// catalog, [`RunError::Contract`] for a connection that names no usable
/// catalog.
pub fn config(catalog: &SinkCatalog, conn: &Connection) -> Result<CatalogConfig, RunError> {
    let id = &catalog.conn_id;
    if !ICEBERG_REST_TYPES.contains(&conn.conn_type.as_str()) {
        return Err(RunError::Unsupported(format!(
            "connection {id}: conn_type {} is not an Iceberg REST catalog (supported: {})",
            conn.conn_type,
            ICEBERG_REST_TYPES.join(", ")
        )));
    }
    if let Some(unknown) = conn
        .extras
        .keys()
        .find(|k| !KNOWN_EXTRAS.contains(&k.as_str()))
    {
        return Err(RunError::Contract(format!(
            "connection {id}: extra {unknown:?} is not read by the catalog (known: {})",
            KNOWN_EXTRAS.join(", ")
        )));
    }
    let host = conn
        .host
        .as_deref()
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .ok_or_else(|| RunError::Contract(format!("connection {id}: the catalog needs a host")))?;
    let uri = if host.starts_with("https://") || host.starts_with("http://") {
        host.to_owned()
    } else {
        match conn.port {
            Some(p) => format!("https://{host}:{p}"),
            None => format!("https://{host}"),
        }
    };
    let mut c = CatalogConfig::new(&uri, catalog.namespace.clone(), &catalog.table);
    c.warehouse = text(conn, "warehouse").map(str::to_owned);
    c.root_pem = text(conn, "sslrootcert").map(str::to_owned);
    if c.root_pem
        .as_deref()
        .is_some_and(|p| !p.contains("-----BEGIN"))
    {
        return Err(RunError::Contract(format!(
            "connection {id}: sslrootcert must be the PEM text of the roots, not a path"
        )));
    }
    c.maintenance = match text(conn, "maintenance") {
        None | Some("engine") => Maintenance::Engine,
        Some("catalog") => Maintenance::Catalog,
        Some(other) => {
            return Err(RunError::Contract(format!(
                "connection {id}: maintenance {other:?} is not engine or catalog"
            )));
        }
    };
    c.auth = match (text(conn, "token"), conn.user.as_deref(), &conn.secret) {
        (Some(_), Some(_), _) => {
            return Err(RunError::Contract(format!(
                "connection {id}: set a token or a client id and secret, not both"
            )));
        }
        (Some(t), None, _) => CatalogAuth::Token(t.to_owned()),
        (None, Some(user), Some(secret)) if !user.is_empty() => CatalogAuth::ClientCredentials {
            client_id: user.to_owned(),
            client_secret: secret.expose().to_owned(),
            scope: text(conn, "scope").map(str::to_owned),
            server_uri: text(conn, "oauth2_server_uri").map(str::to_owned),
        },
        (None, Some(user), None) if !user.is_empty() => {
            return Err(RunError::Contract(format!(
                "connection {id}: a client id needs its secret as the password"
            )));
        }
        _ => CatalogAuth::None,
    };
    c.timeout = Duration::from_secs(30);
    Ok(c)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::config;
    use crate::stream::etl::RunError;
    use crate::stream::{Connection, SinkCatalog};

    fn catalog() -> SinkCatalog {
        SinkCatalog {
            conn_id: "cat".into(),
            namespace: vec!["sales".into()],
            table: "orders".into(),
        }
    }

    fn conn(v: serde_json::Value) -> Connection {
        serde_json::from_value(v).unwrap_or_else(|e| unreachable!("{e}"))
    }

    #[test]
    fn a_host_name_becomes_an_https_uri_and_a_url_is_kept() {
        let c = config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest", "host": "polaris", "port": 8181})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(c.uri, "https://polaris:8181");
        let c = config(
            &catalog(),
            &conn(
                json!({"conn_type": "iceberg_rest", "host": "http://lk:8181/catalog/",
                "extras": {"warehouse": "lake", "maintenance": "catalog"}}),
            ),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(c.uri, "http://lk:8181/catalog");
        assert_eq!(c.warehouse.as_deref(), Some("lake"));
        assert_eq!(c.maintenance, dexaflow_sink_parquet::Maintenance::Catalog);
    }

    #[test]
    fn the_login_and_password_are_an_oauth2_client_and_never_printed() {
        let c = config(
            &catalog(),
            &conn(
                json!({"conn_type": "iceberg_rest", "host": "h", "user": "id",
                "secret": "s3cret", "extras": {"scope": "PRINCIPAL_ROLE:ALL"}}),
            ),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(matches!(
            &c.auth,
            dexaflow_sink_parquet::CatalogAuth::ClientCredentials { client_id, scope: Some(s), .. }
                if client_id == "id" && s == "PRINCIPAL_ROLE:ALL"
        ));
        assert!(!format!("{c:?}").contains("s3cret"));
    }

    #[test]
    fn a_connection_that_names_no_usable_catalog_is_refused() {
        let refused = |v| config(&catalog(), &conn(v)).err();
        assert!(matches!(
            refused(json!({"conn_type": "aws", "host": "h"})),
            Some(RunError::Unsupported(_))
        ));
        for v in [
            json!({"conn_type": "iceberg_rest"}),
            json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"warehose": "x"}}),
            json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"maintenance": "both"}}),
            json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"sslrootcert": "/etc/ca.pem"}}),
            json!({"conn_type": "iceberg_rest", "host": "h", "user": "id"}),
            json!({"conn_type": "iceberg_rest", "host": "h", "user": "id", "secret": "s",
                "extras": {"token": "t"}}),
        ] {
            assert!(
                matches!(refused(v.clone()), Some(RunError::Contract(_))),
                "{v}"
            );
        }
    }
}
