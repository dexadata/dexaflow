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
//!   `maintenance` (`engine`, or `catalog`: who expires snapshots and
//!   removes files; the catalog's profile decides when absent), `catalog`
//!   (the profile, one of `generic`, `horizon`, `unity`, `glue`,
//!   `s3tables`, `biglake`; found from the URI when absent) and
//!   `billing_project` (sent as `x-goog-user-project`, catalog `biglake` only),
//!   `location` (`sink`: the table goes where the sink connection and path
//!   name; `catalog`: the catalog chooses; the profile decides when absent)
//!   and `credentials` (`connection`, the default: the sink connection's
//!   keys write the files; `vended`: keys the catalog vends, renewed before
//!   they expire). AWS Glue and S3 Tables sign every request with AWS
//!   `SigV4` instead: the login and password are the access key pair, with
//!   `aws_session_token`, or the pod's keys apply; `region_name` sets the
//!   region when the host does not name it. `unreferenced_days` is the age
//!   past which the catalog removes a file no snapshot names, for a table
//!   configured otherwise than the profile's default; the sink publishes
//!   nothing older than half of it. A catalog that gets a credential is
//!   reached over `https`, or plain `http` to a loopback emulator only,
//!   and its token endpoint too. A `catalog` extra may name the profile of
//!   a host the URI does not tell, never contradict the one it does. Any
//!   other extra is refused, so a typo never changes what a load does
//!   quietly.
//!
//! No credential reaches a log line, a span attribute or an error.

use std::sync::Arc;
use std::time::Duration;

use object_store::aws::AmazonS3Builder;

use dexaflow_sink_parquet::{
    CatalogAuth, CatalogConfig, CatalogKind, LocationRule, Maintenance, TableLocation,
};
use serde_json::Value;

use super::endpoint::Credentials;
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
    "catalog",
    "billing_project",
    "location",
    "credentials",
    "region_name",
    "aws_session_token",
    "unreferenced_days",
];

fn text<'a>(conn: &'a Connection, name: &str) -> Option<&'a str> {
    debug_assert!(!super::secret::is_secret(name), "{name} is a credential");
    conn.extras
        .get(name)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

fn secret_text<'a>(conn: &'a Connection, name: &str) -> Option<&'a str> {
    conn.secret_extra(name)
        .map(|s| s.expose().trim())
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
    profile(id, conn, &uri, &mut c)?;
    c.auth = if let Some(service) = c.profile.profile().signing_name() {
        sigv4(id, conn, &uri, service)?
    } else {
        bearer(id, conn)?
    };
    // A token, a client secret or a session token goes to the catalog with
    // every request.
    if !matches!(c.auth, CatalogAuth::None) {
        super::endpoint::check_tls(id, "host", &uri)?;
    }
    c.timeout = Duration::from_secs(30);
    Ok(c)
}

/// A bearer token, or the `OAuth2` client of the login and password.
fn bearer(id: &str, conn: &Connection) -> Result<CatalogAuth, RunError> {
    if secret_text(conn, "aws_session_token").is_some() || text(conn, "region_name").is_some() {
        return Err(RunError::Contract(format!(
            "connection {id}: aws_session_token and region_name are read for a catalog that signs with AWS SigV4 only"
        )));
    }
    Ok(
        match (
            secret_text(conn, "token"),
            conn.user.as_deref(),
            &conn.secret,
        ) {
            (Some(_), Some(_), _) => {
                return Err(RunError::Contract(format!(
                    "connection {id}: set a token or a client id and secret, not both"
                )));
            }
            (Some(t), None, _) => CatalogAuth::Token(t.to_owned()),
            (None, Some(user), Some(secret)) if !user.is_empty() => {
                // The client secret goes to the token endpoint in the body
                // of each grant, so that endpoint follows the rule too.
                if let Some(u) = text(conn, "oauth2_server_uri") {
                    super::endpoint::check(id, "oauth2_server_uri", u, Credentials::Static)?;
                    super::endpoint::check_tls(id, "oauth2_server_uri extra", u)?;
                }
                CatalogAuth::ClientCredentials {
                    client_id: user.to_owned(),
                    client_secret: secret.expose().to_owned(),
                    scope: text(conn, "scope").map(str::to_owned),
                    server_uri: text(conn, "oauth2_server_uri").map(str::to_owned),
                }
            }
            (None, Some(user), None) if !user.is_empty() => {
                return Err(RunError::Contract(format!(
                    "connection {id}: a client id needs its secret as the password"
                )));
            }
            _ => CatalogAuth::None,
        },
    )
}

/// AWS `SigV4` signing for `service`: the login and password as the access
/// key pair (with `aws_session_token`), else the pod's keys (web identity,
/// container or instance credentials, as the agent's allow list passes
/// them). The region is `region_name`, else the one in the host
/// (`glue.<region>.amazonaws.com`), else the pod's.
fn sigv4(id: &str, conn: &Connection, uri: &str, service: &str) -> Result<CatalogAuth, RunError> {
    if secret_text(conn, "token").is_some() || text(conn, "scope").is_some() {
        return Err(RunError::Contract(format!(
            "connection {id}: the catalog signs with AWS SigV4; token and scope do not apply"
        )));
    }
    let from_host = uri
        .split("://")
        .nth(1)
        .and_then(|r| r.split(['/', ':']).next())
        .and_then(|h| h.split('.').nth(1))
        .filter(|r| r.contains('-'))
        .map(str::to_owned);
    let mut b = AmazonS3Builder::from_env().with_bucket_name("catalog");
    let key_id = conn.user.as_deref().filter(|u| !u.is_empty());
    match (key_id, &conn.secret) {
        (Some(k), Some(secret)) => {
            b = b
                .with_access_key_id(k)
                .with_secret_access_key(secret.expose());
            if let Some(t) = secret_text(conn, "aws_session_token") {
                b = b.with_token(t);
            }
        }
        (Some(_), None) => {
            return Err(RunError::Contract(format!(
                "connection {id}: an access key id without its secret"
            )));
        }
        _ => {}
    }
    let region = text(conn, "region_name").map(str::to_owned).or(from_host);
    if let Some(r) = &region {
        b = b.with_region(r);
    }
    // The S3 client is built only for its credential chain, which reads
    // the same sources the S3 sink does; it never sends a request.
    let s3 = b
        .build()
        .map_err(|e| RunError::Contract(format!("connection {id}: {e}")))?;
    let region = region
        .or_else(|| std::env::var("AWS_REGION").ok())
        .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
        .ok_or_else(|| {
            RunError::Contract(format!(
                "connection {id}: the catalog's region is not in its host; set region_name"
            ))
        })?;
    Ok(CatalogAuth::SigV4 {
        service: service.to_owned(),
        region,
        credentials: Arc::clone(s3.credentials()),
    })
}

/// The catalog's profile, and what follows from it: who runs maintenance,
/// where a new table goes, whose keys write the files, and the headers the
/// catalog asks for.
fn profile(id: &str, conn: &Connection, uri: &str, c: &mut CatalogConfig) -> Result<(), RunError> {
    let detected = CatalogKind::detect(uri);
    c.profile = match text(conn, "catalog") {
        None => detected,
        Some(name) => CatalogKind::parse(name).ok_or_else(|| {
            let known: Vec<&str> = CatalogKind::ALL.iter().map(|k| k.name()).collect();
            RunError::Contract(format!(
                "connection {id}: catalog {name:?} has no profile (known: {})",
                known.join(", ")
            ))
        })?,
    };
    // The extra names a catalog the URI does not tell; it never turns off
    // the rules of the one the URI does.
    if detected != CatalogKind::Generic && c.profile != detected {
        return Err(RunError::Contract(format!(
            "connection {id}: catalog {} contradicts the host, a {detected} catalog",
            c.profile
        )));
    }
    c.unreferenced_after = match text(conn, "unreferenced_days") {
        None => c.profile.profile().removes_unreferenced_after,
        Some(v) => match v.parse::<u64>() {
            Ok(n @ 1..=3650) => Some(Duration::from_hours(n * 24)),
            _ => {
                return Err(RunError::Contract(format!(
                    "connection {id}: unreferenced_days {v:?} is not a whole number of days from 1 to 3650"
                )));
            }
        },
    };
    let asked = match text(conn, "maintenance") {
        None => None,
        Some("engine") => Some(Maintenance::Engine),
        Some("catalog") => Some(Maintenance::Catalog),
        Some(other) => {
            return Err(RunError::Contract(format!(
                "connection {id}: maintenance {other:?} is not engine or catalog"
            )));
        }
    };
    c.maintenance = c
        .profile
        .profile()
        .maintenance(asked)
        .map_err(|e| RunError::Contract(format!("connection {id}: {e}")))?;
    c.location = match text(conn, "location") {
        None if c.profile.profile().location == LocationRule::CatalogChooses => {
            TableLocation::Catalog
        }
        None | Some("sink") => TableLocation::Sink,
        Some("catalog") => TableLocation::Catalog,
        Some(other) => {
            return Err(RunError::Contract(format!(
                "connection {id}: location {other:?} is not sink or catalog"
            )));
        }
    };
    c.vended_credentials = match text(conn, "credentials") {
        None | Some("connection") => false,
        Some("vended") => true,
        Some(other) => {
            return Err(RunError::Contract(format!(
                "connection {id}: credentials {other:?} is not connection or vended"
            )));
        }
    };
    if let Some(project) = text(conn, "billing_project") {
        if c.profile != CatalogKind::BigLake {
            return Err(RunError::Contract(format!(
                "connection {id}: billing_project is read for catalog biglake only"
            )));
        }
        c.headers
            .push(("x-goog-user-project".to_owned(), project.to_owned()));
    }
    Ok(())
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
    fn the_profile_comes_from_the_uri_or_the_catalog_extra() {
        use dexaflow_sink_parquet::{CatalogKind, Maintenance};
        let unity = config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest",
                "host": "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest"})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(unity.profile, CatalogKind::Unity);
        // Unity Catalog runs maintenance itself, so the default follows it.
        assert_eq!(unity.maintenance, Maintenance::Catalog);
        let named = config(
            &catalog(),
            &conn(
                json!({"conn_type": "iceberg_rest", "host": "https://lake.internal/iceberg",
                "extras": {"catalog": "biglake", "billing_project": "bill-1"}}),
            ),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(named.profile, CatalogKind::BigLake);
        assert_eq!(
            named.headers,
            vec![("x-goog-user-project".to_owned(), "bill-1".to_owned())]
        );
        let plain = config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest", "host": "http://127.0.0.1:8181/catalog"})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(plain.profile, CatalogKind::Generic);
        assert_eq!(plain.maintenance, Maintenance::Engine);
        assert_eq!(plain.location, dexaflow_sink_parquet::TableLocation::Sink);
        assert!(!plain.vended_credentials);
        // Unity Catalog places its tables; the connection may ask for keys.
        assert_eq!(
            unity.location,
            dexaflow_sink_parquet::TableLocation::Catalog
        );
        let vended = config(
            &catalog(),
            &conn(
                json!({"conn_type": "iceberg_rest", "host": "http://lk:8181/catalog",
                "extras": {"location": "catalog", "credentials": "vended"}}),
            ),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            vended.location,
            dexaflow_sink_parquet::TableLocation::Catalog
        );
        assert!(vended.vended_credentials);
    }

    #[test]
    fn glue_and_s3_tables_sign_with_the_connection_keys_or_the_pods() {
        let glue = config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest",
                "host": "https://glue.eu-west-1.amazonaws.com/iceberg",
                "user": "AKID", "secret": "s3cret",
                "extras": {"warehouse": "123456789012", "aws_session_token": "tok"}})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(matches!(
            &glue.auth,
            dexaflow_sink_parquet::CatalogAuth::SigV4 { service, region, .. }
                if service == "glue" && region == "eu-west-1"
        ));
        assert!(!format!("{glue:?}").contains("s3cret"));
        let tables = config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest",
                "host": "https://s3tables.us-east-2.amazonaws.com/iceberg"})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(matches!(
            &tables.auth,
            dexaflow_sink_parquet::CatalogAuth::SigV4 { service, region, .. }
                if service == "s3tables" && region == "us-east-2"
        ));
        for v in [
            json!({"conn_type": "iceberg_rest", "host": "https://glue.us-east-1.amazonaws.com/iceberg",
                "extras": {"token": "t"}}),
            json!({"conn_type": "iceberg_rest", "host": "https://glue.us-east-1.amazonaws.com/iceberg",
                "user": "AKID"}),
            json!({"conn_type": "iceberg_rest", "host": "http://lk:8181/catalog",
                "extras": {"region_name": "us-east-1"}}),
        ] {
            assert!(
                matches!(
                    config(&catalog(), &conn(v.clone())).err(),
                    Some(RunError::Contract(_))
                ),
                "{v}"
            );
        }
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
    fn the_token_endpoint_of_a_client_follows_the_endpoint_rule() {
        let with = |uri: &str| {
            config(
                &catalog(),
                &conn(
                    json!({"conn_type": "iceberg_rest", "host": "h", "user": "id",
                "secret": "s3cret", "extras": {"oauth2_server_uri": uri}}),
                ),
            )
        };
        let c = with("https://idp.example.com/oauth/token").unwrap_or_else(|e| unreachable!("{e}"));
        assert!(matches!(
            &c.auth,
            dexaflow_sink_parquet::CatalogAuth::ClientCredentials { server_uri: Some(u), .. }
                if u == "https://idp.example.com/oauth/token"
        ));
        for bad in [
            "ftp://idp.example.com/token",
            "idp.example.com/token",
            "https://",
        ] {
            let Err(RunError::Contract(m)) = with(bad) else {
                unreachable!("{bad} was allowed")
            };
            assert!(m.contains("oauth2_server_uri"), "{m}");
            assert!(!m.contains("s3cret"), "{m}");
        }
    }

    #[test]
    fn a_credential_goes_to_the_catalog_and_its_token_endpoint_over_tls() {
        let with = |host: &str, extras: serde_json::Value| {
            config(
                &catalog(),
                &conn(
                    json!({"conn_type": "iceberg_rest", "host": host, "user": "id",
                    "secret": "s3cret", "extras": extras}),
                ),
            )
        };
        for host in [
            "https://polaris.example.com/api",
            "http://127.0.0.1:8181/catalog",
            "polaris",
        ] {
            with(host, json!({})).unwrap_or_else(|e| unreachable!("{host}: {e}"));
        }
        let Err(RunError::Contract(m)) = with("http://polaris.example.com/api", json!({})) else {
            unreachable!("a plain http catalog got the client secret")
        };
        assert!(m.contains("the host must be an https URL"), "{m}");
        assert!(!m.contains("s3cret"), "{m}");
        let token = config(
            &catalog(),
            &conn(
                json!({"conn_type": "iceberg_rest", "host": "http://polaris.example.com",
                "extras": {"token": "t0k"}}),
            ),
        );
        assert!(matches!(token, Err(RunError::Contract(_))));
        // A catalog that gets no credential may be plain http.
        config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest", "host": "http://lk:8181/catalog"})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        let Err(RunError::Contract(m)) = with(
            "https://polaris.example.com",
            json!({"oauth2_server_uri": "http://idp.example.com/token"}),
        ) else {
            unreachable!("a plain http token endpoint got the client secret")
        };
        assert!(
            m.contains("oauth2_server_uri extra must be an https URL"),
            "{m}"
        );
        with(
            "https://polaris.example.com",
            json!({"oauth2_server_uri": "http://localhost:8080/token"}),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
    }

    #[test]
    fn a_catalog_extra_never_contradicts_the_host() {
        use dexaflow_sink_parquet::CatalogKind;
        let unity = "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest";
        let with = |name: &str| {
            config(
                &catalog(),
                &conn(json!({"conn_type": "iceberg_rest", "host": unity,
                    "extras": {"catalog": name}})),
            )
        };
        let Err(RunError::Contract(m)) = with("generic") else {
            unreachable!("generic dropped the rules of a Unity host")
        };
        assert!(
            m.contains("catalog generic contradicts the host, a unity catalog"),
            "{m}"
        );
        assert!(matches!(with("biglake"), Err(RunError::Contract(_))));
        assert_eq!(
            with("unity")
                .unwrap_or_else(|e| unreachable!("{e}"))
                .profile,
            CatalogKind::Unity
        );
    }

    #[test]
    fn the_age_of_unnamed_file_removal_comes_from_the_profile_or_the_connection() {
        let day = std::time::Duration::from_hours(24);
        let with = |host: &str, extras: serde_json::Value| {
            config(
                &catalog(),
                &conn(json!({"conn_type": "iceberg_rest", "host": host, "extras": extras})),
            )
        };
        let tables = "https://s3tables.us-east-2.amazonaws.com/iceberg";
        let c = with(tables, json!({})).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(c.unreferenced_after, Some(3 * day));
        let c =
            with(tables, json!({"unreferenced_days": "1"})).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(c.unreferenced_after, Some(day));
        let c = with("http://lk:8181", json!({})).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(c.unreferenced_after, None);
        let c = with("http://lk:8181", json!({"unreferenced_days": "3650"}))
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(c.unreferenced_after, Some(3650 * day));
        for bad in ["0", "3651", "-1", "1.5", "two"] {
            let Err(RunError::Contract(m)) = with(tables, json!({"unreferenced_days": bad})) else {
                unreachable!("{bad} was taken")
            };
            assert!(m.contains("unreferenced_days"), "{m}");
        }
    }

    #[test]
    fn a_token_alone_is_a_bearer_and_an_empty_login_is_no_client() {
        let token = config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"token": "t0k"}})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(matches!(&token.auth, dexaflow_sink_parquet::CatalogAuth::Token(t) if t == "t0k"));
        for v in [
            json!({"conn_type": "iceberg_rest", "host": "h", "user": "", "secret": "s"}),
            json!({"conn_type": "iceberg_rest", "host": "h", "user": ""}),
        ] {
            let c =
                config(&catalog(), &conn(v.clone())).unwrap_or_else(|e| unreachable!("{v}: {e}"));
            assert!(
                matches!(c.auth, dexaflow_sink_parquet::CatalogAuth::None),
                "{v}"
            );
        }
    }

    #[test]
    fn sigv4_takes_the_connection_keys_before_the_pods() {
        let glue = config(
            &catalog(),
            &conn(json!({"conn_type": "iceberg_rest",
                "host": "https://glue.eu-west-1.amazonaws.com/iceberg",
                "user": "AKIDCONN", "secret": "s3cret",
                "extras": {"warehouse": "123456789012", "aws_session_token": "tok"}})),
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        let dexaflow_sink_parquet::CatalogAuth::SigV4 { credentials, .. } = &glue.auth else {
            unreachable!("{glue:?}")
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|e| unreachable!("{e}"));
        // Bounded: keys looked up anywhere else could wait on a metadata
        // server that is not there.
        let key = rt
            .block_on(async {
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    credentials.get_credential(),
                )
                .await
            })
            .unwrap_or_else(|e| unreachable!("{e}"))
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            (
                key.key_id.as_str(),
                key.secret_key.as_str(),
                key.token.as_deref()
            ),
            ("AKIDCONN", "s3cret", Some("tok"))
        );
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
            json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"catalog": "nessie"}}),
            json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"billing_project": "p"}}),
            json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"location": "here"}}),
            json!({"conn_type": "iceberg_rest", "host": "h", "extras": {"credentials": "mine"}}),
            json!({"conn_type": "iceberg_rest",
                "host": "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest",
                "extras": {"maintenance": "engine"}}),
        ] {
            assert!(
                matches!(refused(v.clone()), Some(RunError::Contract(_))),
                "{v}"
            );
        }
    }
}
