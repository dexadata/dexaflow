//! What each Iceberg REST catalog accepts (#3194). A catalog is more than
//! its endpoints: each one refuses different things, and a stream must
//! fail at plan, before any data task runs, when it needs one of them.
//!
//! A profile is data: the delete files a catalog takes, the format
//! versions it serves, who runs maintenance, the types it refuses, where a
//! new table's location comes from, the case of its names, how a client
//! signs in and whether it vends storage credentials. The writer and the
//! plan read it; nothing else branches on the catalog's name.
//!
//! The facts come from each vendor's documentation, as read on
//! 2026-12-31. A row the documentation leaves open takes the strict
//! reading and says so.

use std::fmt;
use std::time::Duration;

use dexaflow_engine_core::Error;

use crate::catalog::{CatalogAuth, CatalogConfig, Maintenance, TableLocation};
use crate::iceberg::schema::TableSchema;

/// The catalogs with a profile of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatalogKind {
    /// A catalog that follows the REST specification and adds no rule of
    /// its own: Apache Polaris, Lakekeeper, Nessie.
    #[default]
    Generic,
    /// Snowflake Horizon Catalog, writing Snowflake managed tables.
    Horizon,
    /// Databricks Unity Catalog, writing managed Iceberg tables.
    Unity,
    /// The AWS Glue Iceberg REST endpoint.
    Glue,
    /// The Amazon S3 Tables Iceberg REST endpoint.
    S3Tables,
    /// The Google `BigLake` Iceberg REST catalog.
    BigLake,
}

impl CatalogKind {
    /// Every kind, in the order the docs list them.
    pub const ALL: [Self; 6] = [
        Self::Generic,
        Self::Horizon,
        Self::Unity,
        Self::Glue,
        Self::S3Tables,
        Self::BigLake,
    ];

    /// The name a connection gives in its `catalog` extra.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Generic => "generic",
            Self::Horizon => "horizon",
            Self::Unity => "unity",
            Self::Glue => "glue",
            Self::S3Tables => "s3tables",
            Self::BigLake => "biglake",
        }
    }

    /// The kind named `name`, if any.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.name() == name)
    }

    /// The kind a catalog URI belongs to, from the host and path its
    /// vendor documents; [`CatalogKind::Generic`] for any other URI.
    #[must_use]
    pub fn detect(uri: &str) -> Self {
        let lower = uri.to_ascii_lowercase();
        let rest = lower
            .strip_prefix("https://")
            .or_else(|| lower.strip_prefix("http://"))
            .unwrap_or(&lower);
        let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
        let host = host.split(':').next().unwrap_or(host);
        if host.ends_with(".snowflakecomputing.com") && path.starts_with("polaris/api/catalog") {
            Self::Horizon
        } else if path.starts_with("api/2.1/unity-catalog/iceberg") {
            Self::Unity
        } else if host.starts_with("glue.") && host.ends_with(".amazonaws.com") {
            Self::Glue
        } else if host.starts_with("s3tables.") && host.ends_with(".amazonaws.com") {
            Self::S3Tables
        } else if host.starts_with("biglake.") && host.ends_with(".googleapis.com") {
            Self::BigLake
        } else {
            Self::Generic
        }
    }

    /// The profile of this kind.
    #[must_use]
    pub const fn profile(self) -> &'static Profile {
        match self {
            Self::Generic => &GENERIC,
            Self::Horizon => &HORIZON,
            Self::Unity => &UNITY,
            Self::Glue => &GLUE,
            Self::S3Tables => &S3_TABLES,
            Self::BigLake => &BIGLAKE,
        }
    }
}

impl fmt::Display for CatalogKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A kind of Iceberg row level delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteKind {
    /// Position delete files (format version 2).
    Position,
    /// Equality delete files.
    Equality,
    /// Deletion vectors (format version 3).
    DeletionVector,
}

/// Where the location of a table the sink creates comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocationRule {
    /// The create may give one, and the sink gives its own.
    Given,
    /// The create must give one.
    Required,
    /// The catalog chooses it and refuses one in the create.
    CatalogChooses,
}

/// The case a catalog keeps names in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentifierCase {
    /// As given.
    AsIs,
    /// Lower case: a name with an upper case letter is refused or folded.
    Lower,
    /// Upper case: names created unquoted in the warehouse's own SQL are
    /// upper case, and a REST client must spell them so.
    Upper,
}

/// How a client signs in to a catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthKind {
    /// No credential.
    None,
    /// A bearer token used as is.
    Token,
    /// The `OAuth2` client credentials grant.
    ClientCredentials,
    /// AWS Signature Version 4, signed for `service`.
    SigV4,
}

/// What one catalog accepts.
#[derive(Debug)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "each flag is one documented fact"
)]
pub struct Profile {
    /// The catalog.
    pub kind: CatalogKind,
    /// The row level deletes it takes in a commit from an outside writer.
    pub deletes: &'static [DeleteKind],
    /// The format versions it creates and serves to outside writers.
    pub format_versions: &'static [u8],
    /// Whether a table may move to a later format version.
    pub upgrades: bool,
    /// Who must run maintenance, when the catalog decides it: an outside
    /// writer may not expire snapshots or remove files there.
    pub maintenance: Option<Maintenance>,
    /// Iceberg types it refuses, by name (`fixed` covers every length).
    pub refused_types: &'static [&'static str],
    /// Where a new table's location comes from.
    pub location: LocationRule,
    /// The case of namespace and table names.
    pub identifiers: IdentifierCase,
    /// Whether a namespace may have more than one level.
    pub nested_namespaces: bool,
    /// The ways to sign in.
    pub auth: &'static [AuthKind],
    /// Whether it vends storage credentials
    /// (`X-Iceberg-Access-Delegation: vended-credentials`).
    pub vends_credentials: bool,
    /// The age past which the catalog may remove, on its own schedule, a
    /// file under the table that no snapshot names, at its documented
    /// default (`None`: it never does). A data task's files before the
    /// commit, and the sink's records under the table, are such files: the
    /// sink publishes nothing older than half of it, and keeps no record
    /// the table needs past it.
    pub removes_unreferenced_after: Option<Duration>,
    /// Notes the docs page shows for this catalog.
    pub notes: &'static [&'static str],
}

const fn days(n: u64) -> Duration {
    Duration::from_hours(n * 24)
}

const ALL_DELETES: &[DeleteKind] = &[
    DeleteKind::Position,
    DeleteKind::Equality,
    DeleteKind::DeletionVector,
];

/// Apache Polaris, Lakekeeper, Nessie and any catalog that adds no rule.
static GENERIC: Profile = Profile {
    kind: CatalogKind::Generic,
    deletes: ALL_DELETES,
    format_versions: &[1, 2, 3],
    upgrades: true,
    maintenance: None,
    refused_types: &[],
    location: LocationRule::Given,
    identifiers: IdentifierCase::AsIs,
    nested_namespaces: true,
    auth: &[AuthKind::None, AuthKind::Token, AuthKind::ClientCredentials],
    vends_credentials: true,
    removes_unreferenced_after: None,
    notes: &[],
};

/// Snowflake Horizon Catalog: writes reach Snowflake managed tables only,
/// format version 2 or 3 with no upgrade, no equality deletes, no base
/// location in the create. The warehouse is the database, the namespace
/// its schema. Snowflake runs maintenance on its managed tables; the docs
/// do not say an outside writer may expire their snapshots, so the strict
/// reading leaves it to Snowflake. Its orphan file deletion, once turned
/// on, removes any unreferenced file under the table location, an outside
/// engine's included, at least 14 days old (the lowest minimum file age).
static HORIZON: Profile = Profile {
    kind: CatalogKind::Horizon,
    deletes: &[DeleteKind::Position, DeleteKind::DeletionVector],
    format_versions: &[2, 3],
    upgrades: false,
    maintenance: Some(Maintenance::Catalog),
    refused_types: &[],
    location: LocationRule::CatalogChooses,
    identifiers: IdentifierCase::Upper,
    nested_namespaces: false,
    auth: &[AuthKind::Token, AuthKind::ClientCredentials],
    vends_credentials: true,
    removes_unreferenced_after: Some(days(14)),
    notes: &[
        "the warehouse is the database name; the namespace is one schema",
        "an OAuth scope names the role: session:role:<ROLE>",
        "a table converted from externally managed cannot be written",
    ],
};

/// Databricks Unity Catalog, managed Iceberg tables: outside clients may
/// not expire snapshots or remove orphan files (predictive optimization
/// does), may not create UUID, fixed or time columns, and record row level
/// deletes only as deletion vectors on format version 3. Its `VACUUM`
/// removes files the table no longer names after
/// `delta.deletedFileRetentionDuration`, 7 days by default.
static UNITY: Profile = Profile {
    kind: CatalogKind::Unity,
    deletes: &[DeleteKind::DeletionVector],
    format_versions: &[2, 3],
    upgrades: true,
    maintenance: Some(Maintenance::Catalog),
    refused_types: &["uuid", "fixed", "time"],
    location: LocationRule::CatalogChooses,
    identifiers: IdentifierCase::Lower,
    nested_namespaces: false,
    auth: &[AuthKind::Token, AuthKind::ClientCredentials],
    vends_credentials: true,
    removes_unreferenced_after: Some(days(7)),
    notes: &[
        "the warehouse is the Unity Catalog catalog name; the namespace is one schema",
        "credential vending is off on workspaces that use default storage",
    ],
};

/// The AWS Glue Iceberg REST endpoint: `SigV4` signed for `glue`, a location
/// required in the create, one level namespaces, lower case names.
static GLUE: Profile = Profile {
    kind: CatalogKind::Glue,
    deletes: ALL_DELETES,
    format_versions: &[1, 2, 3],
    upgrades: true,
    maintenance: None,
    refused_types: &[],
    location: LocationRule::Required,
    identifiers: IdentifierCase::Lower,
    nested_namespaces: false,
    auth: &[AuthKind::SigV4],
    vends_credentials: true,
    removes_unreferenced_after: None,
    notes: &["the warehouse is the account id"],
};

/// Amazon S3 Tables: `SigV4` signed for `s3tables`, S3 chooses the location
/// and runs compaction, snapshot expiry and unreferenced file removal
/// (after 3 days by default) itself, lower case namespaces.
static S3_TABLES: Profile = Profile {
    kind: CatalogKind::S3Tables,
    deletes: ALL_DELETES,
    format_versions: &[2, 3],
    upgrades: true,
    maintenance: Some(Maintenance::Catalog),
    refused_types: &[],
    location: LocationRule::CatalogChooses,
    identifiers: IdentifierCase::Lower,
    nested_namespaces: false,
    auth: &[AuthKind::SigV4],
    vends_credentials: false,
    removes_unreferenced_after: Some(days(3)),
    notes: &[
        "the warehouse is the table bucket ARN",
        "unreferenced file removal must keep files longer than the longest run",
    ],
};

/// The Google `BigLake` Iceberg REST catalog: format version 2 (3 is in
/// preview), Parquet only, a random suffix on table locations, a metadata
/// file capped at 1 MB, billing project in `x-goog-user-project`.
static BIGLAKE: Profile = Profile {
    kind: CatalogKind::BigLake,
    deletes: ALL_DELETES,
    format_versions: &[2],
    upgrades: false,
    maintenance: None,
    refused_types: &[],
    location: LocationRule::CatalogChooses,
    identifiers: IdentifierCase::AsIs,
    nested_namespaces: false,
    auth: &[AuthKind::Token],
    vends_credentials: true,
    removes_unreferenced_after: None,
    notes: &[
        "the warehouse is gs://<bucket> or bl://projects/<project>/catalogs/<catalog>",
        "a Google access token lasts one hour",
    ],
};

/// The format version every table the sink creates or writes has.
pub(crate) const WRITTEN_FORMAT_VERSION: u8 = 2;

fn auth_kind(auth: &CatalogAuth) -> AuthKind {
    match auth {
        CatalogAuth::None => AuthKind::None,
        CatalogAuth::Token(_) => AuthKind::Token,
        CatalogAuth::ClientCredentials { .. } => AuthKind::ClientCredentials,
        CatalogAuth::SigV4 { .. } => AuthKind::SigV4,
    }
}

fn auth_name(a: AuthKind) -> &'static str {
    match a {
        AuthKind::None => "no credential",
        AuthKind::Token => "a token",
        AuthKind::ClientCredentials => "a client id and secret",
        AuthKind::SigV4 => "AWS SigV4 signing",
    }
}

impl Profile {
    /// The `SigV4` signing name, for a catalog that signs requests.
    #[must_use]
    pub const fn signing_name(&self) -> Option<&'static str> {
        match self.kind {
            CatalogKind::Glue => Some("glue"),
            CatalogKind::S3Tables => Some("s3tables"),
            _ => None,
        }
    }

    /// Whether a commit from an outside writer may carry `kind`.
    #[must_use]
    pub fn accepts_deletes(&self, kind: DeleteKind) -> bool {
        self.deletes.contains(&kind)
    }

    /// The maintenance owner for a connection that asked for `asked`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the catalog leaves maintenance to itself and
    /// the connection asked the engine to run it.
    pub fn maintenance(&self, asked: Option<Maintenance>) -> Result<Maintenance, Error> {
        match (self.maintenance, asked) {
            (Some(Maintenance::Catalog), Some(Maintenance::Engine)) => {
                Err(Error::Invalid(format!(
                    "catalog {}: outside writers may not expire snapshots or remove files; \
                     maintenance must be catalog",
                    self.kind
                )))
            }
            (Some(m), _) => Ok(m),
            (None, a) => Ok(a.unwrap_or_default()),
        }
    }

    /// Every rule of the profile the configuration breaks, as one error.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] naming each broken rule.
    pub(crate) fn check_config(&self, c: &CatalogConfig) -> Result<(), Error> {
        let mut broken: Vec<String> = Vec::new();
        let auth = auth_kind(&c.auth);
        if let CatalogAuth::SigV4 { service, .. } = &c.auth
            && let Some(want) = self.signing_name()
            && service != want
        {
            broken.push(format!("it signs for {want}, not {service}"));
        }
        if !self.auth.contains(&auth) {
            let known: Vec<&str> = self.auth.iter().copied().map(auth_name).collect();
            broken.push(format!(
                "it takes {}, not {}",
                known.join(" or "),
                auth_name(auth)
            ));
        }
        if self.kind == CatalogKind::Horizon
            && let CatalogAuth::ClientCredentials { scope, .. } = &c.auth
            && !scope
                .as_deref()
                .is_some_and(|s| s.starts_with("session:role:"))
        {
            broken.push("its OAuth scope must name a role, session:role:<ROLE>".into());
        }
        match (self.location, c.location) {
            (LocationRule::CatalogChooses, TableLocation::Sink) => broken
                .push("it chooses the table location itself; set the location to catalog".into()),
            (LocationRule::Required, TableLocation::Catalog) => {
                broken.push("it needs the table location in the create; set it to sink".into());
            }
            _ => {}
        }
        if c.vended_credentials && !self.vends_credentials {
            broken.push("it vends no storage credentials".into());
        }
        if !self.format_versions.contains(&WRITTEN_FORMAT_VERSION) {
            broken.push(format!(
                "it does not take format version {WRITTEN_FORMAT_VERSION}, the one the sink writes"
            ));
        }
        if !self.nested_namespaces && c.namespace.len() > 1 {
            broken.push(format!(
                "its namespaces have one level, not {}",
                c.namespace.len()
            ));
        }
        if c.maintenance == Maintenance::Engine && self.maintenance == Some(Maintenance::Catalog) {
            broken.push("outside writers may not expire snapshots or remove files there".into());
        }
        let names = c.namespace.iter().chain(std::iter::once(&c.table));
        for n in names {
            let bad = match self.identifiers {
                IdentifierCase::AsIs => false,
                IdentifierCase::Lower => n.chars().any(char::is_uppercase),
                IdentifierCase::Upper => n.chars().any(char::is_lowercase),
            };
            if bad {
                let case = if self.identifiers == IdentifierCase::Lower {
                    "lower"
                } else {
                    "upper"
                };
                broken.push(format!("it keeps names in {case} case, and {n:?} is not"));
            }
        }
        Self::verdict(self.kind, &broken)
    }

    /// Every column of `schema` whose type the catalog refuses, as one
    /// error.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] naming each refused column and its type.
    pub(crate) fn check_schema(&self, schema: &TableSchema) -> Result<(), Error> {
        let broken: Vec<String> = schema
            .fields
            .iter()
            .filter_map(|c| {
                let name = c.kind.type_name();
                let base = name.split('[').next().unwrap_or(&name);
                self.refused_types
                    .contains(&base)
                    .then(|| format!("column {:?} is {name}, a type it refuses", c.name))
            })
            .collect();
        Self::verdict(self.kind, &broken)
    }

    fn verdict(kind: CatalogKind, broken: &[String]) -> Result<(), Error> {
        if broken.is_empty() {
            Ok(())
        } else {
            Err(Error::Invalid(format!(
                "catalog {kind}: {}",
                broken.join("; ")
            )))
        }
    }
}

#[cfg(test)]
mod tests {

    use arrow_schema::{DataType, Field, Schema, TimeUnit};

    use super::*;

    fn config(kind: CatalogKind, ns: &[&str], table: &str) -> CatalogConfig {
        let mut c = CatalogConfig::new(
            "https://c.example/api",
            ns.iter().map(|s| (*s).to_owned()).collect(),
            table,
        );
        c.profile = kind;
        c.location = if kind.profile().location == LocationRule::CatalogChooses {
            TableLocation::Catalog
        } else {
            TableLocation::Sink
        };
        c.auth = CatalogAuth::Token("t".into());
        c.maintenance = kind
            .profile()
            .maintenance(None)
            .unwrap_or_else(|e| unreachable!("{e}"));
        c
    }

    #[test]
    fn the_catalogs_that_remove_unnamed_files_name_their_documented_age() {
        let hours = |k: CatalogKind| {
            k.profile()
                .removes_unreferenced_after
                .map(|d| d.as_secs() / 3600)
        };
        assert_eq!(hours(CatalogKind::S3Tables), Some(72));
        assert_eq!(hours(CatalogKind::Unity), Some(7 * 24));
        assert_eq!(hours(CatalogKind::Horizon), Some(14 * 24));
        for k in [
            CatalogKind::Generic,
            CatalogKind::Glue,
            CatalogKind::BigLake,
        ] {
            assert_eq!(hours(k), None, "{k}");
        }
    }

    #[test]
    fn a_uri_names_its_catalog() {
        let cases = [
            (
                "https://org-acct.snowflakecomputing.com/polaris/api/catalog",
                CatalogKind::Horizon,
            ),
            (
                "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest",
                CatalogKind::Unity,
            ),
            (
                "https://glue.us-east-1.amazonaws.com/iceberg",
                CatalogKind::Glue,
            ),
            (
                "https://s3tables.us-east-1.amazonaws.com/iceberg",
                CatalogKind::S3Tables,
            ),
            (
                "https://biglake.googleapis.com/iceberg/v1/restcatalog",
                CatalogKind::BigLake,
            ),
            (
                "https://biglake.us-east1.rep.googleapis.com/iceberg/v1/restcatalog",
                CatalogKind::BigLake,
            ),
            ("http://127.0.0.1:8181/catalog", CatalogKind::Generic),
            (
                "https://polaris.example:8443/api/catalog",
                CatalogKind::Generic,
            ),
            // A Snowflake host whose path is not Horizon's is another catalog.
            (
                "https://org-acct.snowflakecomputing.com/other",
                CatalogKind::Generic,
            ),
            // Both halves of a vendor host must match.
            ("https://glue.example.com/iceberg", CatalogKind::Generic),
            ("https://s3tables.example.com/iceberg", CatalogKind::Generic),
            ("https://biglake.example.com/iceberg", CatalogKind::Generic),
            (
                "https://iceberg.us-east-1.amazonaws.com/x",
                CatalogKind::Generic,
            ),
            ("https://other.googleapis.com/x", CatalogKind::Generic),
        ];
        for (uri, kind) in cases {
            assert_eq!(CatalogKind::detect(uri), kind, "{uri}");
        }
        let names: Vec<Option<&str>> = CatalogKind::ALL
            .iter()
            .map(|k| k.profile().signing_name())
            .collect();
        let want: Vec<Option<&str>> = CatalogKind::ALL
            .iter()
            .map(|k| match k {
                CatalogKind::Glue => Some("glue"),
                CatalogKind::S3Tables => Some("s3tables"),
                _ => None,
            })
            .collect();
        assert_eq!(names, want);
        for k in CatalogKind::ALL {
            assert_eq!(CatalogKind::parse(k.name()), Some(k));
            assert_eq!(k.profile().kind, k);
        }
        assert_eq!(CatalogKind::parse("Unity"), None);
    }

    #[test]
    fn horizon_and_unity_refuse_equality_deletes() {
        assert!(
            !CatalogKind::Horizon
                .profile()
                .accepts_deletes(DeleteKind::Equality)
        );
        assert!(
            !CatalogKind::Unity
                .profile()
                .accepts_deletes(DeleteKind::Equality)
        );
        assert!(
            !CatalogKind::Unity
                .profile()
                .accepts_deletes(DeleteKind::Position)
        );
        assert!(
            CatalogKind::Unity
                .profile()
                .accepts_deletes(DeleteKind::DeletionVector)
        );
        assert!(
            CatalogKind::Generic
                .profile()
                .accepts_deletes(DeleteKind::Equality)
        );
    }

    #[test]
    fn a_catalog_that_owns_maintenance_refuses_the_engine_as_owner() {
        for k in [
            CatalogKind::Unity,
            CatalogKind::S3Tables,
            CatalogKind::Horizon,
        ] {
            let p = k.profile();
            assert_eq!(
                p.maintenance(None).unwrap_or_else(|e| unreachable!("{e}")),
                Maintenance::Catalog,
                "{k}"
            );
            assert!(p.maintenance(Some(Maintenance::Engine)).is_err(), "{k}");
            let mut c = config(k, &["s"], "t");
            c.maintenance = Maintenance::Engine;
            let e = p
                .check_config(&c)
                .err()
                .map_or_else(String::new, |e| e.to_string());
            assert!(e.contains("may not expire"), "{e}");
        }
        let g = CatalogKind::Generic.profile();
        assert_eq!(
            g.maintenance(None).unwrap_or_else(|e| unreachable!("{e}")),
            Maintenance::Engine
        );
        assert_eq!(
            g.maintenance(Some(Maintenance::Catalog))
                .unwrap_or_else(|e| unreachable!("{e}")),
            Maintenance::Catalog
        );
    }

    #[test]
    fn names_follow_the_catalogs_case() {
        let unity = CatalogKind::Unity.profile();
        let e = unity
            .check_config(&config(CatalogKind::Unity, &["Sales"], "orders"))
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("lower case") && e.contains("\"Sales\""), "{e}");
        let horizon = CatalogKind::Horizon.profile();
        let e = horizon
            .check_config(&config(CatalogKind::Horizon, &["SALES"], "orders"))
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("upper case") && e.contains("\"orders\""), "{e}");
        assert!(
            CatalogKind::Generic
                .profile()
                .check_config(&config(CatalogKind::Generic, &["A", "b"], "MiXeD"))
                .is_ok()
        );
    }

    #[test]
    fn one_level_namespaces_and_sigv4_are_named_at_plan() {
        let e = CatalogKind::Glue
            .profile()
            .check_config(&config(CatalogKind::Glue, &["a", "b"], "t"))
            .err()
            .map_or_else(String::new, |e| e.to_string());
        // A token is not how Glue signs in, and two levels are too many.
        assert!(
            e.contains("takes AWS SigV4 signing, not a token") && e.contains("one level"),
            "{e}"
        );
        let mut c = config(CatalogKind::BigLake, &["a"], "t");
        c.location = TableLocation::Sink;
        let e = CatalogKind::BigLake
            .profile()
            .check_config(&c)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("location"), "{e}");
    }

    #[test]
    fn a_catalog_placed_table_and_vended_credentials_follow_the_profile() {
        let mut unity = config(CatalogKind::Unity, &["sales"], "orders");
        unity.vended_credentials = true;
        assert!(CatalogKind::Unity.profile().check_config(&unity).is_ok());
        let mut s3 = config(CatalogKind::S3Tables, &["sales"], "orders");
        s3.vended_credentials = true;
        let e = CatalogKind::S3Tables
            .profile()
            .check_config(&s3)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("vends no storage credentials"), "{e}");
        let mut glue = config(CatalogKind::Glue, &["sales"], "orders");
        glue.location = TableLocation::Catalog;
        let e = CatalogKind::Glue
            .profile()
            .check_config(&glue)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("needs the table location"), "{e}");
    }

    #[test]
    fn glue_and_s3_tables_sign_with_their_own_service_name() {
        let signer = |service: &str| CatalogAuth::SigV4 {
            service: service.into(),
            region: "us-east-1".into(),
            credentials: std::sync::Arc::new(object_store::StaticCredentialProvider::new(
                object_store::aws::AwsCredential {
                    key_id: "k".into(),
                    secret_key: "s".into(),
                    token: None,
                },
            )),
        };
        let mut glue = config(CatalogKind::Glue, &["sales"], "orders");
        glue.auth = signer("glue");
        assert!(CatalogKind::Glue.profile().check_config(&glue).is_ok());
        glue.auth = signer("s3tables");
        let e = CatalogKind::Glue
            .profile()
            .check_config(&glue)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("signs for glue, not s3tables"), "{e}");
        let mut lake = config(CatalogKind::Generic, &["sales"], "orders");
        lake.auth = signer("glue");
        let e = CatalogKind::Generic
            .profile()
            .check_config(&lake)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("not AWS SigV4 signing"), "{e}");
    }

    #[test]
    fn a_horizon_client_credentials_scope_names_a_role() {
        let mut c = config(CatalogKind::Horizon, &["S"], "T");
        c.auth = CatalogAuth::ClientCredentials {
            client_id: "i".into(),
            client_secret: "s".into(),
            scope: Some("catalog".into()),
            server_uri: None,
        };
        let e = CatalogKind::Horizon
            .profile()
            .check_config(&c)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("session:role:"), "{e}");
    }

    #[test]
    fn unity_refuses_uuid_fixed_and_time_columns() {
        let arrow = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("at", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("h", DataType::FixedSizeBinary(16), true),
        ]);
        let (s, _) = TableSchema::of(&arrow).unwrap_or_else(|e| unreachable!("{e}"));
        let e = CatalogKind::Unity
            .profile()
            .check_schema(&s)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(
            e.contains("\"at\" is time") && e.contains("\"h\" is fixed[16]"),
            "{e}"
        );
        assert!(!e.contains("\"id\""), "{e}");
        assert!(CatalogKind::Generic.profile().check_schema(&s).is_ok());
    }
}
