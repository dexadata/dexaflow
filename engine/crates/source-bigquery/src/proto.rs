//! The BigQuery Storage API messages and client, generated from googleapis
//! by `scripts/gen-bigquery-storage-protos.sh` and checked in, so a build
//! needs no protoc. Only the read service is used.
#![allow(
    missing_docs,
    unreachable_pub,
    clippy::all,
    clippy::pedantic,
    reason = "generated code"
)]

/// `google.rpc`.
pub mod google {
    /// `google.rpc`.
    pub mod rpc {
        include!("proto/google.rpc.rs");
    }
    /// `google.cloud`.
    pub mod cloud {
        /// `google.cloud.bigquery`.
        pub mod bigquery {
            /// `google.cloud.bigquery.storage`.
            pub mod storage {
                /// `google.cloud.bigquery.storage.v1`.
                pub mod v1 {
                    include!("proto/google.cloud.bigquery.storage.v1.rs");
                }
            }
        }
    }
}

pub use google::cloud::bigquery::storage::v1 as storage;
