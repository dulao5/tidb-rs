//! Go-TiDB-style schema sync for the read-only node (Go: `pkg/domain`, `pkg/ddl/schemaver`,
//! `pkg/domain/infosync`).
//!
//! The node registers in PD's etcd as a TiDB server, keeps the newest schema loaded in the
//! background, and follows the metadata-lock (MDL) protocol, so the DDL owner waits for it
//! the way it waits for a Go TiDB. Statements then use the in-memory schema without reading
//! the schema version, and autocommit point gets read at MaxTS without a TSO ("synced mode").
//! Like Go, the cached schema stays usable for one schema lease after the last successful
//! reload ([`SchemaCheckError`], Go's `SchemaValidator`), so a slow reload does not stop the
//! node. When the node cannot prove it is in sync it stops admitting statements to synced
//! mode, then removes its registration so DDL is never blocked by it, and statements fall back
//! to the snapshot-consistent path of ADR 0003. See `docs/adr/0005-schema-sync.md`.
//!
//! - [`ServerInfo`]: the `/tidb/server/info/<ddl_id>` record.
//! - [`Registry`]: the loaded schema, the health state machine and the in-flight statements.
//! - [`SchemaSync`]: the etcd registration, reload loop, MDL reports and watchdog.
//! - [`SysVarSync`]: the sysvar cache of `mysql.global_variables` the new stack's sessions
//!   read their global values from, kept in step like Go's domain (D06.5 spec §8).

#![forbid(unsafe_code)]

pub mod bind_info_io;
pub mod keys;
pub mod min_start_ts;
pub mod privilege_loader;
mod registry;
mod schema_validator;
pub mod server_id;
pub mod serverinfo;
mod sync;
pub mod systable_io;
pub mod sysvar_loader;

pub use crate::min_start_ts::{
    DEFAULT_GC_MAX_WAIT_SECS, DEFAULT_MIN_START_TS_INTERVAL, MinStartTsTracker, StartTsGuard,
    compute_min_start_ts,
};
pub use crate::privilege_loader::PrivilegeSync;
pub use crate::registry::Admission;
pub use crate::registry::DEF_SCHEMA_LEASE;
pub use crate::registry::Limits;
pub use crate::registry::MdlJob;
pub use crate::registry::Registry;
pub use crate::registry::ResultCheck;
pub use crate::registry::StmtGuard;
pub use crate::registry::SyncStats;
pub use crate::registry::TxnMdlGuard;
pub use crate::schema_validator::SchemaCheckError;
pub use crate::schema_validator::SchemaCheckRetry;
pub use crate::server_id::{ServerIdLease, ServerIdTiming, find_server_rpc_url};
pub use crate::serverinfo::ServerInfo;
pub use crate::sync::SchemaSync;
pub use crate::sync::SyncConfig;
pub use crate::sysvar_loader::SysVarSync;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("etcd: {0}")]
    Etcd(Box<etcd_client::Error>),
    #[error("etcd request timed out")]
    Timeout,
    #[error(transparent)]
    Kv(#[from] poc_kv::Error),
    #[error(transparent)]
    Meta(#[from] tidb_meta::Error),
    #[error(transparent)]
    Base(#[from] tidb_base::Error),
    #[error("{0}")]
    Sql(String),
    /// Deterministic metadata/JSON/systable-decode failure that must fail fast without retrying.
    #[error("{0}")]
    NonRetryableMeta(String),
    #[error("{0}")]
    Other(String),
}

impl Error {
    /// Returns the underlying typed [`tidb_base::Error`] when present (preserving L2/L4 metadata
    /// error classification without string flattening).
    pub fn as_base_error(&self) -> Option<&tidb_base::Error> {
        match self {
            Self::Base(e) => Some(e),
            _ => None,
        }
    }
}

impl From<etcd_client::Error> for Error {
    fn from(e: etcd_client::Error) -> Error {
        Error::Etcd(Box::new(e))
    }
}

impl From<tidb_mysql_protocol::SqlError> for Error {
    fn from(e: tidb_mysql_protocol::SqlError) -> Error {
        Error::Sql(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Serializes tests in this crate that mutate or assert on process-global `EnableMDL`.
#[cfg(test)]
pub(crate) static TEST_ENABLE_MDL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Reads `tidbrs_unknown_metadata{kind="<kind>"}` from Prometheus text output for unit tests.
#[cfg(test)]
pub(crate) fn read_unknown_metadata_gauge(kind: &str) -> i64 {
    let prefix = format!("tidbrs_unknown_metadata{{kind=\"{kind}\"}} ");
    let text = tidb_metrics::gather_text();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix(&prefix)
            && let Ok(val) = rest.trim().parse::<i64>()
        {
            return val;
        }
    }
    0
}

/// Coordinates unit tests in this crate that write or assert on process-global
/// `tidbrs_unknown_metadata{kind=...}` gauges (via [`tidb_domain::UpgradeGuard`]).
///
/// - Tests asserting on gauge values acquire an exclusive write guard.
/// - `TestSchemaSync` acquires a shared read guard from start until `shutdown().await` joins all
///   background tasks, so normal `SchemaSync` tests still run concurrently with each other without
///   clobbering `UNKNOWN_META_*` gauges under an exclusive assertion test.
///
/// Lock order across `poc-domain` tests:
/// `SYSVAR_TEST_LOCK` -> `TEST_ENABLE_MDL_LOCK` -> `UPGRADE_METRIC_TEST_LOCK` -> `LOAD_SCHEMA_METRIC_LOCK`.
#[cfg(test)]
pub(crate) static UPGRADE_METRIC_TEST_LOCK: tokio::sync::RwLock<()> =
    tokio::sync::RwLock::const_new(());
