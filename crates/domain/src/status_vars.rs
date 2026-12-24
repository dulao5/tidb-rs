//! go-file: pkg/ddl/stat.go
//! go-file: pkg/store/gcworker/gc_worker.go
//!
//! Domain-owned `SHOW [GLOBAL|SESSION] STATUS` providers for DDL and GC cluster state (`#1327`):
//! - [`DdlStatusProvider`]: reports `server_id` (this node's `ddl_id`) and `ddl_schema_version`
//!   (cached local `InfoSchema` version; may trail cluster DDL by at most one `schema_lease`
//!   compared to Go's per-query `GetDDLInfoWithNewTxn`).
//! - [`GcStatusProvider`]: reports `tidb_gc_leader_uuid`, `tidb_gc_leader_desc`,
//!   `tidb_gc_leader_lease`, `tidb_gc_last_run_time`, and `tidb_gc_safe_point` from the domain's
//!   synced `mysql.tidb` snapshot (refreshed at startup, on `/tidb/sysvars` etcd watch events, and
//!   every `SYS_VAR_CACHE_PERIOD` = 30s; absent keys are emitted as empty strings, matching Go
//!   `GCWorker.Stats` / `loadValueFromSysTable` returning `("", nil)`).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_infoschema::InfoCache;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::statusvar::{DefaultStatusVarScopeFlag, Statistics, StatusValue};
use tidb_sessionctx::variable::variable::ScopeFlag;

use crate::infosync::InfoSyncer;

/// Status variable name for this node's DDL UUID (`pkg/ddl/stat.go:23`).
pub const STATUS_VAR_SERVER_ID: &str = "server_id";

/// Status variable name for the cluster schema version (`pkg/ddl/stat.go:24`).
pub const STATUS_VAR_DDL_SCHEMA_VERSION: &str = "ddl_schema_version";

/// Status variable names reported by [`GcStatusProvider`] (`pkg/store/gcworker/gc_worker.go:165-169`).
pub const STATUS_VAR_TIDB_GC_LEADER_UUID: &str = "tidb_gc_leader_uuid";
pub const STATUS_VAR_TIDB_GC_LEADER_DESC: &str = "tidb_gc_leader_desc";
pub const STATUS_VAR_TIDB_GC_LEADER_LEASE: &str = "tidb_gc_leader_lease";
pub const STATUS_VAR_TIDB_GC_LAST_RUN_TIME: &str = "tidb_gc_last_run_time";
pub const STATUS_VAR_TIDB_GC_SAFE_POINT: &str = "tidb_gc_safe_point";

/// `mysql.tidb` keys mapped to `SHOW STATUS` variable names (`pkg/store/gcworker/gc_worker.go:130-169,253-267`).
const GC_STATUS_KEY_MAP: &[(&str, &str)] = &[
    ("tikv_gc_leader_uuid", STATUS_VAR_TIDB_GC_LEADER_UUID),
    ("tikv_gc_leader_desc", STATUS_VAR_TIDB_GC_LEADER_DESC),
    ("tikv_gc_leader_lease", STATUS_VAR_TIDB_GC_LEADER_LEASE),
    ("tikv_gc_last_run_time", STATUS_VAR_TIDB_GC_LAST_RUN_TIME),
    ("tikv_gc_safe_point", STATUS_VAR_TIDB_GC_SAFE_POINT),
];

/// Read-only DDL `SHOW STATUS` provider (`pkg/ddl/stat.go:27-49`).
pub struct DdlStatusProvider {
    info: Arc<RwLock<Option<Arc<InfoSyncer>>>>,
    info_cache: Arc<InfoCache>,
}

impl DdlStatusProvider {
    /// Creates a [`DdlStatusProvider`] backed by the domain's `InfoSyncer` slot and `InfoCache`.
    // glue: constructor for DdlStatusProvider
    pub fn new(info: Arc<RwLock<Option<Arc<InfoSyncer>>>>, info_cache: Arc<InfoCache>) -> Self {
        Self { info, info_cache }
    }
}

impl Statistics for DdlStatusProvider {
    // go: pkg/ddl/stat.go ddl.GetScope L1
    fn get_scope(&self, _status: &str) -> ScopeFlag {
        DefaultStatusVarScopeFlag
    }

    // go: pkg/ddl/stat.go ddl.Stats L2 (rs-native-opt: reads local InfoSchema via get_latest_uncounted instead of opening a KV txn per SHOW STATUS; may trail cluster DDL by up to one schema_lease)
    fn stats(&self, _vars: Option<&SessionVars>) -> Result<HashMap<String, StatusValue>, Error> {
        // Production startup attaches `InfoSyncer` before accepting clients; before that (or in
        // unit tests without `InfoSyncer`), fall back to `""`.
        let server_id = self
            .info
            .read()
            .as_ref()
            .map(|i| i.get_local_server_info().ddl_id.clone())
            .unwrap_or_default();
        let schema_ver = self
            .info_cache
            .get_latest_uncounted()
            .map(|is| is.schema_meta_version())
            .unwrap_or(0);
        let mut m = HashMap::with_capacity(2);
        m.insert(STATUS_VAR_SERVER_ID.to_owned(), StatusValue::Str(server_id));
        m.insert(
            STATUS_VAR_DDL_SCHEMA_VERSION.to_owned(),
            StatusValue::Int(schema_ver),
        );
        Ok(m)
    }
}

/// Shared `mysql.tidb` key-value snapshot slot held by [`crate::Domain`] and [`GcStatusProvider`].
pub type SharedTidbTable = Arc<RwLock<Arc<RwLock<HashMap<String, String>>>>>;

/// Read-only GC `SHOW STATUS` provider (`pkg/store/gcworker/gc_worker.go:246-269`).
pub struct GcStatusProvider {
    tidb_table: SharedTidbTable,
}

impl GcStatusProvider {
    /// Creates a [`GcStatusProvider`] backed by the domain's synced `mysql.tidb` snapshot slot.
    // glue: constructor for GcStatusProvider
    pub fn new(tidb_table: SharedTidbTable) -> Self {
        Self { tidb_table }
    }
}

impl Statistics for GcStatusProvider {
    // go: pkg/store/gcworker/gc_worker.go GCWorker.GetScope L1
    fn get_scope(&self, _status: &str) -> ScopeFlag {
        DefaultStatusVarScopeFlag
    }

    // go: pkg/store/gcworker/gc_worker.go GCWorker.Stats L2 (rs-native-opt: reads synced Domain.tidb_table snapshot refreshed every SYS_VAR_CACHE_PERIOD=30s and on /tidb/sysvars watch; emits empty string for absent keys like Go loadValueFromSysTable)
    fn stats(&self, _vars: Option<&SessionVars>) -> Result<HashMap<String, StatusValue>, Error> {
        let table = Arc::clone(&self.tidb_table.read());
        let rows = table.read();
        let mut m = HashMap::with_capacity(GC_STATUS_KEY_MAP.len());
        for &(sys_key, status_key) in GC_STATUS_KEY_MAP {
            let val = rows.get(sys_key).cloned().unwrap_or_default();
            m.insert(status_key.to_owned(), StatusValue::Str(val));
        }
        Ok(m)
    }
}
