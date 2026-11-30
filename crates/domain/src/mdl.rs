//! go-file: pkg/ddl/systable/min_job_id.go
//!
//! Read-only Metadata Lock (MDL) check table state, [`MinJobIDRefresher`], and direct
//! `tidb-tablecodec` scans of `mysql.tidb_ddl_job` / `mysql.tidb_mdl_info` (`D06.5` Part 2e).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::incompatible_metadata::{
    MAX_SUPPORTED_TABLE_INFO_VERSION, bare_detail, incompatible_systable_err,
    is_incompatible_metadata, is_strict_json_metadata_error,
};
use tidb_base::mysql::has_pri_key_flag;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::{InfoCache, InfoSchemaV2, meta};
use tidb_kv::key::{Handle, IntHandle, Key};
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{ColumnInfo, IndexInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{Datum, KindInt64, KindUint64};
use tokio::sync::watch;

use crate::domain::DEFAULT_SCHEMA_LEASE;
use crate::meta_policy::{MetaReadPolicy, MetaReadTier};
use crate::syncer::wait_watch_true;
use crate::upgrade_guard::validate_core_systable_schema;

/// Refresh interval for `mysql.tidb_ddl_job` min `job_id` tracking (Go `refreshInterval = 10s`).
pub const DEFAULT_MIN_JOB_ID_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Periodic tick for [`Domain::mdl_check_loop`](crate::Domain::mdl_check_loop)
/// (Go `mdlCheckLookDuration = 50ms`).
pub const DEFAULT_MDL_CHECK_LOOK_DURATION: Duration = Duration::from_millis(50);

/// Maximum cached `(job_id, version)` entries retained before clearing `job_cache`
/// (Go `domain.go:1116` `len(jobCache) > 1000`).
pub(crate) const MDL_JOB_CACHE_LIMIT: usize = 1000;

/// Dual-stack MDL filter callback installed by `poc-domain::SchemaSync` in
/// `--schema-sync-engine=domain` mode so `Domain::mdl_check_loop` enforces version parity
/// across both active schema consumers and withholds MDL ACKs for in-flight PoC statements
/// and active PoC explicit read-only transactions (`#549` #1).
pub type DualStackMdlFilter =
    Arc<dyn Fn(&mut HashMap<i64, i64>, &HashMap<i64, String>) + Send + Sync>;

/// Snapshot of pending MDL job steps from `mysql.tidb_mdl_info` (Go `mdlCheckTableInfo`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MdlCheckTableInfo {
    pub newest_ver: i64,
    pub jobs_ver_map: HashMap<i64, i64>,
    pub jobs_ids_map: HashMap<i64, String>,
}

/// Maintains the minimal pending `job_id` in `mysql.tidb_ddl_job` so `mysql.tidb_mdl_info`
/// scans seek directly to `job_id >= min_job_id` instead of scanning deleted tombstones
/// (TiDB issue #52905).
pub struct MinJobIDRefresher {
    curr_min_job_id: AtomicI64,
    refresh_interval: RwLock<Duration>,
}

impl Default for MinJobIDRefresher {
    // glue: default read-only MinJobIDRefresher
    fn default() -> Self {
        Self::new()
    }
}

impl MinJobIDRefresher {
    /// Creates a new read-only [`MinJobIDRefresher`].
    // go: NewMinJobIDRefresher L2 (read-only refresher reads mysql.tidb_ddl_job via tidb-tablecodec instead of ddl/systable Manager)
    pub fn new() -> Self {
        Self {
            curr_min_job_id: AtomicI64::new(0),
            refresh_interval: RwLock::new(DEFAULT_MIN_JOB_ID_REFRESH_INTERVAL),
        }
    }

    /// Returns the minimal `job_id` maintained in `mysql.tidb_ddl_job`.
    // go: MinJobIDRefresher.GetCurrMinJobID L1
    pub fn get_curr_min_job_id(&self) -> i64 {
        self.curr_min_job_id.load(Ordering::SeqCst)
    }

    /// Sets the refresh period (defaults to [`DEFAULT_MIN_JOB_ID_REFRESH_INTERVAL`]).
    // glue: configurable refresh period for testing without 10s waits
    pub fn set_refresh_interval(&self, interval: Duration) {
        *self.refresh_interval.write() = interval.max(Duration::from_millis(1));
    }

    /// Runs the background loop refreshing the minimal `job_id` in `mysql.tidb_ddl_job`
    /// every 10s until `exit_rx` becomes `true`.
    // go: MinJobIDRefresher.Start L1
    pub async fn start(
        &self,
        store: &Arc<dyn Storage>,
        info_cache: &Arc<InfoCache>,
        exit_rx: &mut watch::Receiver<bool>,
    ) {
        let default_policy = RwLock::new(MetaReadPolicy::default());
        self.start_with_policy(
            store,
            info_cache,
            &default_policy,
            DEFAULT_SCHEMA_LEASE,
            exit_rx,
        )
        .await;
    }

    /// Runs the background loop refreshing `min_job_id` under `Domain`'s live [`MetaReadPolicy`]
    /// and `schema_lease`.
    // glue: parameterized MinJobIDRefresher.Start carrying MetaReadPolicy
    pub(crate) async fn start_with_policy(
        &self,
        store: &Arc<dyn Storage>,
        info_cache: &Arc<InfoCache>,
        policy: &RwLock<MetaReadPolicy>,
        schema_lease: Duration,
        exit_rx: &mut watch::Receiver<bool>,
    ) {
        loop {
            if *exit_rx.borrow() {
                return;
            }
            let cur_policy = policy.read().clone();
            self.refresh_with_policy(
                store.as_ref(),
                info_cache,
                &cur_policy,
                schema_lease,
                Some(exit_rx),
            )
            .await;

            let interval = *self.refresh_interval.read();
            tokio::select! {
                biased;
                _ = wait_watch_true(exit_rx) => return,
                _ = tokio::time::sleep(interval) => {}
            }
        }
    }

    /// Refreshes `curr_min_job_id` once against `mysql.tidb_ddl_job` without ever
    /// decreasing it when all jobs finish.
    // go: MinJobIDRefresher.refresh L1
    pub async fn refresh(&self, store: &dyn Storage, info_cache: &InfoCache) {
        self.refresh_with_policy(
            store,
            info_cache,
            &MetaReadPolicy::default(),
            DEFAULT_SCHEMA_LEASE,
            None,
        )
        .await;
    }

    // glue: parameterized MinJobIDRefresher.refresh carrying MetaReadPolicy
    async fn refresh_with_policy(
        &self,
        store: &dyn Storage,
        info_cache: &InfoCache,
        policy: &MetaReadPolicy,
        schema_lease: Duration,
        exit_rx: Option<&mut watch::Receiver<bool>>,
    ) {
        let curr_min_id = self.curr_min_job_id.load(Ordering::SeqCst);
        match get_min_job_id_with_policy(
            store,
            info_cache,
            curr_min_id,
            policy,
            schema_lease,
            exit_rx,
        )
        .await
        {
            Err(err) => {
                tidb_base::log_info!("get min job ID failed", "error" => &err);
            }
            Ok(next_min_id) => {
                // Use max in case all jobs are finished so curr_min_job_id never goes backward.
                self.curr_min_job_id
                    .store(curr_min_id.max(next_min_id), Ordering::SeqCst);
            }
        }
    }
}

/// Queries `min(job_id)` from `mysql.tidb_ddl_job` where `job_id >= prev_min_job_id` using
/// a read-only `tidb-tablecodec` range seek at a fresh snapshot TSO (`0` if no matching row).
// go: pkg/ddl/systable/manager.go manager.GetMinJobID L2 (read-only tidb-tablecodec seek instead of SELECT min(job_id) internal session)
pub async fn get_min_job_id(
    store: &dyn Storage,
    info_cache: &InfoCache,
    prev_min_job_id: i64,
) -> Result<i64, Error> {
    get_min_job_id_with_policy(
        store,
        info_cache,
        prev_min_job_id,
        &MetaReadPolicy::default(),
        DEFAULT_SCHEMA_LEASE,
        None,
    )
    .await
}

// glue: parameterized get_min_job_id enforcing PriorityHigh, InternalTxnMeta, probe timeout, and bounded retry
async fn get_min_job_id_with_policy(
    store: &dyn Storage,
    info_cache: &InfoCache,
    prev_min_job_id: i64,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<i64, Error> {
    let is = info_cache
        .get_latest()
        .ok_or_else(|| tidb_base::errors::new("infoschema is not initialized"))?;
    let tbl_ref = is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("tidb_ddl_job"),
        )
        .await?;
    let tbl = tbl_ref.meta();
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    let job_id_col = cols
        .iter()
        .find(|c| c.name.l == "job_id")
        .ok_or_else(|| tidb_base::errors::new("mysql.tidb_ddl_job has no job_id column"))?;

    policy
        .retry_budgeted(
            schema_lease,
            exit_rx,
            MetaReadPolicy::is_retryable_meta_error,
            || async {
                let ver = store.current_version(GlobalTxnScope).await?;
                let snap = store.get_snapshot(ver);
                policy.apply_snapshot_options(
                    snap.as_ref(),
                    MetaReadTier::Probe,
                    tidb_kv::option::InternalTxnMeta,
                );

                if tbl.pk_is_handle && !tbl.is_common_handle {
                    let start = tc::encode_row_key_with_handle(
                        tbl.id,
                        &Handle::Int(IntHandle(prev_min_job_id)),
                    );
                    let end = tc::gen_table_record_prefix(tbl.id).prefix_next();
                    let mut it = snap.iter(&start, &end).await?;
                    let mut min_id = 0i64;
                    while it.valid() {
                        let key_bytes = &it.key().0;
                        if tc::is_record_key(key_bytes) {
                            let handle = tc::decode_row_key(key_bytes)?;
                            if handle.is_int() {
                                min_id = handle.int_value();
                                break;
                            }
                        }
                        it.next().await?;
                    }
                    it.close();
                    return Ok(min_id);
                }

                // Fallback scan for synthetic non-int-handle layouts: decode rows and compute min(job_id).
                let start = tc::gen_table_record_prefix(tbl.id);
                let end = start.prefix_next();
                let col_types: HashMap<i64, &FieldType> = [(job_id_col.id, &job_id_col.field_type)]
                    .into_iter()
                    .collect();
                let handle_cols = handle_col_ids(tbl);
                let loc = utc();
                let mut it = snap.iter(&start, &end).await?;
                let mut min_opt: Option<i64> = None;
                while it.valid() {
                    let key_bytes = &it.key().0;
                    if tc::is_record_key(key_bytes) {
                        let row = decode_record_datums(
                            key_bytes,
                            it.value(),
                            &col_types,
                            &handle_cols,
                            &loc,
                        )?;
                        if let Some(d) = row.get(&job_id_col.id) {
                            let id = datum_as_i64(d)?;
                            if id >= prev_min_job_id {
                                min_opt = Some(min_opt.map_or(id, |cur| cur.min(id)));
                            }
                        }
                    }
                    it.next().await?;
                }
                it.close();
                Ok(min_opt.unwrap_or(0))
            },
        )
        .await
}

/// Scans `mysql.tidb_mdl_info` at a fresh TSO via `tidb-tablecodec`, seeking `job_id >= min_job_id`
/// and keeping rows whose `version <= domain_schema_ver` (`SELECT job_id, version, table_ids
/// FROM mysql.tidb_mdl_info WHERE job_id >= min_job_id AND version <= domain_schema_ver`).
// glue: read-only mysql.tidb_mdl_info scan for Domain::refresh_mdl_check_table_info
pub(crate) async fn read_mdl_check_table_info(
    store: &dyn Storage,
    is: &InfoSchemaV2,
    min_job_id: i64,
    domain_schema_ver: i64,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<MdlCheckTableInfo, Error> {
    let tbl_ref = is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("tidb_mdl_info"),
        )
        .await?;
    validate_core_systable_schema(tbl_ref.meta())?;

    policy
        .retry_budgeted(
            schema_lease,
            exit_rx,
            MetaReadPolicy::is_retryable_meta_error,
            || async {
                let ver = store.current_version(GlobalTxnScope).await?;
                let snap: Arc<dyn Snapshot> = store.get_snapshot(ver);
                policy.apply_snapshot_options(
                    snap.as_ref(),
                    MetaReadTier::Probe,
                    tidb_kv::option::InternalTxnMeta,
                );

                // Validate live KV metadata for `mysql.tidb_mdl_info` under strict JSON decoding when
                // `mysql` metadata exists in `snap`, distinguishing transient KV errors from schema/JSON
                // incompatibility (D06.5 §2.4 & §2.5).
                let live_tbl = if let Some(mysql_db) = is.schema_by_name(&CIStr::new("mysql")) {
                    let m = meta::new_reader(Arc::clone(&snap)).with_strict_meta_decode(true);
                    match m.get_table(mysql_db.id, tbl_ref.meta().id).await {
                        (Some(fresh), Ok(())) => {
                            validate_core_systable_schema(&fresh)?;
                            Some(fresh)
                        }
                        (None, Ok(())) => None,
                        (tbl_opt, Err(err)) => {
                            if is_incompatible_metadata(&err) || is_strict_json_metadata_error(&err)
                            {
                                let ver_opt = tbl_opt
                                    .as_ref()
                                    .filter(|t| t.version > MAX_SUPPORTED_TABLE_INFO_VERSION)
                                    .map(|t| t.version);
                                return Err(incompatible_systable_err(
                                    "mysql",
                                    "tidb_mdl_info",
                                    ver_opt,
                                    &bare_detail(&err),
                                ));
                            }
                            if !meta::ErrDBNotExists.equal(&err) {
                                return Err(err);
                            }
                            None
                        }
                    }
                } else {
                    None
                };
                let tbl = live_tbl.as_ref().unwrap_or_else(|| tbl_ref.meta().as_ref());
                let cols = tbl.columns.as_deref().unwrap_or(&[]);
                let job_id_col = cols.iter().find(|c| c.name.l == "job_id").ok_or_else(|| {
                    tidb_base::errors::new("mysql.tidb_mdl_info has no job_id column")
                })?;
                let version_col = cols.iter().find(|c| c.name.l == "version").ok_or_else(|| {
                    tidb_base::errors::new("mysql.tidb_mdl_info has no version column")
                })?;
                let table_ids_col =
                    cols.iter()
                        .find(|c| c.name.l == "table_ids")
                        .ok_or_else(|| {
                            tidb_base::errors::new("mysql.tidb_mdl_info has no table_ids column")
                        })?;

                let col_types: HashMap<i64, &FieldType> = [job_id_col, version_col, table_ids_col]
                    .into_iter()
                    .map(|c| (c.id, &c.field_type))
                    .collect();
                let handle_cols = handle_col_ids(tbl);
                let loc = utc();

                let (start, end): (Key, Key) = if tbl.pk_is_handle && !tbl.is_common_handle {
                    (
                        tc::encode_row_key_with_handle(tbl.id, &Handle::Int(IntHandle(min_job_id))),
                        tc::gen_table_record_prefix(tbl.id).prefix_next(),
                    )
                } else {
                    let s = tc::gen_table_record_prefix(tbl.id);
                    let e = s.prefix_next();
                    (s, e)
                };

                let mut it = snap.iter(&start, &end).await?;
                let mut jobs_ver_map = HashMap::new();
                let mut jobs_ids_map = HashMap::new();
                while it.valid() {
                    let key_bytes = &it.key().0;
                    if tc::is_record_key(key_bytes) {
                        let row = decode_record_datums(
                            key_bytes,
                            it.value(),
                            &col_types,
                            &handle_cols,
                            &loc,
                        )?;
                        let job_id = row
                            .get(&job_id_col.id)
                            .ok_or_else(|| {
                                tidb_base::errors::new("tidb_mdl_info row missing job_id")
                            })
                            .and_then(datum_as_i64)?;
                        let version = row
                            .get(&version_col.id)
                            .ok_or_else(|| {
                                tidb_base::errors::new("tidb_mdl_info row missing version")
                            })
                            .and_then(datum_as_i64)?;
                        if job_id >= min_job_id && version <= domain_schema_ver {
                            let table_ids = row
                                .get(&table_ids_col.id)
                                .filter(|d| !d.is_null())
                                .map(|d| String::from_utf8_lossy(d.get_string()).into_owned())
                                .unwrap_or_default();
                            jobs_ver_map.insert(job_id, version);
                            jobs_ids_map.insert(job_id, table_ids);
                        }
                    }
                    it.next().await?;
                }
                it.close();

                Ok(MdlCheckTableInfo {
                    newest_ver: domain_schema_ver,
                    jobs_ver_map,
                    jobs_ids_map,
                })
            },
        )
        .await
}

/// Decodes row value columns and merges primary-key handle column(s) when omitted from the value.
// glue: shared tablecodec row + handle decoder for read-only MDL scans
fn decode_record_datums(
    key: &[u8],
    val: &[u8],
    col_types: &HashMap<i64, &FieldType>,
    handle_cols: &[i64],
    loc: &Arc<tidb_base::gostd::time::Location>,
) -> Result<HashMap<i64, Datum>, Error> {
    let row = tc::decode_row_to_datum_map(val, col_types, Some(loc))?;
    if handle_cols.is_empty() {
        return Ok(row);
    }
    let handle = tc::decode_row_key(key)?;
    let (merged, res) =
        tc::decode_handle_to_datum_map(Some(&handle), handle_cols, col_types, Some(loc), Some(row));
    res?;
    Ok(merged)
}

/// Extracts an integer column value matching Go `Chunk.Row.GetInt64`.
// glue: Datum integer extractor
fn datum_as_i64(d: &Datum) -> Result<i64, Error> {
    if d.is_null() {
        return Err(tidb_base::errors::new(
            "unexpected NULL integer value in DDL system table",
        ));
    }
    match d.kind() {
        k if k == KindInt64 => Ok(d.get_int64()),
        k if k == KindUint64 => i64::try_from(d.get_uint64())
            .map_err(|_| tidb_base::errors::new("uint64 overflow in DDL system table")),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for integer column in DDL system table"
        ))),
    }
}

/// Collects handle column IDs for `tbl` (int-handle PK or common-handle primary index).
// glue: handle column lookup for tablecodec::decode_handle_to_datum_map
fn handle_col_ids(tbl: &TableInfo) -> Vec<i64> {
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    if tbl.is_common_handle {
        if let Some(indices) = tbl.indices.as_deref()
            && let Some(pk) = indices.iter().find(|idx| idx.primary)
        {
            return primary_index_col_ids(pk, cols);
        }
    } else if tbl.pk_is_handle
        && let Some(pk_col) = cols
            .iter()
            .find(|c| has_pri_key_flag(c.field_type.get_flag()))
    {
        return vec![pk_col.id];
    }
    Vec::new()
}

// glue: common-handle primary index column IDs in key order
fn primary_index_col_ids(pk: &IndexInfo, cols: &[Arc<ColumnInfo>]) -> Vec<i64> {
    pk.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter_map(|ic| {
            usize::try_from(ic.offset)
                .ok()
                .and_then(|off| cols.get(off))
                .map(|c| c.id)
        })
        .collect()
}
