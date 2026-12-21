//! go-file: pkg/bindinfo/global_handle.go
//!
//! Control-plane direct-KV pessimistic write engine for `mysql.bind_info` (`D13.2` Slice 4,
//! Decision 1B, `specs/D13.2-sql-binding/spec.md` §1.4).
//!
//! Serializes all cluster-wide global binding mutations (both Go TiDB and `tidb-rs` nodes) using
//! TiKV pessimistic row locks on the builtin `LockBindInfoSQL` sentinel row(s)
//! (`original_sql = 'builtin_pseudo_sql_for_bind_lock'`), followed by a post-lock fresh PD TSO
//! current-read scan, pessimistic locking of all target record keys, atomic maintenance of
//! `record` + `sql_index(original_sql(N1), default_db(N2))` + `time_index(update_time)`,
//! pre-commit `TableInfo` JSON schema-change verification, and `RowIdAllocator` meta ID allocation.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::gostd::time::{from_system_time, utc};
use tidb_base::mysql::TypeTimestamp;
use tidb_infoschema::InfoCache;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_kv::key::{Handle, IntHandle, Key};
use tidb_model::{ColumnInfo, IndexInfo, StatePublic, TableInfo};
use tidb_parser::digest_normalized;
use tidb_parser::model::CIStr;
use tidb_sessionctx::context::SqlBindingEntry;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{Datum, new_collation_string_datum, new_time_datum};
use tidb_types::time::{Time, from_date, from_go_time, new_time};

use crate::bind_info::{
    BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK, BindInfoCols, BindInfoRow, compare_time,
    decode_record_datums, handle_col_ids,
};

/// Maximum retries for retryable TiKV conflicts / schema changes during a `mysql.bind_info` write txn.
const MAX_BIND_TXN_RETRIES: usize = 10;

/// Status constants matching Go `pkg/bindinfo/binding.go`.
pub const BINDING_STATUS_ENABLED: &str = "enabled";
pub const BINDING_STATUS_DISABLED: &str = "disabled";
pub const BINDING_STATUS_DELETED: &str = "deleted";
pub const BINDING_STATUS_USING: &str = "using";

/// Error classification returned by [`BindInfoStore`] / [`BindInfoWriteTxn`].
#[derive(Debug)]
pub enum BindInfoTxnError {
    /// Retryable conflict or schema change: caller rolls back and retries the whole txn.
    Retryable(Error),
    /// TiKV pessimistic lock wait timeout: caller rolls back and surfaces error immediately.
    LockWaitTimeout(Error),
    /// Non-retryable storage or invariant error: caller rolls back and surfaces error immediately.
    Fatal(Error),
}

impl BindInfoTxnError {
    // glue: unwrap inner tidb_base::Error
    pub fn into_error(self) -> Error {
        match self {
            Self::Retryable(e) | Self::LockWaitTimeout(e) | Self::Fatal(e) => e,
        }
    }
}

/// Input specification for [`create_global_binding`] (validated by `prepareHints` in S5 before call).
#[derive(Clone, Debug, Default)]
pub struct GlobalBindingSpec {
    pub original_sql: String,
    pub bind_sql: String,
    pub default_db: String,
    pub status: String,
    pub charset: String,
    pub collation: String,
    pub source: String,
    pub sql_digest: String,
    pub plan_digest: String,
}

/// One control-plane pessimistic transaction against `mysql.bind_info`.
///
/// Implemented in `poc-domain` over `Arc<tikv_client::TransactionClient>` (leaving `TikvTxn`
/// read-only) and by in-process mock stores in `tidb-domain` tests.
#[async_trait]
pub trait BindInfoWriteTxn: Send {
    /// Acquires TiKV pessimistic row locks on `keys`, advancing the transaction's `for_update_ts`.
    async fn lock_keys(&mut self, keys: Vec<Vec<u8>>) -> Result<(), BindInfoTxnError>;

    /// Acquires a fresh PD TSO `ts_r` AFTER [`Self::lock_keys`] succeeds so all subsequent
    /// [`Self::current_read_scan`] and [`Self::current_read_get`] calls observe a consistent
    /// post-lock snapshot `ts_r > commit_ts(prior_lock_holder)` (even under Async Commit / 1PC).
    async fn refresh_current_read_ts(&mut self) -> Result<(), BindInfoTxnError>;

    /// Scans `[start, end)` at the latest current-read snapshot (`ts_r`).
    async fn current_read_scan(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, BindInfoTxnError>;

    /// Point-reads `key` at the latest current-read snapshot (`ts_r`).
    async fn current_read_get(&mut self, key: Vec<u8>)
    -> Result<Option<Vec<u8>>, BindInfoTxnError>;

    /// Buffers a `PUT` mutation in the pessimistic transaction.
    async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError>;

    /// Buffers an `INSERT` (`presume_not_exists`) mutation in the pessimistic transaction.
    async fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError>;

    /// Buffers a `DELETE` mutation in the pessimistic transaction.
    async fn delete(&mut self, key: Vec<u8>) -> Result<(), BindInfoTxnError>;

    /// Verifies right before commit that `mysql.bind_info`'s meta `TableInfo` JSON at a fresh TSO
    /// still matches `expected_json`, returning `Err(BindInfoTxnError::Retryable(_))` on mismatch.
    async fn verify_table_info_unchanged(
        &mut self,
        db_id: i64,
        table_id: i64,
        expected_json: &[u8],
    ) -> Result<(), BindInfoTxnError>;

    /// Commits the pessimistic transaction (rolling back and releasing all locks on error).
    async fn commit(self: Box<Self>) -> Result<(), BindInfoTxnError>;

    /// Explicitly rolls back the pessimistic transaction and releases all locks.
    async fn rollback(self: Box<Self>);
}

/// Control-plane storage backend for `mysql.bind_info` pessimistic writes and `_tidb_rowid`
/// meta allocation (`specs/D13.2-sql-binding/spec.md` §1.4.2).
#[async_trait]
pub trait BindInfoStore: Send + Sync {
    /// Loads the raw meta `TableInfo` JSON for `mysql.bind_info` (returns `Ok(None)` in unit-test
    /// mocks that do not store meta JSON in KV).
    async fn load_table_info_raw(
        &self,
        db_id: i64,
        table_id: i64,
    ) -> Result<Option<Vec<u8>>, Error>;

    /// Starts a new TiKV pessimistic transaction (`client.begin_pessimistic()`).
    async fn begin_pessimistic(&self) -> Result<Box<dyn BindInfoWriteTxn>, BindInfoTxnError>;

    /// Allocates `count` consecutive signed `_tidb_rowid` values `(min, max]` via
    /// `tidb-systable::autoid::RowIdAllocator` over the shared `m/DB:<db_id>/TID:<table_id>`
    /// meta counter (never overlapping Go TiDB allocations).
    async fn alloc_row_ids(
        &self,
        db_id: i64,
        table_id: i64,
        count: u64,
        auto_id_cache: i64,
        table_version: u16,
    ) -> Result<(i64, i64), Error>;
}

/// Validated dynamic schema of `mysql.bind_info` for safe direct-KV writes (`spec.md` §1.4.2 #1).
///
/// Never hardcodes table ID, column IDs, index IDs, or `sql_index` prefix lengths (supports both
/// `(700, 68)` on fresh clusters and `(1024, 1024)` on upgraded clusters).
#[derive(Clone, Debug)]
pub struct BindInfoWriteSchema {
    pub db_id: i64,
    pub tbl: Arc<TableInfo>,
    pub original_sql: ColumnInfo,
    pub bind_sql: ColumnInfo,
    pub default_db: ColumnInfo,
    pub status: ColumnInfo,
    pub create_time: ColumnInfo,
    pub update_time: ColumnInfo,
    pub charset: ColumnInfo,
    pub collation: ColumnInfo,
    pub source: ColumnInfo,
    pub sql_digest: ColumnInfo,
    pub plan_digest: ColumnInfo,
    pub sql_index: IndexInfo,
    pub time_index: IndexInfo,
}

impl BindInfoWriteSchema {
    /// Dynamically resolves and validates `mysql.bind_info`'s schema from `tbl`.
    // glue: spec §1.4.2 step 1 dynamic TableInfo shape validator
    pub fn resolve(db_id: i64, tbl: Arc<TableInfo>) -> Result<Self, Error> {
        if tbl.state != StatePublic {
            return Err(tidb_base::errors::new(format!(
                "mysql.bind_info is not in public state: {:?}",
                tbl.state
            )));
        }
        if tbl.pk_is_handle || tbl.is_common_handle {
            return Err(tidb_base::errors::new(
                "mysql.bind_info has unexpected clustered handle layout",
            ));
        }
        if tbl.partition.is_some() {
            return Err(tidb_base::errors::new(
                "mysql.bind_info is unexpectedly partitioned",
            ));
        }
        if tbl.shard_row_id_bits != 0 {
            return Err(tidb_base::errors::new(format!(
                "mysql.bind_info has unsupported shard_row_id_bits={}",
                tbl.shard_row_id_bits
            )));
        }

        let cols = tbl.columns.as_deref().unwrap_or(&[]);
        let find_pub_col = |name: &str| -> Result<ColumnInfo, Error> {
            let col = cols.iter().find(|c| c.name.l == name).ok_or_else(|| {
                tidb_base::errors::new(format!("mysql.bind_info missing column `{name}`"))
            })?;
            if col.state != StatePublic {
                return Err(tidb_base::errors::new(format!(
                    "mysql.bind_info column `{name}` is not public: {:?}",
                    col.state
                )));
            }
            Ok((**col).clone())
        };

        let original_sql = find_pub_col("original_sql")?;
        let bind_sql = find_pub_col("bind_sql")?;
        let default_db = find_pub_col("default_db")?;
        let status = find_pub_col("status")?;
        let create_time = find_pub_col("create_time")?;
        let update_time = find_pub_col("update_time")?;
        let charset = find_pub_col("charset")?;
        let collation = find_pub_col("collation")?;
        let source = find_pub_col("source")?;
        let sql_digest = find_pub_col("sql_digest")?;
        let plan_digest = find_pub_col("plan_digest")?;

        let indices = tbl.indices.as_deref().unwrap_or(&[]);
        let find_sec_idx = |name: &str, expected_cols: &[&str]| -> Result<IndexInfo, Error> {
            let idx = indices.iter().find(|i| i.name.l == name).ok_or_else(|| {
                tidb_base::errors::new(format!("mysql.bind_info missing index `{name}`"))
            })?;
            if idx.state != StatePublic
                || idx.unique
                || idx.primary
                || idx.global
                || idx.global_index_version != 0
            {
                return Err(tidb_base::errors::new(format!(
                    "mysql.bind_info index `{name}` must be a local non-unique public secondary index"
                )));
            }
            let icols = idx.columns.as_deref().unwrap_or(&[]);
            if icols.len() != expected_cols.len() {
                return Err(tidb_base::errors::new(format!(
                    "mysql.bind_info index `{name}` expected {} columns, found {}",
                    expected_cols.len(),
                    icols.len()
                )));
            }
            for (ic, expected_name) in icols.iter().zip(expected_cols.iter()) {
                if ic.length != -1 && ic.length <= 0 {
                    return Err(tidb_base::errors::new(format!(
                        "mysql.bind_info index `{name}` has unsupported prefix length {}",
                        ic.length
                    )));
                }
                let offset = usize::try_from(ic.offset).map_err(|_| {
                    tidb_base::errors::new(format!(
                        "mysql.bind_info index `{name}` has negative column offset {}",
                        ic.offset
                    ))
                })?;
                let Some(tcol) = cols.get(offset) else {
                    return Err(tidb_base::errors::new(format!(
                        "mysql.bind_info index `{name}` column offset {offset} out of range"
                    )));
                };
                if tcol.name.l != *expected_name {
                    return Err(tidb_base::errors::new(format!(
                        "mysql.bind_info index `{name}` expected column `{expected_name}`, found `{}`",
                        tcol.name.l
                    )));
                }
            }
            Ok((**idx).clone())
        };

        let sql_index = find_sec_idx("sql_index", &["original_sql", "default_db"])?;
        let time_index = find_sec_idx("time_index", &["update_time"])?;

        // Fail closed if any additional public/non-public secondary index exists that we would not
        // maintain atomically.
        if indices.len() != 2 {
            return Err(tidb_base::errors::new(format!(
                "mysql.bind_info has {} unexpected indices (expected exactly sql_index and time_index)",
                indices.len()
            )));
        }

        Ok(Self {
            db_id,
            tbl,
            original_sql,
            bind_sql,
            default_db,
            status,
            create_time,
            update_time,
            charset,
            collation,
            source,
            sql_digest,
            plan_digest,
            sql_index,
            time_index,
        })
    }

    // glue: ordered 11 column IDs matching `row_datums`
    fn col_ids(&self) -> [i64; 11] {
        [
            self.original_sql.id,
            self.bind_sql.id,
            self.default_db.id,
            self.status.id,
            self.create_time.id,
            self.update_time.id,
            self.charset.id,
            self.collation.id,
            self.source.id,
            self.sql_digest.id,
            self.plan_digest.id,
        ]
    }

    // glue: encode 11 Datum values in UTC matching Go sysSessionPool
    fn row_datums(&self, row: &BindInfoRow) -> [Datum; 11] {
        [
            new_collation_string_datum(
                row.original_sql.as_bytes().to_vec(),
                self.original_sql.field_type.get_collate().to_owned(),
            ),
            new_collation_string_datum(
                row.bind_sql.as_bytes().to_vec(),
                self.bind_sql.field_type.get_collate().to_owned(),
            ),
            new_collation_string_datum(
                row.default_db.as_bytes().to_vec(),
                self.default_db.field_type.get_collate().to_owned(),
            ),
            new_collation_string_datum(
                row.status.as_bytes().to_vec(),
                self.status.field_type.get_collate().to_owned(),
            ),
            new_time_datum(row.create_time),
            new_time_datum(row.update_time),
            new_collation_string_datum(
                row.charset.as_bytes().to_vec(),
                self.charset.field_type.get_collate().to_owned(),
            ),
            new_collation_string_datum(
                row.collation.as_bytes().to_vec(),
                self.collation.field_type.get_collate().to_owned(),
            ),
            new_collation_string_datum(
                row.source.as_bytes().to_vec(),
                self.source.field_type.get_collate().to_owned(),
            ),
            new_collation_string_datum(
                row.sql_digest.as_bytes().to_vec(),
                self.sql_digest.field_type.get_collate().to_owned(),
            ),
            new_collation_string_datum(
                row.plan_digest.as_bytes().to_vec(),
                self.plan_digest.field_type.get_collate().to_owned(),
            ),
        ]
    }
}

/// Encodes one `mysql.bind_info` record `(key, value)` in Go `sysSessionPool` format (RowCodec v1,
/// UTC `TIMESTAMP(3)`).
// glue: byte-exact mysql.bind_info record key/value encoder
pub fn encode_bind_info_record(
    schema: &BindInfoWriteSchema,
    row: &BindInfoRow,
    row_id: i64,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    let handle = Handle::Int(IntHandle(row_id));
    let key = tc::encode_row_key_with_handle(schema.tbl.id, &handle).0;
    let col_ids = schema.col_ids();
    let datums = schema.row_datums(row);
    // Pass `e = None` -> `encode_old_row` (row format 1, matching Go `sysSessionPool` where
    // `CommonGlobalLoaded = true` leaves `RowEncoder.Enable == false`, see `systable/replace.rs:29-33`).
    let val = tc::encode_row(Some(&utc()), &datums, &col_ids, None, None)?;
    Ok((key, val))
}

/// Encodes the non-unique `sql_index(original_sql(N1), default_db(N2))` KV pair for `row`,
/// dynamically truncating prefix lengths from `schema.sql_index.columns[i].length` (handles both
/// `(700, 68)` and upgraded `(1024, 1024)`), with v0 non-unique int-handle value `b"0"` (`0x30`).
// glue: byte-exact sql_index KV encoder
pub fn encode_sql_index_kv(
    schema: &BindInfoWriteSchema,
    row: &BindInfoRow,
    row_id: i64,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    let loc = utc();
    let handle = Handle::Int(IntHandle(row_id));
    let mut indexed = [
        new_collation_string_datum(
            row.original_sql.as_bytes().to_vec(),
            schema.original_sql.field_type.get_collate().to_owned(),
        ),
        new_collation_string_datum(
            row.default_db.as_bytes().to_vec(),
            schema.default_db.field_type.get_collate().to_owned(),
        ),
    ];
    let (key, distinct) = tc::gen_index_key(
        &loc,
        &schema.tbl,
        &schema.sql_index,
        schema.tbl.id,
        &mut indexed,
        Some(&handle),
        None,
    )?;
    let val = tc::gen_index_value_portal(
        Some(&loc),
        &schema.tbl,
        &schema.sql_index,
        false,
        distinct,
        false,
        &indexed,
        &handle,
        0,
        &[],
        None,
    )?;
    Ok((key, val))
}

/// Encodes the non-unique `time_index(update_time)` KV pair for `row` in UTC, with v0 value `b"0"`.
// glue: byte-exact time_index KV encoder
pub fn encode_time_index_kv(
    schema: &BindInfoWriteSchema,
    row: &BindInfoRow,
    row_id: i64,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    let loc = utc();
    let handle = Handle::Int(IntHandle(row_id));
    let mut indexed = [new_time_datum(row.update_time)];
    let (key, distinct) = tc::gen_index_key(
        &loc,
        &schema.tbl,
        &schema.time_index,
        schema.tbl.id,
        &mut indexed,
        Some(&handle),
        None,
    )?;
    let val = tc::gen_index_value_portal(
        Some(&loc),
        &schema.tbl,
        &schema.time_index,
        false,
        distinct,
        false,
        &indexed,
        &handle,
        0,
        &[],
        None,
    )?;
    Ok((key, val))
}

/// Computes the half-open `[start, end)` `sql_index` scan range matching column-0 `original_sql`
/// (truncated dynamically to `schema.sql_index.columns[0].length`).
// glue: sql_index prefix range builder
pub fn sql_index_prefix_range(
    schema: &BindInfoWriteSchema,
    original_sql: &str,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    let loc = utc();
    let mut indexed = [new_collation_string_datum(
        original_sql.as_bytes().to_vec(),
        schema.original_sql.field_type.get_collate().to_owned(),
    )];
    let (start, _) = tc::gen_index_key(
        &loc,
        &schema.tbl,
        &schema.sql_index,
        schema.tbl.id,
        &mut indexed,
        None,
        None,
    )?;
    let end = Key(start.clone()).prefix_next().0;
    Ok((start, end))
}

/// Computes the half-open `[start, end)` `time_index` scan range covering all entries with
/// `update_time < cutoff_utc`.
// glue: time_index range builder for GCGlobalBinding
pub fn time_index_lt_range(
    schema: &BindInfoWriteSchema,
    cutoff_utc: Time,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    let loc = utc();
    let start = tc::encode_index_seek_key(schema.tbl.id, schema.time_index.id, &[]).0;
    let mut indexed = [new_time_datum(cutoff_utc)];
    let (end, _) = tc::gen_index_key(
        &loc,
        &schema.tbl,
        &schema.time_index,
        schema.tbl.id,
        &mut indexed,
        None,
        None,
    )?;
    Ok((start, end))
}

/// Returns the current wall-clock UTC `TIMESTAMP(3)` matching Go `types.NewTime(types.FromGoTime(time.Now()), mysql.TypeTimestamp, 3)`.
// glue: UTC TIMESTAMP(3) helper
pub fn utc_now_timestamp3() -> Time {
    utc_timestamp3_from_system_time(SystemTime::now())
}

/// Converts a [`SystemTime`] to UTC `TIMESTAMP(3)` with sub-millisecond microseconds zeroed.
///
/// Go formats `types.NewTime(types.FromGoTime(now), mysql.TypeTimestamp, 3).String()` before SQL
/// execution (`pkg/bindinfo/global_handle.go:301-331`), which truncates `.%06d` to 3 fractional
/// digits (`microsecond % 1000 == 0`). Zeroing sub-ms microseconds after `from_go_time` preserves
/// Go's `+500ns` carry and guarantees byte-exact RowCodec v1 and `time_index` parity with Go v8.5.8.
// glue: SystemTime -> UTC TIMESTAMP(3) matching Go Time.String(fsp=3) truncation
pub fn utc_timestamp3_from_system_time(st: SystemTime) -> Time {
    let gt = from_system_time(st).in_loc(&utc());
    let core = from_go_time(&gt);
    let ms_core = from_date(
        core.year() as isize,
        core.month() as isize,
        core.day() as isize,
        core.hour() as isize,
        core.minute() as isize,
        core.second() as isize,
        ((core.microsecond() / 1000) * 1000) as isize,
    );
    new_time(ms_core, TypeTimestamp, 3)
}

/// Temporary in-memory queue of invalid global bindings waiting to be soft-deleted from
/// `mysql.bind_info` (`pkg/bindinfo/global_handle.go:466-497`).
#[derive(Debug, Default)]
pub struct InvalidBindingCache {
    m: Mutex<HashMap<String, Arc<SqlBindingEntry>>>,
}

/// Creates a new [`InvalidBindingCache`] (Go `pkg/bindinfo/global_handle.go:471`).
// go: pkg/bindinfo/global_handle.go newInvalidBindingCache L1
pub fn new_invalid_binding_cache() -> InvalidBindingCache {
    InvalidBindingCache::default()
}

impl InvalidBindingCache {
    /// Adds an invalid global binding keyed by `sql_digest` (`pkg/bindinfo/global_handle.go:477`).
    // go: pkg/bindinfo/global_handle.go invalidBindingCache.add L1
    pub fn add(&self, binding: Arc<SqlBindingEntry>) {
        self.m.lock().insert(binding.sql_digest.clone(), binding);
    }

    /// Returns all currently queued invalid global bindings (`pkg/bindinfo/global_handle.go:483`).
    // go: pkg/bindinfo/global_handle.go invalidBindingCache.getAll L1
    pub fn get_all(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.m.lock().values().map(Arc::clone).collect()
    }

    /// Clears the invalid binding queue (`pkg/bindinfo/global_handle.go:493`).
    // go: pkg/bindinfo/global_handle.go invalidBindingCache.reset L1
    pub fn reset(&self) {
        self.m.lock().clear();
    }

    /// Atomically drains and returns all queued invalid global bindings without losing concurrent
    /// additions between `get_all` and `reset`.
    // glue: atomic drain of InvalidBindingCache for DropInvalidGlobalBinding
    pub fn take_all(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.m.lock().drain().map(|(_, v)| v).collect()
    }

    /// Returns `true` if no invalid bindings are queued.
    // glue: fast emptiness check for background loop
    pub fn is_empty(&self) -> bool {
        self.m.lock().is_empty()
    }
}

/// Resolves `(mysql_db_id, bind_info_table_id, fallback_table_info)` from `info_cache`.
// glue: resolve mysql.bind_info IDs from InfoCache
async fn resolve_bind_info_ids(
    info_cache: &InfoCache,
) -> Result<(i64, i64, Arc<TableInfo>), Error> {
    let is = info_cache
        .get_latest()
        .ok_or_else(|| tidb_base::errors::new("InfoSchema is not loaded yet"))?;
    let db_info = is
        .schema_by_name(&CIStr::new("mysql"))
        .ok_or_else(|| tidb_base::errors::new("database `mysql` not found in InfoSchema"))?;
    let tbl_ref = is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("bind_info"),
        )
        .await?;
    let tbl = Arc::clone(tbl_ref.meta());
    Ok((db_info.id, tbl.id, tbl))
}

/// Resolves `mysql` database ID and validated [`BindInfoWriteSchema`] from `info_cache`.
// glue: resolve dynamic mysql.bind_info write schema from InfoCache
pub async fn resolve_bind_info_write_schema(
    info_cache: &InfoCache,
) -> Result<BindInfoWriteSchema, Error> {
    let (db_id, _, tbl) = resolve_bind_info_ids(info_cache).await?;
    BindInfoWriteSchema::resolve(db_id, tbl)
}

// glue: decode one record KV into (row_id, BindInfoRow) in UTC
fn decode_record_row_utc(
    _schema: &BindInfoWriteSchema,
    cols: &BindInfoCols<'_>,
    col_types: &HashMap<i64, &tidb_parser::types::FieldType>,
    handle_cols: &[i64],
    key: &[u8],
    val: &[u8],
) -> Result<(i64, BindInfoRow), Error> {
    let (_, handle) = tc::decode_record_key(key)?;
    let Handle::Int(IntHandle(row_id)) = handle else {
        return Err(tidb_base::errors::new(
            "mysql.bind_info record key has non-int handle",
        ));
    };
    let datums = decode_record_datums(key, val, col_types, handle_cols, &utc())?;
    let row = cols.decode(&datums)?;
    Ok((row_id, row))
}

/// Acquires pessimistic TiKV row locks on all builtin lock row(s)
/// (`original_sql = 'builtin_pseudo_sql_for_bind_lock'`) in `mysql.bind_info`, mirroring Go
/// `lockBindInfoTable` (`pkg/bindinfo/global_handle.go:459-463`).
///
/// Deliberate fail-closed difference vs Go (`spec.md` §1.4.2 #2(a), §6.1 #5): if zero builtin
/// lock rows exist (corrupted table), returns a fatal error rather than proceeding unlocked.
// go: pkg/bindinfo/global_handle.go lockBindInfoTable L2 (direct KV pessimistic lock_keys; fails closed if builtin lock row is absent)
pub async fn lock_bind_info_table(
    txn: &mut dyn BindInfoWriteTxn,
    schema: &BindInfoWriteSchema,
) -> Result<(), BindInfoTxnError> {
    let cols = BindInfoCols::resolve(&schema.tbl).map_err(BindInfoTxnError::Fatal)?;
    let col_types = cols.col_types();
    let handle_cols = handle_col_ids(&schema.tbl);
    let (idx_start, idx_end) = sql_index_prefix_range(schema, BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK)
        .map_err(BindInfoTxnError::Fatal)?;
    let idx_pairs = txn.current_read_scan(idx_start, idx_end).await?;

    let mut lock_keys: Vec<Vec<u8>> = Vec::new();
    let mut seen_handles: HashSet<i64> = HashSet::new();
    for (ik, iv) in idx_pairs {
        let Some(Handle::Int(IntHandle(row_id))) =
            tc::decode_index_handle(&ik, &iv, 2).map_err(BindInfoTxnError::Fatal)?
        else {
            continue;
        };
        if !seen_handles.insert(row_id) {
            continue;
        }
        let rec_key =
            tc::encode_row_key_with_handle(schema.tbl.id, &Handle::Int(IntHandle(row_id))).0;
        if let Some(rec_val) = txn.current_read_get(rec_key.clone()).await? {
            let (_, row) =
                decode_record_row_utc(schema, &cols, &col_types, &handle_cols, &rec_key, &rec_val)
                    .map_err(BindInfoTxnError::Fatal)?;
            if row.original_sql == BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK {
                lock_keys.push(rec_key);
            }
        }
    }

    // Fallback: if `sql_index` yielded nothing (e.g. unit test seeded record key only without
    // index), scan record range to locate the builtin lock row(s).
    if lock_keys.is_empty() {
        let rec_start = tc::gen_table_record_prefix(schema.tbl.id);
        let rec_end = rec_start.prefix_next();
        let rec_pairs = txn.current_read_scan(rec_start.0, rec_end.0).await?;
        for (rk, rv) in rec_pairs {
            if !tc::is_record_key(&rk) {
                continue;
            }
            let (_, row) = decode_record_row_utc(schema, &cols, &col_types, &handle_cols, &rk, &rv)
                .map_err(BindInfoTxnError::Fatal)?;
            if row.original_sql == BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK {
                lock_keys.push(rk);
            }
        }
    }

    if lock_keys.is_empty() {
        return Err(BindInfoTxnError::Fatal(tidb_base::errors::new(format!(
            "builtin lock row '{BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK}' not found in mysql.bind_info"
        ))));
    }

    lock_keys.sort();
    lock_keys.dedup();
    txn.lock_keys(lock_keys).await?;
    // Step 2(b): obtain a fresh linearizable PD TSO `ts_r` AFTER acquiring the lock so all
    // subsequent current-read scans strictly observe every committed write from prior lock holders.
    txn.refresh_current_read_ts().await?;
    Ok(())
}

// glue: execute a pessimistic mysql.bind_info write closure with lock + schema check + retry + rollback
async fn run_pessimistic_bind_txn<T, F, Fut>(
    store: &Arc<dyn BindInfoStore>,
    info_cache: &InfoCache,
    mut body: F,
) -> Result<T, Error>
where
    F: FnMut(Arc<BindInfoWriteSchema>, Box<dyn BindInfoWriteTxn>) -> Fut,
    Fut: std::future::Future<
            Output = Result<
                (T, Box<dyn BindInfoWriteTxn>),
                (BindInfoTxnError, Option<Box<dyn BindInfoWriteTxn>>),
            >,
        >,
{
    let mut last_err: Option<Error> = None;
    for attempt in 0..MAX_BIND_TXN_RETRIES {
        // Resolve the authoritative TableInfo JSON from TiKV meta and unmarshal `schema` directly
        // from those exact bytes (matching `systable_io.rs:110-119`), eliminating any TOCTOU window
        // between a cached InfoSchema and `expected_json`.
        let (db_id, tbl_id, fallback_tbl) = resolve_bind_info_ids(info_cache).await?;
        let expected_json = store.load_table_info_raw(db_id, tbl_id).await?;
        let tbl_for_txn = match &expected_json {
            Some(raw) => {
                let mut t = TableInfo::default();
                t.unmarshal_json(raw)?;
                Arc::new(t)
            }
            None => fallback_tbl,
        };
        let schema = Arc::new(BindInfoWriteSchema::resolve(db_id, tbl_for_txn)?);
        let mut txn = match store.begin_pessimistic().await {
            Ok(t) => t,
            Err(BindInfoTxnError::Retryable(e)) => {
                last_err = Some(e);
                continue;
            }
            Err(other) => return Err(other.into_error()),
        };

        if let Err(err) = lock_bind_info_table(txn.as_mut(), &schema).await {
            txn.rollback().await;
            match err {
                BindInfoTxnError::Retryable(e) => {
                    last_err = Some(e);
                    continue;
                }
                other => return Err(other.into_error()),
            }
        }

        let (result, mut txn) = match body(Arc::clone(&schema), txn).await {
            Ok(pair) => pair,
            Err((err, txn_opt)) => {
                if let Some(t) = txn_opt {
                    t.rollback().await;
                }
                match err {
                    BindInfoTxnError::Retryable(e) => {
                        last_err = Some(e);
                        continue;
                    }
                    other => return Err(other.into_error()),
                }
            }
        };

        if let Some(expected) = expected_json.as_deref()
            && let Err(err) = txn
                .verify_table_info_unchanged(schema.db_id, schema.tbl.id, expected)
                .await
        {
            txn.rollback().await;
            match err {
                BindInfoTxnError::Retryable(e) => {
                    last_err = Some(e);
                    continue;
                }
                other => return Err(other.into_error()),
            }
        }

        match txn.commit().await {
            Ok(()) => return Ok(result),
            Err(BindInfoTxnError::Retryable(e)) => {
                tidb_base::log_warn!(
                    "mysql.bind_info pessimistic txn retryable commit error",
                    "attempt" => attempt,
                    "error" => &e,
                );
                last_err = Some(e);
                continue;
            }
            Err(other) => return Err(other.into_error()),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        tidb_base::errors::new("mysql.bind_info write transaction exceeded max retries")
    }))
}

/// Inserts global SQL bindings into `mysql.bind_info` under `LockBindInfoSQL`, soft-deleting any
/// existing rows with the same `original_sql` and `update_time < now` (matching Go
/// `globalBindingHandle.CreateGlobalBinding`, `pkg/bindinfo/global_handle.go:277-350`).
///
/// Caller is responsible for running `prepareHints` before calling and reloading the local cache
/// afterward (see `Domain::create_global_binding`).
// go: pkg/bindinfo/global_handle.go globalBindingHandle.CreateGlobalBinding L2 (direct KV pessimistic write replacing Go internal SQL; prepareHints runs in S5 caller)
pub async fn create_global_binding_in_storage(
    store: &Arc<dyn BindInfoStore>,
    info_cache: &InfoCache,
    bindings: &[GlobalBindingSpec],
    clock: &(dyn Fn() -> SystemTime + Send + Sync),
) -> Result<(), Error> {
    if bindings.is_empty() {
        return Ok(());
    }
    let store_ref = Arc::clone(store);
    run_pessimistic_bind_txn(store, info_cache, |schema, mut txn| {
        let store_ref = Arc::clone(&store_ref);
        async move {
            let cols = match BindInfoCols::resolve(&schema.tbl) {
                Ok(c) => c,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            let col_types = cols.col_types();
            let handle_cols = handle_col_ids(&schema.tbl);
            // Overlay of rows modified or inserted earlier within this same transaction so
            // multi-binding batches observe intra-txn writes in exact SQL order.
            let mut in_txn_rows: BTreeMap<i64, BindInfoRow> = BTreeMap::new();
            let mut locked_handles: HashSet<i64> = HashSet::new();

            for spec in bindings {
                let now = utc_timestamp3_from_system_time(clock());
                let (idx_start, idx_end) = match sql_index_prefix_range(&schema, &spec.original_sql)
                {
                    Ok(r) => r,
                    Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                };
                let idx_pairs = match txn.current_read_scan(idx_start, idx_end).await {
                    Ok(p) => p,
                    Err(e) => return Err((e, Some(txn))),
                };

                // Collect candidate rows matching `original_sql` from both storage (`ts_r`) and
                // intra-txn overlay.
                let mut candidates: BTreeMap<i64, BindInfoRow> = BTreeMap::new();
                for (ik, iv) in idx_pairs {
                    let handle = match tc::decode_index_handle(&ik, &iv, 2) {
                        Ok(Some(Handle::Int(IntHandle(id)))) => id,
                        Ok(_) => continue,
                        Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                    };
                    if let Some(overlay_row) = in_txn_rows.get(&handle) {
                        if overlay_row.original_sql == spec.original_sql {
                            candidates.insert(handle, overlay_row.clone());
                        }
                        continue;
                    }
                    let rec_key = tc::encode_row_key_with_handle(
                        schema.tbl.id,
                        &Handle::Int(IntHandle(handle)),
                    )
                    .0;
                    let rec_val = match txn.current_read_get(rec_key.clone()).await {
                        Ok(Some(v)) => v,
                        Ok(None) => continue,
                        Err(e) => return Err((e, Some(txn))),
                    };
                    let (_, row) = match decode_record_row_utc(
                        &schema,
                        &cols,
                        &col_types,
                        &handle_cols,
                        &rec_key,
                        &rec_val,
                    ) {
                        Ok(r) => r,
                        Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                    };
                    if row.original_sql == spec.original_sql {
                        candidates.insert(handle, row);
                    }
                }
                for (&handle, overlay_row) in &in_txn_rows {
                    if overlay_row.original_sql == spec.original_sql {
                        candidates.insert(handle, overlay_row.clone());
                    }
                }

                // Match Go `UPDATE mysql.bind_info SET status = 'deleted', update_time = now
                // WHERE original_sql = %? AND update_time < now`.
                let to_update: Vec<(i64, BindInfoRow)> = candidates
                    .into_iter()
                    .filter(|(_, row)| compare_time(&row.update_time, &now) == CmpOrdering::Less)
                    .collect();

                let keys_to_lock: Vec<Vec<u8>> = to_update
                    .iter()
                    .filter(|(id, _)| !locked_handles.contains(id))
                    .map(|(id, _)| {
                        tc::encode_row_key_with_handle(schema.tbl.id, &Handle::Int(IntHandle(*id)))
                            .0
                    })
                    .collect();
                if !keys_to_lock.is_empty() {
                    if let Err(e) = txn.lock_keys(keys_to_lock).await {
                        return Err((e, Some(txn)));
                    }
                    for (id, _) in &to_update {
                        locked_handles.insert(*id);
                    }
                }

                for (row_id, mut row) in to_update {
                    let (old_time_key, _) = match encode_time_index_kv(&schema, &row, row_id) {
                        Ok(kv) => kv,
                        Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                    };
                    row.status = BINDING_STATUS_DELETED.to_owned();
                    row.update_time = now;
                    let (rec_key, rec_val) = match encode_bind_info_record(&schema, &row, row_id) {
                        Ok(kv) => kv,
                        Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                    };
                    let (new_time_key, new_time_val) =
                        match encode_time_index_kv(&schema, &row, row_id) {
                            Ok(kv) => kv,
                            Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                        };
                    if let Err(e) = txn.put(rec_key, rec_val).await {
                        return Err((e, Some(txn)));
                    }
                    if old_time_key != new_time_key
                        && let Err(e) = txn.delete(old_time_key).await
                    {
                        return Err((e, Some(txn)));
                    }
                    if let Err(e) = txn.put(new_time_key, new_time_val).await {
                        return Err((e, Some(txn)));
                    }
                    in_txn_rows.insert(row_id, row);
                }

                // Allocate new `_tidb_rowid` via shared `RowIdAllocator` counter and insert row +
                // `sql_index` + `time_index`.
                let (_, new_row_id) = match store_ref
                    .alloc_row_ids(
                        schema.db_id,
                        schema.tbl.id,
                        1,
                        schema.tbl.auto_id_cache,
                        schema.tbl.version,
                    )
                    .await
                {
                    Ok(pair) => pair,
                    Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                };

                let new_row = BindInfoRow {
                    original_sql: spec.original_sql.clone(),
                    bind_sql: spec.bind_sql.clone(),
                    default_db: spec.default_db.to_lowercase(),
                    status: if spec.status.is_empty() {
                        BINDING_STATUS_ENABLED.to_owned()
                    } else {
                        spec.status.clone()
                    },
                    create_time: now,
                    update_time: now,
                    charset: spec.charset.clone(),
                    collation: spec.collation.clone(),
                    source: if spec.source.is_empty() {
                        "manual".to_owned()
                    } else {
                        spec.source.clone()
                    },
                    sql_digest: if spec.sql_digest.is_empty() {
                        digest_normalized(&spec.original_sql).string().to_owned()
                    } else {
                        spec.sql_digest.clone()
                    },
                    plan_digest: spec.plan_digest.clone(),
                };
                let (rec_key, rec_val) =
                    match encode_bind_info_record(&schema, &new_row, new_row_id) {
                        Ok(kv) => kv,
                        Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                    };
                let (sql_idx_key, sql_idx_val) =
                    match encode_sql_index_kv(&schema, &new_row, new_row_id) {
                        Ok(kv) => kv,
                        Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                    };
                let (time_idx_key, time_idx_val) =
                    match encode_time_index_kv(&schema, &new_row, new_row_id) {
                        Ok(kv) => kv,
                        Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                    };

                if let Err(e) = txn.insert(rec_key, rec_val).await {
                    return Err((e, Some(txn)));
                }
                if let Err(e) = txn.insert(sql_idx_key, sql_idx_val).await {
                    return Err((e, Some(txn)));
                }
                if let Err(e) = txn.insert(time_idx_key, time_idx_val).await {
                    return Err((e, Some(txn)));
                }
                locked_handles.insert(new_row_id);
                in_txn_rows.insert(new_row_id, new_row);
            }

            Ok(((), txn))
        }
    })
    .await
}

/// Soft-deletes all non-deleted rows matching `sql_digests` (`status = 'deleted', update_time = now`)
/// under `LockBindInfoSQL`, returning the total number of affected rows (Go
/// `globalBindingHandle.dropGlobalBinding`, `pkg/bindinfo/global_handle.go:353-382`).
// go: pkg/bindinfo/global_handle.go globalBindingHandle.dropGlobalBinding L1
pub async fn drop_global_binding_in_storage(
    store: &Arc<dyn BindInfoStore>,
    info_cache: &InfoCache,
    sql_digests: &[String],
    clock: &(dyn Fn() -> SystemTime + Send + Sync),
) -> Result<u64, Error> {
    if sql_digests.is_empty() {
        return Ok(0);
    }
    run_pessimistic_bind_txn(store, info_cache, |schema, mut txn| async move {
        let cols = match BindInfoCols::resolve(&schema.tbl) {
            Ok(c) => c,
            Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
        };
        let col_types = cols.col_types();
        let handle_cols = handle_col_ids(&schema.tbl);

        // `sql_digest` has no secondary index: scan all record rows once at post-lock `ts_r`.
        let rec_start = tc::gen_table_record_prefix(schema.tbl.id);
        let rec_end = rec_start.prefix_next();
        let rec_pairs = match txn.current_read_scan(rec_start.0, rec_end.0).await {
            Ok(p) => p,
            Err(e) => return Err((e, Some(txn))),
        };
        let mut all_rows: BTreeMap<i64, BindInfoRow> = BTreeMap::new();
        for (rk, rv) in rec_pairs {
            if !tc::is_record_key(&rk) {
                continue;
            }
            let (id, row) =
                match decode_record_row_utc(&schema, &cols, &col_types, &handle_cols, &rk, &rv) {
                    Ok(r) => r,
                    Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                };
            all_rows.insert(id, row);
        }

        let mut deleted_rows: u64 = 0;
        let mut locked_handles: HashSet<i64> = HashSet::new();
        for sql_digest in sql_digests {
            let now = utc_timestamp3_from_system_time(clock());
            let matched_ids: Vec<i64> = all_rows
                .iter()
                .filter(|(_, row)| {
                    row.original_sql != BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK
                        && row.sql_digest == *sql_digest
                        && row.status != BINDING_STATUS_DELETED
                        && compare_time(&row.update_time, &now) == CmpOrdering::Less
                })
                .map(|(id, _)| *id)
                .collect();

            let keys_to_lock: Vec<Vec<u8>> = matched_ids
                .iter()
                .filter(|id| !locked_handles.contains(id))
                .map(|id| {
                    tc::encode_row_key_with_handle(schema.tbl.id, &Handle::Int(IntHandle(*id))).0
                })
                .collect();
            if !keys_to_lock.is_empty() {
                if let Err(e) = txn.lock_keys(keys_to_lock).await {
                    return Err((e, Some(txn)));
                }
                for id in &matched_ids {
                    locked_handles.insert(*id);
                }
            }

            for row_id in matched_ids {
                let row = all_rows.get_mut(&row_id).expect("checked id");
                let (old_time_key, _) = match encode_time_index_kv(&schema, row, row_id) {
                    Ok(kv) => kv,
                    Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                };
                row.status = BINDING_STATUS_DELETED.to_owned();
                row.update_time = now;
                let (rec_key, rec_val) = match encode_bind_info_record(&schema, row, row_id) {
                    Ok(kv) => kv,
                    Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                };
                let (new_time_key, new_time_val) = match encode_time_index_kv(&schema, row, row_id)
                {
                    Ok(kv) => kv,
                    Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                };
                if let Err(e) = txn.put(rec_key, rec_val).await {
                    return Err((e, Some(txn)));
                }
                if old_time_key != new_time_key
                    && let Err(e) = txn.delete(old_time_key).await
                {
                    return Err((e, Some(txn)));
                }
                if let Err(e) = txn.put(new_time_key, new_time_val).await {
                    return Err((e, Some(txn)));
                }
                deleted_rows += 1;
            }
        }

        Ok((deleted_rows, txn))
    })
    .await
}

/// Updates `status` and `update_time` (plus `time_index`) for matching `sql_digest` rows under
/// `LockBindInfoSQL` (Go `globalBindingHandle.SetGlobalBindingStatus`,
/// `pkg/bindinfo/global_handle.go:398-434`).
///
/// Preserves Go v8.5.8 `go-bug-kept` (`spec.md` §1.4.4, §6.1 #4): named return `ok` is never set
/// to `true` in Go v8.5.8, so this always returns `Ok(false)` on success.
// go: pkg/bindinfo/global_handle.go globalBindingHandle.SetGlobalBindingStatus L1
pub async fn set_global_binding_status_in_storage(
    store: &Arc<dyn BindInfoStore>,
    info_cache: &InfoCache,
    new_status: &str,
    sql_digest: &str,
    clock: &(dyn Fn() -> SystemTime + Send + Sync),
) -> Result<bool, Error> {
    let (old_status0, old_status1) = if new_status == BINDING_STATUS_DISABLED {
        (BINDING_STATUS_USING, BINDING_STATUS_ENABLED)
    } else if new_status == BINDING_STATUS_ENABLED {
        (BINDING_STATUS_DISABLED, BINDING_STATUS_DISABLED)
    } else {
        ("", "")
    };

    run_pessimistic_bind_txn(store, info_cache, |schema, mut txn| async move {
        let cols = match BindInfoCols::resolve(&schema.tbl) {
            Ok(c) => c,
            Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
        };
        let col_types = cols.col_types();
        let handle_cols = handle_col_ids(&schema.tbl);
        let now = utc_timestamp3_from_system_time(clock());

        let rec_start = tc::gen_table_record_prefix(schema.tbl.id);
        let rec_end = rec_start.prefix_next();
        let rec_pairs = match txn.current_read_scan(rec_start.0, rec_end.0).await {
            Ok(p) => p,
            Err(e) => return Err((e, Some(txn))),
        };

        let mut matched: Vec<(i64, BindInfoRow)> = Vec::new();
        for (rk, rv) in rec_pairs {
            if !tc::is_record_key(&rk) {
                continue;
            }
            let (id, row) =
                match decode_record_row_utc(&schema, &cols, &col_types, &handle_cols, &rk, &rv) {
                    Ok(r) => r,
                    Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
                };
            if row.original_sql != BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK
                && row.sql_digest == sql_digest
                && compare_time(&row.update_time, &now) == CmpOrdering::Less
                && (row.status == old_status0 || row.status == old_status1)
            {
                matched.push((id, row));
            }
        }

        if !matched.is_empty() {
            let lock_keys: Vec<Vec<u8>> = matched
                .iter()
                .map(|(id, _)| {
                    tc::encode_row_key_with_handle(schema.tbl.id, &Handle::Int(IntHandle(*id))).0
                })
                .collect();
            if let Err(e) = txn.lock_keys(lock_keys).await {
                return Err((e, Some(txn)));
            }
        }

        for (row_id, mut row) in matched {
            let (old_time_key, _) = match encode_time_index_kv(&schema, &row, row_id) {
                Ok(kv) => kv,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            row.status = new_status.to_owned();
            row.update_time = now;
            let (rec_key, rec_val) = match encode_bind_info_record(&schema, &row, row_id) {
                Ok(kv) => kv,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            let (new_time_key, new_time_val) = match encode_time_index_kv(&schema, &row, row_id) {
                Ok(kv) => kv,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            if let Err(e) = txn.put(rec_key, rec_val).await {
                return Err((e, Some(txn)));
            }
            if old_time_key != new_time_key
                && let Err(e) = txn.delete(old_time_key).await
            {
                return Err((e, Some(txn)));
            }
            if let Err(e) = txn.put(new_time_key, new_time_val).await {
                return Err((e, Some(txn)));
            }
        }

        // Go v8.5.8 `global_handle.go:398-434` never assigns `ok = true` (go-bug-kept, spec §1.4.4).
        Ok((false, txn))
    })
    .await
}

/// Physically deletes soft-deleted tombstone rows (`status = 'deleted' AND update_time < now - 10 * lease`)
/// along with their `sql_index` and `time_index` entries under `LockBindInfoSQL` (Go
/// `globalBindingHandle.GCGlobalBinding`, `pkg/bindinfo/global_handle.go:437-451`).
///
/// Must ONLY be invoked when `Domain::is_bindinfo_owner()` is `true` (see `N11` §4.1 & `#1373`).
// go: pkg/bindinfo/global_handle.go globalBindingHandle.GCGlobalBinding L1
pub async fn gc_global_binding_in_storage(
    store: &Arc<dyn BindInfoStore>,
    info_cache: &InfoCache,
    lease: Duration,
    clock: &(dyn Fn() -> SystemTime + Send + Sync),
) -> Result<u64, Error> {
    run_pessimistic_bind_txn(store, info_cache, |schema, mut txn| async move {
        let cutoff_sys = clock()
            .checked_sub(lease.saturating_mul(10))
            .unwrap_or(UNIX_EPOCH);
        let cutoff_utc = utc_timestamp3_from_system_time(cutoff_sys);

        let cols = match BindInfoCols::resolve(&schema.tbl) {
            Ok(c) => c,
            Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
        };
        let col_types = cols.col_types();
        let handle_cols = handle_col_ids(&schema.tbl);

        let (t_start, t_end) = match time_index_lt_range(&schema, cutoff_utc) {
            Ok(r) => r,
            Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
        };
        let idx_pairs = match txn.current_read_scan(t_start, t_end).await {
            Ok(p) => p,
            Err(e) => return Err((e, Some(txn))),
        };

        let mut seen: HashSet<i64> = HashSet::new();
        let mut to_delete: Vec<(i64, BindInfoRow)> = Vec::new();
        for (ik, iv) in idx_pairs {
            let row_id = match tc::decode_index_handle(&ik, &iv, 1) {
                Ok(Some(Handle::Int(IntHandle(id)))) => id,
                Ok(_) => continue,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            if !seen.insert(row_id) {
                continue;
            }
            let rec_key =
                tc::encode_row_key_with_handle(schema.tbl.id, &Handle::Int(IntHandle(row_id))).0;
            let rec_val = match txn.current_read_get(rec_key.clone()).await {
                Ok(Some(v)) => v,
                Ok(None) => continue,
                Err(e) => return Err((e, Some(txn))),
            };
            let (_, row) = match decode_record_row_utc(
                &schema,
                &cols,
                &col_types,
                &handle_cols,
                &rec_key,
                &rec_val,
            ) {
                Ok(r) => r,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            if row.original_sql != BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK
                && row.status == BINDING_STATUS_DELETED
                && compare_time(&row.update_time, &cutoff_utc) == CmpOrdering::Less
            {
                to_delete.push((row_id, row));
            }
        }

        if !to_delete.is_empty() {
            to_delete.sort_by_key(|(id, _)| *id);
            let lock_keys: Vec<Vec<u8>> = to_delete
                .iter()
                .map(|(id, _)| {
                    tc::encode_row_key_with_handle(schema.tbl.id, &Handle::Int(IntHandle(*id))).0
                })
                .collect();
            if let Err(e) = txn.lock_keys(lock_keys).await {
                return Err((e, Some(txn)));
            }
        }

        let mut deleted_count: u64 = 0;
        for (row_id, row) in to_delete {
            let rec_key =
                tc::encode_row_key_with_handle(schema.tbl.id, &Handle::Int(IntHandle(row_id))).0;
            let (sql_idx_key, _) = match encode_sql_index_kv(&schema, &row, row_id) {
                Ok(kv) => kv,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            let (time_idx_key, _) = match encode_time_index_kv(&schema, &row, row_id) {
                Ok(kv) => kv,
                Err(e) => return Err((BindInfoTxnError::Fatal(e), Some(txn))),
            };
            if let Err(e) = txn.delete(rec_key).await {
                return Err((e, Some(txn)));
            }
            if let Err(e) = txn.delete(sql_idx_key).await {
                return Err((e, Some(txn)));
            }
            if let Err(e) = txn.delete(time_idx_key).await {
                return Err((e, Some(txn)));
            }
            deleted_count += 1;
        }

        Ok((deleted_count, txn))
    })
    .await
}
