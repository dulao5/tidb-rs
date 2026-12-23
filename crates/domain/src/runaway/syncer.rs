//! go-file: pkg/resourcegroup/runaway/syncer.go
//!
//! Direct read-only KV incremental syncer for `mysql.tidb_runaway_watch` (`start_time`) and
//! `mysql.tidb_runaway_watch_done` (`done_time`) strictly adhering to `specs/D15.2-resource-control/spec.md §5.4.1`.
//!
//! Under D1-A, internal SQL generators (`genSelectStmt`, `genSelectByIDStmt`, `getWatchRecordByID`,
//! `readQuarantineRecords`) are `X`; `scanNewRecordsInRange` decodes KV rows directly via
//! `TableInfo` + `tidb_tablecodec`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location, utc};
use tidb_base::mysql::has_pri_key_flag;
use tidb_infoschema::InfoCache;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_kv::context::Context as KvContext;
use tidb_kv::copr::RunawayAction;
use tidb_kv::key::Key;
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{ColumnInfo, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, KindBytes, KindInt64, KindMysqlTime, KindString, KindUint64, new_time_datum,
};
use tidb_types::time::{from_go_time, new_time};
use tokio_util::sync::CancellationToken;

use super::record::{QuarantineRecord, is_zero_time, null_time};
use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

/// Interval between background watch-sync ticks (Go `watchSyncInterval`).
pub(crate) const WATCH_SYNC_INTERVAL: Duration = Duration::from_secs(1);

/// Checkpoint rewind overlap after a non-empty scan (Go `watchSyncOverlap = 3 * watchSyncInterval`).
pub(crate) const WATCH_SYNC_OVERLAP: Duration = Duration::from_secs(3);

/// Maximum rows returned per scan window (Go `watchSyncBatchLimit = maxWatchRecordChannelSize * 2`).
pub(crate) const WATCH_SYNC_BATCH_LIMIT: usize = 2048;

pub(crate) const RUNAWAY_WATCH_TABLE_NAME: &str = "tidb_runaway_watch";
pub(crate) const RUNAWAY_WATCH_DONE_TABLE_NAME: &str = "tidb_runaway_watch_done";

/// One decoded row paired with its table's pagination key-column timestamp (`start_time` for
/// `tidb_runaway_watch`, `done_time` for `tidb_runaway_watch_done`).
#[derive(Clone, Debug)]
pub(crate) struct ScannedWatchRow {
    pub record: QuarantineRecord,
    pub key_time: gotime::Time,
}

/// Optional deterministic scan override for unit tests (tests without a live TiKV store).
pub(crate) type TestScanHook = Arc<
    dyn Fn(&str, &gotime::Time, &gotime::Time) -> Result<Vec<ScannedWatchRow>, Error> + Send + Sync,
>;

/// Optional clock override for deterministic syncer unit tests.
pub(crate) type NowFn = Arc<dyn Fn() -> gotime::Time + Send + Sync>;

/// Per-table incremental scan cursor (`pkg/resourcegroup/runaway/syncer.go:systemTableReader`).
#[derive(Clone, Debug)]
pub(crate) struct SystemTableReader {
    pub table_name: &'static str,
    #[allow(dead_code)] // Go struct field parity (`systemTableReader.keyCol`)
    pub key_col: &'static str,
    pub is_done_table: bool,
    pub check_point: gotime::Time,
    pub upper_bound: gotime::Time,
    pub last_scan_key_time: gotime::Time,
}

/// Constructs a `SystemTableReader` starting at `NullTime`.
// go: newSystemTableReader L2 (direct KV tablecodec reader without SQL templates under D1-A)
pub(crate) fn new_system_table_reader(
    table_name: &'static str,
    key_col: &'static str,
    is_done_table: bool,
) -> SystemTableReader {
    SystemTableReader {
        table_name,
        key_col,
        is_done_table,
        check_point: null_time(),
        upper_bound: null_time(),
        last_scan_key_time: null_time(),
    }
}

/// Syncs `mysql.tidb_runaway_watch` and `mysql.tidb_runaway_watch_done` into [`super::Manager`].
pub(crate) struct Syncer {
    pub new_watch_reader: SystemTableReader,
    pub deletion_watch_reader: SystemTableReader,
    store: Arc<dyn Storage>,
    info_cache: Arc<InfoCache>,
    meta_read_policy: MetaReadPolicy,
    cancel: CancellationToken,
    pub last_sync_time: Option<Instant>,
    now_fn: Option<NowFn>,
    test_scan_hook: Option<TestScanHook>,
}

/// Constructs a direct-KV [`Syncer`].
// go: newSyncer L2 (uses direct KV Storage + InfoCache instead of internal SessionPool under D1-A)
pub(crate) fn new_syncer(
    store: Arc<dyn Storage>,
    info_cache: Arc<InfoCache>,
    meta_read_policy: MetaReadPolicy,
    cancel: CancellationToken,
) -> Syncer {
    Syncer {
        new_watch_reader: new_system_table_reader(RUNAWAY_WATCH_TABLE_NAME, "start_time", false),
        deletion_watch_reader: new_system_table_reader(
            RUNAWAY_WATCH_DONE_TABLE_NAME,
            "done_time",
            true,
        ),
        store,
        info_cache,
        meta_read_policy,
        cancel,
        last_sync_time: None,
        now_fn: None,
        test_scan_hook: None,
    }
}

impl Syncer {
    // glue: update MetaReadPolicy when Domain's policy changes
    pub(crate) fn set_meta_read_policy(&mut self, policy: MetaReadPolicy) {
        self.meta_read_policy = policy;
    }

    #[cfg(test)]
    pub(crate) fn set_test_hooks(
        &mut self,
        now_fn: Option<NowFn>,
        scan_hook: Option<TestScanHook>,
    ) {
        self.now_fn = now_fn;
        self.test_scan_hook = scan_hook;
    }

    // glue: current UTC timestamp (injectable in tests)
    fn now_utc(&self) -> gotime::Time {
        if let Some(f) = &self.now_fn {
            f().in_loc(&utc())
        } else {
            gotime::now().in_loc(&utc())
        }
    }

    /// Checks whether `mysql.tidb_runaway_watch` exists in the latest `InfoSchema`.
    // go: syncer.checkWatchTableExist L1
    pub(crate) async fn check_watch_table_exist(&self) -> bool {
        if self.test_scan_hook.is_some() {
            return true;
        }
        self.check_table_exist(&CIStr::new(RUNAWAY_WATCH_TABLE_NAME))
            .await
    }

    /// Checks whether `mysql.tidb_runaway_watch_done` exists in the latest `InfoSchema`.
    // go: syncer.checkWatchDoneTableExist L1
    pub(crate) async fn check_watch_done_table_exist(&self) -> bool {
        if self.test_scan_hook.is_some() {
            return true;
        }
        self.check_table_exist(&CIStr::new(RUNAWAY_WATCH_DONE_TABLE_NAME))
            .await
    }

    /// Checks whether `mysql.<table_name>` exists using the in-memory `InfoCache` (zero SQL/KV).
    // go: syncer.checkTableExist L1
    pub(crate) async fn check_table_exist(&self, table_name: &CIStr) -> bool {
        let Some(is) = self.info_cache.get_latest() else {
            return false;
        };
        is.table_exists(&CIStr::new("mysql"), table_name).await
    }

    /// Scans newly added rows from `mysql.tidb_runaway_watch` in `[CheckPoint, UpperBound)`.
    // go: syncer.getNewWatchRecords L1
    pub(crate) async fn get_new_watch_records(&mut self) -> Result<Vec<QuarantineRecord>, Error> {
        let mut reader = self.new_watch_reader.clone();
        let res = self.scan_new_records_in_range(&mut reader).await;
        self.new_watch_reader = reader;
        res
    }

    /// Scans newly completed rows from `mysql.tidb_runaway_watch_done` in `[CheckPoint, UpperBound)`.
    // go: syncer.getNewWatchDoneRecords L1
    pub(crate) async fn get_new_watch_done_records(
        &mut self,
    ) -> Result<Vec<QuarantineRecord>, Error> {
        let mut reader = self.deletion_watch_reader.clone();
        let res = self.scan_new_records_in_range(&mut reader).await;
        self.deletion_watch_reader = reader;
        res
    }

    /// Runs a half-open `[CheckPoint, UpperBound)` scan ordered by `key_col ASC` (limit 2048)
    /// and advances `reader.check_point` per Go `syncer.go:238-269`:
    /// - full batch (`>= 2048`): `last_scan_key_time` if `> check_point`, else `upper_bound - 3s`;
    /// - partial non-empty batch (`0 < len < 2048`): `upper_bound - 3s`;
    /// - empty batch: `check_point` unchanged.
    // go: syncer.scanNewRecordsInRange L2 (direct KV tablecodec scan in [CheckPoint, UpperBound) ordered by key_col ASC limit 2048 under D1-A)
    pub(crate) async fn scan_new_records_in_range(
        &self,
        reader: &mut SystemTableReader,
    ) -> Result<Vec<QuarantineRecord>, Error> {
        reader.upper_bound = self.now_utc();
        let mut rows = if let Some(hook) = &self.test_scan_hook {
            hook(reader.table_name, &reader.check_point, &reader.upper_bound)?
        } else {
            self.scan_table_kv(reader).await?
        };

        // Filter strictly to half-open `[CheckPoint, UpperBound)` and order by `(key_time ASC, id ASC)`.
        rows.retain(|r| {
            !r.key_time.before(&reader.check_point) && r.key_time.before(&reader.upper_bound)
        });
        rows.sort_by(|a, b| {
            super::record::cmp_time(&a.key_time, &b.key_time)
                .then_with(|| a.record.id.cmp(&b.record.id))
        });
        if rows.len() > WATCH_SYNC_BATCH_LIMIT {
            rows.truncate(WATCH_SYNC_BATCH_LIMIT);
        }

        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            reader.last_scan_key_time = row.key_time;
            records.push(row.record);
        }

        let overlap_ns = WATCH_SYNC_OVERLAP.as_nanos() as i64;
        if records.len() >= WATCH_SYNC_BATCH_LIMIT {
            if reader.last_scan_key_time.after(&reader.check_point) {
                reader.check_point = reader.last_scan_key_time.clone();
            } else {
                reader.check_point = reader.upper_bound.add(-overlap_ns);
            }
        } else if !records.is_empty() {
            reader.check_point = reader.upper_bound.add(-overlap_ns);
        }
        Ok(records)
    }

    // glue: direct read-only KV scan of mysql.<reader.table_name> via secondary index range
    // `[CheckPoint, UpperBound)` on `idx_start_time` / `idx_done_time` (limit 2048) with fallback
    // to full table scan if the index is absent.
    async fn scan_table_kv(
        &self,
        reader: &SystemTableReader,
    ) -> Result<Vec<ScannedWatchRow>, Error> {
        if self.cancel.is_cancelled() {
            return Ok(Vec::new());
        }
        let Some(is) = self.info_cache.get_latest() else {
            return Ok(Vec::new());
        };
        let tbl = match is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("mysql"),
                &CIStr::new(reader.table_name),
            )
            .await
        {
            Ok(t) => t,
            Err(_) => return Ok(Vec::new()),
        };
        let tbl_info = tbl.meta();
        let schema = WatchTableSchema::resolve(tbl_info, reader.is_done_table)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(tbl_info);
        let utc_loc = utc();

        let ver = self.store.current_version(GlobalTxnScope).await?;
        let snap = self.store.get_snapshot(ver);
        self.meta_read_policy.apply_snapshot_options(
            snap.as_ref(),
            MetaReadTier::FullLoad,
            tidb_kv::option::InternalTxnOthers,
        );

        // Fast path: push `[CheckPoint, UpperBound)` down to TiKV via the public secondary index
        // on `start_time` (`idx_start_time`) or `done_time` (`idx_done_time`), collecting at most
        // `WATCH_SYNC_BATCH_LIMIT` row handles and fetching only those records with `batch_get`.
        let key_col = if reader.is_done_table {
            schema.done_time.unwrap_or(schema.start_time)
        } else {
            schema.start_time
        };
        if let Some(idx) = find_public_single_col_index(tbl_info, reader.key_col) {
            let (start_key, end_key) = build_time_index_range(
                tbl_info,
                idx,
                key_col,
                &reader.check_point,
                &reader.upper_bound,
                &utc_loc,
            )?;
            let idx_cols_len = idx.columns.as_deref().map_or(1, |c| c.len());
            let mut iter = snap.iter(&start_key, &end_key).await?;
            let mut record_keys = Vec::new();
            let mut scanned = 0usize;
            while iter.valid() && record_keys.len() < WATCH_SYNC_BATCH_LIMIT {
                if self.cancel.is_cancelled() {
                    iter.close();
                    return Ok(Vec::new());
                }
                let key_bytes = &iter.key().0;
                if tc::is_index_key(key_bytes)
                    && let Some(handle) =
                        tc::decode_index_handle(key_bytes, iter.value(), idx_cols_len)?
                {
                    record_keys.push(tc::encode_row_key_with_handle(tbl_info.id, &handle));
                }
                iter.next().await?;
                scanned += 1;
                if scanned.is_multiple_of(YIELD_STRIDE) {
                    tokio::task::yield_now().await;
                }
            }
            iter.close();
            if record_keys.is_empty() || self.cancel.is_cancelled() {
                return Ok(Vec::new());
            }
            let kv_ctx = KvContext::default();
            let fetched = snap.batch_get(&kv_ctx, &record_keys, &[]).await?;
            let mut out = Vec::with_capacity(fetched.len());
            for rk in &record_keys {
                if let Some(entry) = fetched.get(&rk.0)
                    && let Some(row) = decode_quarantine_record(
                        &rk.0,
                        &entry.value,
                        &schema,
                        &col_types,
                        &handle_cols,
                        &utc_loc,
                    )?
                {
                    out.push(row);
                }
            }
            return Ok(out);
        }

        // Fallback when the table schema lacks an index on `key_col` (e.g. minimal test schema).
        let start_key = tc::gen_table_record_prefix(tbl_info.id);
        let end_key = start_key.prefix_next();
        let mut iter = snap.iter(&start_key, &end_key).await?;
        let mut out = Vec::new();
        let mut scanned = 0usize;
        while iter.valid() {
            if self.cancel.is_cancelled() {
                iter.close();
                return Ok(Vec::new());
            }
            if let Some(row) = decode_quarantine_record(
                &iter.key().0,
                iter.value(),
                &schema,
                &col_types,
                &handle_cols,
                &utc_loc,
            )? {
                out.push(row);
            }
            iter.next().await?;
            scanned += 1;
            if scanned.is_multiple_of(YIELD_STRIDE) {
                tokio::task::yield_now().await;
            }
        }
        iter.close();
        Ok(out)
    }
}

// glue: locate public single-column secondary index leading on `col_name` (idx_start_time / idx_done_time)
fn find_public_single_col_index<'a>(tbl: &'a TableInfo, col_name: &str) -> Option<&'a IndexInfo> {
    tbl.indices
        .as_deref()?
        .iter()
        .find(|idx| {
            idx.state == StatePublic
                && !idx.primary
                && !idx.unique
                && idx.columns.as_deref().is_some_and(|cols| {
                    cols.len() == 1 && cols[0].name.l.eq_ignore_ascii_case(col_name)
                })
        })
        .map(|v| &**v)
}

// glue: build half-open `[check_point, upper_bound)` index scan key range on a UTC DATETIME/TIMESTAMP column
pub(crate) fn build_time_index_range(
    tbl: &TableInfo,
    idx: &IndexInfo,
    col: &ColumnInfo,
    check_point: &gotime::Time,
    upper_bound: &gotime::Time,
    utc_loc: &Arc<Location>,
) -> Result<(Key, Key), Error> {
    let col_tp = col.field_type.get_type();
    let fsp = col.field_type.get_decimal().clamp(0, 6);
    let start = if is_zero_time(check_point) {
        tc::encode_index_seek_key(tbl.id, idx.id, &[])
    } else {
        let lo_utc = check_point.in_loc(utc_loc);
        let lo_t = new_time(from_go_time(&lo_utc), col_tp, fsp);
        let mut lo_datums = [new_time_datum(lo_t)];
        let (bytes, _) = tc::gen_index_key(utc_loc, tbl, idx, tbl.id, &mut lo_datums, None, None)?;
        Key(bytes)
    };
    let end = if is_zero_time(upper_bound) {
        tc::encode_index_seek_key(tbl.id, idx.id, &[]).prefix_next()
    } else {
        let hi_utc = upper_bound.in_loc(utc_loc);
        let hi_t = new_time(from_go_time(&hi_utc), col_tp, fsp);
        let mut hi_datums = [new_time_datum(hi_t)];
        let (bytes, _) = tc::gen_index_key(utc_loc, tbl, idx, tbl.id, &mut hi_datums, None, None)?;
        Key(bytes)
    };
    Ok((start, end))
}

/// Column metadata resolved from `TableInfo` for either `mysql.tidb_runaway_watch` or
/// `mysql.tidb_runaway_watch_done`.
pub(crate) struct WatchTableSchema<'a> {
    pub id: &'a ColumnInfo,
    pub resource_group_name: &'a ColumnInfo,
    pub start_time: &'a ColumnInfo,
    pub end_time: &'a ColumnInfo,
    pub watch: &'a ColumnInfo,
    pub watch_text: &'a ColumnInfo,
    pub source: &'a ColumnInfo,
    pub action: &'a ColumnInfo,
    pub switch_group_name: Option<&'a ColumnInfo>,
    pub rule: Option<&'a ColumnInfo>,
    pub done_time: Option<&'a ColumnInfo>,
}

impl<'a> WatchTableSchema<'a> {
    // glue: resolve runaway watch / watch_done columns by lowercase name
    pub(crate) fn resolve(tbl: &'a TableInfo, is_done_table: bool) -> Result<Self, Error> {
        let id_col_name = if is_done_table { "record_id" } else { "id" };
        Ok(Self {
            id: req_col(tbl, id_col_name)?,
            resource_group_name: req_col(tbl, "resource_group_name")?,
            start_time: req_col(tbl, "start_time")?,
            end_time: req_col(tbl, "end_time")?,
            watch: req_col(tbl, "watch")?,
            watch_text: req_col(tbl, "watch_text")?,
            source: req_col(tbl, "source")?,
            action: req_col(tbl, "action")?,
            switch_group_name: opt_col(tbl, "switch_group_name"),
            rule: opt_col(tbl, "rule"),
            done_time: if is_done_table {
                Some(req_col(tbl, "done_time")?)
            } else {
                None
            },
        })
    }

    // glue: build colID -> &FieldType map for tablecodec::decode_row_to_datum_map
    pub(crate) fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(12);
        m.insert(self.id.id, &self.id.field_type);
        m.insert(
            self.resource_group_name.id,
            &self.resource_group_name.field_type,
        );
        m.insert(self.start_time.id, &self.start_time.field_type);
        m.insert(self.end_time.id, &self.end_time.field_type);
        m.insert(self.watch.id, &self.watch.field_type);
        m.insert(self.watch_text.id, &self.watch_text.field_type);
        m.insert(self.source.id, &self.source.field_type);
        m.insert(self.action.id, &self.action.field_type);
        if let Some(c) = self.switch_group_name {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.rule {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.done_time {
            m.insert(c.id, &c.field_type);
        }
        m
    }
}

/// Decodes one KV row from `mysql.tidb_runaway_watch` or `mysql.tidb_runaway_watch_done` into a
/// [`ScannedWatchRow`]. Returns `Ok(None)` if `start_time`, `end_time`, or `done_time` fail to
/// parse (matching Go `decodeQuarantineRecord`, `syncer.go:294-318`).
// go: decodeQuarantineRecord L2 (decodes raw tablecodec KV row for mysql.tidb_runaway_watch / mysql.tidb_runaway_watch_done)
pub(crate) fn decode_quarantine_record(
    key: &[u8],
    val: &[u8],
    schema: &WatchTableSchema<'_>,
    col_types: &HashMap<i64, &FieldType>,
    handle_cols: &[i64],
    utc_loc: &Arc<Location>,
) -> Result<Option<ScannedWatchRow>, Error> {
    let mut row = tc::decode_row_to_datum_map(val, col_types, Some(utc_loc))?;
    if !handle_cols.is_empty() {
        let handle = tc::decode_row_key(key)?;
        let (merged, res) = tc::decode_handle_to_datum_map(
            Some(&handle),
            handle_cols,
            col_types,
            Some(utc_loc),
            Some(row),
        );
        res?;
        row = merged;
    }

    let Some(Some(start_time)) = datum_utc_time(&row, schema.start_time.id, utc_loc) else {
        return Ok(None);
    };
    let Some(end_time_opt) = datum_utc_time(&row, schema.end_time.id, utc_loc) else {
        return Ok(None);
    };
    let key_time = if let Some(done_col) = schema.done_time {
        let Some(Some(dt)) = datum_utc_time(&row, done_col.id, utc_loc) else {
            return Ok(None);
        };
        dt
    } else {
        start_time.clone()
    };

    let switch_group_name = match schema.switch_group_name {
        Some(c) => datum_string_or_empty(&row, c.id)?,
        None => String::new(),
    };
    let exceed_cause = match schema.rule {
        Some(c) => datum_string_or_empty(&row, c.id)?,
        None => String::new(),
    };
    let action_i64 = datum_i64_or_zero(&row, schema.action.id)?;
    let watch_i64 = datum_i64_or_zero(&row, schema.watch.id)?;

    let record = QuarantineRecord {
        id: datum_i64_or_zero(&row, schema.id.id)?,
        resource_group_name: datum_string_or_empty(&row, schema.resource_group_name.id)?,
        start_time,
        end_time: end_time_opt.unwrap_or_else(null_time),
        watch: watch_i64 as i32,
        watch_text: datum_string_or_empty(&row, schema.watch_text.id)?,
        source: datum_string_or_empty(&row, schema.source.id)?,
        exceed_cause,
        action: RunawayAction::from_i32(action_i64 as i32),
        switch_group_name,
    };
    Ok(Some(ScannedWatchRow { record, key_time }))
}

// glue: find required column in TableInfo by lowercase name
fn req_col<'a>(tbl: &'a TableInfo, name: &str) -> Result<&'a ColumnInfo, Error> {
    opt_col(tbl, name).ok_or_else(|| {
        tidb_base::errors::new(format!("mysql.{} has no {} column", tbl.name.l, name))
    })
}

// glue: find optional column in TableInfo by lowercase name
fn opt_col<'a>(tbl: &'a TableInfo, name: &str) -> Option<&'a ColumnInfo> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
}

// glue: compute handle column IDs from TableInfo
fn handle_col_ids(tbl: &TableInfo) -> Vec<i64> {
    if tbl.is_common_handle {
        if let Some(pk) = tbl
            .indices
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|i| i.primary)
        {
            let cols = tbl.columns.as_deref().unwrap_or(&[]);
            return pk
                .columns
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter_map(|ic| cols.get(ic.offset as usize).map(|c| c.id))
                .collect();
        }
    } else if tbl.pk_is_handle
        && let Some(pk_col) = tbl
            .columns
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|c| has_pri_key_flag(c.field_type.get_flag()))
    {
        return vec![pk_col.id];
    }
    Vec::new()
}

// glue: extract UTF-8 string from Datum (empty when absent/null)
fn datum_string_or_empty(row: &HashMap<i64, Datum>, col_id: i64) -> Result<String, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(String::new());
    };
    if d.is_null() {
        return Ok(String::new());
    }
    match d.kind() {
        k if k == KindString => Ok(String::from_utf8_lossy(d.get_string()).into_owned()),
        k if k == KindBytes => Ok(String::from_utf8_lossy(d.get_bytes()).into_owned()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for string column {col_id} in runaway watch table"
        ))),
    }
}

// glue: extract i64 from Datum (0 when absent/null)
fn datum_i64_or_zero(row: &HashMap<i64, Datum>, col_id: i64) -> Result<i64, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(0);
    };
    if d.is_null() {
        return Ok(0);
    }
    match d.kind() {
        k if k == KindInt64 => Ok(d.get_int64()),
        k if k == KindUint64 => Ok(d.get_uint64() as i64),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for integer column {col_id} in runaway watch table"
        ))),
    }
}

// glue: decode MySQL DATETIME datum into UTC gotime::Time
fn datum_utc_time(
    row: &HashMap<i64, Datum>,
    col_id: i64,
    utc_loc: &Arc<Location>,
) -> Option<Option<gotime::Time>> {
    let Some(d) = row.get(&col_id) else {
        return Some(None);
    };
    if d.is_null() {
        return Some(None);
    }
    if d.kind() != KindMysqlTime {
        return None;
    }
    let (gt, res) = d.get_mysql_time().go_time(utc_loc);
    if res.is_err() {
        return None;
    }
    Some(Some(gt))
}
