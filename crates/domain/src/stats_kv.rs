//! Direct read-only KV snapshot reader implementing [`StatsStorageReader`] and
//! [`StatsReadSnapshot`] over the 6 `mysql.stats_*` system tables (`D11.2`, `N0` rank 12).
//!
//! Enforces three engineering contracts (`specs/VS2-sysbench-readonly/plan.md` §4.3):
//! 1. **Single snapshot TS per load**: `open_snapshot` acquires ONE `Version` + `Snapshot`
//!    that is reused across all 6 tables and all concurrent paging tasks.
//! 2. **Live `TableInfo` dual-layout support + `idx_ver` range scan**: inspects live
//!    `InfoSchemaV2` (`pk_is_handle`, `is_common_handle`, and index metadata) to read both
//!    fresh v8.5.8 clustered layouts and upgraded legacy non-clustered (`_tidb_rowid` +
//!    secondary/unique index) layouts; incremental `stats_meta` loads (`WHERE version > ?`)
//!    always use an `idx_ver` index range scan + handle lookup and never full-scan
//!    `mysql.stats_meta`.
//! 3. **Bounded, cooperative control-plane execution**: yields cleanly between scan batches
//!    so the 2-thread `ControlRuntime` never starves `mdl_check_loop` or `/health`.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{has_pri_key_flag, has_unsigned_flag};
use tidb_codec::codec::encode_key;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::{InfoCache, InfoSchemaV2};
use tidb_kv::context::Context as KvContext;
use tidb_kv::error::is_err_not_found;
use tidb_kv::key::{Handle, IntHandle, Key, new_common_handle};
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_kv::version::Version;
use tidb_model::{ColumnInfo, IndexInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_statistics::handle::storage_read::{
    StatsBucketRow, StatsExtendedRow, StatsFMSketchRow, StatsHistogramRow, StatsMetaRow,
    StatsReadSnapshot, StatsStorageReader, StatsTopNRow,
};
use tidb_statistics::table::{ExtendedStatsAnalyzed, ExtendedStatsDeleted, ExtendedStatsInited};
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, KindBytes, KindFloat32, KindFloat64, KindInt64, KindString, KindUint64, new_int_datum,
    new_uint_datum,
};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

/// Cooperative yield stride during KV range scans so 2-thread `ControlRuntime` workers
/// stay responsive for `mdl_check_loop` and `/health`.
const YIELD_STRIDE: usize = 256;

/// Direct KV implementation of [`StatsStorageReader`] backed by `Storage` + `InfoCache`.
pub struct DomainStatsStorageReader {
    store: Arc<dyn Storage>,
    info_cache: Arc<InfoCache>,
    policy: MetaReadPolicy,
}

impl DomainStatsStorageReader {
    /// Creates a new read-only direct-KV [`StatsStorageReader`].
    // glue: construct DomainStatsStorageReader
    pub fn new(
        store: Arc<dyn Storage>,
        info_cache: Arc<InfoCache>,
        policy: MetaReadPolicy,
    ) -> Self {
        Self {
            store,
            info_cache,
            policy,
        }
    }
}

#[async_trait]
impl StatsStorageReader for DomainStatsStorageReader {
    // glue: acquire single consistent KV snapshot + live InfoSchemaV2 for a stats load
    async fn open_snapshot(
        &self,
        snapshot_ts: Option<u64>,
    ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
        let is = self
            .info_cache
            .get_latest()
            .ok_or_else(|| tidb_base::errors::new("infoschema is not initialized"))?;
        let ver = match snapshot_ts {
            Some(ts) if ts > 0 => Version { ver: ts },
            _ => self.store.current_version(GlobalTxnScope).await?,
        };
        let snap = self.store.get_snapshot(ver);
        self.policy.apply_snapshot_options(
            snap.as_ref(),
            MetaReadTier::FullLoad,
            tidb_kv::option::InternalTxnStats,
        );
        Ok(Arc::new(DomainStatsReadSnapshot {
            snap,
            ts: ver.ver,
            is,
        }))
    }
}

/// Single-snapshot read handle over the 6 `mysql.stats_*` tables.
pub struct DomainStatsReadSnapshot {
    snap: Arc<dyn Snapshot>,
    ts: u64,
    is: Arc<InfoSchemaV2>,
}

impl DomainStatsReadSnapshot {
    /// Creates a snapshot handle directly from an existing `Snapshot` and `InfoSchemaV2`.
    // glue: direct constructor for tests or callers already holding a Snapshot
    pub fn from_parts(snap: Arc<dyn Snapshot>, ts: u64, is: Arc<InfoSchemaV2>) -> Self {
        Self { snap, ts, is }
    }

    // glue: look up a `mysql.stats_*` system table's live TableInfo
    async fn stats_table_info(&self, table_name: &str) -> Result<Arc<TableInfo>, Error> {
        let tbl_ref = self
            .is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("mysql"),
                &CIStr::new(table_name),
            )
            .await?;
        Ok(Arc::clone(tbl_ref.meta()))
    }

    // glue: fetch and decode a single record by handle; returns Ok(None) if missing
    async fn fetch_record_by_handle(
        &self,
        tbl: &TableInfo,
        handle: &Handle,
        col_types: &HashMap<i64, &FieldType>,
        handle_cols: &[i64],
    ) -> Result<Option<HashMap<i64, Datum>>, Error> {
        let key = tc::encode_row_key_with_handle(tbl.id, handle);
        let ctx = KvContext::default();
        let entry = match self.snap.get(&ctx, &key, &[]).await {
            Ok(v) => v,
            Err(err) if is_err_not_found(&err) => return Ok(None),
            Err(err) => return Err(err),
        };
        let loc = utc();
        let row = decode_record_datums(&key.0, &entry.value, col_types, handle_cols, &loc)?;
        Ok(Some(row))
    }

    // glue: scan a record key range [start, end) and decode every matching record row
    async fn scan_records<T, F>(
        &self,
        start: &Key,
        end: &Key,
        col_types: &HashMap<i64, &FieldType>,
        handle_cols: &[i64],
        mut accept: F,
    ) -> Result<Vec<T>, Error>
    where
        F: FnMut(HashMap<i64, Datum>) -> Result<Option<T>, Error>,
    {
        let loc = utc();
        let mut it = self.snap.iter(start, end).await?;
        let mut out = Vec::new();
        let mut steps = 0usize;
        while it.valid() {
            let key_bytes = &it.key().0;
            if tc::is_record_key(key_bytes) {
                let row =
                    decode_record_datums(key_bytes, it.value(), col_types, handle_cols, &loc)?;
                if let Some(parsed) = accept(row)? {
                    out.push(parsed);
                }
            }
            it.next().await?;
            steps += 1;
            if steps.is_multiple_of(YIELD_STRIDE) {
                tokio::task::yield_now().await;
            }
        }
        it.close();
        Ok(out)
    }

    // glue: scan an index key range [start, end), extract row handles via cut_index_key_new / decode_index_handle, and fetch records
    #[allow(clippy::too_many_arguments)]
    async fn scan_index_and_fetch<T, HFilter, F>(
        &self,
        tbl: &TableInfo,
        idx: &IndexInfo,
        start: &Key,
        end: &Key,
        col_types: &HashMap<i64, &FieldType>,
        handle_cols: &[i64],
        mut handle_filter: HFilter,
        mut accept: F,
    ) -> Result<Vec<T>, Error>
    where
        HFilter: FnMut(&Handle) -> bool,
        F: FnMut(HashMap<i64, Datum>) -> Result<Option<T>, Error>,
    {
        let idx_cols_len = idx.columns.as_deref().map_or(0, |c| c.len());
        let mut handles = Vec::new();
        let mut it = self.snap.iter(start, end).await?;
        let mut steps = 0usize;
        while it.valid() {
            let key_bytes = &it.key().0;
            if tc::is_index_key(key_bytes) {
                // Validate index key structure via cut_index_key_new before decoding handle.
                let (_, _, cut_res) = tc::cut_index_key_new(key_bytes, idx_cols_len);
                cut_res?;
                if let Some(handle) = tc::decode_index_handle(key_bytes, it.value(), idx_cols_len)?
                    && handle_filter(&handle)
                {
                    handles.push(handle);
                }
            }
            it.next().await?;
            steps += 1;
            if steps.is_multiple_of(YIELD_STRIDE) {
                tokio::task::yield_now().await;
            }
        }
        it.close();

        let mut out = Vec::with_capacity(handles.len());
        for (i, handle) in handles.iter().enumerate() {
            match self
                .fetch_record_by_handle(tbl, handle, col_types, handle_cols)
                .await?
            {
                Some(row) => {
                    if let Some(parsed) = accept(row)? {
                        out.push(parsed);
                    }
                }
                None => {
                    let handle_str = format!("{handle:?}");
                    tidb_base::log_warn!(
                        "stats index entry points to missing table row",
                        "category" => "stats",
                        "table" => tbl.name.o.as_str(),
                        "tableID" => tbl.id,
                        "index" => idx.name.o.as_str(),
                        "indexID" => idx.id,
                        "handle" => handle_str.as_str(),
                        "snapshotTS" => self.ts,
                    );
                }
            }
            if (i + 1).is_multiple_of(YIELD_STRIDE) {
                tokio::task::yield_now().await;
            }
        }
        Ok(out)
    }
}

#[async_trait]
impl StatsReadSnapshot for DomainStatsReadSnapshot {
    // glue: snapshot TSO accessor
    fn snapshot_ts(&self) -> u64 {
        self.ts
    }

    // glue: read all rows from mysql.stats_meta
    async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error> {
        let tbl = self.stats_table_info("stats_meta").await?;
        let schema = StatsMetaCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);
        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
            Ok(Some(schema.decode(&row)?))
        })
        .await
    }

    // glue: read mysql.stats_meta WHERE version > last_version [AND table_id IN (...)] ORDER BY version via idx_ver range scan
    async fn read_stats_meta_since(
        &self,
        last_version: u64,
        table_ids: Option<&[i64]>,
    ) -> Result<Vec<StatsMetaRow>, Error> {
        if last_version == u64::MAX {
            return Ok(Vec::new());
        }
        let tbl = self.stats_table_info("stats_meta").await?;
        let schema = StatsMetaCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);

        let idx_ver = find_matching_index(&tbl, &["version"]).ok_or_else(|| {
            tidb_base::errors::new("mysql.stats_meta is missing idx_ver(version) index")
        })?;
        let ver_datum = encode_version_datum(last_version, &schema.version.field_type);
        let enc_ver = encode_datums(&[ver_datum])?;
        // Strict `>` via prefix_next on `(idx_prefix || encoded(last_version))`.
        let start = tc::encode_index_seek_key(tbl.id, idx_ver.id, &enc_ver).prefix_next();
        let end = tc::encode_table_index_prefix(tbl.id, idx_ver.id).prefix_next();

        let pk_is_table_id_int = tbl.pk_is_handle
            && !tbl.is_common_handle
            && handle_cols.len() == 1
            && handle_cols[0] == schema.table_id.id;

        let sorted_table_ids: Option<std::borrow::Cow<'_, [i64]>> = table_ids.map(|ids| {
            if ids.is_sorted() {
                std::borrow::Cow::Borrowed(ids)
            } else {
                let mut v = ids.to_vec();
                v.sort_unstable();
                std::borrow::Cow::Owned(v)
            }
        });
        let table_ids_ref = sorted_table_ids.as_deref();

        let mut rows = self
            .scan_index_and_fetch(
                &tbl,
                idx_ver,
                &start,
                &end,
                &col_types,
                &handle_cols,
                |handle| {
                    if let Some(ids) = table_ids_ref
                        && pk_is_table_id_int
                        && handle.is_int()
                    {
                        return ids.binary_search(&handle.int_value()).is_ok();
                    }
                    true
                },
                |row| {
                    let parsed = schema.decode(&row)?;
                    if parsed.version <= last_version {
                        return Ok(None);
                    }
                    if let Some(ids) = table_ids_ref
                        && ids.binary_search(&parsed.table_id).is_err()
                    {
                        return Ok(None);
                    }
                    Ok(Some(parsed))
                },
            )
            .await?;

        rows.sort_by_key(|r| r.version);
        Ok(rows)
    }

    // glue: point lookup mysql.stats_meta WHERE table_id = ?
    async fn read_stats_meta_by_table_id(
        &self,
        table_id: i64,
    ) -> Result<Option<StatsMetaRow>, Error> {
        let tbl = self.stats_table_info("stats_meta").await?;
        let schema = StatsMetaCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);

        if tbl.pk_is_handle
            && !tbl.is_common_handle
            && handle_cols.len() == 1
            && handle_cols[0] == schema.table_id.id
        {
            let handle = Handle::Int(IntHandle(table_id));
            return match self
                .fetch_record_by_handle(&tbl, &handle, &col_types, &handle_cols)
                .await?
            {
                Some(row) => Ok(Some(schema.decode(&row)?)),
                None => Ok(None),
            };
        }

        if clustered_pk_starts_with(&tbl, &["table_id"]) {
            let enc = encode_datums(&[new_int_datum(table_id)])?;
            let start = tc::encode_row_key(tbl.id, &enc);
            let end = start.prefix_next();
            let mut rows = self
                .scan_records(&start, &end, &col_types, &handle_cols, |row| {
                    let parsed = schema.decode(&row)?;
                    Ok((parsed.table_id == table_id).then_some(parsed))
                })
                .await?;
            rows.sort_by_key(|r| r.version);
            return Ok(rows.into_iter().next());
        }

        if let Some(idx) = find_matching_index(&tbl, &["table_id"]) {
            let enc = encode_datums(&[new_int_datum(table_id)])?;
            let start = tc::encode_index_seek_key(tbl.id, idx.id, &enc);
            let end = start.prefix_next();
            let mut rows = self
                .scan_index_and_fetch(
                    &tbl,
                    idx,
                    &start,
                    &end,
                    &col_types,
                    &handle_cols,
                    |_| true,
                    |row| {
                        let parsed = schema.decode(&row)?;
                        Ok((parsed.table_id == table_id).then_some(parsed))
                    },
                )
                .await?;
            rows.sort_by_key(|r| r.version);
            return Ok(rows.into_iter().next());
        }

        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        let mut rows = self
            .scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                Ok((parsed.table_id == table_id).then_some(parsed))
            })
            .await?;
        rows.sort_by_key(|r| r.version);
        Ok(rows.into_iter().next())
    }

    // glue: read mysql.stats_histograms [WHERE table_id >= start AND table_id < end] ORDER BY table_id
    async fn read_stats_histograms(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        if let Some((start_tid, end_tid)) = tid_range
            && start_tid >= end_tid
        {
            return Ok(Vec::new());
        }
        let tbl = self.stats_table_info("stats_histograms").await?;
        let schema = StatsHistCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);

        let mut rows = if clustered_pk_starts_with(&tbl, &["table_id"]) {
            let (start, end) = match tid_range {
                Some((s, e)) => (
                    tc::encode_row_key(tbl.id, &encode_datums(&[new_int_datum(s)])?),
                    tc::encode_row_key(tbl.id, &encode_datums(&[new_int_datum(e)])?),
                ),
                None => {
                    let s = tc::gen_table_record_prefix(tbl.id);
                    let e = s.prefix_next();
                    (s, e)
                }
            };
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                if let Some((s, e)) = tid_range
                    && (parsed.table_id < s || parsed.table_id >= e)
                {
                    return Ok(None);
                }
                Ok(Some(parsed))
            })
            .await?
        } else if let Some(idx) = find_matching_index(&tbl, &["table_id"]) {
            let (start, end) = match tid_range {
                Some((s, e)) => (
                    tc::encode_index_seek_key(tbl.id, idx.id, &encode_datums(&[new_int_datum(s)])?),
                    tc::encode_index_seek_key(tbl.id, idx.id, &encode_datums(&[new_int_datum(e)])?),
                ),
                None => {
                    let s = tc::encode_table_index_prefix(tbl.id, idx.id);
                    let e = s.prefix_next();
                    (s, e)
                }
            };
            self.scan_index_and_fetch(
                &tbl,
                idx,
                &start,
                &end,
                &col_types,
                &handle_cols,
                |_| true,
                |row| {
                    let parsed = schema.decode(&row)?;
                    if let Some((s, e)) = tid_range
                        && (parsed.table_id < s || parsed.table_id >= e)
                    {
                        return Ok(None);
                    }
                    Ok(Some(parsed))
                },
            )
            .await?
        } else {
            let start = tc::gen_table_record_prefix(tbl.id);
            let end = start.prefix_next();
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                if let Some((s, e)) = tid_range
                    && (parsed.table_id < s || parsed.table_id >= e)
                {
                    return Ok(None);
                }
                Ok(Some(parsed))
            })
            .await?
        };
        rows.sort_by_key(|r| (r.table_id, r.is_index, r.hist_id));
        Ok(rows)
    }

    // glue: read mysql.stats_histograms WHERE table_id = ?
    async fn read_stats_histograms_by_table_id(
        &self,
        table_id: i64,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        let tbl = self.stats_table_info("stats_histograms").await?;
        let schema = StatsHistCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);

        if clustered_pk_starts_with(&tbl, &["table_id"]) {
            let enc = encode_datums(&[new_int_datum(table_id)])?;
            let start = tc::encode_row_key(tbl.id, &enc);
            let end = start.prefix_next();
            return self
                .scan_records(&start, &end, &col_types, &handle_cols, |row| {
                    let parsed = schema.decode(&row)?;
                    Ok((parsed.table_id == table_id).then_some(parsed))
                })
                .await;
        }
        if let Some(idx) = find_matching_index(&tbl, &["table_id"]) {
            let enc = encode_datums(&[new_int_datum(table_id)])?;
            let start = tc::encode_index_seek_key(tbl.id, idx.id, &enc);
            let end = start.prefix_next();
            return self
                .scan_index_and_fetch(
                    &tbl,
                    idx,
                    &start,
                    &end,
                    &col_types,
                    &handle_cols,
                    |_| true,
                    |row| {
                        let parsed = schema.decode(&row)?;
                        Ok((parsed.table_id == table_id).then_some(parsed))
                    },
                )
                .await;
        }
        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
            let parsed = schema.decode(&row)?;
            Ok((parsed.table_id == table_id).then_some(parsed))
        })
        .await
    }

    // glue: point lookup mysql.stats_histograms WHERE table_id = ? AND is_index = ? AND hist_id = ?
    async fn read_stats_histogram_meta(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Option<StatsHistogramRow>, Error> {
        let tbl = self.stats_table_info("stats_histograms").await?;
        let schema = StatsHistCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);
        let key_datums = [
            new_int_datum(table_id),
            new_int_datum(is_index),
            new_int_datum(hist_id),
        ];

        if clustered_pk_exact(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&key_datums)?;
            let handle = Handle::Common(Arc::new(new_common_handle(enc)?));
            return match self
                .fetch_record_by_handle(&tbl, &handle, &col_types, &handle_cols)
                .await?
            {
                Some(row) => Ok(Some(schema.decode(&row)?)),
                None => Ok(None),
            };
        }

        if let Some(idx) = find_matching_index(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&key_datums)?;
            let start = tc::encode_index_seek_key(tbl.id, idx.id, &enc);
            let end = start.prefix_next();
            let rows = self
                .scan_index_and_fetch(
                    &tbl,
                    idx,
                    &start,
                    &end,
                    &col_types,
                    &handle_cols,
                    |_| true,
                    |row| {
                        let parsed = schema.decode(&row)?;
                        Ok((parsed.table_id == table_id
                            && parsed.is_index == is_index
                            && parsed.hist_id == hist_id)
                            .then_some(parsed))
                    },
                )
                .await?;
            return Ok(rows.into_iter().next());
        }

        let rows = self.read_stats_histograms_by_table_id(table_id).await?;
        Ok(rows
            .into_iter()
            .find(|r| r.is_index == is_index && r.hist_id == hist_id))
    }

    // glue: existence probe in mysql.stats_histograms
    async fn read_stats_histogram_exists(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: Option<i64>,
    ) -> Result<bool, Error> {
        if let Some(hid) = hist_id {
            return Ok(self
                .read_stats_histogram_meta(table_id, is_index, hid)
                .await?
                .is_some());
        }
        let rows = self.read_stats_histograms_by_table_id(table_id).await?;
        Ok(rows.iter().any(|r| r.is_index == is_index))
    }

    // glue: read mysql.stats_buckets WHERE is_index = 1 [AND table_id >= s AND table_id < e] ORDER BY table_id, hist_id, bucket_id
    async fn read_stats_buckets_for_indexes(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        if let Some((start_tid, end_tid)) = tid_range
            && start_tid >= end_tid
        {
            return Ok(Vec::new());
        }
        let tbl = self.stats_table_info("stats_buckets").await?;
        let schema = StatsBucketCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);

        let mut rows = if clustered_pk_starts_with(&tbl, &["table_id"]) {
            let (start, end) = match tid_range {
                Some((s, e)) => (
                    tc::encode_row_key(tbl.id, &encode_datums(&[new_int_datum(s)])?),
                    tc::encode_row_key(tbl.id, &encode_datums(&[new_int_datum(e)])?),
                ),
                None => {
                    let s = tc::gen_table_record_prefix(tbl.id);
                    let e = s.prefix_next();
                    (s, e)
                }
            };
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                if parsed.is_index != 1 {
                    return Ok(None);
                }
                if let Some((s, e)) = tid_range
                    && (parsed.table_id < s || parsed.table_id >= e)
                {
                    return Ok(None);
                }
                Ok(Some(parsed))
            })
            .await?
        } else if let Some(idx) = find_matching_index(&tbl, &["table_id"]) {
            let (start, end) = match tid_range {
                Some((s, e)) => (
                    tc::encode_index_seek_key(tbl.id, idx.id, &encode_datums(&[new_int_datum(s)])?),
                    tc::encode_index_seek_key(tbl.id, idx.id, &encode_datums(&[new_int_datum(e)])?),
                ),
                None => {
                    let s = tc::encode_table_index_prefix(tbl.id, idx.id);
                    let e = s.prefix_next();
                    (s, e)
                }
            };
            self.scan_index_and_fetch(
                &tbl,
                idx,
                &start,
                &end,
                &col_types,
                &handle_cols,
                |_| true,
                |row| {
                    let parsed = schema.decode(&row)?;
                    if parsed.is_index != 1 {
                        return Ok(None);
                    }
                    if let Some((s, e)) = tid_range
                        && (parsed.table_id < s || parsed.table_id >= e)
                    {
                        return Ok(None);
                    }
                    Ok(Some(parsed))
                },
            )
            .await?
        } else {
            let start = tc::gen_table_record_prefix(tbl.id);
            let end = start.prefix_next();
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                if parsed.is_index != 1 {
                    return Ok(None);
                }
                if let Some((s, e)) = tid_range
                    && (parsed.table_id < s || parsed.table_id >= e)
                {
                    return Ok(None);
                }
                Ok(Some(parsed))
            })
            .await?
        };
        rows.sort_by_key(|r| (r.table_id, r.hist_id, r.bucket_id));
        Ok(rows)
    }

    // glue: read mysql.stats_buckets WHERE table_id = ? AND is_index = ? AND hist_id = ? ORDER BY bucket_id
    async fn read_stats_buckets(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
        _priority: isize,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        let tbl = self.stats_table_info("stats_buckets").await?;
        let schema = StatsBucketCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);
        let prefix_datums = [
            new_int_datum(table_id),
            new_int_datum(is_index),
            new_int_datum(hist_id),
        ];

        let mut rows = if clustered_pk_starts_with(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&prefix_datums)?;
            let start = tc::encode_row_key(tbl.id, &enc);
            let end = start.prefix_next();
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                Ok((parsed.table_id == table_id
                    && parsed.is_index == is_index
                    && parsed.hist_id == hist_id)
                    .then_some(parsed))
            })
            .await?
        } else if let Some(idx) = find_matching_index(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&prefix_datums)?;
            let start = tc::encode_index_seek_key(tbl.id, idx.id, &enc);
            let end = start.prefix_next();
            self.scan_index_and_fetch(
                &tbl,
                idx,
                &start,
                &end,
                &col_types,
                &handle_cols,
                |_| true,
                |row| {
                    let parsed = schema.decode(&row)?;
                    Ok((parsed.table_id == table_id
                        && parsed.is_index == is_index
                        && parsed.hist_id == hist_id)
                        .then_some(parsed))
                },
            )
            .await?
        } else {
            let start = tc::gen_table_record_prefix(tbl.id);
            let end = start.prefix_next();
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                Ok((parsed.table_id == table_id
                    && parsed.is_index == is_index
                    && parsed.hist_id == hist_id)
                    .then_some(parsed))
            })
            .await?
        };
        rows.sort_by_key(|r| r.bucket_id);
        Ok(rows)
    }

    // glue: read mysql.stats_top_n WHERE is_index = 1 [AND table_id >= s AND table_id < e] ORDER BY table_id
    async fn read_stats_top_n_for_indexes(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        if let Some((start_tid, end_tid)) = tid_range
            && start_tid >= end_tid
        {
            return Ok(Vec::new());
        }
        let tbl = self.stats_table_info("stats_top_n").await?;
        let schema = StatsTopNCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);

        let mut rows = if clustered_pk_starts_with(&tbl, &["table_id"]) {
            let (start, end) = match tid_range {
                Some((s, e)) => (
                    tc::encode_row_key(tbl.id, &encode_datums(&[new_int_datum(s)])?),
                    tc::encode_row_key(tbl.id, &encode_datums(&[new_int_datum(e)])?),
                ),
                None => {
                    let s = tc::gen_table_record_prefix(tbl.id);
                    let e = s.prefix_next();
                    (s, e)
                }
            };
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                if parsed.is_index != 1 {
                    return Ok(None);
                }
                if let Some((s, e)) = tid_range
                    && (parsed.table_id < s || parsed.table_id >= e)
                {
                    return Ok(None);
                }
                Ok(Some(parsed))
            })
            .await?
        } else if let Some(idx) = find_matching_index(&tbl, &["table_id"]) {
            let (start, end) = match tid_range {
                Some((s, e)) => (
                    tc::encode_index_seek_key(tbl.id, idx.id, &encode_datums(&[new_int_datum(s)])?),
                    tc::encode_index_seek_key(tbl.id, idx.id, &encode_datums(&[new_int_datum(e)])?),
                ),
                None => {
                    let s = tc::encode_table_index_prefix(tbl.id, idx.id);
                    let e = s.prefix_next();
                    (s, e)
                }
            };
            self.scan_index_and_fetch(
                &tbl,
                idx,
                &start,
                &end,
                &col_types,
                &handle_cols,
                |_| true,
                |row| {
                    let parsed = schema.decode(&row)?;
                    if parsed.is_index != 1 {
                        return Ok(None);
                    }
                    if let Some((s, e)) = tid_range
                        && (parsed.table_id < s || parsed.table_id >= e)
                    {
                        return Ok(None);
                    }
                    Ok(Some(parsed))
                },
            )
            .await?
        } else {
            let start = tc::gen_table_record_prefix(tbl.id);
            let end = start.prefix_next();
            self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                if parsed.is_index != 1 {
                    return Ok(None);
                }
                if let Some((s, e)) = tid_range
                    && (parsed.table_id < s || parsed.table_id >= e)
                {
                    return Ok(None);
                }
                Ok(Some(parsed))
            })
            .await?
        };
        rows.sort_by_key(|r| (r.table_id, r.hist_id));
        Ok(rows)
    }

    // glue: read mysql.stats_top_n WHERE table_id = ? AND is_index = ? AND hist_id = ?
    async fn read_stats_top_n(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        let tbl = self.stats_table_info("stats_top_n").await?;
        let schema = StatsTopNCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);
        let prefix_datums = [
            new_int_datum(table_id),
            new_int_datum(is_index),
            new_int_datum(hist_id),
        ];

        if clustered_pk_starts_with(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&prefix_datums)?;
            let start = tc::encode_row_key(tbl.id, &enc);
            let end = start.prefix_next();
            return self
                .scan_records(&start, &end, &col_types, &handle_cols, |row| {
                    let parsed = schema.decode(&row)?;
                    Ok((parsed.table_id == table_id
                        && parsed.is_index == is_index
                        && parsed.hist_id == hist_id)
                        .then_some(parsed))
                })
                .await;
        }
        if let Some(idx) = find_matching_index(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&prefix_datums)?;
            let start = tc::encode_index_seek_key(tbl.id, idx.id, &enc);
            let end = start.prefix_next();
            return self
                .scan_index_and_fetch(
                    &tbl,
                    idx,
                    &start,
                    &end,
                    &col_types,
                    &handle_cols,
                    |_| true,
                    |row| {
                        let parsed = schema.decode(&row)?;
                        Ok((parsed.table_id == table_id
                            && parsed.is_index == is_index
                            && parsed.hist_id == hist_id)
                            .then_some(parsed))
                    },
                )
                .await;
        }
        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
            let parsed = schema.decode(&row)?;
            Ok((parsed.table_id == table_id
                && parsed.is_index == is_index
                && parsed.hist_id == hist_id)
                .then_some(parsed))
        })
        .await
    }

    // glue: read all rows from mysql.stats_fm_sketch
    async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error> {
        let tbl = self.stats_table_info("stats_fm_sketch").await?;
        let schema = StatsFMSketchCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);
        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
            Ok(Some(schema.decode(&row)?))
        })
        .await
    }

    // glue: point lookup mysql.stats_fm_sketch WHERE table_id = ? AND is_index = ? AND hist_id = ?
    async fn read_stats_fm_sketch(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        let tbl = self.stats_table_info("stats_fm_sketch").await?;
        let schema = StatsFMSketchCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);
        let key_datums = [
            new_int_datum(table_id),
            new_int_datum(is_index),
            new_int_datum(hist_id),
        ];

        if clustered_pk_exact(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&key_datums)?;
            let handle = Handle::Common(Arc::new(new_common_handle(enc)?));
            return match self
                .fetch_record_by_handle(&tbl, &handle, &col_types, &handle_cols)
                .await?
            {
                Some(row) => Ok(Some(schema.decode(&row)?.value)),
                None => Ok(None),
            };
        }
        if let Some(idx) = find_matching_index(&tbl, &["table_id", "is_index", "hist_id"]) {
            let enc = encode_datums(&key_datums)?;
            let start = tc::encode_index_seek_key(tbl.id, idx.id, &enc);
            let end = start.prefix_next();
            let rows = self
                .scan_index_and_fetch(
                    &tbl,
                    idx,
                    &start,
                    &end,
                    &col_types,
                    &handle_cols,
                    |_| true,
                    |row| {
                        let parsed = schema.decode(&row)?;
                        Ok((parsed.table_id == table_id
                            && parsed.is_index == is_index
                            && parsed.hist_id == hist_id)
                            .then_some(parsed.value))
                    },
                )
                .await?;
            return Ok(rows.into_iter().next());
        }
        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        let rows = self
            .scan_records(&start, &end, &col_types, &handle_cols, |row| {
                let parsed = schema.decode(&row)?;
                Ok((parsed.table_id == table_id
                    && parsed.is_index == is_index
                    && parsed.hist_id == hist_id)
                    .then_some(parsed.value))
            })
            .await?;
        Ok(rows.into_iter().next())
    }

    // glue: read mysql.stats_extended WHERE table_id = ? AND status IN (0, 1, 2) AND version > last_version
    async fn read_stats_extended(
        &self,
        table_id: i64,
        last_version: u64,
    ) -> Result<Vec<StatsExtendedRow>, Error> {
        let tbl = self.stats_table_info("stats_extended").await?;
        let schema = StatsExtendedCols::resolve(&tbl)?;
        let col_types = schema.col_types();
        let handle_cols = handle_col_ids(&tbl);

        let filter_row = |row: HashMap<i64, Datum>| -> Result<Option<StatsExtendedRow>, Error> {
            let (row_table_id, parsed) = schema.decode(&row)?;
            let status_ok = parsed.status == ExtendedStatsInited
                || parsed.status == ExtendedStatsAnalyzed
                || parsed.status == ExtendedStatsDeleted;
            if row_table_id == table_id && status_ok && parsed.version > last_version {
                Ok(Some(parsed))
            } else {
                Ok(None)
            }
        };

        if let Some(idx) = find_matching_index(&tbl, &["table_id"]) {
            let enc = encode_datums(&[new_int_datum(table_id)])?;
            let start = tc::encode_index_seek_key(tbl.id, idx.id, &enc);
            let end = start.prefix_next();
            return self
                .scan_index_and_fetch(
                    &tbl,
                    idx,
                    &start,
                    &end,
                    &col_types,
                    &handle_cols,
                    |_| true,
                    filter_row,
                )
                .await;
        }
        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        self.scan_records(&start, &end, &col_types, &handle_cols, filter_row)
            .await
    }

    // glue: read all table_id values from mysql.stats_table_locked
    async fn read_stats_table_locked(&self) -> Result<Vec<i64>, Error> {
        let tbl = self.stats_table_info("stats_table_locked").await?;
        let table_id_col = req_col(&tbl, "table_id")?;
        let mut col_types = HashMap::with_capacity(1);
        col_types.insert(table_id_col.id, &table_id_col.field_type);
        let handle_cols = handle_col_ids(&tbl);
        let start = tc::gen_table_record_prefix(tbl.id);
        let end = start.prefix_next();
        self.scan_records(&start, &end, &col_types, &handle_cols, |row| {
            Ok(Some(datum_i64_or(&row, table_id_col.id, 0)?))
        })
        .await
    }
}

// ---------------------------------------------------------------------------------------------
// Live TableInfo layout inspection & key/row codecs

// glue: encode datums with TiDB comparable key encoding in UTC
fn encode_datums(datums: &[Datum]) -> Result<Vec<u8>, Error> {
    let mut buf = Vec::new();
    let loc = utc();
    encode_key(&loc, &mut buf, datums)?;
    Ok(buf)
}

// glue: build Datum matching the version column's signedness
fn encode_version_datum(ver: u64, ft: &FieldType) -> Datum {
    if has_unsigned_flag(ft.get_flag()) {
        new_uint_datum(ver)
    } else {
        new_int_datum(ver as i64)
    }
}

// glue: check if a clustered common-handle primary key starts with `prefix` column names
fn clustered_pk_starts_with(tbl: &TableInfo, prefix: &[&str]) -> bool {
    if !tbl.is_common_handle {
        return false;
    }
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    let Some(pk) = tbl
        .indices
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|idx| idx.primary)
    else {
        return false;
    };
    index_starts_with(pk, cols, prefix)
}

// glue: check if a clustered common-handle primary key matches `exact_cols` exactly
fn clustered_pk_exact(tbl: &TableInfo, exact_cols: &[&str]) -> bool {
    if !tbl.is_common_handle {
        return false;
    }
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    let Some(pk) = tbl
        .indices
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|idx| idx.primary)
    else {
        return false;
    };
    let pk_cols = pk.columns.as_deref().unwrap_or(&[]);
    pk_cols.len() == exact_cols.len() && index_starts_with(pk, cols, exact_cols)
}

// glue: find a non-clustered index (or primary index on non-common-handle tables) whose leading columns match `prefix`
fn find_matching_index<'a>(tbl: &'a TableInfo, prefix: &[&str]) -> Option<&'a IndexInfo> {
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    let indices = tbl.indices.as_deref().unwrap_or(&[]);
    indices
        .iter()
        .find(|idx| {
            // A clustered PK does not have separate index KV entries; skip it.
            if idx.primary && (tbl.is_common_handle || tbl.pk_is_handle) {
                return false;
            }
            index_starts_with(idx, cols, prefix)
        })
        .map(|arc| arc.as_ref())
}

// glue: test whether `idx`'s leading columns match `prefix` (case-insensitive)
fn index_starts_with(idx: &IndexInfo, cols: &[Arc<ColumnInfo>], prefix: &[&str]) -> bool {
    let idx_cols = idx.columns.as_deref().unwrap_or(&[]);
    if idx_cols.len() < prefix.len() {
        return false;
    }
    for (ic, want) in idx_cols.iter().zip(prefix.iter()) {
        let col_name = usize::try_from(ic.offset)
            .ok()
            .and_then(|off| cols.get(off))
            .map(|c| c.name.l.as_str())
            .unwrap_or(ic.name.l.as_str());
        if col_name != *want {
            return false;
        }
    }
    true
}

// glue: collect handle column IDs for int-handle PK or common-handle primary index (mirrors mdl.rs)
fn handle_col_ids(tbl: &TableInfo) -> Vec<i64> {
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    if tbl.is_common_handle {
        if let Some(indices) = tbl.indices.as_deref()
            && let Some(pk) = indices.iter().find(|idx| idx.primary)
        {
            return pk
                .columns
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter_map(|ic| {
                    usize::try_from(ic.offset)
                        .ok()
                        .and_then(|off| cols.get(off))
                        .map(|c| c.id)
                })
                .collect();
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

// glue: decode rowcodec value and merge handle columns from record key (mirrors mdl.rs)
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

// glue: find required column in TableInfo by lowercase name
fn req_col<'a>(tbl: &'a TableInfo, name: &str) -> Result<&'a ColumnInfo, Error> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
        .ok_or_else(|| {
            tidb_base::errors::new(format!("mysql.{} has no {} column", tbl.name.l, name))
        })
}

// glue: find optional column in TableInfo by lowercase name (for upgraded schemas)
fn opt_col<'a>(tbl: &'a TableInfo, name: &str) -> Option<&'a ColumnInfo> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
}

// glue: extract i64 from Datum (defaulting when absent/null)
fn datum_i64_or(row: &HashMap<i64, Datum>, col_id: i64, default: i64) -> Result<i64, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(default);
    };
    if d.is_null() {
        return Ok(default);
    }
    match d.kind() {
        k if k == KindInt64 => Ok(d.get_int64()),
        k if k == KindUint64 => Ok(d.get_uint64() as i64),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for i64 stats column {col_id}"
        ))),
    }
}

// glue: extract u64 from Datum (defaulting when absent/null)
fn datum_u64_or(row: &HashMap<i64, Datum>, col_id: i64, default: u64) -> Result<u64, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(default);
    };
    if d.is_null() {
        return Ok(default);
    }
    match d.kind() {
        k if k == KindUint64 => Ok(d.get_uint64()),
        k if k == KindInt64 => Ok(d.get_int64() as u64),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for u64 stats column {col_id}"
        ))),
    }
}

// glue: extract Option<u64> from nullable Datum
fn datum_opt_u64(row: &HashMap<i64, Datum>, col_id: i64) -> Result<Option<u64>, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    match d.kind() {
        k if k == KindUint64 => Ok(Some(d.get_uint64())),
        k if k == KindInt64 => Ok(Some(d.get_int64() as u64)),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for optional u64 stats column {col_id}"
        ))),
    }
}

// glue: extract f64 from Datum
fn datum_f64_or(row: &HashMap<i64, Datum>, col_id: i64, default: f64) -> Result<f64, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(default);
    };
    if d.is_null() {
        return Ok(default);
    }
    match d.kind() {
        k if k == KindFloat64 => Ok(d.get_float64()),
        k if k == KindFloat32 => Ok(f64::from(d.get_float32())),
        k if k == KindInt64 => Ok(d.get_int64() as f64),
        k if k == KindUint64 => Ok(d.get_uint64() as f64),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for f64 stats column {col_id}"
        ))),
    }
}

// glue: extract Option<Vec<u8>> from blob/string Datum
fn datum_opt_bytes(row: &HashMap<i64, Datum>, col_id: i64) -> Option<Vec<u8>> {
    let d = row.get(&col_id)?;
    if d.is_null() {
        return None;
    }
    if d.kind() == KindBytes || d.kind() == KindString {
        Some(d.get_bytes().to_vec())
    } else {
        None
    }
}

// glue: extract String from string/blob Datum
fn datum_string_or(row: &HashMap<i64, Datum>, col_id: i64) -> String {
    datum_opt_bytes(row, col_id)
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------------------------
// Column resolvers for the 6 `mysql.stats_*` tables

struct StatsMetaCols<'a> {
    version: &'a ColumnInfo,
    table_id: &'a ColumnInfo,
    modify_count: &'a ColumnInfo,
    count: &'a ColumnInfo,
    snapshot: Option<&'a ColumnInfo>,
    last_stats_histograms_version: Option<&'a ColumnInfo>,
}

impl<'a> StatsMetaCols<'a> {
    // glue: resolve live columns of mysql.stats_meta
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            version: req_col(tbl, "version")?,
            table_id: req_col(tbl, "table_id")?,
            modify_count: req_col(tbl, "modify_count")?,
            count: req_col(tbl, "count")?,
            snapshot: opt_col(tbl, "snapshot"),
            last_stats_histograms_version: opt_col(tbl, "last_stats_histograms_version"),
        })
    }

    // glue: build col_id -> FieldType map for rowcodec decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(6);
        m.insert(self.version.id, &self.version.field_type);
        m.insert(self.table_id.id, &self.table_id.field_type);
        m.insert(self.modify_count.id, &self.modify_count.field_type);
        m.insert(self.count.id, &self.count.field_type);
        if let Some(c) = self.snapshot {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.last_stats_histograms_version {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: convert decoded datum map into StatsMetaRow
    fn decode(&self, row: &HashMap<i64, Datum>) -> Result<StatsMetaRow, Error> {
        let snapshot = match self.snapshot {
            Some(c) => datum_u64_or(row, c.id, 0)?,
            None => 0,
        };
        let last_stats_histograms_version = match self.last_stats_histograms_version {
            Some(c) => datum_opt_u64(row, c.id)?,
            None => None,
        };
        Ok(StatsMetaRow {
            version: datum_u64_or(row, self.version.id, 0)?,
            table_id: datum_i64_or(row, self.table_id.id, 0)?,
            modify_count: datum_i64_or(row, self.modify_count.id, 0)?,
            count: datum_i64_or(row, self.count.id, 0)?,
            snapshot,
            last_stats_histograms_version,
        })
    }
}

struct StatsHistCols<'a> {
    table_id: &'a ColumnInfo,
    is_index: &'a ColumnInfo,
    hist_id: &'a ColumnInfo,
    distinct_count: &'a ColumnInfo,
    version: &'a ColumnInfo,
    null_count: &'a ColumnInfo,
    cm_sketch: Option<&'a ColumnInfo>,
    tot_col_size: Option<&'a ColumnInfo>,
    stats_ver: Option<&'a ColumnInfo>,
    correlation: Option<&'a ColumnInfo>,
    flag: Option<&'a ColumnInfo>,
    last_analyze_pos: Option<&'a ColumnInfo>,
}

impl<'a> StatsHistCols<'a> {
    // glue: resolve live columns of mysql.stats_histograms
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            table_id: req_col(tbl, "table_id")?,
            is_index: req_col(tbl, "is_index")?,
            hist_id: req_col(tbl, "hist_id")?,
            distinct_count: req_col(tbl, "distinct_count")?,
            version: req_col(tbl, "version")?,
            null_count: req_col(tbl, "null_count")?,
            cm_sketch: opt_col(tbl, "cm_sketch"),
            tot_col_size: opt_col(tbl, "tot_col_size"),
            stats_ver: opt_col(tbl, "stats_ver"),
            correlation: opt_col(tbl, "correlation"),
            flag: opt_col(tbl, "flag"),
            last_analyze_pos: opt_col(tbl, "last_analyze_pos"),
        })
    }

    // glue: build col_id -> FieldType map for rowcodec decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(12);
        for c in [
            self.table_id,
            self.is_index,
            self.hist_id,
            self.distinct_count,
            self.version,
            self.null_count,
        ] {
            m.insert(c.id, &c.field_type);
        }
        for c in [
            self.cm_sketch,
            self.tot_col_size,
            self.stats_ver,
            self.correlation,
            self.flag,
            self.last_analyze_pos,
        ]
        .into_iter()
        .flatten()
        {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: convert decoded datum map into StatsHistogramRow
    fn decode(&self, row: &HashMap<i64, Datum>) -> Result<StatsHistogramRow, Error> {
        Ok(StatsHistogramRow {
            table_id: datum_i64_or(row, self.table_id.id, 0)?,
            is_index: datum_i64_or(row, self.is_index.id, 0)?,
            hist_id: datum_i64_or(row, self.hist_id.id, 0)?,
            distinct_count: datum_i64_or(row, self.distinct_count.id, 0)?,
            version: datum_u64_or(row, self.version.id, 0)?,
            null_count: datum_i64_or(row, self.null_count.id, 0)?,
            cm_sketch: self
                .cm_sketch
                .and_then(|c| datum_opt_bytes(row, c.id))
                .unwrap_or_default(),
            tot_col_size: match self.tot_col_size {
                Some(c) => datum_i64_or(row, c.id, 0)?,
                None => 0,
            },
            stats_ver: match self.stats_ver {
                Some(c) => datum_i64_or(row, c.id, 0)?,
                None => 0,
            },
            correlation: match self.correlation {
                Some(c) => datum_f64_or(row, c.id, 0.0)?,
                None => 0.0,
            },
            flag: match self.flag {
                Some(c) => datum_i64_or(row, c.id, 0)?,
                None => 0,
            },
            last_analyze_pos: self
                .last_analyze_pos
                .and_then(|c| datum_opt_bytes(row, c.id)),
        })
    }
}

struct StatsBucketCols<'a> {
    table_id: &'a ColumnInfo,
    is_index: &'a ColumnInfo,
    hist_id: &'a ColumnInfo,
    bucket_id: &'a ColumnInfo,
    count: &'a ColumnInfo,
    repeats: &'a ColumnInfo,
    lower_bound: &'a ColumnInfo,
    upper_bound: &'a ColumnInfo,
    ndv: Option<&'a ColumnInfo>,
}

impl<'a> StatsBucketCols<'a> {
    // glue: resolve live columns of mysql.stats_buckets
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            table_id: req_col(tbl, "table_id")?,
            is_index: req_col(tbl, "is_index")?,
            hist_id: req_col(tbl, "hist_id")?,
            bucket_id: req_col(tbl, "bucket_id")?,
            count: req_col(tbl, "count")?,
            repeats: req_col(tbl, "repeats")?,
            lower_bound: req_col(tbl, "lower_bound")?,
            upper_bound: req_col(tbl, "upper_bound")?,
            ndv: opt_col(tbl, "ndv"),
        })
    }

    // glue: build col_id -> FieldType map for rowcodec decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(9);
        for c in [
            self.table_id,
            self.is_index,
            self.hist_id,
            self.bucket_id,
            self.count,
            self.repeats,
            self.lower_bound,
            self.upper_bound,
        ] {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.ndv {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: convert decoded datum map into StatsBucketRow
    fn decode(&self, row: &HashMap<i64, Datum>) -> Result<StatsBucketRow, Error> {
        Ok(StatsBucketRow {
            table_id: datum_i64_or(row, self.table_id.id, 0)?,
            is_index: datum_i64_or(row, self.is_index.id, 0)?,
            hist_id: datum_i64_or(row, self.hist_id.id, 0)?,
            bucket_id: datum_i64_or(row, self.bucket_id.id, 0)?,
            count: datum_i64_or(row, self.count.id, 0)?,
            repeats: datum_i64_or(row, self.repeats.id, 0)?,
            lower_bound: datum_opt_bytes(row, self.lower_bound.id),
            upper_bound: datum_opt_bytes(row, self.upper_bound.id).unwrap_or_default(),
            ndv: match self.ndv {
                Some(c) => datum_i64_or(row, c.id, 0)?,
                None => 0,
            },
        })
    }
}

struct StatsTopNCols<'a> {
    table_id: &'a ColumnInfo,
    is_index: &'a ColumnInfo,
    hist_id: &'a ColumnInfo,
    value: &'a ColumnInfo,
    count: &'a ColumnInfo,
}

impl<'a> StatsTopNCols<'a> {
    // glue: resolve live columns of mysql.stats_top_n
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            table_id: req_col(tbl, "table_id")?,
            is_index: req_col(tbl, "is_index")?,
            hist_id: req_col(tbl, "hist_id")?,
            value: req_col(tbl, "value")?,
            count: req_col(tbl, "count")?,
        })
    }

    // glue: build col_id -> FieldType map for rowcodec decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(5);
        for c in [
            self.table_id,
            self.is_index,
            self.hist_id,
            self.value,
            self.count,
        ] {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: convert decoded datum map into StatsTopNRow
    fn decode(&self, row: &HashMap<i64, Datum>) -> Result<StatsTopNRow, Error> {
        Ok(StatsTopNRow {
            table_id: datum_i64_or(row, self.table_id.id, 0)?,
            is_index: datum_i64_or(row, self.is_index.id, 0)?,
            hist_id: datum_i64_or(row, self.hist_id.id, 0)?,
            value: datum_opt_bytes(row, self.value.id).unwrap_or_default(),
            count: datum_u64_or(row, self.count.id, 0)?,
        })
    }
}

struct StatsFMSketchCols<'a> {
    table_id: &'a ColumnInfo,
    is_index: &'a ColumnInfo,
    hist_id: &'a ColumnInfo,
    value: &'a ColumnInfo,
}

impl<'a> StatsFMSketchCols<'a> {
    // glue: resolve live columns of mysql.stats_fm_sketch
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            table_id: req_col(tbl, "table_id")?,
            is_index: req_col(tbl, "is_index")?,
            hist_id: req_col(tbl, "hist_id")?,
            value: req_col(tbl, "value")?,
        })
    }

    // glue: build col_id -> FieldType map for rowcodec decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(4);
        for c in [self.table_id, self.is_index, self.hist_id, self.value] {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: convert decoded datum map into StatsFMSketchRow
    fn decode(&self, row: &HashMap<i64, Datum>) -> Result<StatsFMSketchRow, Error> {
        Ok(StatsFMSketchRow {
            table_id: datum_i64_or(row, self.table_id.id, 0)?,
            is_index: datum_i64_or(row, self.is_index.id, 0)?,
            hist_id: datum_i64_or(row, self.hist_id.id, 0)?,
            value: datum_opt_bytes(row, self.value.id).unwrap_or_default(),
        })
    }
}

struct StatsExtendedCols<'a> {
    name: &'a ColumnInfo,
    tp: &'a ColumnInfo,
    table_id: &'a ColumnInfo,
    column_ids: &'a ColumnInfo,
    stats: &'a ColumnInfo,
    version: &'a ColumnInfo,
    status: &'a ColumnInfo,
}

impl<'a> StatsExtendedCols<'a> {
    // glue: resolve live columns of mysql.stats_extended
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            name: req_col(tbl, "name")?,
            tp: req_col(tbl, "type")?,
            table_id: req_col(tbl, "table_id")?,
            column_ids: req_col(tbl, "column_ids")?,
            stats: req_col(tbl, "stats")?,
            version: req_col(tbl, "version")?,
            status: req_col(tbl, "status")?,
        })
    }

    // glue: build col_id -> FieldType map for rowcodec decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(7);
        for c in [
            self.name,
            self.tp,
            self.table_id,
            self.column_ids,
            self.stats,
            self.version,
            self.status,
        ] {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: convert decoded datum map into (table_id, StatsExtendedRow)
    fn decode(&self, row: &HashMap<i64, Datum>) -> Result<(i64, StatsExtendedRow), Error> {
        let table_id = datum_i64_or(row, self.table_id.id, 0)?;
        let ext = StatsExtendedRow {
            name: datum_string_or(row, self.name.id),
            tp: datum_i64_or(row, self.tp.id, 0)? as u8,
            column_ids: datum_string_or(row, self.column_ids.id),
            stats: datum_string_or(row, self.stats.id),
            version: datum_u64_or(row, self.version.id, 0)?,
            status: datum_i64_or(row, self.status.id, 0)? as u8,
        };
        Ok((table_id, ext))
    }
}
