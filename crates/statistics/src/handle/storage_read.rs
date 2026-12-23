//! go-file: pkg/statistics/handle/storage/read.go
//! go-file: pkg/statistics/handle/storage/stats_read_writer.go
//!
//! Inverted read-only storage trait (`StatsStorageReader` / `StatsReadSnapshot`) and Go-faithful
//! statistics row decoders / assemblers (block D11.2, N0 rank 10).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::config;
use tidb_base::errors::trace;
use tidb_base::mysql;
use tidb_chunk::chunk::InitialCapacity;
use tidb_infoschema::InfoSchemaV2;
use tidb_kv::kv::{PriorityHigh, PriorityNormal};
use tidb_memory::tracker::{LabelForAnalyzeMemory, Tracker, new_tracker};
use tidb_model::{ColumnInfo, TableInfo, TableItemID};
use tidb_parser::types::{ETString, FieldType};
use tidb_types::binary_literal::{BinaryLiteral, new_binary_literal_from_uint};
use tidb_types::context::Context as TypesContext;
use tidb_types::datum::{Datum, new_bytes_datum};
use tidb_types::errors::{
    ErrDataTooLong, ErrPartitionColumnStatsMissing, ErrPartitionStatsMissing,
};

use crate::asyncload::AsyncLoadHistogramNeededItems;
use crate::cmsketch::{CMSketch, TopN, decode_cm_sketch, new_top_n};
use crate::column::{Column, empty_column};
use crate::fmsketch::{FMSketch, decode_fm_sketch};
use crate::histogram::{
    Histogram, Version0, Version1, new_histogram, new_stats_all_evicted_status,
    new_stats_full_load_status,
};
use crate::index::Index;
use crate::scalar::UTCWithAllowInvalidDateCtx;
use crate::table::{
    CacheItemMemoryUsage, ExtendedStatsDeleted, ExtendedStatsInited, ExtendedStatsItem, Table,
    new_col_and_index_existence_map, new_extended_stats_coll, new_hist_coll,
};

use super::cache::{CacheUpdate, StatsCacheImpl};
use super::logutil as statslogutil;
use super::util::{LeaseGetter, TableInfoGetterImpl};

const STATS_TYPE_CARDINALITY: u8 = 0;
const STATS_TYPE_CORRELATION: u8 = 2;

/// Decoded row from `mysql.stats_meta`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatsMetaRow {
    pub version: u64,
    pub table_id: i64,
    pub modify_count: i64,
    pub count: i64,
    pub snapshot: u64,
    pub last_stats_histograms_version: Option<u64>,
}

/// Decoded row from `mysql.stats_histograms`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StatsHistogramRow {
    pub table_id: i64,
    pub is_index: i64,
    pub hist_id: i64,
    pub distinct_count: i64,
    pub version: u64,
    pub null_count: i64,
    pub cm_sketch: Vec<u8>,
    pub tot_col_size: i64,
    pub stats_ver: i64,
    pub correlation: f64,
    pub flag: i64,
    pub last_analyze_pos: Option<Vec<u8>>,
}

/// Decoded row from `mysql.stats_buckets`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatsBucketRow {
    pub table_id: i64,
    pub is_index: i64,
    pub hist_id: i64,
    pub bucket_id: i64,
    pub count: i64,
    pub repeats: i64,
    pub lower_bound: Option<Vec<u8>>,
    pub upper_bound: Vec<u8>,
    pub ndv: i64,
}

/// Decoded row from `mysql.stats_top_n`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatsTopNRow {
    pub table_id: i64,
    pub is_index: i64,
    pub hist_id: i64,
    pub value: Vec<u8>,
    pub count: u64,
}

/// Decoded row from `mysql.stats_fm_sketch`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatsFMSketchRow {
    pub table_id: i64,
    pub is_index: i64,
    pub hist_id: i64,
    pub value: Vec<u8>,
}

/// Decoded row from `mysql.stats_extended`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatsExtendedRow {
    pub name: String,
    pub status: u8,
    pub tp: u8,
    pub column_ids: String,
    pub stats: String,
    pub version: u64,
}

/// Single consistent read-only KV snapshot over the 6 `mysql.stats_*` system tables.
///
/// Every read operation within one `InitStatsLite`, `InitStats` (including all concurrent
/// paging tasks), `StatsCacheImpl::update`, `LoadNeededHistograms`, or
/// `ReloadExtendedStatistics` call MUST share one [`StatsReadSnapshot`] instance so all
/// 6 tables are read at a single snapshot TS.
#[async_trait]
pub trait StatsReadSnapshot: Send + Sync {
    /// Returns the TSO of this consistent snapshot.
    // glue: snapshot TSO accessor for verification and diagnostics
    fn snapshot_ts(&self) -> u64;

    /// Reads all rows from `mysql.stats_meta`.
    // glue: SELECT version, table_id, modify_count, count, snapshot, last_stats_histograms_version FROM mysql.stats_meta
    async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error>;

    /// Reads rows from `mysql.stats_meta` with `version > last_version` (and optional
    /// sorted `table_ids` filter), ordered by `version` ascending.
    ///
    /// Implementations MUST use the `idx_ver` index range scan + handle lookup rather than
    /// a full table scan of `mysql.stats_meta`.
    // glue: incremental stats_meta scan via idx_ver
    async fn read_stats_meta_since(
        &self,
        last_version: u64,
        table_ids: Option<&[i64]>,
    ) -> Result<Vec<StatsMetaRow>, Error>;

    /// Reads the single `mysql.stats_meta` row for `table_id`.
    // glue: point lookup of mysql.stats_meta by table_id
    async fn read_stats_meta_by_table_id(
        &self,
        table_id: i64,
    ) -> Result<Option<StatsMetaRow>, Error>;

    /// Reads rows from `mysql.stats_histograms`, optionally bounded to
    /// `table_id >= start && table_id < end`, ordered by `table_id` ascending.
    // glue: full or paged mysql.stats_histograms scan
    async fn read_stats_histograms(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsHistogramRow>, Error>;

    /// Reads all `mysql.stats_histograms` rows for `table_id`.
    // glue: mysql.stats_histograms scan for one table_id
    async fn read_stats_histograms_by_table_id(
        &self,
        table_id: i64,
    ) -> Result<Vec<StatsHistogramRow>, Error>;

    /// Reads a single `mysql.stats_histograms` row for `(table_id, is_index, hist_id)`.
    // glue: point lookup in mysql.stats_histograms
    async fn read_stats_histogram_meta(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Option<StatsHistogramRow>, Error>;

    /// Checks whether at least one `mysql.stats_histograms` row exists for `(table_id, is_index[, hist_id])`.
    // glue: existence probe in mysql.stats_histograms
    async fn read_stats_histogram_exists(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: Option<i64>,
    ) -> Result<bool, Error>;

    /// Reads all index (`is_index = 1`) rows from `mysql.stats_buckets`, optionally bounded
    /// to `table_id >= start && table_id < end`, ordered by `(table_id, hist_id, bucket_id)`.
    // glue: full or paged mysql.stats_buckets scan for indexes
    async fn read_stats_buckets_for_indexes(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsBucketRow>, Error>;

    /// Reads `mysql.stats_buckets` rows for `(table_id, is_index, hist_id)` ordered by `bucket_id`.
    // glue: mysql.stats_buckets scan for one column or index
    async fn read_stats_buckets(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
        priority: isize,
    ) -> Result<Vec<StatsBucketRow>, Error>;

    /// Reads all index (`is_index = 1`) rows from `mysql.stats_top_n`, optionally bounded
    /// to `table_id >= start && table_id < end`, ordered by `table_id`.
    // glue: full or paged mysql.stats_top_n scan for indexes
    async fn read_stats_top_n_for_indexes(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsTopNRow>, Error>;

    /// Reads `mysql.stats_top_n` rows for `(table_id, is_index, hist_id)`.
    // glue: mysql.stats_top_n scan for one column or index
    async fn read_stats_top_n(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Vec<StatsTopNRow>, Error>;

    /// Reads all rows from `mysql.stats_fm_sketch`.
    // glue: full mysql.stats_fm_sketch scan
    async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error>;

    /// Reads the `mysql.stats_fm_sketch` value blob for `(table_id, is_index, hist_id)`.
    // glue: point lookup in mysql.stats_fm_sketch
    async fn read_stats_fm_sketch(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Option<Vec<u8>>, Error>;

    /// Reads `mysql.stats_extended` rows for `table_id` with `version > last_version`
    /// and status in `{Inited, Analyzed, Deleted}`.
    // glue: mysql.stats_extended scan for one table
    async fn read_stats_extended(
        &self,
        table_id: i64,
        last_version: u64,
    ) -> Result<Vec<StatsExtendedRow>, Error>;

    /// Reads all locked `table_id`s from `mysql.stats_table_locked`.
    // glue: SELECT table_id FROM mysql.stats_table_locked
    async fn read_stats_table_locked(&self) -> Result<Vec<i64>, Error> {
        Ok(Vec::new())
    }
}

/// Inverted read-only storage provider trait (defined in `tidb-statistics` rank 10,
/// implemented in `tidb-domain` rank 12 over direct `tidb-tablecodec` KV snapshot reads).
#[async_trait]
pub trait StatsStorageReader: Send + Sync {
    /// Acquires ONE consistent read-only KV snapshot (using `snapshot_ts` if `Some(ts)`
    /// with `ts > 0`, otherwise fetching a fresh TSO from the store).
    // glue: acquire single consistent KV snapshot for a stats load operation
    async fn open_snapshot(
        &self,
        snapshot_ts: Option<u64>,
    ) -> Result<Arc<dyn StatsReadSnapshot>, Error>;
}

// glue: decode TopN directly from typed StatsTopNRow slice
fn decode_top_n_rows(top_n_rows: &[StatsTopNRow]) -> Option<TopN> {
    if top_n_rows.is_empty() {
        return None;
    }
    let mut top_n = new_top_n(top_n_rows.len());
    for row in top_n_rows {
        top_n.append_top_n(row.value.clone(), row.count);
    }
    top_n.sort();
    Some(top_n)
}

// glue: decode CMSketch + TopN from raw bytes and typed StatsTopNRow slice
fn decode_cm_sketch_and_top_n_rows(
    data: Option<&[u8]>,
    top_n_rows: &[StatsTopNRow],
) -> Result<(Option<CMSketch>, Option<TopN>), Error> {
    if data.is_none() && top_n_rows.is_empty() {
        return Ok((None, None));
    }
    let bytes = data.unwrap_or(&[]);
    if bytes.is_empty() {
        return Ok((None, decode_top_n_rows(top_n_rows)));
    }
    let cm = decode_cm_sketch(bytes).map_err(trace)?;
    Ok((cm, decode_top_n_rows(top_n_rows)))
}

// glue: convert optional last_analyze_pos bytes to Datum matching chunk.Row.GetDatum(..., TypeBlob)
pub(crate) fn last_analyze_pos_datum(bytes: Option<&[u8]>) -> Datum {
    match bytes {
        Some(b) => new_bytes_datum(b.to_vec()),
        None => Datum::default(),
    }
}

/// StatsMetaCountAndModifyCount reads count and modify_count for the given table from mysql.stats_meta.
// go: pkg/statistics/handle/storage/read.go StatsMetaCountAndModifyCount L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn stats_meta_count_and_modify_count(
    snap: &dyn StatsReadSnapshot,
    table_id: i64,
) -> Result<(i64, i64, bool), Error> {
    stats_meta_count_and_modify_count_inner(snap, table_id, false).await
}

/// StatsMetaCountAndModifyCountForUpdate reads count and modify_count with lock (blocked on read-only node).
// go: pkg/statistics/handle/storage/read.go StatsMetaCountAndModifyCountForUpdate L2 (read-only node blocks FOR UPDATE via statsMetaCountAndModifyCount)
pub async fn stats_meta_count_and_modify_count_for_update(
    snap: &dyn StatsReadSnapshot,
    table_id: i64,
) -> Result<(i64, i64, bool), Error> {
    stats_meta_count_and_modify_count_inner(snap, table_id, true).await
}

// go: pkg/statistics/handle/storage/read.go statsMetaCountAndModifyCount L2 (uses StatsReadSnapshot; blocks FOR UPDATE on read-only node)
async fn stats_meta_count_and_modify_count_inner(
    snap: &dyn StatsReadSnapshot,
    table_id: i64,
    for_update: bool,
) -> Result<(i64, i64, bool), Error> {
    if for_update {
        return Err(blocked(
            "X",
            "SELECT ... FOR UPDATE on mysql.stats_meta is a write-path lock unavailable on a read-only node",
        ));
    }
    let row = snap.read_stats_meta_by_table_id(table_id).await?;
    let Some(row) = row else {
        return Ok((0, 0, true));
    };
    Ok((row.count, row.modify_count, false))
}

/// HistMetaFromStorageWithHighPriority reads the meta info of the histogram from the storage.
// go: pkg/statistics/handle/storage/read.go HistMetaFromStorageWithHighPriority L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn hist_meta_from_storage_with_high_priority(
    snap: &dyn StatsReadSnapshot,
    item: &TableItemID,
    possible_col_info: Option<&ColumnInfo>,
) -> Result<Option<(Histogram, Datum, i64, i64)>, Error> {
    let (is_index, tp) = if item.is_index {
        (1i64, Arc::new(FieldType::new(mysql::TypeBlob)))
    } else {
        let col = possible_col_info.ok_or_else(|| {
            tidb_base::errors::new("possibleColInfo is nil for non-index histogram meta")
        })?;
        (0i64, Arc::new(col.field_type.clone()))
    };
    let Some(row) = snap
        .read_stats_histogram_meta(item.table_id, is_index, item.id)
        .await?
    else {
        return Ok(None);
    };
    let mut hist = new_histogram(
        item.id,
        row.distinct_count,
        row.null_count,
        row.version,
        tp,
        InitialCapacity,
        row.tot_col_size,
    );
    hist.correlation = row.correlation;
    let last_pos = last_analyze_pos_datum(row.last_analyze_pos.as_deref());
    Ok(Some((hist, last_pos, row.stats_ver, row.flag)))
}

/// HistogramFromStorageWithPriority wraps histogram bucket loading with the given kv.Priority.
// go: pkg/statistics/handle/storage/read.go HistogramFromStorageWithPriority L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
#[allow(clippy::too_many_arguments)]
pub async fn histogram_from_storage_with_priority(
    snap: &dyn StatsReadSnapshot,
    table_id: i64,
    col_id: i64,
    tp: &FieldType,
    distinct: i64,
    is_index: i64,
    ver: u64,
    null_count: i64,
    tot_col_size: i64,
    corr: f64,
    priority: isize,
) -> Result<Histogram, Error> {
    let rows = snap
        .read_stats_buckets(table_id, is_index, col_id, priority)
        .await?;
    let bucket_size = rows.len();
    let mut hg = new_histogram(
        col_id,
        distinct,
        null_count,
        ver,
        Arc::new(tp.clone()),
        bucket_size,
        tot_col_size,
    );
    hg.correlation = corr;
    let mut total_count = 0i64;
    let mut convert_tp = tp.clone();
    for row in rows {
        let count = row.count;
        let repeats = row.repeats;
        let (lower_bound, upper_bound) = if is_index == 1 {
            let lo = match row.lower_bound {
                Some(b) => new_bytes_datum(b),
                None => Datum::default(),
            };
            (lo, new_bytes_datum(row.upper_bound))
        } else {
            // For new collation data, the collate key might be longer than FieldType.flen.
            // Switch string types (except Enum/Set) to TypeBlob matching Go storage/read.go:161.
            if convert_tp.eval_type() == ETString
                && convert_tp.get_type() != mysql::TypeEnum
                && convert_tp.get_type() != mysql::TypeSet
            {
                convert_tp = FieldType::new(mysql::TypeBlob);
            }
            let d_lo = match row.lower_bound {
                Some(b) => new_bytes_datum(b),
                None => Datum::default(),
            };
            let lo = convert_bound_from_blob(&UTCWithAllowInvalidDateCtx, d_lo, &convert_tp)
                .map_err(trace)?;
            let d_hi = new_bytes_datum(row.upper_bound);
            let hi = convert_bound_from_blob(&UTCWithAllowInvalidDateCtx, d_hi, &convert_tp)
                .map_err(trace)?;
            (lo, hi)
        };
        total_count += count;
        hg.append_bucket_with_ndv(&lower_bound, &upper_bound, total_count, repeats, row.ndv);
    }
    hg.pre_calculate_scalar();
    Ok(hg)
}

/// CMSketchAndTopNFromStorageWithHighPriority reads CMSketch and TopN from storage.
// go: pkg/statistics/handle/storage/read.go CMSketchAndTopNFromStorageWithHighPriority L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn cm_sketch_and_top_n_from_storage_with_high_priority(
    snap: &dyn StatsReadSnapshot,
    tbl_id: i64,
    is_index: i64,
    hist_id: i64,
    stats_ver: i64,
) -> Result<(Option<CMSketch>, Option<TopN>), Error> {
    let top_n_rows = snap.read_stats_top_n(tbl_id, is_index, hist_id).await?;
    // If we are on version higher than 1, don't read Count-Min Sketch.
    if stats_ver > Version1 {
        return decode_cm_sketch_and_top_n_rows(None, &top_n_rows);
    }
    let meta = snap
        .read_stats_histogram_meta(tbl_id, is_index, hist_id)
        .await?;
    let Some(row) = meta else {
        return decode_cm_sketch_and_top_n_rows(None, &top_n_rows);
    };
    decode_cm_sketch_and_top_n_rows(Some(&row.cm_sketch), &top_n_rows)
}

/// CMSketchFromStorage reads CMSketch from storage.
// go: pkg/statistics/handle/storage/read.go CMSketchFromStorage L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn cm_sketch_from_storage(
    snap: &dyn StatsReadSnapshot,
    tbl_id: i64,
    is_index: i64,
    hist_id: i64,
) -> Result<Option<CMSketch>, Error> {
    let Some(row) = snap
        .read_stats_histogram_meta(tbl_id, is_index, hist_id)
        .await?
    else {
        return Ok(None);
    };
    decode_cm_sketch(&row.cm_sketch)
}

/// TopNFromStorage reads TopN from storage.
// go: pkg/statistics/handle/storage/read.go TopNFromStorage L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn top_n_from_storage(
    snap: &dyn StatsReadSnapshot,
    tbl_id: i64,
    is_index: i64,
    hist_id: i64,
) -> Result<Option<TopN>, Error> {
    let rows = snap.read_stats_top_n(tbl_id, is_index, hist_id).await?;
    if rows.is_empty() {
        return Ok(None);
    }
    Ok(decode_top_n_rows(&rows))
}

/// FMSketchFromStorage reads FMSketch from storage.
// go: pkg/statistics/handle/storage/read.go FMSketchFromStorage L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn fm_sketch_from_storage(
    snap: &dyn StatsReadSnapshot,
    tbl_id: i64,
    is_index: i64,
    hist_id: i64,
) -> Result<Option<FMSketch>, Error> {
    let Some(bytes) = snap.read_stats_fm_sketch(tbl_id, is_index, hist_id).await? else {
        return Ok(None);
    };
    decode_fm_sketch(Some(&bytes))
}

/// CheckSkipPartition checks if we can skip loading the partition.
// go: pkg/statistics/handle/storage/read.go CheckSkipPartition L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn check_skip_partition(
    snap: &dyn StatsReadSnapshot,
    tbl_id: i64,
    is_index: i64,
) -> Result<(), Error> {
    let exists = snap
        .read_stats_histogram_exists(tbl_id, is_index, None)
        .await?;
    if !exists {
        return Err(ErrPartitionStatsMissing.clone());
    }
    Ok(())
}

/// CheckSkipColumnPartiion checks if we can skip loading the partition column.
// go: pkg/statistics/handle/storage/read.go CheckSkipColumnPartiion L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn check_skip_column_partition(
    snap: &dyn StatsReadSnapshot,
    tbl_id: i64,
    is_index: i64,
    hist_id: i64,
) -> Result<(), Error> {
    let exists = snap
        .read_stats_histogram_exists(tbl_id, is_index, Some(hist_id))
        .await?;
    if !exists {
        return Err(ErrPartitionColumnStatsMissing.clone());
    }
    Ok(())
}

/// ExtendedStatsFromStorage reads extended stats from storage.
// go: pkg/statistics/handle/storage/read.go ExtendedStatsFromStorage L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL; preserves N13 copy-on-write on Table.extended_stats)
pub async fn extended_stats_from_storage(
    snap: &dyn StatsReadSnapshot,
    mut table: Table,
    table_id: i64,
    load_all: bool,
) -> Result<Table, Error> {
    let mut last_version = 0u64;
    let mut ext = if let Some(existing) = &table.extended_stats
        && !load_all
    {
        last_version = existing.last_update_version;
        (**existing).clone()
    } else {
        new_extended_stats_coll()
    };

    let rows = match snap.read_stats_extended(table_id, last_version).await {
        Ok(r) if !r.is_empty() => r,
        // Match Go storage/read.go:265 (`if err != nil || len(rows) == 0 { return table, nil }`).
        _ => {
            table.extended_stats = Some(Arc::new(ext));
            return Ok(table);
        }
    };

    for row in rows {
        last_version = last_version.max(row.version);
        if row.status == ExtendedStatsDeleted || row.status == ExtendedStatsInited {
            ext.stats.remove(&row.name);
        } else {
            let col_ids: Vec<i64> = match serde_json::from_str(&row.column_ids) {
                Ok(ids) => ids,
                Err(e) => {
                    let err = tidb_base::errors::new(e.to_string());
                    tidb_base::log_error!(
                        "decode column IDs failed",
                        "category" => "stats",
                        "column_ids" => row.column_ids.as_str(),
                        "error" => &err
                    );
                    return Err(err);
                }
            };
            let mut item = ExtendedStatsItem {
                tp: row.tp,
                col_ids,
                scalar_vals: 0.0,
                string_vals: String::new(),
            };
            if item.tp == STATS_TYPE_CARDINALITY || item.tp == STATS_TYPE_CORRELATION {
                if !row.stats.is_empty() {
                    item.scalar_vals = match row.stats.parse::<f64>() {
                        Ok(v) => v,
                        Err(e) => {
                            let err = tidb_base::errors::new(e.to_string());
                            tidb_base::log_error!(
                                "parse scalar stats failed",
                                "category" => "stats",
                                "stats" => row.stats.as_str(),
                                "error" => &err
                            );
                            return Err(err);
                        }
                    };
                }
            } else {
                item.string_vals = row.stats;
            }
            ext.stats.insert(row.name, Arc::new(item));
        }
    }
    ext.last_update_version = last_version;
    table.extended_stats = Some(Arc::new(ext));
    Ok(table)
}

// go: pkg/statistics/handle/storage/read.go indexStatsFromStorage L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
async fn index_stats_from_storage(
    snap: &dyn StatsReadSnapshot,
    row: &StatsHistogramRow,
    table: &mut Table,
    table_info: &TableInfo,
    load_all: bool,
    lease: Duration,
    tracker: Option<&Arc<Tracker>>,
) -> Result<(), Error> {
    let hist_id = row.hist_id;
    let distinct = row.distinct_count;
    let hist_ver = row.version;
    let null_count = row.null_count;
    let stats_ver = row.stats_ver;
    let flag = row.flag;
    let last_analyze_pos = last_analyze_pos_datum(row.last_analyze_pos.as_deref());
    let mut idx = table.get_idx(hist_id).map(Arc::clone);

    let indices = table_info.indices.as_deref().unwrap_or(&[]);
    for idx_info in indices {
        if hist_id != idx_info.id {
            continue;
        }
        if let Some(ex) = table.col_and_idx_existence_map.as_mut() {
            Arc::make_mut(ex).insert_index(idx_info.id, stats_ver != Version0);
        }
        if stats_ver != Version0 {
            table.stats_ver = stats_ver as isize;
            table.last_analyze_version = table.last_analyze_version.max(hist_ver);
        }
        let lite_init_stats = config::get_global_config().performance.lite_init_stats;
        let not_need_load = !lease.is_zero()
            && match &idx {
                None => true,
                Some(cur) => {
                    (!cur.is_stats_initialized() || cur.stats_loaded_status.is_all_evicted())
                        && cur.histogram.last_update_version < hist_ver
                }
            }
            && !load_all
            && lite_init_stats;
        if not_need_load {
            if idx.is_none() {
                return Ok(());
            }
            let hg = new_histogram(
                hist_id,
                distinct,
                null_count,
                hist_ver,
                Arc::new(FieldType::new(mysql::TypeBlob)),
                0,
                0,
            );
            let mut new_idx = Index::with_histogram(hg);
            new_idx.stats_ver = stats_ver;
            new_idx.info = Some(Arc::clone(idx_info));
            new_idx.flag = flag;
            new_idx.physical_id = table.physical_id;
            if new_idx.is_analyzed() {
                new_idx.stats_loaded_status = new_stats_all_evicted_status();
            }
            new_idx.last_analyze_pos = last_analyze_pos;
            idx = Some(Arc::new(new_idx));
            break;
        }
        let should_reload = match &idx {
            None => true,
            Some(cur) => cur.histogram.last_update_version < hist_ver || load_all,
        };
        if should_reload {
            let blob_tp = FieldType::new(mysql::TypeBlob);
            let hg = histogram_from_storage_with_priority(
                snap,
                table.physical_id,
                hist_id,
                &blob_tp,
                distinct,
                1,
                hist_ver,
                null_count,
                0,
                0.0,
                PriorityNormal,
            )
            .await
            .map_err(trace)?;
            let (cms, top_n) = cm_sketch_and_top_n_from_storage_with_high_priority(
                snap,
                table.physical_id,
                1,
                idx_info.id,
                stats_ver,
            )
            .await
            .map_err(trace)?;
            let fm_sketch = if load_all {
                fm_sketch_from_storage(snap, table.physical_id, 1, hist_id)
                    .await
                    .map_err(trace)?
            } else {
                None
            };
            let mut new_idx = Index::with_histogram(hg);
            new_idx.cm_sketch = cms.map(Arc::new);
            new_idx.top_n = top_n.map(Arc::new);
            new_idx.fm_sketch = fm_sketch.map(Arc::new);
            new_idx.info = Some(Arc::clone(idx_info));
            new_idx.stats_ver = stats_ver;
            new_idx.flag = flag;
            new_idx.physical_id = table.physical_id;
            if stats_ver != Version0 {
                new_idx.stats_loaded_status = new_stats_full_load_status();
            }
            new_idx.last_analyze_pos = last_analyze_pos;
            idx = Some(Arc::new(new_idx));
        }
        break;
    }

    if let Some(loaded_idx) = idx {
        if let Some(tr) = tracker {
            let _ = tr.consume(loaded_idx.memory_usage().total_memory_usage());
        }
        table.set_idx(hist_id, loaded_idx);
    } else {
        tidb_base::log_debug!(
            "we cannot find index id in table info. It may be deleted.",
            "indexID" => hist_id,
            "table" => table_info.name.o.as_str()
        );
    }
    Ok(())
}

// go: pkg/statistics/handle/storage/read.go columnStatsFromStorage L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
async fn column_stats_from_storage(
    snap: &dyn StatsReadSnapshot,
    row: &StatsHistogramRow,
    table: &mut Table,
    table_info: &TableInfo,
    load_all: bool,
    lease: Duration,
    tracker: Option<&Arc<Tracker>>,
) -> Result<(), Error> {
    let hist_id = row.hist_id;
    let distinct = row.distinct_count;
    let hist_ver = row.version;
    let null_count = row.null_count;
    let tot_col_size = row.tot_col_size;
    let stats_ver = row.stats_ver;
    let correlation = row.correlation;
    let flag = row.flag;
    let last_analyze_pos = last_analyze_pos_datum(row.last_analyze_pos.as_deref());
    let mut col = table.get_col(hist_id).map(Arc::clone);

    let cols = table_info.columns.as_deref().unwrap_or(&[]);
    for col_info in cols {
        if hist_id != col_info.id {
            continue;
        }
        if let Some(ex) = table.col_and_idx_existence_map.as_mut() {
            Arc::make_mut(ex).insert_col(
                hist_id,
                stats_ver != Version0 || distinct > 0 || null_count > 0,
            );
        }
        if stats_ver != Version0 {
            table.stats_ver = stats_ver as isize;
            table.last_analyze_version = table.last_analyze_version.max(hist_ver);
        }
        let is_handle =
            table_info.pk_is_handle && mysql::has_pri_key_flag(col_info.field_type.get_flag());
        let lite_init_stats = config::get_global_config().performance.lite_init_stats;
        let not_need_load = !lease.is_zero()
            && (!is_handle || lite_init_stats)
            && match &col {
                None => true,
                Some(cur) => {
                    (!cur.is_stats_initialized() || cur.stats_loaded_status.is_all_evicted())
                        && cur.histogram.last_update_version < hist_ver
                }
            }
            && !load_all;
        if not_need_load {
            if col.is_none() {
                return Ok(());
            }
            let mut hg = new_histogram(
                hist_id,
                distinct,
                null_count,
                hist_ver,
                Arc::new(col_info.field_type.clone()),
                0,
                tot_col_size,
            );
            hg.correlation = correlation;
            let mut new_col = Column::with_histogram(hg);
            new_col.physical_id = table.physical_id;
            new_col.info = Some(Arc::clone(col_info));
            new_col.is_handle = is_handle;
            new_col.flag = flag;
            new_col.stats_ver = stats_ver;
            if new_col.stats_available() {
                new_col.stats_loaded_status = new_stats_all_evicted_status();
            }
            new_col.last_analyze_pos = last_analyze_pos;
            col = Some(Arc::new(new_col));
            break;
        }
        let should_reload = match &col {
            None => true,
            Some(cur) => cur.histogram.last_update_version < hist_ver || load_all,
        };
        if should_reload {
            let hg = histogram_from_storage_with_priority(
                snap,
                table.physical_id,
                hist_id,
                &col_info.field_type,
                distinct,
                0,
                hist_ver,
                null_count,
                tot_col_size,
                correlation,
                PriorityNormal,
            )
            .await
            .map_err(trace)?;
            let (cms, top_n) = cm_sketch_and_top_n_from_storage_with_high_priority(
                snap,
                table.physical_id,
                0,
                col_info.id,
                stats_ver,
            )
            .await
            .map_err(trace)?;
            let fm_sketch = if load_all {
                fm_sketch_from_storage(snap, table.physical_id, 0, hist_id)
                    .await
                    .map_err(trace)?
            } else {
                None
            };
            let mut new_col = Column::with_histogram(hg);
            new_col.physical_id = table.physical_id;
            new_col.info = Some(Arc::clone(col_info));
            new_col.cm_sketch = cms.map(Arc::new);
            new_col.top_n = top_n.map(Arc::new);
            new_col.fm_sketch = fm_sketch.map(Arc::new);
            new_col.is_handle = is_handle;
            new_col.flag = flag;
            new_col.stats_ver = stats_ver;
            if new_col.stats_available() {
                new_col.stats_loaded_status = new_stats_full_load_status();
            }
            new_col.last_analyze_pos = last_analyze_pos;
            col = Some(Arc::new(new_col));
            break;
        }
        if let Some(cur) = &col
            && cur.histogram.tot_col_size != tot_col_size
        {
            let mut new_col = cur.copy();
            new_col.histogram.tot_col_size = tot_col_size;
            col = Some(Arc::new(new_col));
        }
        break;
    }

    if let Some(loaded_col) = col {
        if let Some(tr) = tracker {
            let _ = tr.consume(loaded_col.memory_usage().total_memory_usage());
        }
        let col_id = loaded_col.histogram.id;
        table.set_col(col_id, loaded_col);
    } else {
        tidb_base::log_debug!(
            "we cannot find column in table info now. It may be deleted",
            "colID" => hist_id,
            "table" => table_info.name.o.as_str()
        );
    }
    Ok(())
}

/// TableStatsFromStorage loads table stats info from storage using an already-open consistent snapshot.
// go: pkg/statistics/handle/storage/read.go TableStatsFromStorage L2 (uses single StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn table_stats_from_storage_with_snap(
    snap: &dyn StatsReadSnapshot,
    table_info: &TableInfo,
    table_id: i64,
    load_all: bool,
    snapshot: u64,
    lease: Duration,
    existing: Option<&Table>,
) -> Result<Option<Table>, Error> {
    let tracker = new_tracker(LabelForAnalyzeMemory, -1);
    let mut table = match existing {
        Some(ex) if snapshot == 0 => ex.copy(),
        _ => {
            let cols_len = table_info.columns.as_deref().map_or(0, |c| c.len());
            let idxs_len = table_info.indices.as_deref().map_or(0, |i| i.len());
            Table {
                hist_coll: new_hist_coll(table_id, true, 0, 0, 4, 4),
                col_and_idx_existence_map: Some(Arc::new(new_col_and_index_existence_map(
                    cols_len, idxs_len,
                ))),
                ..Table::default()
            }
        }
    };
    table.pseudo = false;

    let (realtime_count, modify_count, is_null) =
        stats_meta_count_and_modify_count(snap, table_id).await?;
    if is_null {
        return Ok(None);
    }
    table.modify_count = modify_count;
    table.realtime_count = realtime_count;

    let rows = snap.read_stats_histograms_by_table_id(table_id).await?;
    if rows.is_empty() {
        return Ok(Some(table));
    }
    for row in &rows {
        if row.is_index > 0 {
            index_stats_from_storage(
                snap,
                row,
                &mut table,
                table_info,
                load_all,
                lease,
                Some(&tracker),
            )
            .await?;
        } else {
            column_stats_from_storage(
                snap,
                row,
                &mut table,
                table_info,
                load_all,
                lease,
                Some(&tracker),
            )
            .await?;
        }
    }
    // If DROP STATS executes, reset the table stats version to 0.
    if table.stats_ver != Version0 as isize {
        let mut all_zero = true;
        table.for_each_column_immutable(|_, c| {
            if c.stats_ver != Version0 {
                all_zero = false;
                return true;
            }
            false
        });
        table.for_each_index_immutable(|_, idx| {
            if idx.stats_ver != Version0 {
                all_zero = false;
                return true;
            }
            false
        });
        if all_zero {
            table.stats_ver = Version0 as isize;
        }
    }
    let table = extended_stats_from_storage(snap, table, table_id, load_all).await?;
    Ok(Some(table))
}

/// LoadHistogram loads a single column or index histogram from storage.
// go: pkg/statistics/handle/storage/read.go LoadHistogram L2 (reads via StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn load_histogram(
    snap: &dyn StatsReadSnapshot,
    table_id: i64,
    is_index: i64,
    hist_id: i64,
    table_info: &TableInfo,
) -> Result<Option<Histogram>, Error> {
    let Some(row) = snap
        .read_stats_histogram_meta(table_id, is_index, hist_id)
        .await?
    else {
        return Ok(None);
    };
    if is_index == 0 {
        let mut tp = FieldType::default();
        for col_info in table_info.columns.as_deref().unwrap_or(&[]) {
            if hist_id == col_info.id {
                tp = col_info.field_type.clone();
                break;
            }
        }
        let hg = histogram_from_storage_with_priority(
            snap,
            table_id,
            hist_id,
            &tp,
            row.distinct_count,
            is_index,
            row.version,
            row.null_count,
            row.tot_col_size,
            row.correlation,
            PriorityNormal,
        )
        .await?;
        return Ok(Some(hg));
    }
    let blob_tp = FieldType::new(mysql::TypeBlob);
    let hg = histogram_from_storage_with_priority(
        snap,
        table_id,
        hist_id,
        &blob_tp,
        row.distinct_count,
        is_index,
        row.version,
        row.null_count,
        0,
        0.0,
        PriorityNormal,
    )
    .await?;
    Ok(Some(hg))
}

/// LoadNeededHistograms loads histograms for all items currently queued in `AsyncLoadHistogramNeededItems`.
// go: pkg/statistics/handle/storage/read.go LoadNeededHistograms L2 (uses single StatsReadSnapshot instead of SysSessionPool SQL)
pub async fn load_needed_histograms(
    snap: &dyn StatsReadSnapshot,
    is: &InfoSchemaV2,
    stats_cache: &StatsCacheImpl,
    table_info_getter: &TableInfoGetterImpl,
    load_fm_sketch: bool,
) -> Result<(), Error> {
    let items = AsyncLoadHistogramNeededItems.all_items();
    for item in items {
        let res = if !item.table_item_id.is_index {
            load_needed_column_histograms(
                snap,
                is,
                stats_cache,
                table_info_getter,
                item.table_item_id.clone(),
                load_fm_sketch,
                item.full_load,
            )
            .await
        } else {
            // Index is always full load.
            load_needed_index_histograms(
                snap,
                is,
                stats_cache,
                table_info_getter,
                item.table_item_id.clone(),
                load_fm_sketch,
            )
            .await
        };
        if let Err(err) = res {
            if statslogutil::stats_sample_logger().should_emit(
                tidb_base::structured_log::LogLevel::Error,
                "load needed histogram failed",
            ) {
                tidb_base::log_error!(
                    "load needed histogram failed",
                    "category" => "stats",
                    "error" => &err,
                    "tableID" => item.table_item_id.table_id,
                    "histID" => item.table_item_id.id,
                    "isIndex" => item.table_item_id.is_index,
                    "IsSyncLoadFailed" => item.table_item_id.is_sync_load_failed,
                    "fullLoad" => item.full_load
                );
            }
            return Err(trace(err));
        }
    }
    Ok(())
}

/// CleanFakeItemsForShowHistInFlights cleans invalid inserted items from the async-load queue.
// go: pkg/statistics/handle/storage/read.go CleanFakeItemsForShowHistInFlights L1
pub fn clean_fake_items_for_show_hist_in_flights(stats_cache: &StatsCacheImpl) -> usize {
    let items = AsyncLoadHistogramNeededItems.all_items();
    let mut really_needed = 0usize;
    for item in items {
        let Some(tbl) = stats_cache.get(item.table_item_id.table_id) else {
            AsyncLoadHistogramNeededItems.delete(&item.table_item_id);
            continue;
        };
        let load_needed = if item.table_item_id.is_index {
            tbl.index_is_load_needed(item.table_item_id.id).1
        } else {
            let (_, needed, analyzed) =
                tbl.column_is_load_needed(item.table_item_id.id, item.full_load);
            needed && analyzed
        };
        if !load_needed {
            AsyncLoadHistogramNeededItems.delete(&item.table_item_id);
            continue;
        }
        really_needed += 1;
    }
    really_needed
}

// go: pkg/statistics/handle/storage/read.go loadNeededColumnHistograms L2 (reads via StatsReadSnapshot; copies Table before updating cache per N13)
async fn load_needed_column_histograms(
    snap: &dyn StatsReadSnapshot,
    is: &InfoSchemaV2,
    stats_cache: &StatsCacheImpl,
    table_info_getter: &TableInfoGetterImpl,
    col: TableItemID,
    load_fm_sketch: bool,
    full_load: bool,
) -> Result<(), Error> {
    // Internal pseudo columns (e.g. _tidb_rowid with ID -1) do not have stats.
    if col.id <= 0 {
        AsyncLoadHistogramNeededItems.delete(&col);
        return Ok(());
    }
    let Some(stats_tbl) = stats_cache.get(col.table_id) else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Table statistics item not found, possibly due to table being dropped",
        ) {
            tidb_base::log_info!(
                "Table statistics item not found, possibly due to table being dropped",
                "category" => "stats",
                "tableID" => col.table_id,
                "columnID" => col.id
            );
        }
        return Ok(());
    };
    let Some(tbl) = table_info_getter.table_info_by_id(is, col.table_id).await else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Table information not found, possibly due to table being dropped",
        ) {
            tidb_base::log_info!(
                "Table information not found, possibly due to table being dropped",
                "category" => "stats",
                "tableID" => col.table_id,
                "columnID" => col.id
            );
        }
        return Ok(());
    };
    let tbl_info = tbl.meta();
    let Some(col_info) = tbl_info.get_column_by_id(col.id) else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Column information not found, possibly due to column being dropped",
        ) {
            tidb_base::log_info!(
                "Column information not found, possibly due to column being dropped",
                "category" => "stats",
                "tableID" => col.table_id,
                "columnID" => col.id
            );
        }
        AsyncLoadHistogramNeededItems.delete(&col);
        return Ok(());
    };

    let (_, load_needed, analyzed) = stats_tbl.column_is_load_needed(col.id, true);
    if !load_needed || !analyzed {
        if load_needed && !analyzed {
            let fake_col = empty_column(tbl_info.id, tbl_info.pk_is_handle, col_info);
            let mut updated = stats_tbl.copy();
            updated.set_col(col.id, Arc::new(fake_col));
            stats_cache.update_stats_cache(CacheUpdate {
                updated: vec![Arc::new(updated)],
                ..CacheUpdate::default()
            });
        }
        AsyncLoadHistogramNeededItems.delete(&col);
        return Ok(());
    }

    let meta_res =
        hist_meta_from_storage_with_high_priority(snap, &col, Some(col_info.as_ref())).await;
    let Some((mut hg, _last_pos, stats_ver, _flag)) = (match meta_res {
        Ok(v) => v,
        Err(err) => {
            AsyncLoadHistogramNeededItems.delete(&col);
            return Err(err);
        }
    }) else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Warn,
            "Histogram not found, possibly due to DDL event is not handled, please consider analyze the table",
        ) {
            tidb_base::log_warn!(
                "Histogram not found, possibly due to DDL event is not handled, please consider analyze the table",
                "category" => "stats",
                "tableID" => col.table_id,
                "columnID" => col.id
            );
        }
        AsyncLoadHistogramNeededItems.delete(&col);
        return Ok(());
    };

    let mut cms: Option<CMSketch> = None;
    let mut top_n: Option<TopN> = None;
    let mut fms: Option<FMSketch> = None;
    if full_load {
        hg = histogram_from_storage_with_priority(
            snap,
            col.table_id,
            col.id,
            &col_info.field_type,
            hg.ndv,
            0,
            hg.last_update_version,
            hg.null_count,
            hg.tot_col_size,
            hg.correlation,
            PriorityHigh,
        )
        .await
        .map_err(trace)?;
        let (c, t) = cm_sketch_and_top_n_from_storage_with_high_priority(
            snap,
            col.table_id,
            0,
            col.id,
            stats_ver,
        )
        .await
        .map_err(trace)?;
        cms = c;
        top_n = t;
        if load_fm_sketch {
            fms = fm_sketch_from_storage(snap, col.table_id, 0, col.id)
                .await
                .map_err(trace)?;
        }
    }

    let mut col_hist = Column::with_histogram(hg);
    col_hist.physical_id = col.table_id;
    col_hist.info = Some(Arc::clone(col_info));
    col_hist.cm_sketch = cms.map(Arc::new);
    col_hist.top_n = top_n.map(Arc::new);
    col_hist.fm_sketch = fms.map(Arc::new);
    col_hist.is_handle =
        tbl_info.pk_is_handle && mysql::has_pri_key_flag(col_info.field_type.get_flag());
    col_hist.stats_ver = stats_ver;

    let Some(latest_tbl) = stats_cache.get(col.table_id) else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Table statistics item not found, possibly due to table being dropped",
        ) {
            tidb_base::log_info!(
                "Table statistics item not found, possibly due to table being dropped",
                "category" => "stats",
                "tableID" => col.table_id,
                "columnID" => col.id
            );
        }
        return Ok(());
    };
    let mut updated = latest_tbl.copy();
    if col_hist.stats_available() {
        if full_load {
            col_hist.stats_loaded_status = new_stats_full_load_status();
        } else {
            col_hist.stats_loaded_status = new_stats_all_evicted_status();
        }
        if stats_ver != Version0 {
            updated.last_analyze_version = updated
                .last_analyze_version
                .max(col_hist.histogram.last_update_version);
            updated.stats_ver = stats_ver as isize;
        }
    }
    let col_id = col_info.id;
    let col_name = col_info.name.o.clone();
    let phys_id = col_hist.physical_id;
    updated.set_col(col.id, Arc::new(col_hist));
    stats_cache.update_stats_cache(CacheUpdate {
        updated: vec![Arc::new(updated)],
        ..CacheUpdate::default()
    });
    AsyncLoadHistogramNeededItems.delete(&col);
    if col.is_sync_load_failed {
        tidb_base::log_warn!(
            "Column histogram loaded asynchronously after sync load failure",
            "category" => "stats",
            "tableID" => phys_id,
            "columnID" => col_id,
            "columnName" => col_name.as_str()
        );
    }
    Ok(())
}

// go: pkg/statistics/handle/storage/read.go loadNeededIndexHistograms L2 (reads via StatsReadSnapshot; copies Table before updating cache per N13)
async fn load_needed_index_histograms(
    snap: &dyn StatsReadSnapshot,
    is: &InfoSchemaV2,
    stats_cache: &StatsCacheImpl,
    table_info_getter: &TableInfoGetterImpl,
    idx: TableItemID,
    load_fm_sketch: bool,
) -> Result<(), Error> {
    let Some(tbl) = stats_cache.get(idx.table_id) else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Table statistics item not found, possibly due to table being dropped",
        ) {
            tidb_base::log_info!(
                "Table statistics item not found, possibly due to table being dropped",
                "category" => "stats",
                "tableID" => idx.table_id,
                "indexID" => idx.id
            );
        }
        return Ok(());
    };
    let (_, load_needed) = tbl.index_is_load_needed(idx.id);
    if !load_needed {
        AsyncLoadHistogramNeededItems.delete(&idx);
        return Ok(());
    }
    let meta_res = hist_meta_from_storage_with_high_priority(snap, &idx, None).await;
    let Some((hg_meta, last_analyze_pos, stats_ver, flag)) = (match meta_res {
        Ok(v) => v,
        Err(err) => {
            AsyncLoadHistogramNeededItems.delete(&idx);
            return Err(err);
        }
    }) else {
        tidb_base::log_warn!(
            "Histogram not found, possibly due to DDL event is not handled, please consider analyze the table",
            "category" => "stats",
            "tableID" => idx.table_id,
            "indexID" => idx.id
        );
        AsyncLoadHistogramNeededItems.delete(&idx);
        return Ok(());
    };

    let Some(tbl_ref) = table_info_getter.table_info_by_id(is, idx.table_id).await else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Table information not found, possibly due to table being dropped",
        ) {
            tidb_base::log_info!(
                "Table information not found, possibly due to table being dropped",
                "category" => "stats",
                "tableID" => idx.table_id,
                "indexID" => idx.id
            );
        }
        return Ok(());
    };
    let Some(idx_info) = tbl_ref.meta().find_index_by_id(idx.id) else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Index information not found, possibly due to index being dropped",
        ) {
            tidb_base::log_info!(
                "Index information not found, possibly due to index being dropped",
                "category" => "stats",
                "tableID" => idx.table_id,
                "indexID" => idx.id
            );
        }
        AsyncLoadHistogramNeededItems.delete(&idx);
        return Err(tidb_base::errors::new(format!(
            "index {} in table {} not found",
            idx.id, idx.table_id
        )));
    };

    let blob_tp = FieldType::new(mysql::TypeBlob);
    let hg = histogram_from_storage_with_priority(
        snap,
        idx.table_id,
        idx.id,
        &blob_tp,
        hg_meta.ndv,
        1,
        hg_meta.last_update_version,
        hg_meta.null_count,
        hg_meta.tot_col_size,
        hg_meta.correlation,
        PriorityHigh,
    )
    .await
    .map_err(trace)?;
    let (cms, top_n) = cm_sketch_and_top_n_from_storage_with_high_priority(
        snap,
        idx.table_id,
        1,
        idx.id,
        stats_ver,
    )
    .await
    .map_err(trace)?;
    let fms = if load_fm_sketch {
        fm_sketch_from_storage(snap, idx.table_id, 1, idx.id)
            .await
            .map_err(trace)?
    } else {
        None
    };

    let mut idx_hist = Index::with_histogram(hg);
    idx_hist.cm_sketch = cms.map(Arc::new);
    idx_hist.top_n = top_n.map(Arc::new);
    idx_hist.fm_sketch = fms.map(Arc::new);
    idx_hist.info = Some(Arc::clone(idx_info));
    idx_hist.stats_ver = stats_ver;
    idx_hist.flag = flag;
    idx_hist.physical_id = idx.table_id;
    idx_hist.stats_loaded_status = new_stats_full_load_status();
    idx_hist.last_analyze_pos = last_analyze_pos;

    let Some(latest_tbl) = stats_cache.get(idx.table_id) else {
        if statslogutil::stats_sample_logger().should_emit(
            tidb_base::structured_log::LogLevel::Info,
            "Table statistics item not found, possibly due to table being dropped",
        ) {
            tidb_base::log_info!(
                "Table statistics item not found, possibly due to table being dropped",
                "category" => "stats",
                "tableID" => idx.table_id,
                "indexID" => idx.id
            );
        }
        return Ok(());
    };
    let mut updated = latest_tbl.copy();
    if idx_hist.stats_ver != Version0 {
        updated.stats_ver = idx_hist.stats_ver as isize;
        updated.last_analyze_version = updated
            .last_analyze_version
            .max(idx_hist.histogram.last_update_version);
    }
    let idx_id = idx_info.id;
    let idx_name = idx_info.name.o.clone();
    updated.set_idx(idx.id, Arc::new(idx_hist));
    stats_cache.update_stats_cache(CacheUpdate {
        updated: vec![Arc::new(updated)],
        ..CacheUpdate::default()
    });
    AsyncLoadHistogramNeededItems.delete(&idx);
    if idx.is_sync_load_failed {
        tidb_base::log_warn!(
            "Index histogram loaded asynchronously after sync load failure",
            "category" => "stats",
            "tableID" => idx.table_id,
            "indexID" => idx_id,
            "indexName" => idx_name.as_str()
        );
    }
    Ok(())
}

/// StatsMetaByTableIDFromStorage gets the stats meta of a table from storage.
// go: pkg/statistics/handle/storage/read.go StatsMetaByTableIDFromStorage L2 (reads via StatsStorageReader at optional snapshot TS instead of SysSessionPool SQL)
pub async fn stats_meta_by_table_id_from_storage(
    reader: &dyn StatsStorageReader,
    table_id: i64,
    snapshot: u64,
) -> Result<(u64, i64, i64), Error> {
    let snap = reader
        .open_snapshot((snapshot > 0).then_some(snapshot))
        .await?;
    let Some(row) = snap.read_stats_meta_by_table_id(table_id).await? else {
        return Ok((0, 0, 0));
    };
    Ok((row.version, row.modify_count, row.count))
}

/// convertBoundFromBlob reads the bound from blob stored in `mysql.stats_buckets`.
// go: pkg/statistics/handle/storage/read.go convertBoundFromBlob L1
pub fn convert_bound_from_blob(
    ctx: &TypesContext,
    mut blob: Datum,
    tp: &FieldType,
) -> Result<Datum, Error> {
    if blob.is_null() {
        return Ok(Datum::default());
    }
    if tp.get_type() == mysql::TypeBit {
        let mut ret = Datum::default();
        let bytes = blob.get_bytes();
        let parsed = std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.parse::<u64>().ok());
        let Some(mut uint_value) = parsed else {
            ret.set_binary_literal(BinaryLiteral(bytes.to_vec()));
            return Ok(ret);
        };
        let flen = tp.get_flen();
        let mut overflow_err: Option<Error> = None;
        if (0..64).contains(&flen) && uint_value >= (1u64 << (flen as u32)) {
            tidb_base::log_warn!(
                "bound in stats exceeds the bit length",
                "bound" => uint_value,
                "flen" => flen
            );
            overflow_err = Some(ErrDataTooLong.gen_with_stack(
                "Data Too Long, field len %d",
                vec![tidb_base::Arg::Int(flen as i64, "int")],
            ));
            uint_value = (1u64 << (flen as u32)) - 1;
        }
        let byte_size = (flen + 7) >> 3;
        ret.set_mysql_bit(new_binary_literal_from_uint(uint_value, byte_size));
        return match overflow_err {
            Some(e) => Err(trace(e)),
            None => Ok(ret),
        };
    }
    let (out, res) = blob.convert_to(ctx, tp);
    res.map(|()| out)
}

/// Read-only storage facade matching the 4 read methods of Go `statsReadWriter`.
pub struct StatsReader {
    storage_reader: Arc<dyn StatsStorageReader>,
    stats_cache: Arc<StatsCacheImpl>,
    lease_getter: Arc<dyn LeaseGetter>,
    table_info_getter: Arc<TableInfoGetterImpl>,
}

impl StatsReader {
    // glue: construct StatsReader wiring cache, lease, table info getter, and KV reader
    pub fn new(
        storage_reader: Arc<dyn StatsStorageReader>,
        stats_cache: Arc<StatsCacheImpl>,
        lease_getter: Arc<dyn LeaseGetter>,
        table_info_getter: Arc<TableInfoGetterImpl>,
    ) -> Self {
        Self {
            storage_reader,
            stats_cache,
            lease_getter,
            table_info_getter,
        }
    }

    /// StatsMetaCountAndModifyCount reads count and modify_count for the given table from mysql.stats_meta.
    // go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.StatsMetaCountAndModifyCount L2 (opens single StatsReadSnapshot via StatsStorageReader instead of SysSessionPool)
    pub async fn stats_meta_count_and_modify_count(
        &self,
        table_id: i64,
    ) -> Result<(i64, i64), Error> {
        let snap = self.storage_reader.open_snapshot(None).await?;
        let (count, modify_count, _) =
            stats_meta_count_and_modify_count(snap.as_ref(), table_id).await?;
        Ok((count, modify_count))
    }

    /// TableStatsFromStorage loads table stats info from storage using a single snapshot.
    // go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.TableStatsFromStorage L2 (opens single StatsReadSnapshot via StatsStorageReader instead of SysSessionPool)
    pub async fn table_stats_from_storage(
        &self,
        table_info: &TableInfo,
        physical_id: i64,
        load_all: bool,
        snapshot: u64,
    ) -> Result<Option<Table>, Error> {
        let snap = self
            .storage_reader
            .open_snapshot((snapshot > 0).then_some(snapshot))
            .await?;
        let existing = self.stats_cache.get(physical_id);
        table_stats_from_storage_with_snap(
            snap.as_ref(),
            table_info,
            physical_id,
            load_all,
            snapshot,
            self.lease_getter.lease(),
            existing.as_deref(),
        )
        .await
    }

    /// Reads `(version, modify_count, count)` for `table_id` at an optional `snapshot` TS.
    // glue: delegates to stats_meta_by_table_id_from_storage using StatsReader's storage_reader
    pub async fn stats_meta_by_table_id_from_storage(
        &self,
        table_id: i64,
        snapshot: u64,
    ) -> Result<(u64, i64, i64), Error> {
        stats_meta_by_table_id_from_storage(self.storage_reader.as_ref(), table_id, snapshot).await
    }

    /// LoadNeededHistograms loads histograms for all needed columns/indices using ONE consistent snapshot.
    // go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.LoadNeededHistograms L2 (opens single StatsReadSnapshot via StatsStorageReader instead of SysSessionPool)
    pub async fn load_needed_histograms(&self, is: &InfoSchemaV2) -> Result<(), Error> {
        let snap = self.storage_reader.open_snapshot(None).await?;
        let load_fm_sketch = config::get_global_config()
            .performance
            .enable_load_fm_sketch;
        load_needed_histograms(
            snap.as_ref(),
            is,
            &self.stats_cache,
            &self.table_info_getter,
            load_fm_sketch,
        )
        .await
    }

    /// ReloadExtendedStatistics drops cached extended statistics and reloads from `mysql.stats_extended`
    /// using ONE consistent snapshot.
    // go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.ReloadExtendedStatistics L2 (opens single StatsReadSnapshot via StatsStorageReader instead of SysSessionPool)
    pub async fn reload_extended_statistics(&self) -> Result<(), Error> {
        let snap = self.storage_reader.open_snapshot(None).await?;
        let values = self.stats_cache.values();
        let mut tables = Vec::with_capacity(values.len());
        for tbl in values {
            let pid = tbl.physical_id;
            let t = extended_stats_from_storage(snap.as_ref(), tbl.copy(), pid, true).await?;
            tables.push(Arc::new(t));
        }
        self.stats_cache.update_stats_cache(CacheUpdate {
            updated: tables,
            ..CacheUpdate::default()
        });
        Ok(())
    }
}
