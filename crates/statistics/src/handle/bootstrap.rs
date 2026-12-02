//! go-file: pkg/statistics/handle/bootstrap.go
//!
//! Startup statistics bootstrap (`InitStatsLite`, `InitStats`) over a single consistent
//! [`StatsReadSnapshot`] with bounded concurrency and cooperative yielding for the 2-thread
//! `ControlRuntime`.

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use futures::future::join_all;
use tidb_base::Error;
use tidb_base::config;
use tidb_base::errors::trace;
use tidb_base::mysql;
use tidb_base::panic_guard::{catch_unwind_capture, panic_payload_log_value};
use tidb_chunk::chunk::InitialCapacity;
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::table::TableRef;
use tidb_parser::types::FieldType;
use tidb_sessionctx::variable::tidb_vars::StatsCacheMemQuota;
use tidb_types::datum::{Datum, new_bytes_datum};
use tokio::sync::Semaphore;

use crate::cmsketch::{decode_cm_sketch_and_top_n, new_top_n};
use crate::column::Column;
use crate::fmsketch::decode_fm_sketch;
use crate::histogram::{Version0, Version1, new_histogram, new_stats_all_evicted_status};
use crate::index::Index;
use crate::table::{Table, new_col_and_index_existence_map_without_size, new_hist_coll};

use super::Handle;
use super::cache::{StatsCacheImpl, new_stats_cache_impl};
use super::logutil as statslogutil;
use super::storage_read::{
    StatsBucketRow, StatsFMSketchRow, StatsHistogramRow, StatsMetaRow, StatsReadSnapshot,
    StatsTopNRow, last_analyze_pos_datum,
};

/// Step size for paged bootstrap loading (`initStatsStep = 500`).
pub const INIT_STATS_STEP: i64 = 500;

/// Progress percentage interval matching Go `initStatsPercentageInterval = 33`.
pub const INIT_STATS_PERCENTAGE_INTERVAL: f64 = 33.0;

/// Default maximum concurrent paging tasks on the 2-thread `ControlRuntime` so MDL and
/// `/health` tasks are never starved during 10,000-table bootstrap.
pub const DEFAULT_INIT_STATS_MAX_CONCURRENCY: usize = 4;

/// Progress percentage of `InitStats` (Go `initstats.InitStatsPercentage`).
pub static INIT_STATS_PERCENTAGE: AtomicU64 = AtomicU64::new(0); // N13-allow: Go package-level progress gauge atomic

/// Records the maximum physical table ID observed during `initStatsMeta4Chunk`.
pub struct MaxTidRecord {
    mu: Mutex<()>,  // N13-allow: Go MaxTidRecord synchronization lock
    tid: AtomicI64, // N13-allow: Go MaxTidRecord atomic counter
}

static MAX_TID_RECORD: MaxTidRecord = MaxTidRecord {
    mu: Mutex::new(()),     // N13-allow: Go package-level MaxTidRecord lock
    tid: AtomicI64::new(0), // N13-allow: Go package-level MaxTidRecord atomic
};

/// Returns the recorded maximum physical table ID (for tests).
// glue: Go GetMaxTidRecordForTest (not_ported test helper)
pub fn max_tid_record_for_test() -> i64 {
    MAX_TID_RECORD.tid.load(Ordering::SeqCst)
}

/// Resets the recorded maximum physical table ID (for isolated unit tests).
// glue: test isolation helper for MaxTidRecord
pub fn reset_max_tid_record_for_test() {
    let _g = MAX_TID_RECORD.mu.lock().expect("maxTidRecord poisoned");
    MAX_TID_RECORD.tid.store(0, Ordering::SeqCst);
}

/// Paging range `[start_tid, end_tid)` matching Go `initstats.Task`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InitStatsTask {
    pub start_tid: i64,
    pub end_tid: i64,
}

/// Updates `INIT_STATS_PERCENTAGE` (f64 bits) matching Go `initstats.InitStatsPercentage.Store`.
// glue: helper updating INIT_STATS_PERCENTAGE (f64 bits)
pub fn store_init_stats_percentage(pct: f64) {
    INIT_STATS_PERCENTAGE.store(pct.to_bits(), Ordering::SeqCst);
}

/// Reads `INIT_STATS_PERCENTAGE` (f64) matching Go `initstats.InitStatsPercentage.Load`.
// glue: helper reading INIT_STATS_PERCENTAGE (f64)
pub fn load_init_stats_percentage() -> f64 {
    f64::from_bits(INIT_STATS_PERCENTAGE.load(Ordering::SeqCst))
}

/// genInitStatsHistogramsSQL generates the SQL to load all stats_histograms records.
// go: genInitStatsHistogramsSQL L1
pub fn gen_init_stats_histograms_sql(is_paging: bool) -> String {
    let select_prefix = "select /*+ ORDER_INDEX(mysql.stats_histograms,tbl) */ HIGH_PRIORITY table_id, is_index, hist_id, distinct_count, version, null_count, cm_sketch, tot_col_size, stats_ver, correlation, flag, last_analyze_pos from mysql.stats_histograms";
    let order_suffix = " order by table_id";
    if !is_paging {
        return format!("{select_prefix}{order_suffix}");
    }
    format!("{select_prefix} where table_id >= %? and table_id < %?{order_suffix}")
}

/// genInitStatsTopNSQLForIndexes generates the SQL to load all stats_top_n records for indexes.
// go: genInitStatsTopNSQLForIndexes L1
pub fn gen_init_stats_top_n_sql_for_indexes(is_paging: bool) -> String {
    let select_prefix = "select /*+ ORDER_INDEX(mysql.stats_top_n,tbl) */ HIGH_PRIORITY table_id, hist_id, value, count from mysql.stats_top_n where is_index = 1";
    let order_suffix = " order by table_id";
    if !is_paging {
        return format!("{select_prefix}{order_suffix}");
    }
    format!("{select_prefix} and table_id >= %? and table_id < %?{order_suffix}")
}

/// genInitStatsBucketsSQLForIndexes generates the SQL to load all stats_buckets records for indexes.
// go: genInitStatsBucketsSQLForIndexes L1
pub fn gen_init_stats_buckets_sql_for_indexes(is_paging: bool) -> String {
    let select_prefix = "select /*+ ORDER_INDEX(mysql.stats_buckets,tbl) */ HIGH_PRIORITY table_id, hist_id, count, repeats, lower_bound, upper_bound, ndv from mysql.stats_buckets where is_index=1";
    let order_suffix = " order by table_id";
    if !is_paging {
        return format!("{select_prefix}{order_suffix}");
    }
    format!("{select_prefix} and table_id >= %? and table_id < %?{order_suffix}")
}

/// isFullCache checks whether the stats cache has reached its memory ceiling.
// go: isFullCache L1
pub fn is_full_cache(cache: &StatsCacheImpl, total: u64) -> bool {
    let mem_quota = StatsCacheMemQuota.load(Ordering::SeqCst);
    let consumed = cache.mem_consumed();
    (consumed >= 0 && (consumed as u64) >= total / 4) || (consumed >= mem_quota && mem_quota != 0)
}

impl Handle {
    // go: Handle.initStatsMeta4Chunk L1
    fn init_stats_meta_4_chunk(&self, cache: &StatsCacheImpl, rows: &[StatsMetaRow]) {
        let mut max_physical_id = 0i64;
        for row in rows {
            let physical_id = row.table_id;
            max_physical_id = max_physical_id.max(physical_id);
            let new_hist_coll = new_hist_coll(physical_id, true, row.count, row.modify_count, 4, 4);
            let snapshot = row.snapshot;
            let last_analyze_version = snapshot;
            let mut last_stats_hist_update_version = snapshot;
            if let Some(v) = row.last_stats_histograms_version {
                last_stats_hist_update_version = last_stats_hist_update_version.max(v);
            }
            let tbl = Table {
                hist_coll: new_hist_coll,
                version: row.version,
                col_and_idx_existence_map: Some(Arc::new(
                    new_col_and_index_existence_map_without_size(),
                )),
                last_analyze_version,
                last_stats_hist_version: last_stats_hist_update_version,
                ..Table::default()
            };
            cache.put(physical_id, Arc::new(tbl));
        }
        let _g = MAX_TID_RECORD.mu.lock().expect("maxTidRecord poisoned");
        if MAX_TID_RECORD.tid.load(Ordering::SeqCst) < max_physical_id {
            MAX_TID_RECORD.tid.store(max_physical_id, Ordering::SeqCst);
        }
    }

    // go: Handle.initStatsMeta L2 (reads via shared single StatsReadSnapshot instead of SysSessionPool SQL)
    async fn init_stats_meta(
        &self,
        snap: &dyn StatsReadSnapshot,
    ) -> Result<Arc<StatsCacheImpl>, Error> {
        let rows = snap.read_stats_meta_all().await.map_err(trace)?;
        let tables = new_stats_cache_impl(self.stats_cache_deps())?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_meta_4_chunk(&tables, chunk);
            tokio::task::yield_now().await;
        }
        Ok(tables)
    }

    // go: Handle.initStatsHistograms4ChunkLite L1
    fn init_stats_histograms_4_chunk_lite(
        &self,
        cache: &StatsCacheImpl,
        rows: &[StatsHistogramRow],
    ) {
        let mut table: Option<Table> = None;
        for row in rows {
            let tbl_id = row.table_id;
            if table.as_ref().is_none_or(|t| t.physical_id != tbl_id) {
                if let Some(finished) = table.take() {
                    cache.put(finished.physical_id, Arc::new(finished));
                }
                let Some(existing) = cache.get(tbl_id) else {
                    continue;
                };
                table = Some(existing.copy());
            }
            let tbl = table.as_mut().expect("table populated");
            let is_index = row.is_index;
            let id = row.hist_id;
            let ndv = row.distinct_count;
            let null_count = row.null_count;
            let stats_ver = row.stats_ver;
            if stats_ver != Version0 {
                tbl.stats_ver = stats_ver as isize;
            }
            if is_index > 0 {
                if let Some(ex) = tbl.col_and_idx_existence_map.as_mut() {
                    Arc::make_mut(ex).insert_index(id, stats_ver != Version0);
                }
                if stats_ver != Version0 {
                    tbl.last_analyze_version = tbl.last_analyze_version.max(row.version);
                }
            } else {
                if let Some(ex) = tbl.col_and_idx_existence_map.as_mut() {
                    Arc::make_mut(ex)
                        .insert_col(id, stats_ver != Version0 || ndv > 0 || null_count > 0);
                }
                if stats_ver != Version0 {
                    tbl.last_analyze_version = tbl.last_analyze_version.max(row.version);
                }
            }
        }
        if let Some(finished) = table {
            cache.put(finished.physical_id, Arc::new(finished));
        }
    }

    // go: Handle.initStatsHistograms4Chunk L2 (async table info lookup + panic_guard::catch_unwind_capture around synchronous chunk processing)
    async fn init_stats_histograms_4_chunk(
        &self,
        is: &InfoSchemaV2,
        cache: &StatsCacheImpl,
        rows: &[StatsHistogramRow],
        is_cache_full: bool,
    ) {
        // Pre-resolve TableRef for each distinct table_id in this chunk asynchronously so
        // the core per-row loop can run inside a synchronous `catch_unwind_capture` boundary.
        let mut resolved: std::collections::HashMap<i64, Option<TableRef>> =
            std::collections::HashMap::new();
        for row in rows {
            if let std::collections::hash_map::Entry::Vacant(e) = resolved.entry(row.table_id) {
                let info = self
                    .table_info_getter
                    .table_info_by_id_for_init_stats(is, row.table_id)
                    .await;
                e.insert(info);
            }
        }

        if let Err((payload, bt)) = catch_unwind_capture(AssertUnwindSafe(|| {
            let mut table: Option<Table> = None;
            let mut tbl_info: Option<TableRef> = None;
            let mut tbl_info_valid = false;

            for row in rows {
                let tbl_id = row.table_id;
                let stats_ver = row.stats_ver;
                if table.as_ref().is_none_or(|t| t.physical_id != tbl_id) {
                    tbl_info_valid = false;
                    if let Some(finished) = table.take() {
                        cache.put(finished.physical_id, Arc::new(finished));
                    }
                    let Some(existing) = cache.get(tbl_id) else {
                        continue;
                    };
                    table = Some(existing.copy());
                    match resolved.get(&tbl_id).and_then(|o| o.as_ref()) {
                        Some(ti) => {
                            tbl_info = Some(Arc::clone(ti));
                            tbl_info_valid = true;
                        }
                        None => {
                            if statslogutil::stats_sample_logger().should_emit(
                                tidb_base::structured_log::LogLevel::Warn,
                                "table info not found during stats initialization, skipping",
                            ) {
                                tidb_base::log_warn!(
                                    "table info not found during stats initialization, skipping",
                                    "category" => "stats",
                                    "physicalID" => tbl_id
                                );
                            }
                            continue;
                        }
                    }
                }
                if !tbl_info_valid {
                    continue;
                }
                let tbl = table.as_mut().expect("table populated");
                let ti = tbl_info.as_ref().expect("tbl_info populated").meta();
                if stats_ver != Version0 {
                    tbl.stats_ver = stats_ver as isize;
                }
                let id = row.hist_id;
                let ndv = row.distinct_count;
                let null_count = row.null_count;
                let version = row.version;
                let tot_col_size = row.tot_col_size;
                let last_analyze_pos = last_analyze_pos_datum(row.last_analyze_pos.as_deref());

                if row.is_index > 0 {
                    let idx_info = ti
                        .indices
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .find(|idx| idx.id == id);
                    let Some(idx_info) = idx_info else {
                        continue;
                    };
                    let mut cms = None;
                    let mut top_n = None;
                    if !is_cache_full && !row.cm_sketch.is_empty() {
                        match decode_cm_sketch_and_top_n(Some(&row.cm_sketch), &[]) {
                            Ok((c, t)) => {
                                cms = c;
                                top_n = t;
                            }
                            Err(err) => {
                                tidb_base::log_warn!("decode CMSketch failed", "error" => &err);
                            }
                        }
                    }
                    let hist = new_histogram(
                        id,
                        ndv,
                        null_count,
                        version,
                        Arc::new(FieldType::new(mysql::TypeBlob)),
                        InitialCapacity,
                        0,
                    );
                    let mut index = Index::with_histogram(hist);
                    index.cm_sketch = cms.map(Arc::new);
                    index.top_n = top_n.map(Arc::new);
                    index.info = Some(Arc::clone(idx_info));
                    index.stats_ver = stats_ver;
                    index.flag = row.flag;
                    index.physical_id = tbl_id;
                    if stats_ver != Version0 {
                        index.stats_loaded_status = new_stats_all_evicted_status();
                        tbl.last_analyze_version = tbl.last_analyze_version.max(version);
                    }
                    index.last_analyze_pos = last_analyze_pos;
                    tbl.set_idx(idx_info.id, Arc::new(index));
                    if let Some(ex) = tbl.col_and_idx_existence_map.as_mut() {
                        Arc::make_mut(ex).insert_index(idx_info.id, stats_ver != Version0);
                    }
                } else {
                    let col_info = ti
                        .columns
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .find(|col| col.id == id);
                    let Some(col_info) = col_info else {
                        continue;
                    };
                    let mut hist = new_histogram(
                        id,
                        ndv,
                        null_count,
                        version,
                        Arc::new(col_info.field_type.clone()),
                        0,
                        tot_col_size,
                    );
                    hist.correlation = row.correlation;
                    let mut col = Column::with_histogram(hist);
                    col.physical_id = tbl.physical_id;
                    col.info = Some(Arc::clone(col_info));
                    col.is_handle =
                        ti.pk_is_handle && mysql::has_pri_key_flag(col_info.field_type.get_flag());
                    col.flag = row.flag;
                    col.stats_ver = stats_ver;
                    col.last_analyze_pos = last_analyze_pos;
                    if stats_ver != Version0 {
                        tbl.last_analyze_version = tbl.last_analyze_version.max(version);
                        col.stats_loaded_status = new_stats_all_evicted_status();
                    } else if col.histogram.ndv > 0 || col.histogram.null_count > 0 {
                        col.stats_loaded_status = new_stats_all_evicted_status();
                    }
                    let hist_id = col.histogram.id;
                    tbl.set_col(hist_id, Arc::new(col));
                    if let Some(ex) = tbl.col_and_idx_existence_map.as_mut() {
                        Arc::make_mut(ex).insert_col(
                            col_info.id,
                            stats_ver != Version0 || ndv > 0 || null_count > 0,
                        );
                    }
                }
            }
            if let Some(finished) = table {
                cache.put(finished.physical_id, Arc::new(finished));
            }
        })) {
            let err_val = panic_payload_log_value(payload.as_ref());
            let stack_str = bt.unwrap_or_default();
            tidb_base::log_error!(
                "panic when initStatsHistograms4Chunk",
                "r" => err_val,
                "stack" => stack_str.as_str()
            );
        }
    }

    // go: Handle.initStatsHistogramsLite L2 (reads via shared single StatsReadSnapshot instead of SysSessionPool SQL)
    async fn init_stats_histograms_lite(
        &self,
        snap: &dyn StatsReadSnapshot,
        cache: &StatsCacheImpl,
    ) -> Result<(), Error> {
        let rows = snap.read_stats_histograms(None).await.map_err(trace)?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_histograms_4_chunk_lite(cache, chunk);
            cache.wait_for_async_updates();
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    // go: Handle.initStatsHistograms L2 (reads via shared single StatsReadSnapshot instead of SysSessionPool SQL)
    async fn init_stats_histograms(
        &self,
        snap: &dyn StatsReadSnapshot,
        is: &InfoSchemaV2,
        cache: &StatsCacheImpl,
    ) -> Result<(), Error> {
        let rows = snap.read_stats_histograms(None).await.map_err(trace)?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_histograms_4_chunk(is, cache, chunk, false)
                .await;
            cache.wait_for_async_updates();
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    // go: Handle.initStatsHistogramsByPaging L2 (reads page from shared single StatsReadSnapshot instead of borrowing session from SPool)
    async fn init_stats_histograms_by_paging(
        &self,
        snap: &dyn StatsReadSnapshot,
        is: &InfoSchemaV2,
        cache: &StatsCacheImpl,
        task: InitStatsTask,
        total_memory: u64,
    ) -> Result<(), Error> {
        let rows = snap
            .read_stats_histograms(Some((task.start_tid, task.end_tid)))
            .await
            .map_err(trace)?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_histograms_4_chunk(
                is,
                cache,
                chunk,
                is_full_cache(cache, total_memory),
            )
            .await;
            cache.wait_for_async_updates();
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    // go: Handle.initStatsHistogramsConcurrency L2 (bounded semaphore concurrency on shared single StatsReadSnapshot for 2-thread ControlRuntime)
    async fn init_stats_histograms_concurrency(
        &self,
        snap: Arc<dyn StatsReadSnapshot>,
        is: &InfoSchemaV2,
        cache: &StatsCacheImpl,
        total_memory: u64,
    ) -> Result<(), Error> {
        let max_tid = MAX_TID_RECORD.tid.load(Ordering::SeqCst);
        let sem = Arc::new(Semaphore::new(self.init_stats_max_concurrency()));
        let mut futs = Vec::new();
        let mut next_tid = Some(0i64);
        while let Some(tid) = next_tid {
            if tid > max_tid {
                break;
            }
            let next = tid.checked_add(INIT_STATS_STEP);
            let task = InitStatsTask {
                start_tid: tid,
                end_tid: next.unwrap_or(i64::MAX),
            };
            let snap_ref = Arc::clone(&snap);
            let sem_ref = Arc::clone(&sem);
            futs.push(async move {
                let Ok(_permit) = sem_ref.acquire_owned().await else {
                    return;
                };
                if let Err(err) = self
                    .init_stats_histograms_by_paging(
                        snap_ref.as_ref(),
                        is,
                        cache,
                        task,
                        total_memory,
                    )
                    .await
                {
                    tidb_base::log_error!("load stats failed", "error" => &err);
                }
                tokio::task::yield_now().await;
            });
            next_tid = next;
        }
        join_all(futs).await;
        Ok(())
    }

    // go: Handle.initStatsTopN4Chunk L2 (sorts each modified index TopN before publishing immutable Arc<Table> to cache per N13)
    fn init_stats_top_n_4_chunk(
        &self,
        cache: &StatsCacheImpl,
        rows: &[StatsTopNRow],
        total_memory: u64,
    ) {
        if is_full_cache(cache, total_memory) {
            return;
        }
        let mut table: Option<Table> = None;
        let mut affected_idx_ids: BTreeSet<i64> = BTreeSet::new();

        // glue: sort affected TopNs on the mutable Table copy before publishing Arc<Table>
        let flush_table = |tbl_opt: &mut Option<Table>, affected: &mut BTreeSet<i64>| {
            if let Some(mut tbl) = tbl_opt.take() {
                for idx_id in affected.iter().copied() {
                    if let Some(idx_arc) = tbl.get_idx(idx_id).map(Arc::clone) {
                        let mut idx = idx_arc.copy();
                        if let Some(top_n_arc) = idx.top_n.take() {
                            let mut top_n = top_n_arc.copy();
                            top_n.sort();
                            idx.top_n = Some(Arc::new(top_n));
                        }
                        tbl.set_idx(idx_id, Arc::new(idx));
                    }
                }
                affected.clear();
                cache.put(tbl.physical_id, Arc::new(tbl));
            }
        };

        for row in rows {
            let tbl_id = row.table_id;
            if table.as_ref().is_none_or(|t| t.physical_id != tbl_id) {
                flush_table(&mut table, &mut affected_idx_ids);
                let Some(existing) = cache.get(tbl_id) else {
                    continue;
                };
                table = Some(existing.copy());
            }
            let tbl = table.as_mut().expect("table populated");
            let idx_id = row.hist_id;
            let Some(idx_arc) = tbl.get_idx(idx_id).map(Arc::clone) else {
                continue;
            };
            if idx_arc.cm_sketch.is_none() && idx_arc.stats_ver <= Version1 {
                continue;
            }
            let mut idx = idx_arc.copy();
            let mut top_n = idx
                .top_n
                .take()
                .map(|t| t.copy())
                .unwrap_or_else(|| new_top_n(32));
            top_n.append_top_n(row.value.clone(), row.count);
            idx.top_n = Some(Arc::new(top_n));
            tbl.set_idx(idx_id, Arc::new(idx));
            affected_idx_ids.insert(idx_id);
        }
        flush_table(&mut table, &mut affected_idx_ids);
    }

    // go: Handle.initStatsTopN L2 (reads via shared single StatsReadSnapshot instead of SysSessionPool SQL)
    async fn init_stats_top_n(
        &self,
        snap: &dyn StatsReadSnapshot,
        cache: &StatsCacheImpl,
        total_memory: u64,
    ) -> Result<(), Error> {
        let rows = snap
            .read_stats_top_n_for_indexes(None)
            .await
            .map_err(trace)?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_top_n_4_chunk(cache, chunk, total_memory);
            cache.wait_for_async_updates();
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    // go: Handle.initStatsTopNByPaging L2 (reads page from shared single StatsReadSnapshot instead of borrowing session from SPool)
    async fn init_stats_top_n_by_paging(
        &self,
        snap: &dyn StatsReadSnapshot,
        cache: &StatsCacheImpl,
        task: InitStatsTask,
        total_memory: u64,
    ) -> Result<(), Error> {
        let rows = snap
            .read_stats_top_n_for_indexes(Some((task.start_tid, task.end_tid)))
            .await
            .map_err(trace)?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_top_n_4_chunk(cache, chunk, total_memory);
            cache.wait_for_async_updates();
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    // go: Handle.initStatsTopNConcurrency L2 (bounded semaphore concurrency on shared single StatsReadSnapshot for 2-thread ControlRuntime)
    async fn init_stats_top_n_concurrency(
        &self,
        snap: Arc<dyn StatsReadSnapshot>,
        cache: &StatsCacheImpl,
        total_memory: u64,
    ) -> Result<(), Error> {
        if is_full_cache(cache, total_memory) {
            return Ok(());
        }
        let max_tid = MAX_TID_RECORD.tid.load(Ordering::SeqCst);
        let sem = Arc::new(Semaphore::new(self.init_stats_max_concurrency()));
        let mut futs = Vec::new();
        let mut next_tid = Some(0i64);
        while let Some(tid) = next_tid {
            if tid > max_tid || is_full_cache(cache, total_memory) {
                break;
            }
            let next = tid.checked_add(INIT_STATS_STEP);
            let task = InitStatsTask {
                start_tid: tid,
                end_tid: next.unwrap_or(i64::MAX),
            };
            let snap_ref = Arc::clone(&snap);
            let sem_ref = Arc::clone(&sem);
            futs.push(async move {
                let Ok(_permit) = sem_ref.acquire_owned().await else {
                    return;
                };
                if is_full_cache(cache, total_memory) {
                    return;
                }
                if let Err(err) = self
                    .init_stats_top_n_by_paging(snap_ref.as_ref(), cache, task, total_memory)
                    .await
                {
                    tidb_base::log_error!("load stats failed", "error" => &err);
                }
                tokio::task::yield_now().await;
            });
            next_tid = next;
        }
        join_all(futs).await;
        Ok(())
    }

    // go: Handle.initStatsFMSketch4Chunk L2 (copies Table before setting FMSketch per N13 immutability)
    fn init_stats_fm_sketch_4_chunk(&self, cache: &StatsCacheImpl, rows: &[StatsFMSketchRow]) {
        for row in rows {
            let Some(existing) = cache.get(row.table_id) else {
                continue;
            };
            let fms = match decode_fm_sketch(Some(&row.value)) {
                Ok(f) => f.map(Arc::new),
                Err(err) => {
                    tidb_base::log_warn!("decode FMSketch failed", "error" => &err);
                    None
                }
            };
            let mut tbl = existing.copy();
            if row.is_index == 1 {
                if let Some(idx_arc) = tbl.get_idx(row.hist_id).map(Arc::clone) {
                    let mut idx = idx_arc.copy();
                    idx.fm_sketch = fms;
                    tbl.set_idx(row.hist_id, Arc::new(idx));
                }
            } else if let Some(col_arc) = tbl.get_col(row.hist_id).map(Arc::clone) {
                let mut col = col_arc.copy();
                col.fm_sketch = fms;
                tbl.set_col(row.hist_id, Arc::new(col));
            }
            cache.put(tbl.physical_id, Arc::new(tbl));
        }
    }

    // go: Handle.initStatsFMSketch L2 (reads via shared single StatsReadSnapshot instead of SysSessionPool SQL)
    async fn init_stats_fm_sketch(
        &self,
        snap: &dyn StatsReadSnapshot,
        cache: &StatsCacheImpl,
    ) -> Result<(), Error> {
        let rows = snap.read_stats_fm_sketch_all().await.map_err(trace)?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_fm_sketch_4_chunk(cache, chunk);
            cache.wait_for_async_updates();
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    // go: Handle.initStatsBuckets4Chunk L1
    fn init_stats_buckets_4_chunk(&self, cache: &StatsCacheImpl, rows: &[StatsBucketRow]) {
        let mut table: Option<Table> = None;
        let has_err = false;
        let failed_table_id = 0i64;
        let failed_hist_id = 0i64;
        for row in rows {
            let table_id = row.table_id;
            let hist_id = row.hist_id;
            if table.as_ref().is_none_or(|t| t.physical_id != table_id) {
                if let Some(mut finished) = table.take() {
                    finished.set_all_index_full_load_for_bootstrap();
                    cache.put(finished.physical_id, Arc::new(finished));
                }
                let Some(existing) = cache.get(table_id) else {
                    continue;
                };
                table = Some(existing.copy());
            }
            let tbl = table.as_mut().expect("table populated");
            let Some(idx_arc) = tbl.get_idx(hist_id).map(Arc::clone) else {
                continue;
            };
            let mut idx = idx_arc.copy();
            let lower = match &row.lower_bound {
                Some(b) => new_bytes_datum(b.clone()),
                None => Datum::default(),
            };
            let upper = new_bytes_datum(row.upper_bound.clone());
            idx.histogram
                .append_bucket_with_ndv(&lower, &upper, row.count, row.repeats, row.ndv);
            tbl.set_idx(hist_id, Arc::new(idx));
        }
        if let Some(mut finished) = table {
            finished.set_all_index_full_load_for_bootstrap();
            cache.put(finished.physical_id, Arc::new(finished));
        }
        if has_err {
            tidb_base::log_error!(
                "failed to convert datum for at least one histogram bucket",
                "table ID" => failed_table_id,
                "column ID" => failed_hist_id
            );
        }
    }

    // go: Handle.initStatsBuckets L2 (reads via shared single StatsReadSnapshot; copies Table before calc_pre_scalar per N13)
    async fn init_stats_buckets(
        &self,
        snap: Arc<dyn StatsReadSnapshot>,
        cache: &StatsCacheImpl,
        total_memory: u64,
    ) -> Result<(), Error> {
        if is_full_cache(cache, total_memory) {
            return Ok(());
        }
        if config::get_global_config()
            .performance
            .concurrently_init_stats
        {
            self.init_stats_buckets_concurrency(snap, cache, total_memory)
                .await
                .map_err(trace)?;
        } else {
            let rows = snap
                .read_stats_buckets_for_indexes(None)
                .await
                .map_err(trace)?;
            for chunk in rows.chunks(InitialCapacity) {
                self.init_stats_buckets_4_chunk(cache, chunk);
                cache.wait_for_async_updates();
                tokio::task::yield_now().await;
            }
        }
        for table in cache.values() {
            let mut updated = table.copy();
            updated.calc_pre_scalar();
            cache.put(updated.physical_id, Arc::new(updated));
        }
        Ok(())
    }

    // go: Handle.initStatsBucketsByPaging L2 (reads page from shared single StatsReadSnapshot instead of borrowing session from SPool)
    async fn init_stats_buckets_by_paging(
        &self,
        snap: &dyn StatsReadSnapshot,
        cache: &StatsCacheImpl,
        task: InitStatsTask,
    ) -> Result<(), Error> {
        let rows = snap
            .read_stats_buckets_for_indexes(Some((task.start_tid, task.end_tid)))
            .await
            .map_err(trace)?;
        for chunk in rows.chunks(InitialCapacity) {
            self.init_stats_buckets_4_chunk(cache, chunk);
            cache.wait_for_async_updates();
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    // go: Handle.initStatsBucketsConcurrency L2 (bounded semaphore concurrency on shared single StatsReadSnapshot for 2-thread ControlRuntime)
    async fn init_stats_buckets_concurrency(
        &self,
        snap: Arc<dyn StatsReadSnapshot>,
        cache: &StatsCacheImpl,
        total_memory: u64,
    ) -> Result<(), Error> {
        if is_full_cache(cache, total_memory) {
            return Ok(());
        }
        let max_tid = MAX_TID_RECORD.tid.load(Ordering::SeqCst);
        let sem = Arc::new(Semaphore::new(self.init_stats_max_concurrency()));
        let mut futs = Vec::new();
        let mut next_tid = Some(0i64);
        while let Some(tid) = next_tid {
            if tid > max_tid {
                break;
            }
            let next = tid.checked_add(INIT_STATS_STEP);
            let task = InitStatsTask {
                start_tid: tid,
                end_tid: next.unwrap_or(i64::MAX),
            };
            let snap_ref = Arc::clone(&snap);
            let sem_ref = Arc::clone(&sem);
            futs.push(async move {
                let Ok(_permit) = sem_ref.acquire_owned().await else {
                    return;
                };
                if is_full_cache(cache, total_memory) {
                    return;
                }
                if let Err(err) = self
                    .init_stats_buckets_by_paging(snap_ref.as_ref(), cache, task)
                    .await
                {
                    tidb_base::log_error!("load stats failed", "error" => &err);
                }
                tokio::task::yield_now().await;
            });
            next_tid = next;
            if is_full_cache(cache, total_memory) {
                break;
            }
        }
        join_all(futs).await;
        Ok(())
    }

    /// InitStatsLite initializes the stats cache in lite mode (stats_meta + existence map)
    /// using ONE consistent KV snapshot across both tables.
    // go: Handle.InitStatsLite L2 (acquires single StatsReadSnapshot instead of BEGIN/COMMIT on initStatsCtx)
    pub async fn init_stats_lite(&self) -> Result<(), Error> {
        // Single Snapshot TS per InitStatsLite load.
        let snap = self.storage_reader.open_snapshot(None).await?;

        let start = Instant::now();
        let cache = self.init_stats_meta(snap.as_ref()).await.map_err(trace)?;
        cache.wait_for_async_updates();
        tidb_base::log_info!(
            "Complete loading the stats meta in the lite mode",
            "category" => "stats",
            "duration" => start.elapsed()
        );

        let start = Instant::now();
        if let Err(err) = self.init_stats_histograms_lite(snap.as_ref(), &cache).await {
            cache.close();
            return Err(trace(err));
        }
        tidb_base::log_info!(
            "Complete loading the histogram in the lite mode",
            "category" => "stats",
            "duration" => start.elapsed()
        );

        self.stats_cache.replace(&cache);
        Ok(())
    }

    /// InitStats initializes the stats cache in full mode (stats_meta + histograms + index
    /// TopN + optional FMSketch + index buckets) using ONE consistent KV snapshot shared
    /// across all phases and all concurrent paging tasks.
    // go: Handle.InitStats L2 (acquires single StatsReadSnapshot shared across all phases & paging tasks instead of BEGIN/COMMIT + SPool)
    pub async fn init_stats(&self, is: &InfoSchemaV2) -> Result<(), Error> {
        let total_memory = tidb_memory::meminfo::mem_total()?;
        let load_fm_sketch = config::get_global_config()
            .performance
            .enable_load_fm_sketch;
        let concurrently = config::get_global_config()
            .performance
            .concurrently_init_stats;

        // Single Snapshot TS per InitStats load (shared across ALL phases and paging tasks!).
        let snap = self.storage_reader.open_snapshot(None).await?;

        let start = Instant::now();
        let cache = self.init_stats_meta(snap.as_ref()).await.map_err(trace)?;
        cache.wait_for_async_updates();
        tidb_base::log_info!(
            "Complete loading the stats meta",
            "category" => "stats",
            "duration" => start.elapsed()
        );
        store_init_stats_percentage(INIT_STATS_PERCENTAGE_INTERVAL);

        let start = Instant::now();
        let hist_res = if concurrently {
            self.init_stats_histograms_concurrency(Arc::clone(&snap), is, &cache, total_memory)
                .await
        } else {
            self.init_stats_histograms(snap.as_ref(), is, &cache).await
        };
        tidb_base::log_info!(
            "Complete loading the histogram",
            "category" => "stats",
            "duration" => start.elapsed()
        );
        if let Err(err) = hist_res {
            cache.close();
            return Err(trace(err));
        }

        let start = Instant::now();
        let top_n_res = if concurrently {
            self.init_stats_top_n_concurrency(Arc::clone(&snap), &cache, total_memory)
                .await
        } else {
            self.init_stats_top_n(snap.as_ref(), &cache, total_memory)
                .await
        };
        if let Err(err) = top_n_res {
            cache.close();
            return Err(err);
        }
        store_init_stats_percentage(INIT_STATS_PERCENTAGE_INTERVAL * 2.0);
        tidb_base::log_info!(
            "Complete loading the topn",
            "category" => "stats",
            "duration" => start.elapsed()
        );

        if load_fm_sketch {
            let start = Instant::now();
            if let Err(err) = self.init_stats_fm_sketch(snap.as_ref(), &cache).await {
                cache.close();
                return Err(err);
            }
            tidb_base::log_info!(
                "Complete loading the FM Sketch",
                "category" => "stats",
                "duration" => start.elapsed()
            );
        }

        let start = Instant::now();
        let bkt_res = self
            .init_stats_buckets(Arc::clone(&snap), &cache, total_memory)
            .await;
        tidb_base::log_info!(
            "Complete loading the bucket",
            "category" => "stats",
            "duration" => start.elapsed()
        );
        if let Err(err) = bkt_res {
            cache.close();
            return Err(trace(err));
        }

        cache.wait_for_async_updates();
        self.stats_cache.replace(&cache);
        Ok(())
    }
}
