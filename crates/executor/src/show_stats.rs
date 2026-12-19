//! go-file: pkg/executor/show_stats.go
//!
//! `SHOW STATS_{LOCKED, HISTOGRAMS, BUCKETS, TOPN}` execution methods on [`ShowExec`]
//! (`D12.12` slice `SHOW4`, `specs/D12.12-show/spec.md`).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::errors::trace;
use tidb_base::{Error, gostd, mysql};
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_model::TableInfo;
use tidb_planner::cardinality::avg_col_size;
use tidb_statistics::cmsketch::TopN;
use tidb_statistics::histogram::{Histogram, value_to_string_with_loc};
use tidb_statistics::table::{CacheItemMemoryUsage, Table};
use tidb_types::datum::{Datum, new_bytes_datum};
use tidb_types::time::{Time, from_go_time, new_time};

/// Go `ast.StatsTypeCardinality` (`pkg/parser/ast/misc.go:2314`).
const STATS_TYPE_CARDINALITY: u8 = 0;
/// Go `ast.StatsTypeDependency` (`pkg/parser/ast/misc.go:2315`).
const STATS_TYPE_DEPENDENCY: u8 = 1;
/// Go `ast.StatsTypeCorrelation` (`pkg/parser/ast/misc.go:2316`).
const STATS_TYPE_CORRELATION: u8 = 2;

use crate::show::{ShowCell, ShowExec};

/// Mapping `(physical_table_id, column_id) -> (last_used_at, last_analyzed_at)` in session TZ.
type ColumnStatsUsageMap = HashMap<(i64, i64), (Option<Time>, Option<Time>)>;

struct LockedTableInfo {
    db_name: String,
    tbl_name: String,
    partition_name: String,
}

impl ShowExec {
    // go: ShowExec.appendTableForStatsLocked L1
    fn append_table_for_stats_locked(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
    ) {
        self.append_row(&[
            ShowCell::Str(db_name.to_owned()),
            ShowCell::Str(tbl_name.to_owned()),
            ShowCell::Str(partition_name.to_owned()),
            ShowCell::Str("locked".to_owned()),
        ]);
    }

    // go: ShowExec.fetchShowStatsLocked L2 (reads SessionVars.IsDynamicPartitionPruneEnabled from build-time dynamic_partition_prune snapshot, N2)
    pub(crate) async fn fetch_show_stats_locked(&mut self) -> Result<(), Error> {
        let (Some(is), Some(h)) = (
            self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone),
            self.stats_handle.as_ref().map(Arc::clone),
        ) else {
            return Ok(());
        };
        let dbs = is.all_schema_names();
        let mut table_info: HashMap<i64, LockedTableInfo> = HashMap::new();

        for db in &dbs {
            let tables = is
                .schema_table_infos(IsCtx::background(), db)
                .await
                .map_err(trace)?
                .unwrap_or_default();
            for tbl in &tables {
                let pi = tbl.get_partition_info();
                if pi.is_none() || self.dynamic_partition_prune {
                    let partition_name = if pi.is_some() { "global" } else { "" };
                    table_info.insert(
                        tbl.id,
                        LockedTableInfo {
                            db_name: db.o.clone(),
                            tbl_name: tbl.name.o.clone(),
                            partition_name: partition_name.to_owned(),
                        },
                    );
                    if let Some(pi) = pi {
                        for def in pi.definitions.as_deref().unwrap_or(&[]) {
                            table_info.insert(
                                def.id,
                                LockedTableInfo {
                                    db_name: db.o.clone(),
                                    tbl_name: tbl.name.o.clone(),
                                    partition_name: def.name.o.clone(),
                                },
                            );
                        }
                    }
                } else if let Some(pi) = pi {
                    for def in pi.definitions.as_deref().unwrap_or(&[]) {
                        table_info.insert(
                            def.id,
                            LockedTableInfo {
                                db_name: db.o.clone(),
                                tbl_name: tbl.name.o.clone(),
                                partition_name: def.name.o.clone(),
                            },
                        );
                    }
                }
            }
        }

        let mut tids: Vec<i64> = table_info.keys().copied().collect();
        let locked_tables = h.get_locked_tables(&tids).await?;

        // Sort the table IDs to make the output stable.
        tids.sort_unstable();
        for tid in tids {
            if locked_tables.contains(&tid)
                && let Some(info) = table_info.get(&tid)
            {
                self.append_table_for_stats_locked(
                    &info.db_name,
                    &info.tbl_name,
                    &info.partition_name,
                );
            }
        }
        Ok(())
    }

    // go: ShowExec.fetchShowStatsHistogram L2 (reads build-time dynamic_partition_prune snapshot, N2)
    pub(crate) async fn fetch_show_stats_histogram(&mut self) -> Result<(), Error> {
        let (Some(is), Some(h)) = (
            self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone),
            self.stats_handle.as_ref().map(Arc::clone),
        ) else {
            return Ok(());
        };
        let dbs = is.all_schema_names();
        for db in &dbs {
            let tables = is
                .schema_table_infos(IsCtx::background(), db)
                .await
                .map_err(trace)?
                .unwrap_or_default();
            for tbl in &tables {
                let pi = tbl.get_partition_info();
                if pi.is_none() || self.dynamic_partition_prune {
                    let partition_name = if pi.is_some() { "global" } else { "" };
                    let stats_tbl = h.get_physical_table_stats(tbl.id, tbl);
                    self.append_table_for_stats_histograms(
                        &db.o,
                        &tbl.name.o,
                        partition_name,
                        &stats_tbl,
                    );
                    if let Some(pi) = pi {
                        for def in pi.definitions.as_deref().unwrap_or(&[]) {
                            let part_stats = h.get_physical_table_stats(def.id, tbl);
                            self.append_table_for_stats_histograms(
                                &db.o,
                                &tbl.name.o,
                                &def.name.o,
                                &part_stats,
                            );
                        }
                    }
                } else if let Some(pi) = pi {
                    for def in pi.definitions.as_deref().unwrap_or(&[]) {
                        let part_stats = h.get_physical_table_stats(def.id, tbl);
                        self.append_table_for_stats_histograms(
                            &db.o,
                            &tbl.name.o,
                            &def.name.o,
                            &part_stats,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    // go: ShowExec.appendTableForStatsHistograms L1
    fn append_table_for_stats_histograms(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        stats_tbl: &Table,
    ) {
        if stats_tbl.pseudo {
            return;
        }
        let mut col_items = Vec::new();
        stats_tbl.for_each_column_immutable(|_, col| {
            if !col.is_stats_initialized() {
                return false;
            }
            col_items.push(std::sync::Arc::clone(col));
            false
        });
        for col in &col_items {
            let col_name = &col.info.as_ref().expect("Column.Info").name.o;
            let avg = avg_col_size(col, stats_tbl.realtime_count, false);
            let status = col.stats_loaded_status.status_to_string();
            let mem = col.memory_usage();
            self.histogram_to_row(
                db_name,
                tbl_name,
                partition_name,
                col_name,
                0,
                &col.histogram,
                avg,
                status,
                &mem,
            );
        }

        let mut idx_items = Vec::new();
        stats_tbl.for_each_index_immutable(|_, idx| {
            if !idx.is_stats_initialized() {
                return false;
            }
            idx_items.push(std::sync::Arc::clone(idx));
            false
        });
        for idx in &idx_items {
            let idx_name = &idx.info.as_ref().expect("Index.Info").name.o;
            let status = idx.stats_loaded_status.status_to_string();
            let mem = idx.memory_usage();
            self.histogram_to_row(
                db_name,
                tbl_name,
                partition_name,
                idx_name,
                1,
                &idx.histogram,
                0.0,
                status,
                &mem,
            );
        }
    }

    // go: ShowExec.histogramToRow L1
    #[allow(clippy::too_many_arguments)]
    fn histogram_to_row(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        col_name: &str,
        is_index: i64,
        hist: &Histogram,
        avg_col_size_val: f64,
        load_status: &str,
        mem_usage: &dyn CacheItemMemoryUsage,
    ) {
        let update_time = Self::version_to_time(hist.last_update_version);
        self.append_row(&[
            ShowCell::Str(db_name.to_owned()),
            ShowCell::Str(tbl_name.to_owned()),
            ShowCell::Str(partition_name.to_owned()),
            ShowCell::Str(col_name.to_owned()),
            ShowCell::Int64(is_index),
            ShowCell::Time(update_time),
            ShowCell::Int64(hist.ndv),
            ShowCell::Int64(hist.null_count),
            ShowCell::Float64(avg_col_size_val),
            ShowCell::Float64(hist.correlation),
            ShowCell::Str(load_status.to_owned()),
            ShowCell::Int64(mem_usage.total_memory_usage()),
            ShowCell::Int64(mem_usage.hist_mem_usage()),
            ShowCell::Int64(mem_usage.topn_mem_usage()),
            ShowCell::Int64(mem_usage.cms_mem_usage()),
        ]);
    }

    // go: ShowExec.versionToTime L1
    pub(crate) fn version_to_time(version: u64) -> Time {
        const PHYSICAL_SHIFT_BITS: u64 = 18;
        let ms = (version >> PHYSICAL_SHIFT_BITS) as i64;
        let t = gostd::time::unix(ms / 1000, (ms % 1000) * 1_000_000).in_loc(&gostd::time::local());
        new_time(from_go_time(&t), mysql::TypeDatetime, 0)
    }

    // go: ShowExec.fetchShowStatsBuckets L2 (reads build-time dynamic_partition_prune snapshot, N2)
    pub(crate) async fn fetch_show_stats_buckets(&mut self) -> Result<(), Error> {
        let (Some(is), Some(h)) = (
            self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone),
            self.stats_handle.as_ref().map(Arc::clone),
        ) else {
            return Ok(());
        };
        let dbs = is.all_schema_names();
        for db in &dbs {
            let tables = is
                .schema_table_infos(IsCtx::background(), db)
                .await
                .map_err(trace)?
                .unwrap_or_default();
            for tbl in &tables {
                let pi = tbl.get_partition_info();
                if pi.is_none() || self.dynamic_partition_prune {
                    let partition_name = if pi.is_some() { "global" } else { "" };
                    let stats_tbl = h.get_physical_table_stats(tbl.id, tbl);
                    self.append_table_for_stats_buckets(
                        &db.o,
                        &tbl.name.o,
                        partition_name,
                        &stats_tbl,
                    )?;
                    if let Some(pi) = pi {
                        for def in pi.definitions.as_deref().unwrap_or(&[]) {
                            let part_stats = h.get_physical_table_stats(def.id, tbl);
                            self.append_table_for_stats_buckets(
                                &db.o,
                                &tbl.name.o,
                                &def.name.o,
                                &part_stats,
                            )?;
                        }
                    }
                } else if let Some(pi) = pi {
                    for def in pi.definitions.as_deref().unwrap_or(&[]) {
                        let part_stats = h.get_physical_table_stats(def.id, tbl);
                        self.append_table_for_stats_buckets(
                            &db.o,
                            &tbl.name.o,
                            &def.name.o,
                            &part_stats,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    // go: ShowExec.appendTableForStatsBuckets L1
    fn append_table_for_stats_buckets(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        stats_tbl: &Table,
    ) -> Result<(), Error> {
        if stats_tbl.pseudo {
            return Ok(());
        }
        let mut col_name_to_type: HashMap<String, u8> = HashMap::with_capacity(stats_tbl.col_num());
        for col in stats_tbl.stable_order_col_slice() {
            let col_name = &col.info.as_ref().expect("Column.Info").name.o;
            self.buckets_to_rows(
                db_name,
                tbl_name,
                partition_name,
                col_name,
                0,
                &col.histogram,
                None,
            )
            .map_err(trace)?;
            col_name_to_type.insert(col_name.clone(), col.histogram.tp.get_type());
        }
        for idx in stats_tbl.stable_order_idx_slice() {
            let idx_info = idx.info.as_ref().expect("Index.Info");
            let idx_cols = idx_info.columns.as_deref().unwrap_or(&[]);
            let mut idx_column_types = Vec::with_capacity(idx_cols.len());
            for ic in idx_cols {
                idx_column_types.push(col_name_to_type.get(&ic.name.o).copied().unwrap_or(0));
            }
            self.buckets_to_rows(
                db_name,
                tbl_name,
                partition_name,
                &idx_info.name.o,
                idx_cols.len(),
                &idx.histogram,
                Some(&idx_column_types),
            )
            .map_err(trace)?;
        }
        Ok(())
    }

    // go: ShowExec.fetchShowStatsTopN L2 (reads build-time dynamic_partition_prune snapshot, N2)
    pub(crate) async fn fetch_show_stats_top_n(&mut self) -> Result<(), Error> {
        let (Some(is), Some(h)) = (
            self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone),
            self.stats_handle.as_ref().map(Arc::clone),
        ) else {
            return Ok(());
        };
        let dbs = is.all_schema_names();
        for db in &dbs {
            let tables = is
                .schema_table_infos(IsCtx::background(), db)
                .await
                .map_err(trace)?
                .unwrap_or_default();
            for tbl in &tables {
                let pi = tbl.get_partition_info();
                if pi.is_none() || self.dynamic_partition_prune {
                    let partition_name = if pi.is_some() { "global" } else { "" };
                    let stats_tbl = h.get_physical_table_stats(tbl.id, tbl);
                    self.append_table_for_stats_top_n(
                        &db.o,
                        &tbl.name.o,
                        partition_name,
                        &stats_tbl,
                    )?;
                    if let Some(pi) = pi {
                        for def in pi.definitions.as_deref().unwrap_or(&[]) {
                            let part_stats = h.get_physical_table_stats(def.id, tbl);
                            self.append_table_for_stats_top_n(
                                &db.o,
                                &tbl.name.o,
                                &def.name.o,
                                &part_stats,
                            )?;
                        }
                    }
                } else if let Some(pi) = pi {
                    for def in pi.definitions.as_deref().unwrap_or(&[]) {
                        let part_stats = h.get_physical_table_stats(def.id, tbl);
                        self.append_table_for_stats_top_n(
                            &db.o,
                            &tbl.name.o,
                            &def.name.o,
                            &part_stats,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    // go: ShowExec.appendTableForStatsTopN L1
    fn append_table_for_stats_top_n(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        stats_tbl: &Table,
    ) -> Result<(), Error> {
        if stats_tbl.pseudo {
            return Ok(());
        }
        let mut col_name_to_type: HashMap<String, u8> = HashMap::with_capacity(stats_tbl.col_num());
        for col in stats_tbl.stable_order_col_slice() {
            let col_name = &col.info.as_ref().expect("Column.Info").name.o;
            let tp_byte = col.histogram.tp.get_type();
            self.top_n_to_rows(
                db_name,
                tbl_name,
                partition_name,
                col_name,
                1,
                0,
                col.top_n.as_deref(),
                Some(&[tp_byte]),
            )
            .map_err(trace)?;
            col_name_to_type.insert(col_name.clone(), tp_byte);
        }
        for idx in stats_tbl.stable_order_idx_slice() {
            let idx_info = idx.info.as_ref().expect("Index.Info");
            let idx_cols = idx_info.columns.as_deref().unwrap_or(&[]);
            let mut idx_column_types = Vec::with_capacity(idx_cols.len());
            for ic in idx_cols {
                idx_column_types.push(col_name_to_type.get(&ic.name.o).copied().unwrap_or(0));
            }
            self.top_n_to_rows(
                db_name,
                tbl_name,
                partition_name,
                &idx_info.name.o,
                idx_cols.len(),
                1,
                idx.top_n.as_deref(),
                Some(&idx_column_types),
            )
            .map_err(trace)?;
        }
        Ok(())
    }

    // go: ShowExec.topNToRows L2 (passes ExprContext::location() to value_to_string_with_loc instead of retaining SessionVars, N2)
    #[allow(clippy::too_many_arguments)]
    fn top_n_to_rows(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        col_name: &str,
        num_of_cols: usize,
        is_index: i64,
        top_n: Option<&TopN>,
        column_types: Option<&[u8]>,
    ) -> Result<(), Error> {
        let Some(top_n) = top_n else {
            return Ok(());
        };
        let loc = self.expr_ctx.get_eval_ctx().location();
        let mut tmp_datum: Datum;
        for meta in top_n.top_n() {
            tmp_datum = new_bytes_datum(meta.encoded.clone());
            let (val_bytes, res) =
                value_to_string_with_loc(Some(&loc), &tmp_datum, num_of_cols, column_types);
            res?;
            self.append_row(&[
                ShowCell::Str(db_name.to_owned()),
                ShowCell::Str(tbl_name.to_owned()),
                ShowCell::Str(partition_name.to_owned()),
                ShowCell::Str(col_name.to_owned()),
                ShowCell::Int64(is_index),
                ShowCell::Bytes(val_bytes),
                ShowCell::Uint64(meta.count),
            ]);
        }
        Ok(())
    }

    /// Converts histogram buckets to rows. If the histogram is built from an index, `num_of_cols`
    /// equals the number of index columns; otherwise `num_of_cols` is `0`.
    // go: ShowExec.bucketsToRows L2 (passes ExprContext::location() to value_to_string_with_loc instead of retaining SessionVars, N2)
    #[allow(clippy::too_many_arguments)]
    fn buckets_to_rows(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        col_name: &str,
        num_of_cols: usize,
        hist: &Histogram,
        idx_column_types: Option<&[u8]>,
    ) -> Result<(), Error> {
        let is_index: i64 = if num_of_cols > 0 { 1 } else { 0 };
        let loc = self.expr_ctx.get_eval_ctx().location();
        for i in 0..hist.len() {
            let lower = hist.get_lower(i);
            let (lower_bound_bytes, res) =
                value_to_string_with_loc(Some(&loc), &lower, num_of_cols, idx_column_types);
            res.map_err(trace)?;
            let upper = hist.get_upper(i);
            let (upper_bound_bytes, res) =
                value_to_string_with_loc(Some(&loc), &upper, num_of_cols, idx_column_types);
            res.map_err(trace)?;
            self.append_row(&[
                ShowCell::Str(db_name.to_owned()),
                ShowCell::Str(tbl_name.to_owned()),
                ShowCell::Str(partition_name.to_owned()),
                ShowCell::Str(col_name.to_owned()),
                ShowCell::Int64(is_index),
                ShowCell::Int64(i as i64),
                ShowCell::Int64(hist.buckets[i].count),
                ShowCell::Int64(hist.buckets[i].repeat),
                ShowCell::Bytes(lower_bound_bytes),
                ShowCell::Bytes(upper_bound_bytes),
                ShowCell::Int64(hist.buckets[i].ndv),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowStatsExtended L1
    pub(crate) async fn fetch_show_stats_extended(&mut self) -> Result<(), Error> {
        let (Some(is), Some(h)) = (
            self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone),
            self.stats_handle.as_ref().map(Arc::clone),
        ) else {
            return Ok(());
        };
        let dbs = is.all_schema_names();
        for db in dbs {
            let tables = is
                .schema_table_infos(IsCtx::background(), &db)
                .await
                .map_err(trace)?
                .unwrap_or_default();
            for tbl in tables {
                // Extended statistics for partitioned table is not supported now.
                if tbl.get_partition_info().is_some() {
                    continue;
                }
                let stats_tbl = h.get_physical_table_stats(tbl.id, &tbl);
                self.append_table_for_stats_extended(&db.l, &tbl, &stats_tbl);
            }
        }
        Ok(())
    }

    // go: ShowExec.appendTableForStatsExtended L1
    fn append_table_for_stats_extended(
        &mut self,
        db_name: &str,
        tbl: &TableInfo,
        stats_tbl: &Table,
    ) {
        if stats_tbl.pseudo {
            return;
        }
        let Some(ext) = stats_tbl.extended_stats.as_ref() else {
            return;
        };
        if ext.stats.is_empty() {
            return;
        }
        let cols = tbl.columns.as_deref().unwrap_or(&[]);
        let mut col_id_to_name: HashMap<i64, &str> = HashMap::with_capacity(cols.len());
        for col in cols {
            col_id_to_name.insert(col.id, col.name.l.as_str());
        }
        let mut sb = String::new();
        for (stats_name, item) in &ext.stats {
            sb.clear();
            sb.push('[');
            let mut all_cols_exist = true;
            for (i, col_id) in item.col_ids.iter().enumerate() {
                let Some(name) = col_id_to_name.get(col_id) else {
                    all_cols_exist = false;
                    break;
                };
                sb.push_str(name);
                if i + 1 != item.col_ids.len() {
                    sb.push(',');
                }
            }
            // The column may have been dropped while extended stats have not been GC'd yet.
            if !all_cols_exist {
                continue;
            }
            sb.push(']');
            let (stats_type, stats_val) = match item.tp {
                STATS_TYPE_CORRELATION => ("correlation", format!("{:.6}", item.scalar_vals)),
                STATS_TYPE_DEPENDENCY => ("dependency", item.string_vals.clone()),
                STATS_TYPE_CARDINALITY => ("cardinality", item.string_vals.clone()),
                _ => ("", String::new()),
            };
            self.append_row(&[
                ShowCell::Str(db_name.to_owned()),
                ShowCell::Str(tbl.name.l.clone()),
                ShowCell::Str(stats_name.clone()),
                ShowCell::Str(sb.clone()),
                ShowCell::Str(stats_type.to_owned()),
                ShowCell::Str(stats_val),
                ShowCell::Uint64(ext.last_update_version),
            ]);
        }
    }

    // go: ShowExec.fetchShowStatsMeta L2 (reads build-time dynamic_partition_prune snapshot, N2)
    pub(crate) async fn fetch_show_stats_meta(&mut self) -> Result<(), Error> {
        let (Some(is), Some(h)) = (
            self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone),
            self.stats_handle.as_ref().map(Arc::clone),
        ) else {
            return Ok(());
        };
        let dbs = is.all_schema_names();
        let field_filter = self
            .extractor
            .as_deref()
            .map(|e| e.field().to_owned())
            .unwrap_or_default();
        let field_pattern_like = self
            .extractor
            .as_deref()
            .and_then(|e| e.field_pattern_like());
        let dynamic_prune = self.dynamic_partition_prune;
        let table_info_result =
            is.list_tables_with_special_attribute(tidb_infoschema::context::partition_attribute);
        let mut partitioned_tables: HashMap<i64, Arc<TableInfo>> = HashMap::new();
        for res in table_info_result {
            for tbl in res.table_infos {
                partitioned_tables.insert(tbl.id, tbl);
            }
        }
        for db in dbs {
            if !field_filter.is_empty() && db.l != field_filter {
                continue;
            }
            if let Some(ref pat) = field_pattern_like
                && !pat.do_match(db.l.as_bytes())
            {
                continue;
            }
            let table_names = is.schema_simple_table_infos(&db).unwrap_or_default();
            for name_info in table_names {
                if let Some(partitioned_table) = partitioned_tables.get(&name_info.id) {
                    if dynamic_prune
                        && let Some(stats) =
                            h.get_non_pseudo_physical_table_stats(partitioned_table.id)
                    {
                        self.append_table_for_stats_meta(
                            &db.o,
                            &partitioned_table.name.o,
                            "global",
                            &stats,
                        );
                    }
                    if let Some(pi) = partitioned_table.get_partition_info()
                        && let Some(defs) = &pi.definitions
                    {
                        for def in defs {
                            if let Some(stats) = h.get_non_pseudo_physical_table_stats(def.id) {
                                self.append_table_for_stats_meta(
                                    &db.o,
                                    &partitioned_table.name.o,
                                    &def.name.o,
                                    &stats,
                                );
                            }
                        }
                    }
                } else if let Some(stats) = h.get_non_pseudo_physical_table_stats(name_info.id) {
                    self.append_table_for_stats_meta(&db.o, &name_info.name.o, "", &stats);
                }
            }
        }
        Ok(())
    }

    // go: ShowExec.appendTableForStatsMeta L1
    fn append_table_for_stats_meta(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        stats_tbl: &Table,
    ) {
        if stats_tbl.pseudo {
            return;
        }
        let last_analyze = if stats_tbl.is_analyzed() {
            ShowCell::Time(Self::version_to_time(stats_tbl.last_analyze_version))
        } else {
            ShowCell::Null
        };
        self.append_row(&[
            ShowCell::Str(db_name.to_owned()),
            ShowCell::Str(tbl_name.to_owned()),
            ShowCell::Str(partition_name.to_owned()),
            ShowCell::Time(Self::version_to_time(stats_tbl.version)),
            ShowCell::Int64(stats_tbl.modify_count),
            ShowCell::Int64(stats_tbl.realtime_count),
            last_analyze,
        ]);
    }

    // go: ShowExec.fetchShowStatsHealthy L2 (reads build-time dynamic_partition_prune snapshot, N2)
    pub(crate) async fn fetch_show_stats_healthy(&mut self) -> Result<(), Error> {
        let (Some(is), Some(h)) = (
            self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone),
            self.stats_handle.as_ref().map(Arc::clone),
        ) else {
            return Ok(());
        };
        let dbs = is.all_schema_names();
        let field_filter = self
            .extractor
            .as_deref()
            .map(|e| e.field().to_owned())
            .unwrap_or_default();
        let field_pattern_like = self
            .extractor
            .as_deref()
            .and_then(|e| e.field_pattern_like());
        let dynamic_prune = self.dynamic_partition_prune;
        let table_info_result =
            is.list_tables_with_special_attribute(tidb_infoschema::context::partition_attribute);
        let mut partitioned_tables: HashMap<i64, Arc<TableInfo>> = HashMap::new();
        for res in table_info_result {
            for tbl in res.table_infos {
                partitioned_tables.insert(tbl.id, tbl);
            }
        }
        for db in dbs {
            if !field_filter.is_empty() && db.l != field_filter {
                continue;
            }
            if let Some(ref pat) = field_pattern_like
                && !pat.do_match(db.l.as_bytes())
            {
                continue;
            }
            let table_names = is.schema_simple_table_infos(&db).unwrap_or_default();
            for name_info in table_names {
                if let Some(partitioned_table) = partitioned_tables.get(&name_info.id) {
                    if dynamic_prune
                        && let Some(stats) =
                            h.get_non_pseudo_physical_table_stats(partitioned_table.id)
                    {
                        self.append_table_for_stats_healthy(
                            &db.o,
                            &partitioned_table.name.o,
                            "global",
                            &stats,
                        );
                    }
                    if let Some(pi) = partitioned_table.get_partition_info()
                        && let Some(defs) = &pi.definitions
                    {
                        for def in defs {
                            if let Some(stats) = h.get_non_pseudo_physical_table_stats(def.id) {
                                self.append_table_for_stats_healthy(
                                    &db.o,
                                    &partitioned_table.name.o,
                                    &def.name.o,
                                    &stats,
                                );
                            }
                        }
                    }
                } else if let Some(stats) = h.get_non_pseudo_physical_table_stats(name_info.id) {
                    self.append_table_for_stats_healthy(&db.o, &name_info.name.o, "", &stats);
                }
            }
        }
        Ok(())
    }

    // go: ShowExec.appendTableForStatsHealthy L1
    fn append_table_for_stats_healthy(
        &mut self,
        db_name: &str,
        tbl_name: &str,
        partition_name: &str,
        stats_tbl: &Table,
    ) {
        let (healthy, ok) = Table::get_stats_healthy(Some(stats_tbl));
        if !ok {
            return;
        }
        self.append_row(&[
            ShowCell::Str(db_name.to_owned()),
            ShowCell::Str(tbl_name.to_owned()),
            ShowCell::Str(partition_name.to_owned()),
            ShowCell::Int64(healthy),
        ]);
    }

    // go: ShowExec.fetchShowHistogramsInFlight L1
    pub(crate) fn fetch_show_histograms_in_flight(&mut self) {
        let count = self
            .stats_handle
            .as_ref()
            .map(|h| h.clean_fake_items_for_show_hist_in_flights() as i64)
            .unwrap_or(0);
        self.append_row(&[ShowCell::Int64(count)]);
    }

    // go: ShowExec.fetchShowAnalyzeStatus L2 (reuses data_for_analyze_status_helper on build-time mysql.analyze_jobs snapshot, N2)
    pub(crate) async fn fetch_show_analyze_status(&mut self) -> Result<(), Error> {
        let Some(is) = self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone) else {
            return Ok(());
        };
        let jobs = self.analyze_jobs.take().unwrap_or_default();
        let loc = self.expr_ctx.get_eval_ctx().location();
        let rows = crate::infoschema_reader::compute_analyze_status_rows(
            jobs,
            is,
            self.privilege_manager.as_ref().map(Arc::clone),
            self.active_roles.clone(),
            self.stats_handle.as_ref().map(Arc::clone),
            loc,
            self.store.as_ref().map(Arc::clone),
        )
        .await?;
        for row in rows {
            self.append_datum_row(&row);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowColumnStatsUsage L2 (reads build-time mysql.column_stats_usage KV snapshot, N2)
    pub(crate) async fn fetch_show_column_stats_usage(&mut self) -> Result<(), Error> {
        let Some(is) = self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone) else {
            return Ok(());
        };
        let raw = self.column_stats_usage.take().unwrap_or_default();
        if raw.is_empty() {
            return Ok(());
        }
        let loc = self.expr_ctx.get_eval_ctx().location();
        let mut usage_map: ColumnStatsUsageMap = HashMap::with_capacity(raw.len());
        for r in raw {
            let last_used = r
                .last_used_at_utc
                .as_ref()
                .map(|t| new_time(from_go_time(&t.in_loc(&loc)), mysql::TypeTimestamp, 0));
            let last_analyzed = r
                .last_analyzed_at_utc
                .as_ref()
                .map(|t| new_time(from_go_time(&t.in_loc(&loc)), mysql::TypeTimestamp, 0));
            usage_map.insert((r.table_id, r.column_id), (last_used, last_analyzed));
        }

        let dbs = is.all_schema_names();
        let dynamic_prune = self.dynamic_partition_prune;
        for db in dbs {
            let tables = is
                .schema_table_infos(IsCtx::background(), &db)
                .await
                .map_err(trace)?
                .unwrap_or_default();
            for tbl in tables {
                let pi = tbl.get_partition_info();
                if pi.is_none() || dynamic_prune {
                    let part_name = if pi.is_some() { "global" } else { "" };
                    self.append_column_stats_usage_rows(&db.o, &tbl, tbl.id, part_name, &usage_map);
                    if let Some(pi) = pi
                        && let Some(defs) = &pi.definitions
                    {
                        for def in defs {
                            self.append_column_stats_usage_rows(
                                &db.o,
                                &tbl,
                                def.id,
                                &def.name.o,
                                &usage_map,
                            );
                        }
                    }
                } else if let Some(pi) = pi
                    && let Some(defs) = &pi.definitions
                {
                    for def in defs {
                        self.append_column_stats_usage_rows(
                            &db.o,
                            &tbl,
                            def.id,
                            &def.name.o,
                            &usage_map,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    // glue: inner loop of ShowExec.fetchShowColumnStatsUsage (`appendTableForColumnStatsUsage`)
    fn append_column_stats_usage_rows(
        &mut self,
        db_name: &str,
        tbl: &TableInfo,
        physical_id: i64,
        partition_name: &str,
        usage_map: &ColumnStatsUsageMap,
    ) {
        let Some(cols) = tbl.columns.as_deref() else {
            return;
        };
        for col in cols {
            let Some((last_used, last_analyzed)) = usage_map.get(&(physical_id, col.id)) else {
                continue;
            };
            let used_cell = match last_used {
                Some(t) => ShowCell::Time(*t),
                None => ShowCell::Null,
            };
            let analyzed_cell = match last_analyzed {
                Some(t) => ShowCell::Time(*t),
                None => ShowCell::Null,
            };
            self.append_row(&[
                ShowCell::Str(db_name.to_owned()),
                ShowCell::Str(tbl.name.o.clone()),
                ShowCell::Str(partition_name.to_owned()),
                ShowCell::Str(col.name.o.clone()),
                used_cell,
                analyzed_cell,
            ]);
        }
    }
}
