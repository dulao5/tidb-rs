//! go-file: pkg/executor/show_stats.go
//!
//! `SHOW STATS_{LOCKED, HISTOGRAMS, BUCKETS, TOPN}` execution methods on [`ShowExec`]
//! (`D12.12` slice `SHOW4`, `specs/D12.12-show/spec.md`).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::errors::trace;
use tidb_base::{Error, gostd, mysql};
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_planner::cardinality::avg_col_size;
use tidb_statistics::cmsketch::TopN;
use tidb_statistics::histogram::{Histogram, value_to_string_with_loc};
use tidb_statistics::table::{CacheItemMemoryUsage, Table};
use tidb_types::datum::{Datum, new_bytes_datum};
use tidb_types::time::{Time, from_go_time, new_time};

use crate::show::{ShowCell, ShowExec};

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
}
