//! go-file: pkg/planner/cardinality/cross_estimation.go
//!
//! Row count adjustment for table / index scans under a limit using column correlations
//! (block D10.6 parts 1 & 2).

#![allow(non_upper_case_globals)]
#![allow(clippy::needless_range_loop)]

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::math::{max as fmax, min as fmin, pow as go_pow};
use tidb_expression::util::extract_columns_from_expressions;
use tidb_expression::{Column, ExprRef};
use tidb_parser::types::UnspecifiedLength;
use tidb_sessionctx::ranger::types::Range;
use tidb_statistics::{HistColl, Table, column_stats_is_invalid, index_stats_is_invalid};
use tidb_types::datum::{Datum, max_value_datum};

use super::row_count_column::get_row_count_by_column_ranges;
use super::row_count_index::get_row_count_by_index_ranges;
use crate::planctx::PlanCtx;
use crate::property::StatsInfo;
use crate::ranger;
use crate::util::AccessPath;

/// SelectionFactor is the factor which is used to estimate the row count of selection.
pub const SelectionFactor: f64 = 0.8;

/// AdjustRowCountForTableScanByLimit will adjust the row count for table scan by limit.
/// For a query like `select pk from t using index(primary) where pk > 10 limit 1`, the row count of the table scan
/// should be adjusted by the limit number 1, because only one row is returned.
///
/// Returns `Result` so boundary errors inside `ranger` / estimation propagate unchanged.
// go: AdjustRowCountForTableScanByLimit L1
pub fn adjust_row_count_for_table_scan_by_limit(
    sctx: &PlanCtx<'_>,
    ds_stats_info: &StatsInfo,
    ds_table_stats: &StatsInfo,
    ds_statistic_table: &Table,
    path: &AccessPath,
    expected_cnt: f64,
    desc: bool,
) -> Result<f64, Error> {
    let mut row_count = path.count_after_access;
    if expected_cnt < ds_stats_info.row_count {
        let selectivity = ds_stats_info.row_count / path.count_after_access;
        let uniform_est = fmin(path.count_after_access, expected_cnt / selectivity);

        let (corr_est, ok, corr) = cross_estimate_table_row_count(
            sctx,
            ds_stats_info,
            ds_table_stats,
            ds_statistic_table,
            path,
            expected_cnt,
            desc,
        )?;
        if ok {
            // to reduce risks of correlation adjustment, use the maximum between uniformEst and corrEst
            row_count = fmax(uniform_est, corr_est);
        } else {
            let abs = corr.abs();
            if abs < 1.0 {
                let correlation_factor = go_pow(1.0 - abs, sctx.vars.correlation_exp_factor as f64);
                row_count = fmin(path.count_after_access, uniform_est / correlation_factor);
            }
        }
    }
    Ok(row_count)
}

/// crossEstimateTableRowCount estimates row count of table scan using histogram of another column
/// which is in TableFilters and has high order correlation with handle column.
// go: crossEstimateTableRowCount L1
fn cross_estimate_table_row_count(
    sctx: &PlanCtx<'_>,
    ds_stats_info: &StatsInfo,
    ds_table_stats: &StatsInfo,
    ds_statistic_table: &Table,
    path: &AccessPath,
    expected_cnt: f64,
    desc: bool,
) -> Result<(f64, bool, f64), Error> {
    if ds_statistic_table.pseudo
        || path.table_filters.is_empty()
        || !sctx.vars.enable_correlation_adjustment
    {
        return Ok((0.0, false, 0.0));
    }
    let (col, corr) = get_most_corr_col4_handle(
        &path.table_filters,
        ds_statistic_table,
        sctx.vars.correlation_threshold,
    );
    cross_estimate_row_count(
        sctx,
        ds_stats_info,
        ds_table_stats,
        path,
        &path.table_filters,
        col.as_ref(),
        corr,
        expected_cnt,
        desc,
    )
}

/// AdjustRowCountForIndexScanByLimit will adjust the row count for index scan by limit.
// go: AdjustRowCountForIndexScanByLimit L1 [M-FMA]
pub fn adjust_row_count_for_index_scan_by_limit(
    sctx: &PlanCtx<'_>,
    ds_stats_info: &StatsInfo,
    ds_table_stats: &StatsInfo,
    ds_statistic_table: &Table,
    path: &AccessPath,
    expected_cnt: f64,
    desc: bool,
) -> Result<f64, Error> {
    let mut row_count = path.count_after_access;
    let (count, ok, corr) = cross_estimate_index_row_count(
        sctx,
        ds_stats_info,
        ds_table_stats,
        ds_statistic_table,
        path,
        expected_cnt,
        desc,
    )?;
    if ok {
        row_count = count;
    } else {
        let abs = corr.abs();
        if abs < 1.0 {
            let correlation_factor = go_pow(1.0 - abs, sctx.vars.correlation_exp_factor as f64);
            let selectivity = ds_stats_info.row_count / row_count;
            row_count = fmin(expected_cnt / selectivity / correlation_factor, row_count);
        }
    }
    let order_ratio = sctx.vars.opt_ordering_idx_sel_ratio;
    if path.count_after_access > row_count
        && order_ratio > 0.0
        && (!path.index_filters.is_empty() || !path.table_filters.is_empty())
    {
        // [M-FMA] cross_estimation.go:110 (gc fuses `rowCount += (path.CountAfterAccess - rowCount) * orderRatio`)
        row_count = super::madd(row_count, path.count_after_access - row_count, order_ratio);
    }
    Ok(row_count)
}

/// crossEstimateIndexRowCount estimates row count of index scan using histogram of another column
/// which is in TableFilters/IndexFilters and has high order correlation with the first index column.
// go: crossEstimateIndexRowCount L1
fn cross_estimate_index_row_count(
    sctx: &PlanCtx<'_>,
    ds_stats_info: &StatsInfo,
    ds_table_stats: &StatsInfo,
    ds_statistic_table: &Table,
    path: &AccessPath,
    expected_cnt: f64,
    desc: bool,
) -> Result<(f64, bool, f64), Error> {
    let filters_len = path.table_filters.len() + path.index_filters.len();
    if ds_statistic_table.pseudo
        || filters_len == 0
        || !sctx.vars.enable_extended_stats
        || !sctx.vars.enable_correlation_adjustment
    {
        return Ok((0.0, false, 0.0));
    }
    let (col, corr) =
        get_most_corr_col4_index(path, ds_statistic_table, sctx.vars.correlation_threshold);
    let mut filters = Vec::with_capacity(filters_len);
    filters.extend(path.table_filters.iter().cloned());
    filters.extend(path.index_filters.iter().cloned());
    cross_estimate_row_count(
        sctx,
        ds_stats_info,
        ds_table_stats,
        path,
        &filters,
        col.as_ref(),
        corr,
        expected_cnt,
        desc,
    )
}

/// crossEstimateRowCount is the common logic of crossEstimateTableRowCount and crossEstimateIndexRowCount.
// go: crossEstimateRowCount L1
#[allow(clippy::too_many_arguments)]
fn cross_estimate_row_count(
    sctx: &PlanCtx<'_>,
    ds_stats_info: &StatsInfo,
    ds_table_stats: &StatsInfo,
    path: &AccessPath,
    conds: &[ExprRef],
    col: Option<&Arc<Column>>,
    corr: f64,
    expected_cnt: f64,
    mut desc: bool,
) -> Result<(f64, bool, f64), Error> {
    // If the scan is not full range scan, we cannot use histogram of other columns for estimation, because
    // the histogram reflects value distribution in the whole table level.
    let Some(col) = col else {
        return Ok((0.0, false, corr));
    };
    if !path.access_conds.is_empty() {
        return Ok((0.0, false, corr));
    }
    let col_unique_id = col.unique_id;
    if corr < 0.0 {
        desc = !desc;
    }
    let rctx = sctx.ranger_ctx();
    let (access_conds, remained) = ranger::detach_conds_for_column(&rctx, conds, col);
    if access_conds.is_empty() {
        return Ok((0.0, false, corr));
    }
    let build_res = ranger::build_column_range(
        access_conds,
        &rctx,
        &col.ret_type,
        UnspecifiedLength,
        sctx.vars.range_max_size,
    );
    let (ranges, access_conds, _) = match build_res {
        Ok(res) => res,
        Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
        Err(_) => return Ok((0.0, false, corr)),
    };
    if ranges.is_empty() || access_conds.is_empty() {
        return Ok((0.0, true, corr));
    }
    let mut idx_id: i64 = -1;
    let idx_exists = ds_stats_info
        .hist_coll
        .as_deref()
        .and_then(|hc| hc.col_unique_id2_idx_ids.get(&col_unique_id))
        .is_some_and(|idx_ids| {
            if !idx_ids.is_empty() {
                idx_id = idx_ids[0];
            }
            true
        });
    let Some(table_hist_coll) = ds_table_stats.hist_coll.as_deref() else {
        return Ok((0.0, false, corr));
    };
    let (range_counts, ok) =
        get_column_range_counts(sctx, col_unique_id, &ranges, table_hist_coll, idx_id)?;
    if !ok {
        return Ok((0.0, false, corr));
    }
    let (converted_ranges, count, is_full) =
        convert_range_from_expected_cnt(&ranges, &range_counts, expected_cnt, desc);
    if is_full {
        return Ok((path.count_after_access, true, 0.0));
    }
    let range_count_res = if idx_exists {
        get_row_count_by_index_ranges(sctx, table_hist_coll, idx_id, &converted_ranges, &[])
    } else {
        get_row_count_by_column_ranges(sctx, table_hist_coll, col_unique_id, &converted_ranges)
    };
    let range_count = match range_count_res {
        Ok(v) => v,
        Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
        Err(_) => return Ok((0.0, false, corr)),
    };
    let mut scan_count = range_count + expected_cnt - count;
    if !remained.is_empty() {
        scan_count /= SelectionFactor;
    }
    scan_count = fmin(scan_count, path.count_after_access);
    Ok((scan_count, true, 0.0))
}

/// getColumnRangeCounts estimates row count for each range respectively.
// go: getColumnRangeCounts L1
fn get_column_range_counts(
    sctx: &PlanCtx<'_>,
    col_id: i64,
    ranges: &[Range],
    hist_coll: &HistColl,
    idx_id: i64,
) -> Result<(Vec<f64>, bool), Error> {
    let mut range_counts = vec![0.0; ranges.len()];
    for (i, ran) in ranges.iter().enumerate() {
        let count_res = if idx_id >= 0 {
            let idx_hist = hist_coll.get_idx(idx_id).map(Arc::as_ref);
            if index_stats_is_invalid(&*sctx.vars, idx_hist, hist_coll, idx_id) {
                return Ok((Vec::new(), false));
            }
            get_row_count_by_index_ranges(sctx, hist_coll, idx_id, std::slice::from_ref(ran), &[])
        } else {
            let col_hist = hist_coll.get_col(col_id).map(Arc::as_ref);
            if column_stats_is_invalid(col_hist, Some(&*sctx.vars), hist_coll, col_id) {
                return Ok((Vec::new(), false));
            }
            get_row_count_by_column_ranges(sctx, hist_coll, col_id, std::slice::from_ref(ran))
        };
        let count = match count_res {
            Ok(v) => v,
            Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
            Err(_) => return Ok((Vec::new(), false)),
        };
        range_counts[i] = count;
    }
    Ok((range_counts, true))
}

/// convertRangeFromExpectedCnt builds new ranges used to estimate row count we need to scan in
/// table scan before finding specified number of tuples which fall into input ranges.
// go: convertRangeFromExpectedCnt L1
fn convert_range_from_expected_cnt(
    ranges: &[Range],
    range_counts: &[f64],
    expected_cnt: f64,
    desc: bool,
) -> (Vec<Range>, f64, bool) {
    let mut count = 0.0;
    let converted_ranges = if desc {
        let mut idx: Option<usize> = None;
        for i in (0..ranges.len()).rev() {
            if count + range_counts[i] >= expected_cnt {
                idx = Some(i);
                break;
            }
            count += range_counts[i];
        }
        let Some(i) = idx else {
            return (Vec::new(), 0.0, true);
        };
        vec![Range {
            low_val: ranges[i].high_val.clone(),
            high_val: vec![max_value_datum()],
            low_exclude: !ranges[i].high_exclude,
            high_exclude: false,
            collators: ranges[i].collators.clone(),
        }]
    } else {
        let mut idx: Option<usize> = None;
        for i in 0..ranges.len() {
            if count + range_counts[i] >= expected_cnt {
                idx = Some(i);
                break;
            }
            count += range_counts[i];
        }
        let Some(i) = idx else {
            return (Vec::new(), 0.0, true);
        };
        vec![Range {
            low_val: vec![Datum::default()],
            high_val: ranges[i].low_val.clone(),
            low_exclude: false,
            high_exclude: !ranges[i].low_exclude,
            collators: ranges[i].collators.clone(),
        }]
    };
    (converted_ranges, count, false)
}

/// getMostCorrCol4Index checks if column in the condition is correlated enough with the first index column.
/// If the condition contains multiple columns, return None and get the max correlation.
///
/// L2 note: reads `path.full_idx_cols[0]` lazily inside each `&&` and treats `None` (pruned leading
/// index column) as no match instead of panicking on nil dereference when `col.id == item.col_ids[i]`.
// go: getMostCorrCol4Index L2 (treats pruned None FullIdxCols[0] as no match instead of panicking)
fn get_most_corr_col4_index(
    path: &AccessPath,
    hist_coll: &Table,
    threshold: f64,
) -> (Option<Arc<Column>>, f64) {
    let Some(ext) = hist_coll.extended_stats.as_deref() else {
        return (None, 0.0);
    };
    if ext.stats.is_empty() {
        return (None, 0.0);
    }
    let mut cols = extract_columns_from_expressions(Vec::new(), &path.table_filters, None);
    cols = extract_columns_from_expressions(cols, &path.index_filters, None);
    if cols.is_empty() {
        return (None, 0.0);
    }
    let mut col_set: HashSet<i64> = HashSet::new();
    let mut corr: f64 = 0.0;
    let mut corr_col: Option<Arc<Column>> = None;
    for col in cols {
        if !col_set.insert(col.unique_id) {
            continue;
        }
        let mut cur_corr = 0.0;
        for item in ext.stats.values() {
            if (col.id == item.col_ids[0]
                && path
                    .full_idx_cols
                    .first()
                    .and_then(|c| c.as_deref())
                    .is_some_and(|c| c.id == item.col_ids[1]))
                || (col.id == item.col_ids[1]
                    && path
                        .full_idx_cols
                        .first()
                        .and_then(|c| c.as_deref())
                        .is_some_and(|c| c.id == item.col_ids[0]))
            {
                cur_corr = item.scalar_vals;
                break;
            }
        }
        if corr_col.is_none() || corr.abs() < cur_corr.abs() {
            corr_col = Some(col);
            corr = cur_corr;
        }
    }
    if col_set.len() == 1 && corr.abs() >= threshold {
        return (corr_col, corr);
    }
    (None, corr)
}

/// getMostCorrCol4Handle checks if column in the condition is correlated enough with handle.
/// If the condition contains multiple columns, return None and get the max correlation.
// go: getMostCorrCol4Handle L1
fn get_most_corr_col4_handle(
    exprs: &[ExprRef],
    hist_coll: &Table,
    threshold: f64,
) -> (Option<Arc<Column>>, f64) {
    let cols = extract_columns_from_expressions(Vec::new(), exprs, None);
    if cols.is_empty() {
        return (None, 0.0);
    }
    let mut col_set: HashSet<i64> = HashSet::new();
    let mut corr: f64 = 0.0;
    let mut corr_col: Option<Arc<Column>> = None;
    for col in cols {
        if !col_set.insert(col.unique_id) {
            continue;
        }
        let Some(hist) = hist_coll.get_col(col.id) else {
            continue;
        };
        let cur_corr = hist.histogram.correlation;
        if corr_col.is_none() || corr.abs() < cur_corr.abs() {
            corr_col = Some(col);
            corr = cur_corr;
        }
    }
    if col_set.len() == 1 && corr.abs() >= threshold {
        return (corr_col, corr);
    }
    (None, corr)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql::TypeLong;
    use tidb_expression::Expr;
    use tidb_parser::types::FieldType;
    use tidb_statistics::table::{ExtendedStatsItem, new_extended_stats_coll};

    #[test]
    fn get_most_corr_col4_index_handles_none_full_idx_col_without_panicking() {
        let mut ext = new_extended_stats_coll();
        // Correlation on columns (2, 3) while filter references column 5, and another on (5, 1)
        // where FullIdxCols[0] was pruned to None.
        ext.stats.insert(
            "corr_other".to_string(),
            Arc::new(ExtendedStatsItem {
                col_ids: vec![2, 3],
                scalar_vals: 0.95,
                ..ExtendedStatsItem::default()
            }),
        );
        ext.stats.insert(
            "corr_pruned_first_idx".to_string(),
            Arc::new(ExtendedStatsItem {
                col_ids: vec![5, 1],
                scalar_vals: 0.95,
                ..ExtendedStatsItem::default()
            }),
        );
        let tbl = Table {
            extended_stats: Some(Arc::new(ext)),
            ..Table::default()
        };

        let filter_col = Column {
            id: 5,
            unique_id: 50,
            ret_type: Arc::new(FieldType::new(TypeLong)),
            ..Column::default()
        };
        let path = AccessPath {
            table_filters: vec![Expr::Column(filter_col).into_ref()],
            full_idx_cols: vec![None],
            ..AccessPath::default()
        };

        let (col, corr) = get_most_corr_col4_index(&path, &tbl, 0.5);
        assert!(col.is_none());
        assert_eq!(corr, 0.0);
    }
}
