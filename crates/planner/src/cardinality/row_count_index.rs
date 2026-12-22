//! go-file: pkg/planner/cardinality/row_count_index.go
//!
//! Index range row count estimation (D10.6 parts 1 & 2): pseudo, stats v1 (CM Sketch +
//! cross-validation), and stats v2 (TopN + Histogram + exponential backoff + out-of-range).

// Go package-level names (pseudoEqualRate, TypeLonglong, ...), mapping rule M-GONAME.
#![allow(non_upper_case_globals)]
#![allow(clippy::needless_range_loop)]

use std::sync::{Arc, LazyLock};

use tidb_base::Error;
use tidb_base::errors::trace;
use tidb_base::gostd::conv::f64_to_i64;
use tidb_base::gostd::math::{max as fmax, min as fmin};
use tidb_base::gostd::time::utc;
use tidb_chunk::Row;
use tidb_expression::Column;
use tidb_kv::key::Key;
use tidb_sessionctx::debugtrace::{TraceValue, enter_context_common, record_named_values};
use tidb_sessionctx::ranger::types::Range;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_statistics::cmsketch::{
    TopN, top_n_between_count_with_trace, top_n_num, top_n_total_count,
};
use tidb_statistics::debugtrace::debug_trace_buckets;
use tidb_statistics::scalar::enum_range_values;
use tidb_statistics::{
    Column as StatsColumn, HistColl, Histogram, Index, Version1, Version2, column_stats_is_invalid,
    index_stats_is_invalid,
};
use tidb_types::datum::{
    Datum, KindBinaryLiteral, KindBytes, KindMaxValue, KindMysqlBit, KindNull, KindString,
    new_bytes_datum,
};

use super::clamp_f64;
use super::pseudo::get_pseudo_row_count_by_index_ranges;
use super::row_count_column::get_row_count_by_column_ranges;
use super::selectivity::{
    get_equal_cond_selectivity, is_last_bucket_end_value_underrepresented,
    out_of_range_eq_selectivity, outOfRangeBetweenRate,
};
use super::trace::{
    DebugTraceAddRowCountType, StatsItem, ce_trace_range, debug_trace_end_estimate_range,
    debug_trace_get_row_count_input, debug_trace_start_estimate_range,
    record_used_item_stats_status,
};
use crate::PlanCtx;
use crate::core::cost::ToleranceFactor;
use crate::util::fixcontrol::{self, Fix47400};

static NULL_KEY_BYTES: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let mut b = Vec::new();
    let _ = tidb_codec::codec::encode_key(&utc(), &mut b, &[Datum::default()]);
    b
});

/// GetRowCountByIndexRanges estimates the row count by a slice of Range.
// go: GetRowCountByIndexRanges L1
pub fn get_row_count_by_index_ranges(
    sctx: &PlanCtx<'_>,
    coll: &HistColl,
    idx_id: i64,
    index_ranges: &[Range],
    idx_cols: &[Arc<Column>],
) -> Result<f64, Error> {
    let vars = &*sctx.vars;
    let sc = vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        let g = enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.GetRowCountByIndexRanges",
        );
        debug_trace_get_row_count_input(sctx, idx_id, index_ranges);
        Some(g)
    } else {
        None
    };
    let mut name = String::new();
    let res = (|| -> Result<f64, Error> {
        let idx = coll.get_idx(idx_id).map(Arc::as_ref);
        if let Some(i) = idx
            && let Some(info) = i.info.as_ref()
        {
            name = info.name.o.clone();
        }
        let col_names: Vec<String> = if sc.enable_optimizer_ce_trace {
            idx.and_then(|i| i.info.as_ref())
                .and_then(|info| info.columns.as_ref())
                .map(|cols| cols.iter().map(|c| c.name.o.clone()).collect())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        record_used_item_stats_status(sctx, StatsItem::Index(idx), coll.physical_id, idx_id);
        // Fast-path: a full-range scan over a non-MV index returns exactly RealtimeCount
        // regardless of histogram availability, so we can short-circuit before
        // IndexStatsIsInvalid — which would otherwise queue an unnecessary async
        // histogram load whenever the index stats are not fully loaded.
        if let Some(idx) = idx
            && can_skip_index_estimation(idx, index_ranges)
        {
            let (realtime_cnt, _) = coll.get_scaled_realtime_and_modify_cnt(Some(idx));
            return Ok(realtime_cnt as f64);
        }
        if index_stats_is_invalid(vars, idx, coll, idx_id) {
            let mut cols_len: isize = -1;
            if let Some(idx) = idx
                && idx.info.as_ref().expect("Index.Info").unique
            {
                cols_len = idx
                    .info
                    .as_ref()
                    .expect("Index.Info")
                    .columns
                    .as_ref()
                    .map_or(0, Vec::len) as isize;
            }
            let result = get_pseudo_row_count_by_index_ranges(
                &sc.type_ctx(),
                index_ranges,
                coll.realtime_count as f64,
                cols_len,
            )?;
            if sc.enable_optimizer_ce_trace && idx.is_some() {
                ce_trace_range(
                    sctx,
                    coll.physical_id,
                    &col_names,
                    index_ranges,
                    "Index Stats-Pseudo",
                    result as u64,
                );
            }
            return Ok(result);
        }
        let idx = idx.expect("valid index stats");
        let (realtime_cnt, modify_count) = coll.get_scaled_realtime_and_modify_cnt(Some(idx));
        if debug_trace {
            record_named_values(
                sc,
                vec![
                    (
                        "Histogram NotNull Count",
                        TraceValue::float(idx.histogram.not_null_count()),
                    ),
                    (
                        "TopN total count",
                        TraceValue::uint(top_n_total_count(idx.top_n.as_deref())),
                    ),
                    (
                        "Increase Factor",
                        TraceValue::float(idx.get_increase_factor(realtime_cnt)),
                    ),
                ],
            );
        }
        let res = if idx.cm_sketch.is_some() && idx.stats_ver == Version1 {
            get_index_row_count_for_stats_v1(sctx, coll, idx_id, index_ranges)
        } else {
            get_index_row_count_for_stats_v2(
                sctx,
                idx,
                Some(coll),
                index_ranges,
                idx_cols,
                realtime_cnt,
                modify_count,
            )
        };
        if sc.enable_optimizer_ce_trace {
            let cnt = res.as_ref().copied().unwrap_or(0.0);
            ce_trace_range(
                sctx,
                coll.physical_id,
                &col_names,
                index_ranges,
                "Index Stats",
                cnt as u64,
            );
        }
        res
    })();
    if debug_trace {
        let result_val = res.as_ref().copied().unwrap_or(0.0);
        record_named_values(
            sc,
            vec![
                ("Name", TraceValue::string(name)),
                ("Result", TraceValue::float(result_val)),
            ],
        );
    }
    res
}

/// getIndexRowCountForStatsV1 estimates the row count for stats version 1 index ranges.
// go: getIndexRowCountForStatsV1 L1 [M-FMA]
fn get_index_row_count_for_stats_v1(
    sctx: &PlanCtx<'_>,
    coll: &HistColl,
    idx_id: i64,
    index_ranges: &[Range],
) -> Result<f64, Error> {
    let sc = sctx.vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        Some(enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.getIndexRowCountForStatsV1",
        ))
    } else {
        None
    };
    let idx = coll.get_idx(idx_id).expect("valid index stats");
    let mut total_count: f64 = 0.0;
    for ran in index_ranges {
        if debug_trace {
            debug_trace_start_estimate_range(sctx, ran, None, None, total_count);
        }
        let mut range_position = get_ordinal_of_range_cond(sc, ran);
        let mut range_vals: Option<Vec<Datum>> = None;
        // Try to enum the last range values.
        if range_position != ran.low_val.len() {
            range_vals = enum_range_values(
                &ran.low_val[range_position],
                &ran.high_val[range_position],
                ran.low_exclude,
                ran.high_exclude,
            );
            if range_vals.is_some() {
                range_position += 1;
            }
        }
        // If first one is range, just use the previous way to estimate; if it is [NULL, NULL] range
        // on single-column index, use previous way as well, because CMSketch does not contain null
        // values in this case.
        if range_position == 0 || is_single_col_idx_null_range(idx, ran) {
            let (realtime_cnt, modify_count) = coll.get_scaled_realtime_and_modify_cnt(Some(idx));
            let count = get_index_row_count_for_stats_v2(
                sctx,
                idx,
                None,
                std::slice::from_ref(ran),
                &[],
                realtime_cnt,
                modify_count,
            )
            .map_err(trace)?;
            if debug_trace {
                debug_trace_end_estimate_range(sctx, count, DebugTraceAddRowCountType::Range);
            }
            total_count += count;
            continue;
        }
        let mut selectivity: f64 = 0.0;
        // use CM Sketch to estimate the equal conditions
        if let Some(range_vals) = range_vals {
            let mut bytes = Vec::new();
            let err = tidb_codec::codec::encode_key(
                &sc.time_zone(),
                &mut bytes,
                &ran.low_val[..range_position - 1],
            );
            if let Err(e) = err {
                sc.handle_error(e).map_err(trace)?;
            }
            let prefix_len = bytes.len();
            for val in &range_vals {
                bytes.truncate(prefix_len);
                let err = tidb_codec::codec::encode_key(
                    &sc.time_zone(),
                    &mut bytes,
                    std::slice::from_ref(val),
                );
                if let Err(e) = err {
                    sc.handle_error(e)?;
                }
                let res = get_equal_cond_selectivity(sctx, coll, idx, &bytes, range_position, ran)
                    .map_err(trace)?;
                selectivity += res;
            }
        } else {
            let mut bytes = Vec::new();
            let err = tidb_codec::codec::encode_key(
                &sc.time_zone(),
                &mut bytes,
                &ran.low_val[..range_position],
            );
            if let Err(e) = err {
                sc.handle_error(e).map_err(trace)?;
            }
            selectivity = get_equal_cond_selectivity(sctx, coll, idx, &bytes, range_position, ran)
                .map_err(trace)?;
        }
        // use histogram to estimate the range condition
        if range_position != ran.low_val.len() {
            let rang = Range {
                low_val: vec![ran.low_val[range_position].clone()],
                low_exclude: ran.low_exclude,
                high_val: vec![ran.high_val[range_position].clone()],
                high_exclude: ran.high_exclude,
                collators: vec![ran.collators[range_position]],
            };
            let col_unique_ids = coll
                .idx2_col_unique_ids
                .get(&idx_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let col_unique_id = if range_position >= col_unique_ids.len() {
                -1
            } else {
                col_unique_ids[range_position]
            };
            // prefer index stats over column stats
            let count = if let Some(idx_ids) = coll.col_unique_id2_idx_ids.get(&col_unique_id)
                && !idx_ids.is_empty()
            {
                let sub_idx_id = idx_ids[0];
                get_row_count_by_index_ranges(sctx, coll, sub_idx_id, &[rang], &[])
            } else {
                get_row_count_by_column_ranges(sctx, coll, col_unique_id, &[rang])
            }
            .map_err(trace)?;
            selectivity = selectivity * count / idx.total_row_count();
        }
        let idx_total = idx.total_row_count();
        if debug_trace {
            debug_trace_end_estimate_range(
                sctx,
                selectivity * idx_total,
                DebugTraceAddRowCountType::Range,
            );
        }
        // [M-FMA] row_count_index.go:211: count := selectivity * idx.TotalRowCount(); totalCount += count
        total_count = super::madd(total_count, selectivity, idx_total);
    }
    if total_count > idx.total_row_count() {
        total_count = idx.total_row_count();
    }
    Ok(total_count)
}

/// isSingleColIdxNullRange checks if a range is [NULL, NULL] on a single-column index.
// go: isSingleColIdxNullRange L1
fn is_single_col_idx_null_range(idx: &Index, ran: &Range) -> bool {
    let idx_cols_len = idx
        .info
        .as_ref()
        .expect("Index.Info")
        .columns
        .as_ref()
        .map_or(0, Vec::len);
    if idx_cols_len > 1 {
        return false;
    }
    let (l, h) = (&ran.low_val[0], &ran.high_val[0]);
    l.is_null() && h.is_null()
}

/// getIndexRowCountForStatsV2 uses modifyCount to validate and realtimeRowCount to adjust
/// the influence of modifications on the table.
// go: getIndexRowCountForStatsV2 L1 [M-FMA]
fn get_index_row_count_for_stats_v2(
    sctx: &PlanCtx<'_>,
    idx: &Index,
    coll: Option<&HistColl>,
    index_ranges: &[Range],
    idx_cols: &[Arc<Column>],
    realtime_row_count: i64,
    modify_count: i64,
) -> Result<f64, Error> {
    let sc = sctx.vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        Some(enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.getIndexRowCountForStatsV2",
        ))
    } else {
        None
    };
    let mut total_count: f64 = 0.0;
    let idx_info = idx.info.as_ref().expect("Index.Info");
    let idx_info_cols_len = idx_info.columns.as_ref().map_or(0, Vec::len);
    let is_single_col_idx = idx_info_cols_len == 1;
    for index_range in index_ranges {
        let mut count: f64 = 0.0;
        let mut lb = Vec::new();
        let err = tidb_codec::codec::encode_key(&sc.time_zone(), &mut lb, &index_range.low_val);
        if let Err(e) = err {
            sc.handle_error(e)?;
        }
        let mut rb = Vec::new();
        let err = tidb_codec::codec::encode_key(&sc.time_zone(), &mut rb, &index_range.high_val);
        if let Err(e) = err {
            sc.handle_error(e)?;
        }
        if debug_trace {
            debug_trace_start_estimate_range(sctx, index_range, Some(&lb), Some(&rb), total_count);
        }
        let full_len = index_range.low_val.len() == index_range.high_val.len()
            && index_range.low_val.len() == idx_info_cols_len;
        if lb == rb {
            // case 1: it's a point
            if index_range.low_exclude || index_range.high_exclude {
                if debug_trace {
                    debug_trace_end_estimate_range(
                        sctx,
                        0.0,
                        DebugTraceAddRowCountType::Impossible,
                    );
                }
                continue;
            }
            if full_len {
                // At most 1 in this case.
                if idx_info.unique {
                    if !index_range.is_only_null() {
                        total_count += 1.0;
                        if debug_trace {
                            debug_trace_end_estimate_range(
                                sctx,
                                1.0,
                                DebugTraceAddRowCountType::UniquePoint,
                            );
                        }
                        continue;
                    }
                    // Upstream Go v8.5.8 bug kept (#644): row_count_index.go:275 assigns `=` instead
                    // of `+=`, overwriting any totalCount accumulated from earlier indexRanges.
                    total_count = idx.histogram.null_count as f64;
                    if debug_trace {
                        debug_trace_end_estimate_range(
                            sctx,
                            idx.histogram.null_count as f64,
                            DebugTraceAddRowCountType::UniquePoint,
                        );
                    }
                    continue;
                }
                count = equal_row_count_on_index(sctx, idx, &lb, realtime_row_count, modify_count);
                let factor = idx.get_increase_factor(realtime_row_count);
                if debug_trace {
                    debug_trace_end_estimate_range(
                        sctx,
                        count * factor,
                        DebugTraceAddRowCountType::Point,
                    );
                }
                // [M-FMA] row_count_index.go:287: count *= factor; totalCount += count
                total_count = super::madd(total_count, count, factor);
                continue;
            }
        }

        // case 2: it's an interval
        // The final interval is [low, high)
        if index_range.low_exclude {
            lb = Key::from(lb).prefix_next().to_vec();
        }
        if !index_range.high_exclude {
            rb = Key::from(rb).prefix_next().to_vec();
        }
        let low_is_null = lb == *NULL_KEY_BYTES;
        if is_single_col_idx && low_is_null {
            count += idx.histogram.null_count as f64;
        }
        let l = new_bytes_datum(lb.clone());
        let r = new_bytes_datum(rb.clone());
        let mut exp_backoff_success = false;
        // Due to the limitation of calcFraction and convertDatumToScalar, the histogram actually won't estimate anything.
        // If the first column's range is point.
        if let Some(coll) = coll
            && get_ordinal_of_range_cond(sc, index_range) > 0
            && idx.stats_ver >= Version2
        {
            let (exp_backoff_sel, ok) =
                exp_backoff_estimation(sctx, idx, coll, index_range, idx_cols)?;
            exp_backoff_success = ok;
            if exp_backoff_success {
                let mut exp_backoff_cnt = exp_backoff_sel * idx.total_row_count();

                let mut upper_limit = exp_backoff_cnt;
                // Use the multi-column stats to calculate the max possible row count of [l, r)
                if !idx.histogram.is_empty() {
                    let (_, lower_bkt, _, _) = idx.histogram.locate_bucket_with_trace(Some(sc), &l);
                    let (_, upper_bkt, _, _) = idx.histogram.locate_bucket_with_trace(Some(sc), &r);
                    if debug_trace {
                        debug_trace_buckets(
                            sc,
                            &idx.histogram,
                            &[lower_bkt as isize - 1, upper_bkt as isize],
                        );
                    }
                    // Use Count of the Bucket before l as the lower bound.
                    let pre_count = if lower_bkt > 0 {
                        idx.histogram.buckets[lower_bkt - 1].count as f64
                    } else {
                        0.0
                    };
                    // Use Count of the Bucket where r exists as the upper bound.
                    let upper_cnt = idx.histogram.buckets[upper_bkt].count as f64;
                    upper_limit = upper_cnt - pre_count;
                    upper_limit +=
                        top_n_between_count_with_trace(idx.top_n.as_deref(), Some(sc), &lb, &rb)
                            as f64;
                }

                if exp_backoff_cnt > upper_limit {
                    exp_backoff_cnt = upper_limit;
                }
                count += exp_backoff_cnt;
            }
        }
        if !exp_backoff_success {
            count += between_row_count_on_index(Some(sctx), idx, &l, &r);
        }

        // If the current table row count has changed, we should scale the row count accordingly.
        let increase_factor = idx.get_increase_factor(realtime_row_count);
        let pre_scale_count = count;
        count *= increase_factor;

        // Calculate if the estimate already covers the full range of realtimeRowCount.
        // Use a tolerance factor to avoid precision issues.
        let at_full_range = count >= realtime_row_count as f64 * (1.0 - ToleranceFactor);
        // handling the out-of-range part if the estimate does not cover the full range.
        if !at_full_range
            && ((out_of_range_on_index(idx, &l) && !(is_single_col_idx && low_is_null))
                || out_of_range_on_index(idx, &r))
        {
            let mut hist_ndv = idx.histogram.ndv;
            // Exclude the TopN in Stats Version 2
            if idx.stats_ver == Version2 {
                let col_ids = coll
                    .expect("coll required for StatsVer 2 out-of-range")
                    .idx2_col_unique_ids
                    .get(&idx.histogram.id)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                // Retrieve column statistics for the 1st index column
                let c = coll.and_then(|co| col_ids.first().and_then(|&cid| co.get_col(cid)));
                let is_single_col_range = index_range.low_val.len() == index_range.high_val.len()
                    && index_range.low_val.len() == 1;
                if is_single_col_range
                    && let Some(c) = c
                    && c.histogram.ndv > 0
                    && !c.histogram.is_empty()
                {
                    hist_ndv = c.histogram.ndv - top_n_num(c.top_n.as_deref()) as i64;
                    let oor = c.histogram.out_of_range_row_count(
                        sctx.vars,
                        &index_range.low_val[0],
                        &index_range.high_val[0],
                        realtime_row_count,
                        modify_count,
                        hist_ndv,
                    );
                    // [M-FMA] row_count_index.go:369
                    count = super::madd(oor, pre_scale_count, increase_factor);
                } else {
                    hist_ndv -= top_n_num(idx.top_n.as_deref()) as i64;
                    let oor = idx.histogram.out_of_range_row_count(
                        sctx.vars,
                        &l,
                        &r,
                        realtime_row_count,
                        modify_count,
                        hist_ndv,
                    );
                    // [M-FMA] row_count_index.go:373
                    count = super::madd(oor, pre_scale_count, increase_factor);
                }
            } else {
                let oor = idx.histogram.out_of_range_row_count(
                    sctx.vars,
                    &l,
                    &r,
                    realtime_row_count,
                    modify_count,
                    hist_ndv,
                );
                // [M-FMA] row_count_index.go:376
                count = super::madd(oor, pre_scale_count, increase_factor);
            }
        }

        if debug_trace {
            debug_trace_end_estimate_range(sctx, count, DebugTraceAddRowCountType::Range);
        }
        total_count += count;
    }
    let allow_zero_est = fixcontrol::get_bool_with_default(
        sctx.vars.get_optimizer_fix_control_map(),
        Fix47400,
        false,
    );
    if allow_zero_est {
        total_count = clamp_f64(total_count, 0.0, realtime_row_count as f64);
    } else {
        // Don't allow the final result to go below 1 row
        total_count = clamp_f64(total_count, 1.0, realtime_row_count as f64);
    }
    Ok(total_count)
}

/// StatsProvider defines the interface for statistics that can provide the necessary
/// information for row count estimation with uniform distribution.
pub(crate) trait StatsProvider {
    // glue: interface method StatsProvider.GetHistogram
    fn get_histogram(&self) -> &Histogram;
    // glue: interface method StatsProvider.GetTopN
    fn get_top_n(&self) -> Option<&TopN>;
    // glue: interface method StatsProvider.TotalRowCount
    fn total_row_count(&self) -> f64;
}

impl StatsProvider for StatsColumn {
    // glue: StatsProvider impl for Column
    fn get_histogram(&self) -> &Histogram {
        self.get_histogram()
    }
    // glue: StatsProvider impl for Column
    fn get_top_n(&self) -> Option<&TopN> {
        self.get_top_n()
    }
    // glue: StatsProvider impl for Column
    fn total_row_count(&self) -> f64 {
        self.total_row_count()
    }
}

impl StatsProvider for Index {
    // glue: StatsProvider impl for Index
    fn get_histogram(&self) -> &Histogram {
        self.get_histogram()
    }
    // glue: StatsProvider impl for Index
    fn get_top_n(&self) -> Option<&TopN> {
        self.get_top_n()
    }
    // glue: StatsProvider impl for Index
    fn total_row_count(&self) -> f64 {
        self.total_row_count()
    }
}

/// estimateRowCountWithUniformDistribution estimates row count using uniform distribution assumption
/// for values not covered by TopN or histograms.
// go: estimateRowCountWithUniformDistribution L1
pub(crate) fn estimate_row_count_with_uniform_distribution(
    stats: Option<&dyn StatsProvider>,
    realtime_row_count: i64,
    modify_count: i64,
) -> f64 {
    let Some(stats) = stats else {
        return 1.0;
    };
    let histogram = stats.get_histogram();
    let top_n = stats.get_top_n();
    // Calculate histNDV excluding TopN from NDV
    let mut hist_ndv = (histogram.ndv - top_n_num(top_n) as i64) as f64;
    let not_null_count = histogram.not_null_count();

    // Branch 1: all NDV's are in TopN, and no histograms.
    if hist_ndv <= 0.0 || not_null_count == 0.0 {
        // We have no histograms, but c.Histogram.NDV > c.TopN.Num().
        // This can happen when sampling collects fewer than all NDV.
        if hist_ndv > 0.0 && modify_count == 0 {
            let mut top_n_min_count: u64 = 0;
            if let Some(top_n) = top_n
                && !top_n.top_n().is_empty()
            {
                top_n_min_count = top_n.top_n()[0].count;
                for item in top_n.top_n() {
                    if item.count < top_n_min_count {
                        top_n_min_count = item.count;
                    }
                }
            }
            return fmax(top_n_min_count.wrapping_sub(1) as f64, 1.0);
        }
        // If the table hasn't been modified, it's safe to return 0.
        if modify_count == 0 {
            return 0.0;
        }
        // Reset to the original NDV, or if no NDV - derive an NDV using sqrt
        if histogram.ndv > 0 {
            hist_ndv = histogram.ndv as f64;
        } else {
            hist_ndv = fmax(stats.total_row_count(), realtime_row_count as f64).sqrt();
        }
        hist_ndv = fmax(hist_ndv, outOfRangeBetweenRate as f64);
        let total_row_count = fmin(
            stats.total_row_count(),
            realtime_row_count as f64 - stats.total_row_count(),
        );
        return fmax(1.0, total_row_count / hist_ndv);
    }
    // branch 2: some NDV's are in histograms
    not_null_count / hist_ndv
}

/// equalRowCountOnIndex estimates the row count by a slice of Range and a Datum.
// go: equalRowCountOnIndex L1 [M-F2I]
fn equal_row_count_on_index(
    sctx: &PlanCtx<'_>,
    idx: &Index,
    b: &[u8],
    realtime_row_count: i64,
    modify_count: i64,
) -> f64 {
    let sc = sctx.vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        let g = enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.equalRowCountOnIndex",
        );
        record_named_values(sc, vec![("Encoded Value", TraceValue::bytes(Some(b)))]);
        Some(g)
    } else {
        None
    };
    let result = (|| -> f64 {
        let idx_cols_len = idx
            .info
            .as_ref()
            .expect("Index.Info")
            .columns
            .as_ref()
            .map_or(0, Vec::len);
        if idx_cols_len == 1 && b == *NULL_KEY_BYTES {
            return idx.histogram.null_count as f64;
        }
        let val = new_bytes_datum(b.to_vec());
        if idx.stats_ver < Version2 {
            if idx.histogram.ndv > 0 && out_of_range_on_index(idx, &val) {
                return out_of_range_eq_selectivity(
                    Some(sctx),
                    idx.histogram.ndv,
                    realtime_row_count,
                    f64_to_i64(idx.total_row_count()),
                ) * idx.total_row_count();
            }
            if idx.cm_sketch.is_some() {
                return idx.query_bytes_with_trace(Some(sc), b) as f64;
            }
            let (hist_row_count, _) =
                idx.histogram
                    .equal_row_count_with_trace(Some(sc), &val, false);
            return hist_row_count;
        }
        // stats version == 2
        // 1. try to find this value in TopN (Go guards `if idx.TopN != nil` at row_count_index.go:509)
        if let Some(top_n) = idx.top_n.as_deref() {
            let (count, found) = top_n.query_top_n_with_trace(Some(sc), b);
            if found {
                return count as f64;
            }
        }
        // 2. try to find this value in bucket.Repeat(the last value in every bucket)
        let (hist_cnt, matched) = idx
            .histogram
            .equal_row_count_with_trace(Some(sc), &val, true);
        let hist_ndv = (idx.histogram.ndv - top_n_num(idx.top_n.as_deref()) as i64) as f64;
        if matched
            && !is_last_bucket_end_value_underrepresented(
                Some(sc),
                &idx.histogram,
                &val,
                hist_cnt,
                hist_ndv,
                realtime_row_count,
                modify_count,
            )
        {
            return hist_cnt;
        }
        // 3. use uniform distribution assumption for the rest
        estimate_row_count_with_uniform_distribution(Some(idx), realtime_row_count, modify_count)
    })();
    if debug_trace {
        record_named_values(sc, vec![("Result", TraceValue::float(result))]);
    }
    result
}

/// expBackoffEstimation estimates the multi-col cases following the Exponential Backoff.
// go: expBackoffEstimation L1
fn exp_backoff_estimation(
    sctx: &PlanCtx<'_>,
    idx: &Index,
    coll: &HistColl,
    index_range: &Range,
    idx_cols: &[Arc<Column>],
) -> Result<(f64, bool), Error> {
    let sc = sctx.vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        Some(enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.expBackoffEstimation",
        ))
    } else {
        None
    };
    let res = (|| -> Result<(f64, bool), Error> {
        let mut tmp_ran = [Range {
            low_val: vec![Datum::default()],
            high_val: vec![Datum::default()],
            low_exclude: false,
            high_exclude: false,
            collators: vec![index_range.collators[0]],
        }];
        let cols_ids = coll
            .idx2_col_unique_ids
            .get(&idx.histogram.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut single_column_est_results: Vec<f64> = Vec::with_capacity(index_range.low_val.len());
        for i in 0..index_range.low_val.len() {
            tmp_ran[0].low_val[0] = index_range.low_val[i].clone();
            tmp_ran[0].high_val[0] = index_range.high_val[i].clone();
            tmp_ran[0].collators[0] = index_range.collators[0];
            if i == index_range.low_val.len() - 1 {
                tmp_ran[0].low_exclude = index_range.low_exclude;
                tmp_ran[0].high_exclude = index_range.high_exclude;
            }
            let col_id = cols_ids[i];
            let mut selectivity: f64 = 0.0;
            let mut last_err: Option<Error> = None;
            let mut found_stats = false;
            if !column_stats_is_invalid(
                coll.get_col(col_id).map(Arc::as_ref),
                Some(&*sctx.vars),
                coll,
                col_id,
            ) {
                found_stats = true;
                match get_row_count_by_column_ranges(sctx, coll, col_id, &tmp_ran) {
                    Ok(count) => {
                        selectivity = count / coll.realtime_count as f64;
                    }
                    Err(e) => {
                        last_err = Some(e);
                    }
                }
            }
            if let Some(idx_ids) = coll.col_unique_id2_idx_ids.get(&col_id)
                && !found_stats
                && index_range.low_val.len() > 1
            {
                for &sub_idx_id in idx_ids {
                    let Some(idx_stats) = coll.get_idx(sub_idx_id).map(Arc::as_ref) else {
                        continue;
                    };
                    if index_stats_is_invalid(&*sctx.vars, Some(idx_stats), coll, sub_idx_id) {
                        continue;
                    }
                    found_stats = true;
                    match get_row_count_by_index_ranges(sctx, coll, sub_idx_id, &tmp_ran, &[]) {
                        Ok(_) => {
                            // Upstream Go v8.5.8 bug kept (#644): row_count_index.go:589-595 executes
                            // `if err == nil { break }` before `selectivity = count / float64(realtimeCnt)`,
                            // leaving selectivity = 0.0 on a successful fallback lookup.
                            last_err = None;
                            break;
                        }
                        Err(e) => {
                            last_err = Some(e);
                            let (realtime_cnt, _) =
                                coll.get_scaled_realtime_and_modify_cnt(Some(idx_stats));
                            selectivity = 0.0 / realtime_cnt as f64;
                        }
                    }
                }
            }
            if !found_stats {
                if i < idx_cols.len()
                    && idx_cols[i].virtual_expr.is_some()
                    && (!idx.histogram.is_empty() || top_n_num(idx.top_n.as_deref()) > 0)
                {
                    return Ok((0.0, false));
                }
                continue;
            }
            if let Some(e) = last_err {
                return Err(e);
            }
            single_column_est_results.push(selectivity);
        }
        // Sort them matching Go slices.Sort / cmp.Compare: NaN sorts first, -0.0 == +0.0.
        single_column_est_results.sort_by(|a, b| match (a.is_nan(), b.is_nan()) {
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            (false, false) => {
                if a < b {
                    std::cmp::Ordering::Less
                } else if a > b {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Equal
                }
            }
        });
        let l = single_column_est_results.len();
        if l == 1 {
            return Ok((single_column_est_results[0], true));
        } else if l == 0 {
            return Ok((0.0, false));
        }
        let mut hist_ndv = coll.realtime_count;
        if idx.histogram.ndv > 0 {
            hist_ndv = idx.histogram.ndv;
        }
        let mut idx_low_bound = 1.0 / hist_ndv.min(coll.realtime_count) as f64;
        let idx_info_cols_len = idx
            .info
            .as_ref()
            .expect("Index.Info")
            .columns
            .as_ref()
            .map_or(0, Vec::len);
        if l < idx_info_cols_len {
            idx_low_bound /= 0.9;
        }
        let min_two_col = fmin(
            fmin(single_column_est_results[0], single_column_est_results[1]),
            idx_low_bound,
        );
        let mult_two_col = single_column_est_results[0] * single_column_est_results[1].sqrt();
        if l == 2 {
            return Ok((fmax(min_two_col, mult_two_col), true));
        }
        let min_three_col = fmin(min_two_col, single_column_est_results[2]);
        let mult_three_col = mult_two_col * single_column_est_results[2].sqrt().sqrt();
        if l == 3 {
            return Ok((fmax(min_three_col, mult_three_col), true));
        }
        let min_four_col = fmin(min_three_col, single_column_est_results[3]);
        let mult_four_col = mult_three_col * single_column_est_results[3].sqrt().sqrt().sqrt();
        Ok((fmax(min_four_col, mult_four_col), true))
    })();
    if debug_trace {
        let (sel_val, ok_val, err_val) = match &res {
            Ok((sel, ok)) => (*sel, *ok, TraceValue::null()),
            Err(_) => (
                0.0,
                false,
                TraceValue::Map(std::collections::BTreeMap::new()),
            ),
        };
        record_named_values(
            sc,
            vec![
                ("Result", TraceValue::float(sel_val)),
                ("Success", TraceValue::bool(ok_val)),
                ("error", err_val),
            ],
        );
    }
    res
}

/// outOfRangeOnIndex checks if the datum is out of the range.
// go: outOfRangeOnIndex L1
pub(crate) fn out_of_range_on_index(idx: &Index, val: &Datum) -> bool {
    if !idx.histogram.out_of_range(val) {
        return false;
    }
    if !idx.histogram.is_empty() && match_prefix(idx.histogram.bounds.get_row(0), 0, val) {
        return false;
    }
    true
}

/// matchPrefix checks whether ad is the prefix of value.
// go: matchPrefix L1
fn match_prefix(row: Row<'_>, col_idx: usize, ad: &Datum) -> bool {
    match ad.kind() {
        KindString | KindBytes | KindBinaryLiteral | KindMysqlBit => {
            row.get_bytes(col_idx).starts_with(ad.get_bytes())
        }
        _ => false,
    }
}

/// betweenRowCountOnIndex estimates the row count for interval [l, r).
// go: betweenRowCountOnIndex L1
fn between_row_count_on_index(
    sctx: Option<&PlanCtx<'_>>,
    idx: &Index,
    l: &Datum,
    r: &Datum,
) -> f64 {
    let sc = sctx.map(|s| s.vars.stmt_ctx());
    let hist_between_cnt = idx.histogram.between_row_count_with_trace(sc, l, r);
    if idx.stats_ver == Version1 {
        return hist_between_cnt;
    }
    top_n_between_count_with_trace(idx.top_n.as_deref(), sc, l.get_bytes(), r.get_bytes()) as f64
        + hist_between_cnt
}

/// getOrdinalOfRangeCond gets the ordinal of the position range condition,
/// if not exist, it returns the end position.
// go: getOrdinalOfRangeCond L1
fn get_ordinal_of_range_cond(sc: &StatementContext, ran: &Range) -> usize {
    for i in 0..ran.low_val.len() {
        let (a, b) = (&ran.low_val[i], &ran.high_val[i]);
        let (cmp, err) = a.compare(&sc.type_ctx(), b, ran.collators[0]);
        if err.is_err() {
            return 0;
        }
        if cmp != 0 {
            return i;
        }
    }
    ran.low_val.len()
}

/// canSkipIndexEstimation checks whether expensive index row count estimation
/// (V1/V2) can be skipped because the ranges cover all rows.
// go: canSkipIndexEstimation L1
fn can_skip_index_estimation(idx: &Index, index_ranges: &[Range]) -> bool {
    if idx.info.as_ref().expect("Index.Info").mv_index {
        return false;
    }
    index_ranges.iter().any(is_full_range_including_nulls)
}

/// isFullRangeIncludingNulls checks if a single range covers all values including NULLs.
// go: isFullRangeIncludingNulls L1
fn is_full_range_including_nulls(ran: &Range) -> bool {
    if ran.low_val.len() != ran.high_val.len() || ran.low_val.is_empty() {
        return false;
    }
    // An exclusive bound on NULL (low) or +inf (high) would drop those endpoints
    // and shrink the range, so the fast path must not apply.
    if ran.low_exclude || ran.high_exclude {
        return false;
    }
    for i in 0..ran.low_val.len() {
        if ran.low_val[i].kind() != KindNull {
            return false;
        }
        if ran.high_val[i].kind() != KindMaxValue {
            return false;
        }
    }
    true
}
