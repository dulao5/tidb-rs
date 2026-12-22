//! go-file: pkg/planner/cardinality/row_count_column.go
//!
//! Row counts of column ranges (D10.6 parts 1 & 2): pseudo and real-statistics estimation
//! (`GetColumnRowCount`, `equalRowCountOnColumn`, `betweenRowCountOnColumn`).
//!
//! Go's `init` registers these functions in `statistics`' function variables to break an
//! import cycle; Rust has no such cycle (not ported, functions.tsv `not_ported`).

// Go package-level names (pseudoEqualRate, TypeLonglong, ...), mapping rule M-GONAME.
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::trace;
use tidb_base::gostd::conv::f64_to_i64;
use tidb_sessionctx::debugtrace::{TraceValue, enter_context_common, record_named_values};
use tidb_sessionctx::ranger::types::Range;
use tidb_statistics::cmsketch::{
    query_value, top_n_between_count_with_trace, top_n_num, top_n_total_count,
};
use tidb_statistics::scalar::enum_range_values;
use tidb_statistics::{Column, HistColl, Table, Version1, Version2, column_stats_is_invalid};
use tidb_types::collate;
use tidb_types::datum::{Datum, KindInt64, KindMaxValue, KindMinNotNull, KindString};

use super::clamp_f64;
use super::pseudo::{
    get_pseudo_row_count_by_column_ranges, get_pseudo_row_count_by_signed_int_ranges,
    get_pseudo_row_count_by_unsigned_int_ranges, pseudoBetweenRate, pseudoEqualRate,
    pseudoLessRate,
};
use super::row_count_index::estimate_row_count_with_uniform_distribution;
use super::selectivity::{is_last_bucket_end_value_underrepresented, out_of_range_eq_selectivity};
use super::trace::{
    DebugTraceAddRowCountType, StatsItem, ce_trace_range, debug_trace_end_estimate_range,
    debug_trace_get_row_count_input, debug_trace_start_estimate_range,
    record_used_item_stats_status,
};
use crate::PlanCtx;
use crate::core::cost::ToleranceFactor;
use crate::util::fixcontrol::{self, Fix47400};

/// GetRowCountByColumnRanges estimates the row count by a slice of Range.
// go: GetRowCountByColumnRanges L1
pub fn get_row_count_by_column_ranges(
    sctx: &PlanCtx<'_>,
    coll: &HistColl,
    col_unique_id: i64,
    col_ranges: &[Range],
) -> Result<f64, Error> {
    let vars = &*sctx.vars;
    let sc = vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        let g = enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.GetRowCountByColumnRanges",
        );
        debug_trace_get_row_count_input(sctx, col_unique_id, col_ranges);
        Some(g)
    } else {
        None
    };
    let mut name = String::new();
    let res = (|| -> Result<f64, Error> {
        let c = coll.get_col(col_unique_id).map(Arc::as_ref);
        let mut col_info_id = col_unique_id;
        if !coll.unique_id2_col_info_id.is_empty() {
            col_info_id = coll
                .unique_id2_col_info_id
                .get(&col_unique_id)
                .copied()
                .unwrap_or(0);
        }
        record_used_item_stats_status(sctx, StatsItem::Column(c), coll.physical_id, col_info_id);
        if let Some(col) = c
            && let Some(info) = col.info.as_ref()
        {
            name = info.name.o.clone();
        }
        if column_stats_is_invalid(c, Some(vars), coll, col_unique_id) {
            let result = get_pseudo_row_count_by_column_ranges(
                &sc.type_ctx(),
                coll.realtime_count as f64,
                col_ranges,
                0,
            )?;
            if sc.enable_optimizer_ce_trace
                && let Some(col) = c
                && let Some(info) = col.info.as_ref()
            {
                ce_trace_range(
                    sctx,
                    coll.physical_id,
                    std::slice::from_ref(&info.name.o),
                    col_ranges,
                    "Column Stats-Pseudo",
                    result as u64,
                );
            }
            return Ok(result);
        }
        let c = c.expect("valid column stats");
        if debug_trace {
            record_named_values(
                sc,
                vec![
                    (
                        "Histogram NotNull Count",
                        TraceValue::float(c.histogram.not_null_count()),
                    ),
                    (
                        "TopN total count",
                        TraceValue::uint(top_n_total_count(c.top_n.as_deref())),
                    ),
                    (
                        "Increase Factor",
                        TraceValue::float(c.get_increase_factor(coll.realtime_count)),
                    ),
                ],
            );
        }
        let res = get_column_row_count(
            sctx,
            c,
            col_ranges,
            coll.realtime_count,
            coll.modify_count,
            false,
        );
        if sc.enable_optimizer_ce_trace
            && let Some(info) = c.info.as_ref()
        {
            let cnt = res.as_ref().copied().unwrap_or(0.0);
            ce_trace_range(
                sctx,
                coll.physical_id,
                std::slice::from_ref(&info.name.o),
                col_ranges,
                "Column Stats",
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

/// GetRowCountByIntColumnRanges estimates the row count by a slice of IntColumnRange.
// go: GetRowCountByIntColumnRanges L1
pub fn get_row_count_by_int_column_ranges(
    sctx: &PlanCtx<'_>,
    coll: &HistColl,
    col_unique_id: i64,
    int_ranges: &[Range],
) -> Result<f64, Error> {
    let vars = &*sctx.vars;
    let sc = vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        let g = enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.GetRowCountByIntColumnRanges",
        );
        debug_trace_get_row_count_input(sctx, col_unique_id, int_ranges);
        Some(g)
    } else {
        None
    };
    let mut name = String::new();
    let res = (|| -> Result<f64, Error> {
        let c = coll.get_col(col_unique_id).map(Arc::as_ref);
        let mut col_info_id = col_unique_id;
        if !coll.unique_id2_col_info_id.is_empty() {
            col_info_id = coll
                .unique_id2_col_info_id
                .get(&col_unique_id)
                .copied()
                .unwrap_or(0);
        }
        record_used_item_stats_status(sctx, StatsItem::Column(c), coll.physical_id, col_info_id);
        if let Some(col) = c
            && let Some(info) = col.info.as_ref()
        {
            name = info.name.o.clone();
        }
        if column_stats_is_invalid(c, Some(vars), coll, col_unique_id) {
            if int_ranges.is_empty() {
                return Ok(0.0);
            }
            let result = if int_ranges[0].low_val[0].kind() == KindInt64 {
                get_pseudo_row_count_by_signed_int_ranges(int_ranges, coll.realtime_count as f64)
            } else {
                get_pseudo_row_count_by_unsigned_int_ranges(int_ranges, coll.realtime_count as f64)
            };
            if sc.enable_optimizer_ce_trace
                && let Some(col) = c
                && let Some(info) = col.info.as_ref()
            {
                ce_trace_range(
                    sctx,
                    coll.physical_id,
                    std::slice::from_ref(&info.name.o),
                    int_ranges,
                    "Column Stats-Pseudo",
                    result as u64,
                );
            }
            return Ok(result);
        }
        let c = c.expect("valid column stats");
        if debug_trace {
            record_named_values(
                sc,
                vec![
                    (
                        "Histogram NotNull Count",
                        TraceValue::float(c.histogram.not_null_count()),
                    ),
                    (
                        "TopN total count",
                        TraceValue::uint(top_n_total_count(c.top_n.as_deref())),
                    ),
                    (
                        "Increase Factor",
                        TraceValue::float(c.get_increase_factor(coll.realtime_count)),
                    ),
                ],
            );
        }
        let res = get_column_row_count(
            sctx,
            c,
            int_ranges,
            coll.realtime_count,
            coll.modify_count,
            true,
        );
        if sc.enable_optimizer_ce_trace
            && let Some(info) = c.info.as_ref()
        {
            let cnt = res.as_ref().copied().unwrap_or(0.0);
            ce_trace_range(
                sctx,
                coll.physical_id,
                std::slice::from_ref(&info.name.o),
                int_ranges,
                "Column Stats",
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

/// equalRowCountOnColumn estimates the row count by a slice of Range and a Datum.
// go: equalRowCountOnColumn L1 [M-F2I]
fn equal_row_count_on_column(
    sctx: &PlanCtx<'_>,
    c: &Column,
    val: &Datum,
    encoded_val: &[u8],
    realtime_row_count: i64,
    modify_count: i64,
) -> Result<f64, Error> {
    let sc = sctx.vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        let g = enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.equalRowCountOnColumn",
        );
        record_named_values(
            sc,
            vec![
                (
                    "Value",
                    TraceValue::string(String::from_utf8_lossy(&val.string()).into_owned()),
                ),
                ("Encoded", TraceValue::bytes(Some(encoded_val))),
            ],
        );
        Some(g)
    } else {
        None
    };
    let res = (|| -> Result<f64, Error> {
        if val.is_null() {
            return Ok(c.histogram.null_count as f64);
        }
        if c.stats_ver < Version2 {
            // All the values are null.
            if c.histogram.bounds.num_rows() == 0 {
                return Ok(0.0);
            }
            if c.histogram.ndv > 0 && c.histogram.out_of_range(val) {
                return Ok(out_of_range_eq_selectivity(
                    Some(sctx),
                    c.histogram.ndv,
                    realtime_row_count,
                    f64_to_i64(c.total_row_count()),
                ) * c.total_row_count());
            }
            if let Some(cms) = c.cm_sketch.as_deref() {
                let count =
                    query_value(Some(sc), Some(cms), c.top_n.as_deref(), val).map_err(trace)?;
                return Ok(count as f64);
            }
            let (hist_row_count, _) = c.histogram.equal_row_count_with_trace(Some(sc), val, false);
            return Ok(hist_row_count);
        }

        // Stats version == 2
        // All the values are null.
        if c.histogram.bounds.num_rows() == 0 && top_n_num(c.top_n.as_deref()) == 0 {
            return Ok(0.0);
        }
        // 1. try to find this value in TopN (Go guards `if c.TopN != nil` at row_count_column.go:163)
        if let Some(top_n) = c.top_n.as_deref() {
            let (rowcount, ok) = top_n.query_top_n_with_trace(Some(sc), encoded_val);
            if ok {
                return Ok(rowcount as f64);
            }
        }
        // 2. try to find this value in bucket.Repeat(the last value in every bucket)
        let (hist_cnt, matched) = c.histogram.equal_row_count_with_trace(Some(sc), val, true);
        // Calculate histNDV here as it's needed for both the underrepresented check and later calculations
        let hist_ndv = (c.histogram.ndv - top_n_num(c.top_n.as_deref()) as i64) as f64;
        // also check if this last bucket end value is underrepresented
        if matched
            && !is_last_bucket_end_value_underrepresented(
                Some(sc),
                &c.histogram,
                val,
                hist_cnt,
                hist_ndv,
                realtime_row_count,
                modify_count,
            )
        {
            return Ok(hist_cnt);
        }
        // 3. use uniform distribution assumption for the rest, and address special cases for out of range
        // or all values assumed to be contained within TopN.
        let row_estimate =
            estimate_row_count_with_uniform_distribution(Some(c), realtime_row_count, modify_count);
        Ok(row_estimate)
    })();
    if debug_trace {
        let (result_val, err_val) = match &res {
            Ok(v) => (*v, TraceValue::null()),
            Err(_) => (0.0, TraceValue::Map(std::collections::BTreeMap::new())),
        };
        record_named_values(
            sc,
            vec![
                ("Result", TraceValue::float(result_val)),
                ("Error", err_val),
            ],
        );
    }
    res
}

/// GetColumnRowCount estimates the row count by a slice of Range.
// go: GetColumnRowCount L1 [M-FMA]
pub fn get_column_row_count(
    sctx: &PlanCtx<'_>,
    c: &Column,
    ranges: &[Range],
    realtime_row_count: i64,
    modify_count: i64,
    pk_is_handle: bool,
) -> Result<f64, Error> {
    let sc = sctx.vars.stmt_ctx();
    let debug_trace = sc.enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        Some(enter_context_common(
            sc,
            "github.com/pingcap/tidb/pkg/planner/cardinality.GetColumnRowCount",
        ))
    } else {
        None
    };
    let mut row_count: f64 = 0.0;
    for rg in ranges {
        let mut high_val = rg.high_val[0].clone();
        let mut low_val = rg.low_val[0].clone();
        if high_val.kind() == KindString {
            let key = collate::get_collator(high_val.collation())
                .key(high_val.get_string())
                .to_vec();
            high_val.set_bytes(key);
        }
        if low_val.kind() == KindString {
            let key = collate::get_collator(low_val.collation())
                .key(low_val.get_string())
                .to_vec();
            low_val.set_bytes(key);
        }
        let (cmp, err) = low_val.compare(&sc.type_ctx(), &high_val, collate::get_binary_collator());
        err.map_err(trace)?;
        let mut low_encoded = Vec::new();
        let err = tidb_codec::codec::encode_key(
            &sc.time_zone(),
            &mut low_encoded,
            std::slice::from_ref(&low_val),
        );
        if let Err(e) = err {
            sc.handle_error(e)?;
        }
        let mut high_encoded = Vec::new();
        let err = tidb_codec::codec::encode_key(
            &sc.time_zone(),
            &mut high_encoded,
            std::slice::from_ref(&high_val),
        );
        if let Err(e) = err {
            sc.handle_error(e)?;
        }
        if debug_trace {
            debug_trace_start_estimate_range(
                sctx,
                rg,
                Some(&low_encoded),
                Some(&high_encoded),
                row_count,
            );
        }
        if cmp == 0 {
            // case 1: it's a point
            if !rg.low_exclude && !rg.high_exclude {
                // In this case, the row count is at most 1.
                if pk_is_handle {
                    row_count += 1.0;
                    if debug_trace {
                        debug_trace_end_estimate_range(
                            sctx,
                            1.0,
                            DebugTraceAddRowCountType::UniquePoint,
                        );
                    }
                    continue;
                }
                let cnt = equal_row_count_on_column(
                    sctx,
                    c,
                    &low_val,
                    &low_encoded,
                    realtime_row_count,
                    modify_count,
                )
                .map_err(trace)?;
                let factor = c.get_increase_factor(realtime_row_count);
                // [M-FMA] row_count_column.go:237: cnt *= factor; rowCount += cnt
                row_count = super::madd(row_count, cnt, factor);
                if debug_trace {
                    debug_trace_end_estimate_range(
                        sctx,
                        cnt * factor,
                        DebugTraceAddRowCountType::Point,
                    );
                }
            }
            continue;
        }
        // In stats ver 1, we use CM Sketch to estimate row count for point condition, which is more accurate.
        // So for the small range, we convert it to points.
        if c.stats_ver < 2
            && let Some(range_vals) =
                enum_range_values(&low_val, &high_val, rg.low_exclude, rg.high_exclude)
        {
            // case 2: it's a small range && using ver1 stats
            for val in &range_vals {
                let cnt = equal_row_count_on_column(
                    sctx,
                    c,
                    val,
                    &low_encoded,
                    realtime_row_count,
                    modify_count,
                )?;
                let factor = c.get_increase_factor(realtime_row_count);
                if debug_trace {
                    debug_trace_end_estimate_range(
                        sctx,
                        cnt * factor,
                        DebugTraceAddRowCountType::Ver1SmallRange,
                    );
                }
                // [M-FMA] row_count_column.go:261: cnt *= factor; rowCount += cnt
                row_count = super::madd(row_count, cnt, factor);
            }
            continue;
        }

        // case 3: it's an interval
        let mut cnt = between_row_count_on_column(
            Some(sctx),
            c,
            &low_val,
            &high_val,
            &low_encoded,
            &high_encoded,
        );
        if rg.low_exclude
            && !low_val.is_null()
            && low_val.kind() != KindMaxValue
            && low_val.kind() != KindMinNotNull
        {
            let low_cnt = equal_row_count_on_column(
                sctx,
                c,
                &low_val,
                &low_encoded,
                realtime_row_count,
                modify_count,
            )
            .map_err(trace)?;
            cnt -= low_cnt;
            cnt = clamp_f64(cnt, 0.0, c.not_null_count());
        }
        if !rg.low_exclude && low_val.is_null() {
            cnt += c.histogram.null_count as f64;
        }
        if !rg.high_exclude && high_val.kind() != KindMaxValue && high_val.kind() != KindMinNotNull
        {
            let high_cnt = equal_row_count_on_column(
                sctx,
                c,
                &high_val,
                &high_encoded,
                realtime_row_count,
                modify_count,
            )
            .map_err(trace)?;
            cnt += high_cnt;
        }

        cnt = clamp_f64(cnt, 0.0, c.total_row_count());

        // If the current table row count has changed, we should scale the row count accordingly.
        let increase_factor = c.get_increase_factor(realtime_row_count);
        let pre_scale_cnt = cnt;
        cnt *= increase_factor;

        // Calculate if the estimate already covers the full range of realtimeRowCount.
        // Use a tolerance factor to avoid precision issues.
        let at_full_range = cnt >= realtime_row_count as f64 * (1.0 - ToleranceFactor);
        // handling the out-of-range part if the estimate does not cover the full range.
        if !at_full_range
            && ((c.histogram.out_of_range(&low_val) && !low_val.is_null())
                || c.histogram.out_of_range(&high_val))
        {
            let mut hist_ndv = c.histogram.ndv;
            // Exclude the TopN
            if c.stats_ver == Version2 {
                hist_ndv -= top_n_num(c.top_n.as_deref()) as i64;
            }
            let oor = c.histogram.out_of_range_row_count(
                sctx.vars,
                &low_val,
                &high_val,
                realtime_row_count,
                modify_count,
                hist_ndv,
            );
            // [M-FMA] row_count_column.go:310: gc fuses pre_scale_cnt * increase_factor + oor
            cnt = super::madd(oor, pre_scale_cnt, increase_factor);
        }

        if debug_trace {
            debug_trace_end_estimate_range(sctx, cnt, DebugTraceAddRowCountType::Range);
        }
        row_count += cnt;
    }
    let allow_zero_est = fixcontrol::get_bool_with_default(
        sctx.vars.get_optimizer_fix_control_map(),
        Fix47400,
        false,
    );
    if allow_zero_est {
        row_count = clamp_f64(row_count, 0.0, realtime_row_count as f64);
    } else {
        // Don't allow the final result to go below 1 row
        row_count = clamp_f64(row_count, 1.0, realtime_row_count as f64);
    }
    Ok(row_count)
}

/// betweenRowCountOnColumn estimates the row count for interval [l, r).
// go: betweenRowCountOnColumn L1
fn between_row_count_on_column(
    sctx: Option<&PlanCtx<'_>>,
    c: &Column,
    l: &Datum,
    r: &Datum,
    low_encoded: &[u8],
    high_encoded: &[u8],
) -> f64 {
    let sc = sctx.map(|s| s.vars.stmt_ctx());
    let hist_between_cnt = c.histogram.between_row_count_with_trace(sc, l, r);
    if c.stats_ver <= Version1 {
        return hist_between_cnt;
    }
    top_n_between_count_with_trace(c.top_n.as_deref(), sc, low_encoded, high_encoded) as f64
        + hist_between_cnt
}

// functions below are mainly for testing.

/// ColumnGreaterRowCount estimates the row count where the column greater than value.
// go: ColumnGreaterRowCount L1
pub fn column_greater_row_count(sctx: &PlanCtx<'_>, t: &Table, value: &Datum, col_id: i64) -> f64 {
    let c = t.get_col(col_id).map(Arc::as_ref);
    if column_stats_is_invalid(c, Some(&*sctx.vars), &t.hist_coll, col_id) {
        return t.realtime_count as f64 / pseudoLessRate;
    }
    let c = c.expect("valid column stats");
    c.greater_row_count(value) * c.get_increase_factor(t.realtime_count)
}

/// columnLessRowCount estimates the row count where the column less than value. Note that null values are not counted.
// go: columnLessRowCount L1
pub fn column_less_row_count(sctx: &PlanCtx<'_>, t: &Table, value: &Datum, col_id: i64) -> f64 {
    let c = t.get_col(col_id).map(Arc::as_ref);
    if column_stats_is_invalid(c, Some(&*sctx.vars), &t.hist_coll, col_id) {
        return t.realtime_count as f64 / pseudoLessRate;
    }
    let c = c.expect("valid column stats");
    c.histogram
        .less_row_count_with_trace(Some(sctx.vars.stmt_ctx()), value)
        * c.get_increase_factor(t.realtime_count)
}

/// columnBetweenRowCount estimates the row count where column greater or equal to a and less than b.
// go: columnBetweenRowCount L1
pub fn column_between_row_count(
    sctx: &PlanCtx<'_>,
    t: &Table,
    a: &Datum,
    b: &Datum,
    col_id: i64,
) -> Result<f64, Error> {
    let sc = sctx.vars.stmt_ctx();
    let c = t.get_col(col_id).map(Arc::as_ref);
    if column_stats_is_invalid(c, Some(&*sctx.vars), &t.hist_coll, col_id) {
        return Ok(t.realtime_count as f64 / pseudoBetweenRate);
    }
    let c = c.expect("valid column stats");
    let mut a_encoded = Vec::new();
    let err =
        tidb_codec::codec::encode_key(&sc.time_zone(), &mut a_encoded, std::slice::from_ref(a));
    if let Err(e) = err {
        sc.handle_error(e)?;
    }
    let mut b_encoded = Vec::new();
    let err =
        tidb_codec::codec::encode_key(&sc.time_zone(), &mut b_encoded, std::slice::from_ref(b));
    if let Err(e) = err {
        sc.handle_error(e)?;
    }
    let mut count = between_row_count_on_column(Some(sctx), c, a, b, &a_encoded, &b_encoded);
    if a.is_null() {
        count += c.histogram.null_count as f64;
    }
    Ok(count * c.get_increase_factor(t.realtime_count))
}

/// ColumnEqualRowCount estimates the row count where the column equals to value.
// go: ColumnEqualRowCount L1
pub fn column_equal_row_count(
    sctx: &PlanCtx<'_>,
    t: &Table,
    value: &Datum,
    col_id: i64,
) -> Result<f64, Error> {
    let c = t.get_col(col_id).map(Arc::as_ref);
    if column_stats_is_invalid(c, Some(&*sctx.vars), &t.hist_coll, col_id) {
        return Ok(t.realtime_count as f64 / pseudoEqualRate);
    }
    let c = c.expect("valid column stats");
    let sc = sctx.vars.stmt_ctx();
    let mut encoded_val = Vec::new();
    let err = tidb_codec::codec::encode_key(
        &sc.time_zone(),
        &mut encoded_val,
        std::slice::from_ref(value),
    );
    if let Err(e) = err {
        sc.handle_error(e)?;
    }
    let result = equal_row_count_on_column(
        sctx,
        c,
        value,
        &encoded_val,
        t.realtime_count,
        t.modify_count,
    )?;
    Ok(result * c.get_increase_factor(t.realtime_count))
}
