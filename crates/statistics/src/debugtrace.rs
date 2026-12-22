//! go-file: pkg/statistics/debugtrace.go
//!
//! Optimizer debug-trace formatting helpers for `statistics` (`Table`, `Column`, `Index`,
//! `CMSketch`, `Histogram`, `TopN`), producing JSON byte-identical to Go TiDB v8.5.8
//! `TRACE PLAN TARGET = 'debug'`.

use tidb_sessionctx::debugtrace::{TraceValue, append_step_with_name_to_current_context};
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_types::datum::Datum;

use crate::cmsketch::{CMSketch, TopN};
use crate::column::Column;
use crate::histogram::Histogram;
use crate::index::Index;
use crate::table::Table;

/// `cmSketchInfo` (Go `pkg/statistics/debugtrace.go:56-61`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CMSketchTraceInfo {
    pub depth: i32,
    pub width: i32,
    pub count: u64,
    pub default_value: u64,
}

impl CMSketchTraceInfo {
    /// Encodes as Go `encoding/json` struct in declaration order.
    // glue: encoding/json structEncoder for cmSketchInfo
    pub fn to_trace_value(&self) -> TraceValue {
        TraceValue::struct_fields(vec![
            ("Depth", TraceValue::int(self.depth as i64)),
            ("Width", TraceValue::int(self.width as i64)),
            ("Count", TraceValue::uint(self.count)),
            ("DefaultValue", TraceValue::uint(self.default_value)),
        ])
    }
}

/// `statsTblColOrIdxInfo` (Go `pkg/statistics/debugtrace.go:39-54`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StatsTblColOrIdxInfo {
    pub cm_sketch_info: Option<CMSketchTraceInfo>,
    pub name: String,
    pub loading_status: String,
    pub id: i64,
    pub ndv: i64,
    pub null_count: i64,
    pub last_update_version: u64,
    pub tot_col_size: i64,
    pub correlation: f64,
    pub stats_ver: i64,
    pub histogram_size: i64,
    pub top_n_size: i64,
}

impl StatsTblColOrIdxInfo {
    /// Encodes as Go `encoding/json` struct in declaration order.
    // glue: encoding/json structEncoder for statsTblColOrIdxInfo
    pub fn to_trace_value(&self) -> TraceValue {
        TraceValue::struct_fields(vec![
            (
                "CMSketchInfo",
                match &self.cm_sketch_info {
                    Some(info) => info.to_trace_value(),
                    None => TraceValue::null(),
                },
            ),
            ("Name", TraceValue::string(self.name.clone())),
            (
                "LoadingStatus",
                TraceValue::string(self.loading_status.clone()),
            ),
            ("ID", TraceValue::int(self.id)),
            ("NDV", TraceValue::int(self.ndv)),
            ("NullCount", TraceValue::int(self.null_count)),
            (
                "LastUpdateVersion",
                TraceValue::uint(self.last_update_version),
            ),
            ("TotColSize", TraceValue::int(self.tot_col_size)),
            ("Correlation", TraceValue::float(self.correlation)),
            ("StatsVer", TraceValue::int(self.stats_ver)),
            ("HistogramSize", TraceValue::int(self.histogram_size)),
            ("TopNSize", TraceValue::int(self.top_n_size)),
        ])
    }
}

/// `StatsTblTraceInfo` (Go `pkg/statistics/debugtrace.go:30-37`).
#[derive(Clone, Debug, PartialEq)]
pub struct StatsTblTraceInfo {
    pub columns: Vec<StatsTblColOrIdxInfo>,
    pub indexes: Vec<StatsTblColOrIdxInfo>,
    pub physical_id: i64,
    pub version: u64,
    pub count: i64,
    pub modify_count: i64,
}

impl StatsTblTraceInfo {
    /// Encodes as Go `encoding/json` struct in declaration order.
    // glue: encoding/json structEncoder for StatsTblTraceInfo
    pub fn to_trace_value(&self) -> TraceValue {
        TraceValue::struct_fields(vec![
            (
                "Columns",
                TraceValue::array(self.columns.iter().map(|c| c.to_trace_value()).collect()),
            ),
            (
                "Indexes",
                TraceValue::array(self.indexes.iter().map(|i| i.to_trace_value()).collect()),
            ),
            ("PhysicalID", TraceValue::int(self.physical_id)),
            ("Version", TraceValue::uint(self.version)),
            ("Count", TraceValue::int(self.count)),
            ("ModifyCount", TraceValue::int(self.modify_count)),
        ])
    }
}

/// Converts an optional [`CMSketch`] to [`CMSketchTraceInfo`].
// go: traceCMSketchInfo L1
pub fn trace_cm_sketch_info(cms: Option<&CMSketch>) -> Option<CMSketchTraceInfo> {
    let cms = cms?;
    Some(CMSketchTraceInfo {
        depth: cms.depth(),
        width: cms.width(),
        count: cms.count(),
        default_value: cms.default_value(),
    })
}

/// Populates `out` with column statistics trace metadata.
///
/// Go `NewHistogram` and `DropUnnecessaryData` always allocate a non-nil `[]Bucket` slice (only
/// test-only `EvictAllStats` sets `Buckets = nil`), so `histogram_size` is `buckets.len() as i64`,
/// while `top_n_size` is `-1` when `top_n` is `None`.
// go: traceColStats L1
pub fn trace_col_stats(col_stats: Option<&Column>, id: i64, out: &mut StatsTblColOrIdxInfo) {
    let Some(col_stats) = col_stats else {
        return;
    };
    out.id = id;
    if let Some(info) = &col_stats.info {
        out.name = info.name.o.clone();
    }
    out.ndv = col_stats.histogram.ndv;
    out.null_count = col_stats.histogram.null_count;
    out.last_update_version = col_stats.histogram.last_update_version;
    out.tot_col_size = col_stats.histogram.tot_col_size;
    out.correlation = col_stats.histogram.correlation;
    out.stats_ver = col_stats.stats_ver;
    out.loading_status = col_stats.stats_loaded_status.status_to_string().to_owned();
    out.histogram_size = col_stats.histogram.buckets.len() as i64;
    out.top_n_size = match &col_stats.top_n {
        None => -1,
        Some(top_n) => top_n.top_n().len() as i64,
    };
    out.cm_sketch_info = trace_cm_sketch_info(col_stats.cm_sketch.as_deref());
}

/// Populates `out` with index statistics trace metadata.
// go: traceIdxStats L1
pub fn trace_idx_stats(idx_stats: Option<&Index>, id: i64, out: &mut StatsTblColOrIdxInfo) {
    let Some(idx_stats) = idx_stats else {
        return;
    };
    out.id = id;
    if let Some(info) = &idx_stats.info {
        out.name = info.name.o.clone();
    }
    out.ndv = idx_stats.histogram.ndv;
    out.null_count = idx_stats.histogram.null_count;
    out.last_update_version = idx_stats.histogram.last_update_version;
    out.tot_col_size = idx_stats.histogram.tot_col_size;
    out.correlation = idx_stats.histogram.correlation;
    out.stats_ver = idx_stats.stats_ver;
    out.loading_status = idx_stats.stats_loaded_status.status_to_string().to_owned();
    out.histogram_size = idx_stats.histogram.buckets.len() as i64;
    out.top_n_size = match &idx_stats.top_n {
        None => -1,
        Some(top_n) => top_n.top_n().len() as i64,
    };
    out.cm_sketch_info = trace_cm_sketch_info(idx_stats.cm_sketch.as_deref());
}

/// TraceStatsTbl converts a [`Table`] to [`StatsTblTraceInfo`], with columns and indexes sorted by
/// ascending ID (matching Go `slices.Sort`).
// go: TraceStatsTbl L1
pub fn trace_stats_tbl(stats_tbl: Option<&Table>) -> Option<StatsTblTraceInfo> {
    let stats_tbl = stats_tbl?;
    let col_num = stats_tbl.col_num();
    let idx_num = stats_tbl.idx_num();

    let mut col_ids = Vec::with_capacity(col_num);
    stats_tbl.for_each_column_immutable(|id, _| {
        col_ids.push(id);
        false
    });
    col_ids.sort_unstable();
    let mut columns = Vec::with_capacity(col_ids.len());
    for id in col_ids {
        let mut info = StatsTblColOrIdxInfo::default();
        trace_col_stats(stats_tbl.get_col(id).map(|c| c.as_ref()), id, &mut info);
        columns.push(info);
    }

    let mut idx_ids = Vec::with_capacity(idx_num);
    stats_tbl.for_each_index_immutable(|id, _| {
        idx_ids.push(id);
        false
    });
    idx_ids.sort_unstable();
    let mut indexes = Vec::with_capacity(idx_ids.len());
    for id in idx_ids {
        let mut info = StatsTblColOrIdxInfo::default();
        trace_idx_stats(stats_tbl.get_idx(id).map(|i| i.as_ref()), id, &mut info);
        indexes.push(info);
    }

    Some(StatsTblTraceInfo {
        columns,
        indexes,
        physical_id: stats_tbl.physical_id,
        version: stats_tbl.version,
        count: stats_tbl.realtime_count,
        modify_count: stats_tbl.modify_count,
    })
}

/// Records the outcome of `(*Histogram).LocateBucket` under `"Locate value in buckets"`.
// go: debugTraceLocateBucket L2 (takes &StatementContext instead of PlanContext)
pub(crate) fn debug_trace_locate_bucket(
    sc: &StatementContext,
    value: &Datum,
    exceed: bool,
    bucket_idx: isize,
    in_bucket: bool,
    match_last_value: bool,
) {
    let val_str = String::from_utf8_lossy(&value.string()).into_owned();
    let step = TraceValue::struct_fields(vec![
        ("Value", TraceValue::string(val_str)),
        ("BucketIdx", TraceValue::int(bucket_idx as i64)),
        ("Exceed", TraceValue::bool(exceed)),
        ("InBucket", TraceValue::bool(in_bucket)),
        ("MatchLastValue", TraceValue::bool(match_last_value)),
    ]);
    append_step_with_name_to_current_context(sc, step, "Locate value in buckets");
}

/// DebugTraceBuckets records the histogram buckets consulted during estimation under
/// `"Related Buckets in Histogram"`. Out-of-bounds indices (including `-1`) record
/// `Count = -1, Repeat = -1`.
// go: DebugTraceBuckets L2 (takes &StatementContext instead of PlanContext)
pub fn debug_trace_buckets(sc: &StatementContext, hg: &Histogram, bucket_idxs: &[isize]) {
    let mut buckets = Vec::with_capacity(bucket_idxs.len());
    for &idx in bucket_idxs {
        let (count, repeat) = if idx < 0 || (idx as usize) >= hg.buckets.len() {
            (-1i64, -1i64)
        } else {
            let bkt = hg.buckets[idx as usize];
            (bkt.count, bkt.repeat)
        };
        buckets.push(TraceValue::struct_fields(vec![
            ("Index", TraceValue::int(idx as i64)),
            ("Count", TraceValue::int(count)),
            ("Repeat", TraceValue::int(repeat)),
        ]));
    }
    append_step_with_name_to_current_context(
        sc,
        TraceValue::array(buckets),
        "Related Buckets in Histogram",
    );
}

/// Records the TopN slice `[start_idx, end_idx)` consulted during `BetweenCount` under
/// `"Related TopN Range"`. Early-returns without recording when `end_idx <= start_idx`.
// go: debugTraceTopNRange L2 (takes &StatementContext instead of PlanContext)
pub(crate) fn debug_trace_top_n_range(
    sc: &StatementContext,
    t: &TopN,
    start_idx: usize,
    end_idx: usize,
) {
    if end_idx <= start_idx {
        return;
    }
    let slice = t.top_n();
    let first_encoded = slice.get(start_idx).map(|m| m.encoded.as_slice());
    let last_encoded = slice.get(end_idx - 1).map(|m| m.encoded.as_slice());
    let cnts: Vec<TraceValue> = slice[start_idx..end_idx]
        .iter()
        .map(|m| TraceValue::uint(m.count))
        .collect();
    let step = TraceValue::struct_fields(vec![
        ("FirstEncoded", TraceValue::bytes(first_encoded)),
        ("LastEncoded", TraceValue::bytes(last_encoded)),
        ("Count", TraceValue::array(cnts)),
        ("FirstIdx", TraceValue::int(start_idx as i64)),
        ("LastIdx", TraceValue::int((end_idx - 1) as i64)),
    ]);
    append_step_with_name_to_current_context(sc, step, "Related TopN Range");
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::Error;
    use tidb_base::mysql::TypeLonglong;
    use tidb_model::{ColumnInfo, IndexInfo};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::debugtrace::{enable_debug_trace, marshal_debug_trace_slot};
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::cmsketch::{
        TopNMeta, new_cm_sketch, new_top_n, top_n_between_count_with_trace, top_n_query_with_trace,
    };
    use crate::column::column_stats_is_invalid;
    use crate::histogram::{Bucket, Version2, new_histogram, new_stats_full_load_status};
    use crate::index::index_stats_is_invalid;
    use crate::table::HistColl;

    struct NoGlobals;
    impl GlobalVarAccessor for NoGlobals {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    fn traced_vars() -> SessionVars {
        let mut vars = SessionVars::new(Box::new(NoGlobals));
        let _ = enable_debug_trace(vars.stmt_ctx_mut());
        vars
    }

    fn sample_int_histogram() -> Histogram {
        let ft = Arc::new(new_field_type(TypeLonglong));
        let mut hg = new_histogram(1, 10, 2, 100, Arc::clone(&ft), 2, 160);
        hg.append_bucket(&new_int_datum(10), &new_int_datum(20), 50, 5);
        hg.append_bucket(&new_int_datum(30), &new_int_datum(40), 100, 10);
        hg.buckets[0] = Bucket {
            count: 50,
            repeat: 5,
            ndv: 5,
        };
        hg.buckets[1] = Bucket {
            count: 100,
            repeat: 10,
            ndv: 5,
        };
        hg
    }

    #[test]
    fn test_trace_stats_tbl_sorts_ids_and_formats_topn_histogram_sizes() {
        let mut tbl = Table {
            version: 999,
            ..Default::default()
        };
        tbl.physical_id = 42;
        tbl.realtime_count = 1000;
        tbl.modify_count = 15;

        // Insert columns with IDs 5 and 2 out of order; TraceStatsTbl must sort ascending (2, 5).
        let mut c5 = Column::with_histogram(sample_int_histogram());
        c5.info = Some(Arc::new(ColumnInfo {
            id: 5,
            name: CIStr::new("col_b"),
            ..Default::default()
        }));
        c5.stats_ver = Version2;
        c5.stats_loaded_status = new_stats_full_load_status();
        c5.top_n = None; // -> TopNSize == -1
        c5.cm_sketch = Some(Arc::new(new_cm_sketch(2, 8)));

        let mut c2 = Column::with_histogram(new_histogram(
            2,
            0,
            0,
            0,
            Arc::new(new_field_type(TypeLonglong)),
            0,
            0,
        ));
        c2.info = Some(Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("col_a"),
            ..Default::default()
        }));
        let mut topn = new_top_n(1);
        topn.append_top_n(b"k1".to_vec(), 7);
        c2.top_n = Some(Arc::new(topn)); // -> TopNSize == 1

        tbl.set_col(5, Arc::new(c5));
        tbl.set_col(2, Arc::new(c2));

        let mut idx = Index::with_histogram(sample_int_histogram());
        idx.info = Some(Arc::new(IndexInfo {
            id: 3,
            name: CIStr::new("idx_x"),
            ..Default::default()
        }));
        idx.stats_ver = Version2;
        tbl.set_idx(3, Arc::new(idx));

        let info = trace_stats_tbl(Some(&tbl)).expect("non-none");
        assert_eq!(info.columns.len(), 2);
        assert_eq!(info.columns[0].id, 2);
        assert_eq!(info.columns[0].name, "col_a");
        assert_eq!(info.columns[0].histogram_size, 0);
        assert_eq!(info.columns[0].top_n_size, 1);
        assert!(info.columns[0].cm_sketch_info.is_none());

        assert_eq!(info.columns[1].id, 5);
        assert_eq!(info.columns[1].name, "col_b");
        assert_eq!(info.columns[1].histogram_size, 2);
        assert_eq!(info.columns[1].top_n_size, -1);
        assert_eq!(info.columns[1].loading_status, "allLoaded");
        assert_eq!(
            info.columns[1].cm_sketch_info,
            Some(CMSketchTraceInfo {
                depth: 2,
                width: 8,
                count: 0,
                default_value: 0,
            })
        );
        assert_eq!(info.indexes.len(), 1);
        assert_eq!(info.indexes[0].id, 3);
        assert_eq!(info.indexes[0].name, "idx_x");

        // Verify declaration field order in JSON: Columns before Indexes before PhysicalID/Version/Count/ModifyCount.
        let mut root = tidb_sessionctx::debugtrace::OptimizerDebugTraceRoot::new();
        root.append_step_to_current_context(info.to_trace_value());
        let json = root.marshal_json();
        let pos_cols = json.find("\"Columns\"").unwrap();
        let pos_idxs = json.find("\"Indexes\"").unwrap();
        let pos_pid = json.find("\"PhysicalID\":42").unwrap();
        let pos_ver = json.find("\"Version\":999").unwrap();
        let pos_cnt = json.find("\"Count\":1000").unwrap();
        let pos_mod = json.find("\"ModifyCount\":15").unwrap();
        assert!(
            pos_cols < pos_idxs
                && pos_idxs < pos_pid
                && pos_pid < pos_ver
                && pos_ver < pos_cnt
                && pos_cnt < pos_mod
        );
    }

    #[test]
    fn test_debug_trace_topn_range_end_le_start_and_base64() {
        let vars = traced_vars();
        let sc = vars.stmt_ctx();
        let topn = TopN::new(vec![
            TopNMeta {
                encoded: b"\x01\x02".to_vec(),
                count: 11,
            },
            TopNMeta {
                encoded: b"\x03\x04".to_vec(),
                count: 22,
            },
        ]);
        // end_idx <= start_idx must early-return and record nothing.
        debug_trace_top_n_range(sc, &topn, 1, 1);
        debug_trace_top_n_range(sc, &topn, 2, 1);
        assert_eq!(
            marshal_debug_trace_slot(sc.optimizer_debug_trace.as_ref()),
            "null\n"
        );

        // Non-empty range [0, 2) encodes FirstEncoded/LastEncoded as std base64 and LastIdx = 1.
        let total = topn.between_count_with_trace(Some(sc), b"\x01\x02", b"\xff");
        assert_eq!(total, 33);
        let json = marshal_debug_trace_slot(sc.optimizer_debug_trace.as_ref());
        assert!(json.contains("github.com/pingcap/tidb/pkg/statistics.(*TopN).BetweenCount"));
        assert!(json.contains(
            "\"Related TopN Range\":{\"FirstEncoded\":\"AQI=\",\"LastEncoded\":\"AwQ=\",\"Count\":[11,22],\"FirstIdx\":0,\"LastIdx\":1}"
        ));
        assert!(json.contains("{\"Result\":33}"));

        // Nil-receiver TopN helpers still enter trace context like Go.
        let vars2 = traced_vars();
        let sc2 = vars2.stmt_ctx();
        assert_eq!(top_n_query_with_trace(None, Some(sc2), b"x"), (0, false));
        assert_eq!(
            top_n_between_count_with_trace(None, Some(sc2), b"a", b"z"),
            0
        );
        let json2 = marshal_debug_trace_slot(sc2.optimizer_debug_trace.as_ref());
        assert_eq!(
            json2,
            "[{\"github.com/pingcap/tidb/pkg/statistics.(*TopN).QueryTopN\":{\"Found\":false,\"Result\":0}},{\"github.com/pingcap/tidb/pkg/statistics.(*TopN).BetweenCount\":{\"Result\":0}}]\n"
        );
    }

    #[test]
    fn test_histogram_column_index_and_out_of_range_traces() {
        let vars = traced_vars();
        let sc = vars.stmt_ctx();
        let hg = sample_int_histogram();

        // EqualRowCount traces LocateBucket + Related Buckets + Count/Matched.
        let (cnt, matched) = hg.equal_row_count_with_trace(Some(sc), &new_int_datum(20), true);
        assert_eq!((cnt, matched), (5.0, true));

        // LessRowCountWithBktIdx on bucket 0 passes [-1, 0] -> bucket -1 has Count=-1, Repeat=-1.
        let (_, bkt) = hg.less_row_count_with_bkt_idx_with_trace(Some(sc), &new_int_datum(15));
        assert_eq!(bkt, 0);

        // OutOfRangeRowCount records entry, scalar, bounds/percents, then Result (Go LIFO defer order).
        let oor =
            hg.out_of_range_row_count(&vars, &new_int_datum(45), &new_int_datum(55), 150, 50, 10);
        assert!(oor > 0.0);

        // ColumnStatsIsInvalid & IndexStatsIsInvalid record exact Go keys.
        let mut coll = HistColl::default();
        coll.pseudo = true;
        coll.can_not_trigger_load = true;
        assert!(column_stats_is_invalid(None, Some(&vars), &coll, 1));
        assert!(index_stats_is_invalid(&vars, None, &coll, 1));

        let json = marshal_debug_trace_slot(sc.optimizer_debug_trace.as_ref());
        assert!(json.contains("(*Histogram).EqualRowCount"));
        assert!(json.contains("\"Locate value in buckets\":{\"Value\":\"KindInt64 20\",\"BucketIdx\":0,\"Exceed\":false,\"InBucket\":true,\"MatchLastValue\":true}"));
        assert!(json.contains("\"Related Buckets in Histogram\":[{\"Index\":-1,\"Count\":-1,\"Repeat\":-1},{\"Index\":0,\"Count\":50,\"Repeat\":5}]"));
        let oor_start = json.find("(*Histogram).OutOfRangeRowCount").unwrap();
        let oor_slice = &json[oor_start..];
        let pos_input = oor_slice.find("\"lDatum\":\"KindInt64 45\"").unwrap();
        let pos_scalar = oor_slice.find("\"commonPrefix\":0").unwrap();
        let pos_bounds = oor_slice.find("\"boundL\"").unwrap();
        let pos_result = oor_slice.find("\"Result\"").unwrap();
        assert!(pos_input < pos_scalar && pos_scalar < pos_bounds && pos_bounds < pos_result);
        assert!(json.contains("pkg/statistics.ColumnStatsIsInvalid"));
        assert!(json.contains("pkg/statistics.IndexStatsIsInvalid"));
    }
}
