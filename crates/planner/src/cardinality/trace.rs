//! go-file: pkg/planner/cardinality/trace.go
//!
//! Cardinality estimation tracing (`ceTraceExpr`, `exprToString`, `ceTraceRange`,
//! `TRACE PLAN TARGET = 'estimation'`), `recordUsedItemStatsStatus` (VS2-05), and optimizer
//! debug tracing (`debugTraceGetRowCountInput`, `debugTraceStartEstimateRange`,
//! `debugTraceEndEstimateRange`, `D14.3` TR-2).

// Go package-level names (pseudoEqualRate, TypeLonglong, ...), mapping rule M-GONAME.
#![allow(non_upper_case_globals)]

use std::sync::{Arc, Mutex};

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_chunk::Row;
use tidb_execdetails::tracing::opt_trace::CETraceRecord;
use tidb_expression::expression::EvalState;
use tidb_expression::{Expr, ExprRef};
use tidb_parser::ast;
use tidb_sessionctx::debugtrace::{
    TraceValue, append_step_to_current_context, append_step_with_name_to_current_context,
};
use tidb_sessionctx::exprctx::EvalContext;
use tidb_sessionctx::ranger::types::Range;
use tidb_sessionctx::stmtctx::UsedStatsInfoForTable;
use tidb_statistics::histogram::StatsLoadedStatus;
use tidb_statistics::table::ColAndIdxExistenceMap;
use tidb_statistics::{Column, Index};

use crate::PlanCtx;

/// The statistics item of `recordUsedItemStatsStatus` (Go's `stats any`: a `*Column` or an
/// `*Index`, possibly nil).
pub(crate) enum StatsItem<'a> {
    Column(Option<&'a Column>),
    Index(Option<&'a Index>),
}

/// `ceTraceExpr` appends an expression and related information into CE trace.
// go: ceTraceExpr L1
pub(crate) fn ce_trace_expr(
    sctx: &PlanCtx<'_>,
    table_id: i64,
    tp: &str,
    expr: &ExprRef,
    row_count: f64,
) {
    let eval_ctx = sctx.expr_ctx.get_eval_ctx();
    let eval_state = EvalState::new();
    let expr_str = match expr_to_string(eval_ctx.as_ref(), &eval_state, expr) {
        Ok(s) => s,
        Err(_) => {
            tidb_base::log_debug!(
                "Failed to trace CE of an expression",
                "category" => "OptimizerTrace"
            );
            return;
        }
    };
    let rec = CETraceRecord {
        table_name: String::new(),
        tp: tp.to_owned(),
        expr: expr_str,
        table_id,
        row_count: row_count as u64,
    };
    if let Some(slot) = sctx.vars.stmt_ctx().optimizer_ce_trace.as_ref() {
        slot.lock().get_or_insert_with(Vec::new).push(rec);
    }
}

/// `exprToString` prints an `Expression` into a string which can appear in a SQL.
// go: exprToString L1
pub(crate) fn expr_to_string(
    ctx: &dyn EvalContext,
    st: &EvalState,
    e: &Expr,
) -> Result<String, Error> {
    match e {
        Expr::ScalarFunction(sf) => {
            let mut buffer = String::new();
            buffer.push('`');
            buffer.push_str(&sf.func_name.l);
            buffer.push_str("`(");
            if sf.func_name.l == ast::funcs::Cast {
                for arg in sf.get_args() {
                    let arg_str = expr_to_string(ctx, st, arg)?;
                    buffer.push_str(&arg_str);
                    buffer.push_str(", ");
                    buffer.push_str(&sf.ret_type().to_string());
                }
            } else {
                let args = sf.get_args();
                for (i, arg) in args.iter().enumerate() {
                    let arg_str = expr_to_string(ctx, st, arg)?;
                    buffer.push_str(&arg_str);
                    if i + 1 != args.len() {
                        buffer.push_str(", ");
                    }
                }
            }
            buffer.push(')');
            Ok(buffer)
        }
        Expr::Column(col) => {
            Ok(String::from_utf8_lossy(&col.string_with_ctx(ctx, RedactLogDisable)).into_owned())
        }
        Expr::CorrelatedColumn(_) => Err(tidb_base::errors::new(
            "tracing for correlated columns not supported now",
        )),
        Expr::Constant(c) => {
            let value = c.eval(ctx, st, Row::default())?;
            let mut buf = Vec::new();
            crate::ranger::ranger::restore_value(&mut buf, &value)?;
            Ok(String::from_utf8_lossy(&buf).into_owned())
        }
        Expr::ScalarSubQuery(s) => Ok(s.display_string()),
    }
}

/// `ceTraceRange` appends a list of ranges and related information into CE trace.
// go: ceTraceRange L1
pub(crate) fn ce_trace_range(
    sctx: &PlanCtx<'_>,
    table_id: i64,
    col_names: &[String],
    ranges: &[Range],
    tp: &str,
    row_count: u64,
) {
    let sc = sctx.vars.stmt_ctx();
    let tc = sc.type_ctx();
    let all_point = ranges.iter().all(|ran| ran.is_point_nullable(&tc));
    let full_tp = if all_point {
        format!("{tp}-Point")
    } else {
        format!("{tp}-Range")
    };
    let expr = match crate::ranger::ranges_to_string(sc, ranges, col_names) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(err) => {
            tidb_base::log_debug!(
                "Failed to trace CE of ranges",
                "category" => "OptimizerTrace",
                "error" => &err
            );
            String::new()
        }
    };
    // We don't need to record meaningless expressions.
    if expr.is_empty() || expr == "true" || expr == "false" {
        return;
    }
    let rec = CETraceRecord {
        table_name: String::new(),
        tp: full_tp,
        expr,
        table_id,
        row_count,
    };
    if let Some(slot) = sc.optimizer_ce_trace.as_ref() {
        slot.lock().get_or_insert_with(Vec::new).push(rec);
    }
}

/// recordUsedItemStatsStatus only records un-FullLoad item load status during user query.
// go: recordUsedItemStatsStatus L1
pub(crate) fn record_used_item_stats_status(
    sctx: &PlanCtx<'_>,
    stats: StatsItem<'_>,
    table_id: i64,
    id: i64,
) {
    // Sometimes we try to use stats on _tidb_rowid (id == -1), which must be empty, we ignore this case here.
    if id <= 0 {
        return;
    }
    let (is_index, missing, load_status) = match stats {
        StatsItem::Column(None) => (false, true, None),
        StatsItem::Column(Some(c)) => (false, false, Some(&c.stats_loaded_status)),
        StatsItem::Index(None) => (true, true, None),
        StatsItem::Index(Some(idx)) => (true, false, Some(&idx.stats_loaded_status)),
    };

    // no need to record
    if !missing && load_status.is_some_and(StatsLoadedStatus::is_full_load) {
        return;
    }

    // need to record
    let stats_record = sctx
        .vars
        .stmt_ctx()
        .get_used_stats_info(true)
        .expect("init_if_nil=true always initializes UsedStatsInfo");
    if stats_record.get_used_info(table_id).is_none() {
        let (name, tbl_info) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(sctx, table_id);
        stats_record.record_used_info(
            table_id,
            Arc::new(Mutex::new(UsedStatsInfoForTable {
                name,
                tbl_info,
                ..UsedStatsInfoForTable::default()
            })),
        );
    }
    let Some(record_for_tbl) = stats_record.get_used_info(table_id) else {
        return;
    };
    let mut record = record_for_tbl.lock().unwrap_or_else(|e| e.into_inner());

    let status_str = if missing {
        // Figure out whether it's really not existing.
        // Accept both `Arc<ColAndIdxExistenceMap>` coerced directly to `Arc<dyn Any>` and a
        // double-wrapped `Arc<Arc<ColAndIdxExistenceMap>>` so callers holding `Arc<ColAndIdxExistenceMap>`
        // (N13) cannot silently fail the downcast.
        let analyzed = record
            .col_and_idx_status
            .as_ref()
            .and_then(|s| {
                s.downcast_ref::<ColAndIdxExistenceMap>().or_else(|| {
                    s.downcast_ref::<Arc<ColAndIdxExistenceMap>>()
                        .map(Arc::as_ref)
                })
            })
            .is_some_and(|m| m.has_analyzed(id, is_index));
        if analyzed {
            // If this item has been analyzed but there's no its stats, we should mark it as uninitialized.
            StatsLoadedStatus::default().status_to_string().to_string()
        } else {
            // Otherwise, we mark it as missing.
            "missing".to_string()
        }
    } else {
        load_status
            .map(|s| s.status_to_string().to_string())
            .unwrap_or_default()
    };

    if is_index {
        record.index_stats_load_status.insert(id, status_str);
    } else {
        record.column_stats_load_status.insert(id, status_str);
    }
}

/// Records the input ID and stringified ranges for `GetRowCountBy*` (`getRowCountInput`).
// go: debugTraceGetRowCountInput L1
pub(crate) fn debug_trace_get_row_count_input(s: &PlanCtx<'_>, id: i64, ranges: &[Range]) {
    let sc = s.vars.stmt_ctx();
    let range_strs: Vec<TraceValue> = ranges
        .iter()
        .map(|r| TraceValue::string(String::from_utf8_lossy(&r.string()).into_owned()))
        .collect();
    let step = TraceValue::struct_fields(vec![
        ("Ranges", TraceValue::array(range_strs)),
        ("ID", TraceValue::int(id)),
    ]);
    append_step_to_current_context(sc, step);
}

/// Records the start of estimating a single range (`startEstimateRangeInfo`).
// go: debugTraceStartEstimateRange L1
pub(crate) fn debug_trace_start_estimate_range(
    s: &PlanCtx<'_>,
    r: &Range,
    low_bytes: Option<&[u8]>,
    high_bytes: Option<&[u8]>,
    current_count: f64,
) {
    let sc = s.vars.stmt_ctx();
    let step = TraceValue::struct_fields(vec![
        (
            "Range",
            TraceValue::string(String::from_utf8_lossy(&r.string()).into_owned()),
        ),
        ("LowValueEncoded", TraceValue::bytes(low_bytes)),
        ("HighValueEncoded", TraceValue::bytes(high_bytes)),
        ("CurrentRowCount", TraceValue::float(current_count)),
    ]);
    append_step_with_name_to_current_context(sc, step, "Start estimate range");
}

/// Categorization of a single range estimation step (`debugTraceAddRowCountType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DebugTraceAddRowCountType {
    /// Matches Go iota 0 (`debugTraceUnknownTypeAddRowCount`).
    #[allow(dead_code)]
    Unknown,
    Impossible,
    UniquePoint,
    Point,
    Range,
    Ver1SmallRange,
}

impl DebugTraceAddRowCountType {
    /// Returns the JSON string label matching Go `debugTraceAddRowCountType.MarshalJSON`.
    // go: debugTraceAddRowCountType.MarshalJSON L2 (returns string label for TraceValue)
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::Impossible => "Impossible",
            Self::UniquePoint => "Unique point",
            Self::Point => "Point",
            Self::Range => "Range",
            Self::Ver1SmallRange => "Small range in ver1 stats",
        }
    }
}

/// Records the result of estimating a single range (`endEstimateRangeInfo`).
// go: debugTraceEndEstimateRange L1
pub(crate) fn debug_trace_end_estimate_range(
    s: &PlanCtx<'_>,
    count: f64,
    add_type: DebugTraceAddRowCountType,
) {
    let sc = s.vars.stmt_ctx();
    let step = TraceValue::struct_fields(vec![
        ("RowCount", TraceValue::float(count)),
        ("Type", TraceValue::string(add_type.as_str())),
    ]);
    append_step_with_name_to_current_context(sc, step, "End estimate range");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::any::Any;
    use tidb_base::mysql::TypeLong;
    use tidb_infoschema::autoid::Allocators;
    use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
    use tidb_infoschema::tables::table_from_meta;
    use tidb_model::{
        ColumnInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, StatePublic,
        TableInfo,
    };
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tidb_sessionctx::exprstatic::new_expr_context;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_statistics::histogram::{
        new_histogram, new_stats_all_evicted_status, new_stats_full_load_status,
    };
    use tidb_statistics::table::new_col_and_index_existence_map_without_size;

    struct NoopGlobal;
    impl GlobalVarAccessor for NoopGlobal {
        fn get_global_sys_var(&self, _name: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _name: &str,
            _val: &str,
            _is_init: bool,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _name: &str,
            _val: &str,
            _comment: &str,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    fn make_table_info(id: i64, name: &str, partitions: Option<Vec<(i64, &str)>>) -> TableInfo {
        let mut t = TableInfo {
            id,
            name: CIStr::new(name),
            state: StatePublic,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                offset: 0,
                field_type: FieldType::new(TypeLong),
                state: StatePublic,
                ..ColumnInfo::default()
            })]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("idx_a"),
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("a"),
                    offset: 0,
                    length: -1,
                    ..IndexColumn::default()
                }]),
                state: StatePublic,
                ..IndexInfo::default()
            })]),
            ..TableInfo::default()
        };
        if let Some(parts) = partitions {
            t.partition = Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(
                    parts
                        .into_iter()
                        .map(|(pid, pname)| PartitionDefinition {
                            id: pid,
                            name: CIStr::new(pname),
                            ..PartitionDefinition::default()
                        })
                        .collect(),
                ),
                ..PartitionInfo::default()
            }));
        }
        t
    }

    #[test]
    fn get_tbl_info_resolves_plain_global_and_partition_ids() {
        let data = new_data();
        let plain = make_table_info(10, "t_plain", None);
        let parted = make_table_info(20, "t_part", Some(vec![(21, "p0"), (22, "p1")]));
        for tbl_info in [plain, parted] {
            let item = TableItem {
                db_name: CIStr::new("test"),
                db_id: 1,
                table_name: tbl_info.name.clone(),
                table_id: tbl_info.id,
                schema_version: 0,
                tomb: false,
            };
            let tbl_ref = table_from_meta(Allocators::default(), Arc::new(tbl_info))
                .expect("table_from_meta");
            data.add(item, tbl_ref);
        }
        let is = new_info_schema_v2(None, None, data);

        let mut vars = SessionVars::new(Box::new(NoopGlobal));
        let expr_ctx = new_expr_context(vec![]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.domain_info_schema = Some(Arc::new(is));

        let (plain_name, plain_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 10);
        assert_eq!(plain_name, "t_plain");
        assert_eq!(plain_meta.as_ref().map(|m| m.id), Some(10));

        let (global_name, global_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 20);
        assert_eq!(global_name, "t_part global");
        assert_eq!(global_meta.as_ref().map(|m| m.id), Some(20));

        let (p0_name, p0_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 21);
        assert_eq!(p0_name, "t_part p0");
        assert_eq!(p0_meta.as_ref().map(|m| m.id), Some(20));

        let (p1_name, p1_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 22);
        assert_eq!(p1_name, "t_part p1");
        assert_eq!(p1_meta.as_ref().map(|m| m.id), Some(20));

        let (unknown_name, unknown_meta) =
            crate::core::stats::get_tbl_info_for_used_stats_by_physical_id(&ctx, 999);
        assert_eq!(unknown_name, "tableID 999");
        assert!(unknown_meta.is_none());
    }

    #[test]
    fn record_used_item_stats_status_covers_evicted_uninitialized_missing_and_any_shapes() {
        let mut vars = SessionVars::new(Box::new(NoopGlobal));
        let expr_ctx = new_expr_context(vec![]);
        let ctx = PlanCtx::new(&mut vars, expr_ctx);
        let empty_hist = || new_histogram(1, 0, 0, 1, Arc::new(FieldType::new(TypeLong)), 0, 0);

        // FullLoad is ignored.
        let mut full_col = Column::with_histogram(empty_hist());
        full_col.stats_loaded_status = new_stats_full_load_status();
        record_used_item_stats_status(&ctx, StatsItem::Column(Some(&full_col)), 100, 1);
        assert_eq!(ctx.vars.stmt_ctx().recorded_stats_load_status_cnt(), 0);

        // Non-positive IDs (e.g. _tidb_rowid = -1) are ignored.
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 100, -1);
        assert_eq!(ctx.vars.stmt_ctx().recorded_stats_load_status_cnt(), 0);

        // Direct Arc<ColAndIdxExistenceMap> coerced to Arc<dyn Any>.
        let mut em = new_col_and_index_existence_map_without_size();
        em.insert_col(1, true);
        em.insert_index(2, true);
        let used = ctx.vars.stmt_ctx().get_used_stats_info(true).unwrap();
        used.record_used_info(
            100,
            Arc::new(Mutex::new(UsedStatsInfoForTable {
                name: "t1".to_string(),
                col_and_idx_status: Some(Arc::new(em) as Arc<dyn Any + Send + Sync>),
                ..UsedStatsInfoForTable::default()
            })),
        );

        // Missing + analyzed=true -> "unInitialized" (col 1 & idx 2).
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 100, 1);
        record_used_item_stats_status(&ctx, StatsItem::Index(None), 100, 2);
        // Missing + analyzed=false -> "missing" (col 3 & idx 4).
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 100, 3);
        record_used_item_stats_status(&ctx, StatsItem::Index(None), 100, 4);
        // Evicted -> "allEvicted" (col 5).
        let mut ev_col = Column::with_histogram(empty_hist());
        ev_col.stats_loaded_status = new_stats_all_evicted_status();
        record_used_item_stats_status(&ctx, StatsItem::Column(Some(&ev_col)), 100, 5);

        assert_eq!(ctx.vars.stmt_ctx().recorded_stats_load_status_cnt(), 5);
        let info = used.get_used_info(100).unwrap();
        let guard = info.lock().unwrap();
        assert_eq!(
            guard.column_stats_load_status.get(&1).map(String::as_str),
            Some("unInitialized")
        );
        assert_eq!(
            guard.index_stats_load_status.get(&2).map(String::as_str),
            Some("unInitialized")
        );
        assert_eq!(
            guard.column_stats_load_status.get(&3).map(String::as_str),
            Some("missing")
        );
        assert_eq!(
            guard.index_stats_load_status.get(&4).map(String::as_str),
            Some("missing")
        );
        assert_eq!(
            guard.column_stats_load_status.get(&5).map(String::as_str),
            Some("allEvicted")
        );
        drop(guard);

        // Double-wrapped Arc<Arc<ColAndIdxExistenceMap>> is also accepted safely.
        let mut em2 = new_col_and_index_existence_map_without_size();
        em2.insert_col(7, true);
        let wrapped: Arc<ColAndIdxExistenceMap> = Arc::new(em2);
        used.record_used_info(
            200,
            Arc::new(Mutex::new(UsedStatsInfoForTable {
                name: "t2".to_string(),
                col_and_idx_status: Some(Arc::new(wrapped) as Arc<dyn Any + Send + Sync>),
                ..UsedStatsInfoForTable::default()
            })),
        );
        record_used_item_stats_status(&ctx, StatsItem::Column(None), 200, 7);
        let info2 = used.get_used_info(200).unwrap();
        let guard2 = info2.lock().unwrap();
        assert_eq!(
            guard2.column_stats_load_status.get(&7).map(String::as_str),
            Some("unInitialized")
        );
    }
}
