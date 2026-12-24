//! go-file: pkg/planner/core/debugtrace.go
//!
//! Optimizer debug trace helpers for SQL bindings, table statistics snapshots, and access paths
//! (`TRACE PLAN TARGET = 'debug'`, `D14.3` TR-2).
//!
//! Per `specs/D14.3-observability-followup/trace-spec.md` §4.1 & §7.1, the three non-`TRACE PLAN`
//! functions in Go `pkg/planner/core/debugtrace.go` are outside `D09.0`:
//! `DebugTraceReceivedCommand` and `binaryParamInfo.MarshalJSON` belong with `PLAN REPLAYER`
//! (`D09.17`, alongside `PlanBuilder.buildPlanReplayer`), and failpoint-only test helper
//! `stabilizeGetStatsTblInfo` is `X`.

use std::collections::BTreeMap;

use tidb_expression::util::exprs_to_strings_for_display;
use tidb_model::TableInfo;
use tidb_sessionctx::context::SqlBindingEntry;
use tidb_sessionctx::debugtrace::{
    TraceValue, append_step_to_current_context, append_step_with_name_to_current_context,
};
use tidb_sessionctx::exprctx::EvalContext;
use tidb_statistics::Table;
use tidb_statistics::debugtrace::trace_stats_tbl;

use crate::PlanCtx;
use crate::hint::HintsSet;
use crate::util::path::AccessPath;

/// Encodes a binding hint step matching Go `bindingHint.MarshalJSON` (`{"Trying Hint": ...}` or
/// `{"Best Hint": ...}`, or the error object if `HintsSet::restore` fails).
// go: bindingHint.MarshalJSON L2 (returns TraceValue instead of pre-encoded JSON bytes)
fn binding_hint_to_trace_value(binding: Option<&HintsSet>, trying: bool) -> TraceValue {
    let hint_str = match binding {
        Some(h) => match h.restore() {
            Ok(s) => s,
            Err(_) => {
                // Go `errors.Error` / `*terror.Error` has no exported fields -> `{}`.
                return TraceValue::Map(BTreeMap::new());
            }
        },
        None => String::new(),
    };
    let mut map = BTreeMap::new();
    let key = if trying { "Trying Hint" } else { "Best Hint" };
    map.insert(key.to_owned(), TraceValue::string(hint_str));
    TraceValue::Map(map)
}

/// `DebugTraceTryBinding` records the hint that might be chosen to the debug trace.
// go: DebugTraceTryBinding L1
pub fn debug_trace_try_binding(s: &PlanCtx<'_>, binding: Option<&HintsSet>) {
    let sc = s.vars.stmt_ctx();
    let step = binding_hint_to_trace_value(binding, true);
    append_step_to_current_context(sc, step);
}

/// `DebugTraceBestBinding` records the chosen hint to the debug trace.
// go: DebugTraceBestBinding L1
pub fn debug_trace_best_binding(s: &PlanCtx<'_>, binding: Option<&HintsSet>) {
    let sc = s.vars.stmt_ctx();
    let step = binding_hint_to_trace_value(binding, false);
    append_step_to_current_context(sc, step);
}

/// Encodes a matched [`SqlBindingEntry`] matching Go `bindinfo.Binding`'s `encoding/json` field
/// declaration order (`pkg/bindinfo/binding.go:55-77`, skipping `json:"-"` fields).
// glue: Go bindinfo.Binding JSON representation for Optimize debug trace "Matched bindings"
pub fn binding_to_trace_value(entry: &SqlBindingEntry) -> TraceValue {
    TraceValue::struct_fields(vec![
        ("OriginalSQL", TraceValue::string(&entry.original_sql)),
        ("Db", TraceValue::string(&entry.default_db)),
        ("BindSQL", TraceValue::string(&entry.bind_sql)),
        ("Status", TraceValue::string(&entry.status)),
        (
            "CreateTime",
            TraceValue::uint(entry.create_time.raw_core_time()),
        ),
        (
            "UpdateTime",
            TraceValue::uint(entry.update_time.raw_core_time()),
        ),
        ("Source", TraceValue::string(&entry.source)),
        ("Charset", TraceValue::string(&entry.charset)),
        ("Collation", TraceValue::string(&entry.collation)),
        ("SQLDigest", TraceValue::string(&entry.sql_digest)),
        ("PlanDigest", TraceValue::string(&entry.plan_digest)),
    ])
}

/// `debugTraceGetStatsTbl` records `getStatsTable` inputs, decision flags, and the resulting
/// statistics table snapshot in Go `getStatsTblInfo` field declaration order.
// go: debugTraceGetStatsTbl L1
#[allow(clippy::too_many_arguments)]
pub fn debug_trace_get_stats_tbl(
    s: &PlanCtx<'_>,
    tbl_info: &TableInfo,
    pid: i64,
    handle_is_nil: bool,
    use_partition_stats: bool,
    count_is_zero: bool,
    uninitialized: bool,
    outdated: bool,
    stats_tbl: Option<&Table>,
) {
    let sc = s.vars.stmt_ctx();
    let stats_val = match trace_stats_tbl(stats_tbl) {
        Some(info) => info.to_trace_value(),
        None => TraceValue::null(),
    };
    let step = TraceValue::struct_fields(vec![
        ("TableName", TraceValue::string(&tbl_info.name.o)),
        ("TblInfoID", TraceValue::int(tbl_info.id)),
        ("InputPhysicalID", TraceValue::int(pid)),
        ("HandleIsNil", TraceValue::bool(handle_is_nil)),
        ("UsePartitionStats", TraceValue::bool(use_partition_stats)),
        ("CountIsZero", TraceValue::bool(count_is_zero)),
        ("Uninitialized", TraceValue::bool(uninitialized)),
        ("Outdated", TraceValue::bool(outdated)),
        ("StatsTblInfo", stats_val),
    ]);
    append_step_to_current_context(sc, step);
}

/// Converts an [`AccessPath`] into Go `accessPathForDebugTrace` JSON layout, honoring
/// `IndexName` (`json:",omitempty"`), `PartialPaths` (`json:",omitempty"`), and always emitting
/// `AccessConditions`, `IndexFilters`, and `TableFilters` as JSON arrays (never `null`).
// go: convertAccessPathForDebugTrace L1
pub fn convert_access_path_for_debug_trace(ctx: &dyn EvalContext, path: &AccessPath) -> TraceValue {
    let mut fields: Vec<(&str, TraceValue)> = Vec::with_capacity(7);
    if let Some(idx) = &path.index
        && !idx.name.o.is_empty()
    {
        fields.push(("IndexName", TraceValue::string(&idx.name.o)));
    }
    let to_arr =
        |v: Vec<String>| TraceValue::array(v.into_iter().map(TraceValue::string).collect());
    fields.push((
        "AccessConditions",
        to_arr(exprs_to_strings_for_display(ctx, &path.access_conds)),
    ));
    fields.push((
        "IndexFilters",
        to_arr(exprs_to_strings_for_display(ctx, &path.index_filters)),
    ));
    fields.push((
        "TableFilters",
        to_arr(exprs_to_strings_for_display(ctx, &path.table_filters)),
    ));
    if !path.partial_index_paths.is_empty() {
        let partials = path
            .partial_index_paths
            .iter()
            .map(|p| convert_access_path_for_debug_trace(ctx, p))
            .collect();
        fields.push(("PartialPaths", TraceValue::array(partials)));
    }
    fields.push((
        "CountAfterAccess",
        TraceValue::float(path.count_after_access),
    ));
    fields.push(("CountAfterIndex", TraceValue::float(path.count_after_index)));
    TraceValue::struct_fields(fields)
}

/// `debugTraceAccessPaths` records all candidate access paths under step name `"Access paths"`.
// go: debugTraceAccessPaths L1
pub fn debug_trace_access_paths(s: &PlanCtx<'_>, paths: &[AccessPath]) {
    let sc = s.vars.stmt_ctx();
    let eval_ctx = s.expr_ctx.get_eval_ctx();
    let items: Vec<TraceValue> = paths
        .iter()
        .map(|p| convert_access_path_for_debug_trace(eval_ctx.as_ref(), p))
        .collect();
    append_step_with_name_to_current_context(sc, TraceValue::array(items), "Access paths");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicBool;
    use tidb_base::mysql;
    use tidb_sessionctx::debugtrace::OptimizerDebugTraceRoot;
    use tidb_types::time::{from_date, new_time};

    #[test]
    fn test_binding_to_trace_value_preserves_packed_fsp_tt_bits() {
        // 2026-12-22 02:48:13.735000 TIMESTAMP(3): Go `Time.MarshalJSON` encodes the full packed
        // `coreTime` u64 including low 4 `fspTt` bits (`(3 << 1) | 1 = 0b0111 = 7`), not masked.
        let ts = new_time(
            from_date(2026, 12, 22, 2, 48, 13, 735_000),
            mysql::TypeTimestamp,
            3,
        );
        let entry = SqlBindingEntry {
            original_sql: "select * from `tr2_test` . `t` where `a` = ?".to_owned(),
            default_db: "tr2_test".to_owned(),
            bind_sql: "SELECT * FROM `tr2_test`.`t` USE INDEX (`idx_a`) WHERE `a` = 1".to_owned(),
            status: "enabled".to_owned(),
            create_time: ts,
            update_time: ts,
            source: "manual".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            sql_digest: "abc".to_owned(),
            raw_sql_digest: "abc".to_owned(),
            plan_digest: "def".to_owned(),
            fuzzy_digest: String::new(),
            table_names: Vec::new(),
            is_universal: false,
            unported_ast: false,
            invalid: AtomicBool::new(false),
            compiled_hints: OnceLock::new(),
            compiled_id: OnceLock::new(),
        };
        let root = OptimizerDebugTraceRoot::new();
        let encoded = root.encode_json_common(&binding_to_trace_value(&entry));
        // Exact packed value observed from Go TiDB v8.5.8 (low 4 bits = 0b0111 -> ...175, not ...168).
        assert!(
            encoded.contains("\"CreateTime\":2281966203913335175"),
            "expected full packed CreateTime (low bits 0b0111), got: {encoded}"
        );
        assert!(
            encoded.contains("\"UpdateTime\":2281966203913335175"),
            "expected full packed UpdateTime (low bits 0b0111), got: {encoded}"
        );
    }
}
