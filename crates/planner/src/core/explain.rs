//! go-file: pkg/planner/core/explain.go
//!
//! The EXPLAIN text of the VS1+VS2 physical operators (`ExplainInfo`, `ExplainNormalizedInfo`,
//! `OperatorInfo`, `TP`, `ExplainID`) and of the physical joins (VS-Join work item VSJ-07:
//! hash join, index join, index merge join, merge join; the index hash join uses the index
//! join's, which Go promotes).

#![allow(non_upper_case_globals)]

use std::sync::atomic::Ordering;

use tidb_base::errors::{RedactLogDisable, RedactLogEnable, RedactLogMarker};
use tidb_base::kv;
use tidb_base::mysql::TypeLonglong;
use tidb_expression::aggregation::{WindowFuncDesc, explain_agg_func};
use tidb_expression::ast_funcs as ast;
use tidb_expression::explain::{
    explain_column_list, explain_expression_list, sorted_explain_expression_list,
    sorted_explain_expression_list_ignore_inlist, sorted_explain_normalized_expression_list,
};
use tidb_expression::scalar_function::new_function_base;
use tidb_expression::{EvalContext, Expr, ExprRef, Schema};
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::tidb_vars::IgnoreInlistPlanDigest;
use tidb_statistics::table::PseudoVersion;
use tidb_types::field_type::new_field_type;

use crate::base::PhysicalPlan;
use crate::core::physical_plans::{
    BasePhysicalAgg, MPP, PhysicalExpand, PhysicalHashJoin, PhysicalIndexJoin,
    PhysicalIndexLookUpReader, PhysicalIndexMergeJoin, PhysicalIndexMergeReader,
    PhysicalIndexReader, PhysicalIndexScan, PhysicalLimit, PhysicalMergeJoin, PhysicalProjection,
    PhysicalSelection, PhysicalShuffle, PhysicalSort, PhysicalTableDual, PhysicalTableReader,
    PhysicalTableScan, PhysicalTopN, PhysicalWindow,
};
use crate::planctx::PlanCtx;
use crate::util::ByItems;
use crate::util::explain_misc::{explain_by_items, explain_partition_by};

/// ExplainID overrides the ExplainID in order to match different range.
///
/// `sc` is the statement context of Go's stored `ctx` (`M-CTX`); `None` is Go's nil context.
// go: PhysicalIndexScan.ExplainID L1 [M-CTX]
pub fn index_scan_explain_id(p: &PhysicalIndexScan, sc: Option<&StatementContext>) -> String {
    if let Some(sc) = sc
        && sc.ignore_explain_id_suffix
    {
        return index_scan_tp(p).to_owned();
    }
    format!("{}_{}", index_scan_tp(p), PhysicalPlan::id(p))
}

/// TP overrides the TP in order to match different range.
// go: PhysicalIndexScan.TP L1
pub fn index_scan_tp(p: &PhysicalIndexScan) -> &'static str {
    if index_scan_is_full_scan(p) {
        return "IndexFullScan";
    }
    "IndexRangeScan"
}

/// ExplainInfo implements Plan interface.
// go: PhysicalIndexScan.ExplainInfo L1 [M-CTX]
pub fn index_scan_explain_info(p: &PhysicalIndexScan, ctx: &PlanCtx<'_>) -> String {
    format!(
        "{}, {}",
        p.access_object().to_string(),
        index_scan_operator_info(p, ctx, false)
    )
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalIndexScan.ExplainNormalizedInfo L1 [M-CTX]
pub fn index_scan_explain_normalized_info(p: &PhysicalIndexScan, ctx: &PlanCtx<'_>) -> String {
    format!(
        "{}, {}",
        p.access_object().normalized_string(),
        index_scan_operator_info(p, ctx, true)
    )
}

/// OperatorInfo implements dataAccesser interface.
// go: PhysicalIndexScan.OperatorInfo L1 [M-CTX]
pub fn index_scan_operator_info(
    p: &PhysicalIndexScan,
    ctx: &PlanCtx<'_>,
    normalized: bool,
) -> String {
    let ectx = ctx.eval_ctx();
    let redact = &ctx.vars.enable_redact_log;
    let mut buffer = String::new();
    if !p.range_info.is_empty() {
        if !normalized {
            buffer.push_str("range: decided by ");
            buffer.push_str(&p.range_info);
            buffer.push_str(", ");
        }
    } else if index_scan_have_cor_col(p) {
        if normalized {
            buffer.push_str("range: decided by ");
            let s = sorted_explain_normalized_expression_list(&p.access_condition);
            buffer.push_str(&String::from_utf8_lossy(&s));
            buffer.push_str(", ");
        } else {
            buffer.push_str("range: decided by [");
            for (i, expr) in p.access_condition.iter().enumerate() {
                if i != 0 {
                    buffer.push(' ');
                }
                let s = expr.string_with_ctx(&*ectx, redact);
                buffer.push_str(&String::from_utf8_lossy(&s));
            }
            buffer.push_str("], ");
        }
    } else if !p.ranges.is_empty() {
        if normalized {
            buffer.push_str("range:[?,?], ");
        } else if !index_scan_is_full_scan(p) {
            buffer.push_str("range:");
            for idx_range in &p.ranges {
                let s = idx_range.redact(redact);
                buffer.push_str(&String::from_utf8_lossy(&s));
                buffer.push_str(", ");
            }
        }
    }
    buffer.push_str("keep order:");
    buffer.push_str(if p.keep_order { "true" } else { "false" });
    if p.desc {
        buffer.push_str(", desc");
    }
    if !normalized {
        if let Some(used_stats) = &p.used_stats_info {
            let str_s = used_stats
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .format_for_explain();
            if !str_s.is_empty() {
                buffer.push_str(", ");
                buffer.push_str(&str_s);
            }
        } else if let Some(si) = p.stats_info()
            && si.stats_version == PseudoVersion
        {
            // This branch is not needed in fact, we add this to prevent test result changes under planner/cascades/
            buffer.push_str(", stats:pseudo");
        }
    }
    buffer
}

// go: PhysicalIndexScan.haveCorCol L1
pub(crate) fn index_scan_have_cor_col(p: &PhysicalIndexScan) -> bool {
    for cond in &p.access_condition {
        if !tidb_expression::util::extract_cor_columns(cond).is_empty() {
            return true;
        }
    }
    false
}

// go: PhysicalIndexScan.isFullScan L1
pub(crate) fn index_scan_is_full_scan(p: &PhysicalIndexScan) -> bool {
    if !p.range_info.is_empty() || index_scan_have_cor_col(p) {
        return false;
    }
    for ran in &p.ranges {
        if !ran.is_full_range(false) {
            return false;
        }
    }
    true
}

/// ExplainID overrides the ExplainID in order to match different range.
///
/// `sc` is the statement context of Go's stored `ctx` (`M-CTX`); `None` is Go's nil context.
// go: PhysicalTableScan.ExplainID L1 [M-CTX]
pub fn table_scan_explain_id(p: &PhysicalTableScan, sc: Option<&StatementContext>) -> String {
    if let Some(sc) = sc
        && sc.ignore_explain_id_suffix
    {
        return table_scan_tp(p).to_owned();
    }
    format!("{}_{}", table_scan_tp(p), PhysicalPlan::id(p))
}

/// TP overrides the TP in order to match different range. The memory and cluster tables of
/// `information_schema` / `performance_schema` (`TypeMemTableScan`) stop in the plan builder
/// (D10.11), so a scan never has their names.
// go: PhysicalTableScan.TP L2 (memory table scans stop in the plan builder, D10.11)
pub fn table_scan_tp(p: &PhysicalTableScan) -> &'static str {
    // infoschema.IsClusterTableByName(p.DBName.O, p.Table.Name.O): never (doc).
    if p.is_child_of_index_look_up {
        return "TableRowIDScan";
    } else if is_full_scan(p) {
        return "TableFullScan";
    }
    "TableRangeScan"
}

/// ExplainInfo implements Plan interface.
// go: PhysicalTableScan.ExplainInfo L1 [M-CTX]
pub fn table_scan_explain_info(p: &PhysicalTableScan, ctx: &PlanCtx<'_>) -> String {
    format!(
        "{}, {}",
        p.access_object().to_string(),
        table_scan_operator_info(p, ctx, false)
    )
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalTableScan.ExplainNormalizedInfo L1 [M-CTX]
pub fn table_scan_explain_normalized_info(p: &PhysicalTableScan, ctx: &PlanCtx<'_>) -> String {
    format!(
        "{}, {}",
        p.access_object().normalized_string(),
        table_scan_operator_info(p, ctx, true)
    )
}

/// OperatorInfo implements dataAccesser interface.
// go: PhysicalTableScan.OperatorInfo L2 (cluster table scans stop in D10.11; runtimeFilterList and AnnIndexExtra are not carried on PhysicalTableScan)
pub fn table_scan_operator_info(
    p: &PhysicalTableScan,
    ctx: &PlanCtx<'_>,
    normalized: bool,
) -> String {
    // infoschema.IsClusterTableByName(p.DBName.O, p.Table.Name.O): memory/cluster tables stop in D10.11.
    let ectx = ctx.eval_ctx();
    let redact = &ctx.vars.enable_redact_log;
    let mut buffer = String::new();
    if !p.range_info.is_empty() {
        if !normalized {
            buffer.push_str("range: decided by ");
            buffer.push_str(&p.range_info);
            buffer.push_str(", ");
        }
    } else if have_cor_col(p) {
        if normalized {
            buffer.push_str("range: decided by ");
            let s = sorted_explain_normalized_expression_list(&p.access_condition);
            buffer.push_str(&String::from_utf8_lossy(&s));
            buffer.push_str(", ");
        } else {
            buffer.push_str("range: decided by [");
            for (i, access_condition) in p.access_condition.iter().enumerate() {
                if i != 0 {
                    buffer.push(' ');
                }
                let s = access_condition.string_with_ctx(&*ectx, redact);
                buffer.push_str(&String::from_utf8_lossy(&s));
            }
            buffer.push_str("], ");
        }
    } else if !p.ranges.is_empty() {
        if normalized {
            buffer.push_str("range:[?,?], ");
        } else if !is_full_scan(p) {
            buffer.push_str("range:");
            for idx_range in &p.ranges {
                let s = idx_range.redact(redact);
                buffer.push_str(&String::from_utf8_lossy(&s));
                buffer.push_str(", ");
            }
        }
    }
    if ctx.vars.enable_late_materialization
        && !p.filter_condition.is_empty()
        && p.store_type == kv::TiFlash
    {
        buffer.push_str("pushed down filter:");
        if !p.late_materialization_filter_condition.is_empty() {
            let s = if normalized {
                sorted_explain_normalized_expression_list(&p.late_materialization_filter_condition)
            } else {
                sorted_explain_expression_list(&*ectx, &p.late_materialization_filter_condition)
            };
            buffer.push_str(&String::from_utf8_lossy(&s));
        } else {
            buffer.push_str("empty");
        }
        buffer.push_str(", ");
    }
    buffer.push_str("keep order:");
    buffer.push_str(if p.keep_order { "true" } else { "false" });
    if p.desc {
        buffer.push_str(", desc");
    }
    if !normalized {
        if let Some(used_stats) = &p.used_stats_info {
            let str_s = used_stats
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .format_for_explain();
            if !str_s.is_empty() {
                buffer.push_str(", ");
                buffer.push_str(&str_s);
            }
        } else if let Some(si) = p.stats_info()
            && si.stats_version == PseudoVersion
        {
            // This branch is not needed in fact, we add this to prevent test result changes under planner/cascades/
            buffer.push_str(", stats:pseudo");
        }
    }
    if p.store_type == kv::TiFlash
        && p.table.get_partition_info().is_some()
        && p.is_mpp_or_batch_cop
        && ctx.vars.stmt_ctx().use_dynamic_partition_prune()
    {
        buffer.push_str(", PartitionTableScan:true");
    }
    // p.runtimeFilterList and p.AnnIndexExtra are not carried (D10.1 spec §3).
    buffer
}

// go: PhysicalTableScan.haveCorCol L1
fn have_cor_col(p: &PhysicalTableScan) -> bool {
    for cond in &p.access_condition {
        if !tidb_expression::util::extract_cor_columns(cond).is_empty() {
            return true;
        }
    }
    false
}

// go: PhysicalTableScan.isFullScan L1
pub(crate) fn is_full_scan(p: &PhysicalTableScan) -> bool {
    if !p.range_info.is_empty() || have_cor_col(p) {
        return false;
    }
    let mut unsigned_int_handle = false;
    if p.table.pk_is_handle
        && let Some(pk_col_info) = p.table.get_pk_col_info()
    {
        unsigned_int_handle = tidb_base::mysql::has_unsigned_flag(pk_col_info.get_flag());
    }
    for ran in &p.ranges {
        if !ran.is_full_range(unsigned_int_handle) {
            return false;
        }
    }
    true
}

/// ExplainInfo implements Plan interface.
// go: PhysicalTableReader.ExplainInfo L1 [M-CTX]
pub fn table_reader_explain_info(p: &PhysicalTableReader, ctx: &PlanCtx<'_>) -> String {
    let table_plan = p
        .table_plan
        .as_ref()
        .expect("PhysicalTableReader.table_plan must be set");
    let table_plan_info = format!("data:{}", table_plan.explain_id(Some(ctx.vars.stmt_ctx())));
    if p.read_req_type == MPP {
        return format!(
            "MppVersion: {}, {}",
            ctx.vars.choose_mpp_version(),
            table_plan_info
        );
    }
    table_plan_info
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalTableReader.ExplainNormalizedInfo L1
pub fn table_reader_explain_normalized_info(_p: &PhysicalTableReader) -> String {
    String::new()
}

/// OperatorInfo return other operator information to be explained.
// go: PhysicalTableReader.OperatorInfo L1 [M-CTX]
pub fn table_reader_operator_info(
    p: &PhysicalTableReader,
    ctx: &PlanCtx<'_>,
    _normalized: bool,
) -> String {
    let table_plan = p
        .table_plan
        .as_ref()
        .expect("PhysicalTableReader.table_plan must be set");
    format!("data:{}", table_plan.explain_id(Some(ctx.vars.stmt_ctx())))
}

/// ExplainInfo implements Plan interface.
// go: PhysicalIndexReader.ExplainInfo L1 [M-CTX]
pub fn index_reader_explain_info(p: &PhysicalIndexReader, ctx: &PlanCtx<'_>) -> String {
    let index_plan = p
        .index_plan
        .as_ref()
        .expect("PhysicalIndexReader.index_plan must be set");
    format!("index:{}", index_plan.explain_id(Some(ctx.vars.stmt_ctx())))
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalIndexReader.ExplainNormalizedInfo L1
pub fn index_reader_explain_normalized_info(p: &PhysicalIndexReader) -> String {
    let index_plan = p
        .index_plan
        .as_ref()
        .expect("PhysicalIndexReader.index_plan must be set");
    format!("index:{}", index_plan.tp())
}

/// ExplainInfo implements Plan interface.
// go: PhysicalIndexLookUpReader.ExplainInfo L1
pub fn index_look_up_reader_explain_info(p: &PhysicalIndexLookUpReader) -> String {
    let mut str_s = String::new();
    // The children can be inferred by the relation symbol.
    if let Some(lim) = &p.pushed_limit {
        str_s.push_str(&format!(
            "limit embedded(offset:{}, count:{})",
            lim.offset, lim.count
        ));
    }
    str_s
}

/// ExplainInfo implements Plan interface.
// go: PhysicalIndexMergeReader.ExplainInfo L1
pub fn index_merge_reader_explain_info(p: &PhysicalIndexMergeReader) -> String {
    let mut str_s = String::new();
    if p.is_intersection_type {
        str_s.push_str("type: intersection");
    } else {
        str_s.push_str("type: union");
    }
    if let Some(lim) = &p.pushed_limit {
        str_s.push_str(&format!(
            ", limit embedded(offset:{}, count:{})",
            lim.offset, lim.count
        ));
    }
    str_s
}

/// ExplainInfo implements Plan interface (`explain.go:391`).
// go: PhysicalUnionScan.ExplainInfo L1 [M-CTX]
pub fn union_scan_explain_info(
    p: &crate::core::physical_plans::PhysicalUnionScan,
    ctx: &PlanCtx<'_>,
) -> String {
    let ectx = ctx.eval_ctx();
    let s = sorted_explain_expression_list(&*ectx, &p.conditions);
    String::from_utf8_lossy(&s).into_owned()
}

/// ExplainInfo implements Plan interface.
// go: PhysicalSelection.ExplainInfo L1 [M-CTX]
pub fn selection_explain_info(p: &PhysicalSelection, ctx: &PlanCtx<'_>) -> String {
    let ectx = ctx.eval_ctx();
    let s = sorted_explain_expression_list(&*ectx, &p.conditions);
    let mut expr_str = String::from_utf8_lossy(&s).into_owned();
    let stream_cnt = p.base.tiflash_fine_grained_shuffle_stream_count;
    if stream_cnt > 0 {
        expr_str.push_str(&format!(", stream_count: {stream_cnt}"));
    }
    expr_str
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalSelection.ExplainNormalizedInfo L1
pub fn selection_explain_normalized_info(p: &PhysicalSelection) -> String {
    let s = if IgnoreInlistPlanDigest.load(Ordering::SeqCst) {
        sorted_explain_expression_list_ignore_inlist(&p.conditions)
    } else {
        sorted_explain_normalized_expression_list(&p.conditions)
    };
    String::from_utf8_lossy(&s).into_owned()
}

/// ExplainInfo implements Plan interface.
// go: PhysicalProjection.ExplainInfo L1 [M-CTX]
pub fn projection_explain_info(p: &PhysicalProjection, ctx: &PlanCtx<'_>) -> String {
    let eval_ctx = ctx.eval_ctx();
    let enable_redact_log = &ctx.vars.enable_redact_log;
    let s = explain_expression_list(&*eval_ctx, &p.exprs, p.sp.schema(), enable_redact_log);
    let mut expr_str = String::from_utf8_lossy(&s).into_owned();
    let stream_cnt = p.sp.base.tiflash_fine_grained_shuffle_stream_count;
    if stream_cnt > 0 {
        expr_str.push_str(&format!(", stream_count: {stream_cnt}"));
    }
    expr_str
}

// go: PhysicalExpand.explainInfoV2 L1 [M-CTX]
fn expand_explain_info_v2(p: &PhysicalExpand, ctx: &PlanCtx<'_>) -> String {
    let mut sb = String::new();
    let eval_ctx = ctx.eval_ctx();
    let enable_redact_log = &ctx.vars.enable_redact_log;
    for (i, one_l) in p.level_exprs.iter().enumerate() {
        let list = explain_expression_list(&*eval_ctx, one_l, p.sp.schema(), enable_redact_log);
        if i == 0 {
            sb.push_str("level-projection:");
            sb.push('[');
        } else {
            sb.push_str(",[");
        }
        sb.push_str(&String::from_utf8_lossy(&list));
        sb.push(']');
    }
    sb.push_str("; schema: [");
    let col_strs: Vec<String> = p
        .sp
        .schema()
        .columns
        .iter()
        .map(|col| {
            String::from_utf8_lossy(&col.string_with_ctx(&*eval_ctx, RedactLogDisable)).into_owned()
        })
        .collect();
    sb.push_str(&col_strs.join(","));
    sb.push(']');
    sb
}

/// ExplainInfo implements Plan interface.
// go: PhysicalExpand.ExplainInfo L1 [M-CTX]
pub fn expand_explain_info(p: &PhysicalExpand, ctx: &PlanCtx<'_>) -> String {
    let ectx = ctx.eval_ctx();
    if !p.level_exprs.is_empty() {
        return expand_explain_info_v2(p, ctx);
    }
    let mut str = String::from("group set num:");
    str.push_str(&(p.grouping_sets.0.len() as i64).to_string());
    if let Some(gid) = &p.grouping_id_col {
        str.push_str(", groupingID:");
        str.push_str(&String::from_utf8_lossy(
            &gid.string_with_ctx(&*ectx, RedactLogDisable),
        ));
        str.push_str(", ");
    }
    str.push_str(&p.grouping_sets.string_with_ctx(&*ectx, RedactLogDisable));
    str
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalProjection.ExplainNormalizedInfo L1
pub fn projection_explain_normalized_info(p: &PhysicalProjection) -> String {
    let s = if IgnoreInlistPlanDigest.load(Ordering::SeqCst) {
        sorted_explain_expression_list_ignore_inlist(&p.exprs)
    } else {
        sorted_explain_normalized_expression_list(&p.exprs)
    };
    String::from_utf8_lossy(&s).into_owned()
}

/// ExplainInfo implements Plan interface.
// go: PhysicalTableDual.ExplainInfo L1
pub fn table_dual_explain_info(p: &PhysicalTableDual) -> String {
    format!("rows:{}", p.row_count)
}

/// ExplainInfo implements Plan interface.
// go: PhysicalMemTable.ExplainInfo L1
pub fn mem_table_explain_info(p: &crate::core::physical_plans::PhysicalMemTable) -> String {
    let (access_object, operator_info) = (
        p.access_object().to_string(),
        mem_table_operator_info(p, false),
    );
    if operator_info.is_empty() {
        return access_object;
    }
    format!("{access_object}, {operator_info}")
}

/// OperatorInfo implements dataAccesser interface.
// go: PhysicalMemTable.OperatorInfo L1
pub fn mem_table_operator_info(
    p: &crate::core::physical_plans::PhysicalMemTable,
    _normalized: bool,
) -> String {
    if let Some(extractor) = &p.extractor {
        return extractor.explain_info(p);
    }
    String::new()
}

/// ExplainInfo implements Plan interface.
// go: PhysicalSort.ExplainInfo L1 [M-CTX]
pub fn sort_explain_info(p: &PhysicalSort, ctx: &PlanCtx<'_>) -> String {
    let ectx = ctx.eval_ctx();
    let mut buffer = String::new();
    explain_by_items(&*ectx, &mut buffer, &p.by_items);
    let stream_cnt = p.base.tiflash_fine_grained_shuffle_stream_count;
    if stream_cnt > 0 {
        buffer.push_str(&format!(", stream_count: {stream_cnt}"));
    }
    buffer
}

/// ExplainInfo implements Plan interface.
// go: PhysicalLimit.ExplainInfo L1 [M-CTX]
pub fn limit_explain_info(p: &PhysicalLimit, ctx: &PlanCtx<'_>) -> String {
    let ectx = ctx.eval_ctx();
    let redact = ctx.vars.enable_redact_log.as_str();
    let mut buffer = String::new();
    if !p.get_partition_by().is_empty() {
        explain_partition_by(&*ectx, &mut buffer, p.get_partition_by(), false);
        buffer.push_str(", ");
    }
    if redact == RedactLogDisable {
        buffer.push_str(&format!("offset:{}, count:{}", p.offset, p.count));
        if let Some(prefix_col) = &p.prefix_col {
            let col_s = prefix_col.column_explain_info(&*ectx, false);
            buffer.push_str(&format!(
                ", prefix_col:{}, prefix_len:{}",
                String::from_utf8_lossy(&col_s),
                p.prefix_len
            ));
        }
    } else if redact == RedactLogMarker {
        buffer.push_str(&format!("offset:‹{}›, count:‹{}›", p.offset, p.count));
        if let Some(prefix_col) = &p.prefix_col {
            let col_s = prefix_col.column_explain_info(&*ectx, false);
            buffer.push_str(&format!(
                ", prefix_col:‹{}›, prefix_len:‹{}›",
                String::from_utf8_lossy(&col_s),
                p.prefix_len
            ));
        }
    } else if redact == RedactLogEnable {
        buffer.push_str("offset:?, count:?");
        if p.prefix_col.is_some() {
            buffer.push_str(", prefix_col:?, prefix_len:?");
        }
    }
    buffer
}

/// ExplainInfo implements Plan interface.
// go: basePhysicalAgg.ExplainInfo L1 [M-CTX]
pub fn base_physical_agg_explain_info(p: &BasePhysicalAgg, ctx: &PlanCtx<'_>) -> String {
    base_physical_agg_explain_info_impl(p, ctx, false)
}

// go: basePhysicalAgg.explainInfo L1 [M-CTX]
fn base_physical_agg_explain_info_impl(
    p: &BasePhysicalAgg,
    ctx: &PlanCtx<'_>,
    normalized: bool,
) -> String {
    let ectx = ctx.eval_ctx();
    let mut builder = String::new();
    if !p.group_by_items.is_empty() {
        builder.push_str("group by:");
        let gb = if normalized {
            sorted_explain_normalized_expression_list(&p.group_by_items)
        } else {
            sorted_explain_expression_list(&*ectx, &p.group_by_items)
        };
        builder.push_str(&String::from_utf8_lossy(&gb));
        builder.push_str(", ");
    }
    let cols = &p.sp.schema().columns;
    for (i, agg_func) in p.agg_funcs.iter().enumerate() {
        builder.push_str("funcs:");
        let col_bytes = if normalized {
            cols[i].explain_normalized_info()
        } else {
            cols[i].explain_info(&*ectx)
        };
        builder.push_str(&explain_agg_func(&*ectx, agg_func, normalized));
        builder.push_str("->");
        builder.push_str(&String::from_utf8_lossy(&col_bytes));
        if i + 1 < p.agg_funcs.len() {
            builder.push_str(", ");
        }
    }
    let stream_cnt = p.sp.base.tiflash_fine_grained_shuffle_stream_count;
    if stream_cnt > 0 {
        builder.push_str(&format!(", stream_count: {stream_cnt}"));
    }
    builder
}

/// ExplainNormalizedInfo implements Plan interface.
// go: basePhysicalAgg.ExplainNormalizedInfo L1 [M-CTX]
pub fn base_physical_agg_explain_normalized_info(p: &BasePhysicalAgg, ctx: &PlanCtx<'_>) -> String {
    base_physical_agg_explain_info_impl(p, ctx, true)
}

/// ExplainInfo implements Plan interface.
// go: PhysicalIndexJoin.ExplainInfo L1 [M-CTX]
pub fn index_join_explain_info(p: &PhysicalIndexJoin, ctx: &PlanCtx<'_>) -> String {
    index_join_explain_info_impl(p, ctx, false, false)
}

/// ExplainInfo implements Plan interface.
// go: PhysicalIndexMergeJoin.ExplainInfo L1 [M-CTX]
pub fn index_merge_join_explain_info(p: &PhysicalIndexMergeJoin, ctx: &PlanCtx<'_>) -> String {
    index_join_explain_info_impl(&p.index_join, ctx, false, true)
}

/// The sorted EXPLAIN text of `exprs`: Go's local `sortedExplainExpressionList`, which is
/// `expression.SortedExplainNormalizedExpressionList` (the context ignored) when
/// `normalized`.
// go-part: PhysicalIndexJoin.explainInfo L1 (the sortedExplainExpressionList closure, shared by the join explainInfo functions)
fn join_sorted_explain_expression_list(
    eval_ctx: &dyn EvalContext,
    exprs: &[ExprRef],
    normalized: bool,
) -> Vec<u8> {
    if normalized {
        return sorted_explain_normalized_expression_list(exprs);
    }
    sorted_explain_expression_list(eval_ctx, exprs)
}

// go: PhysicalIndexJoin.explainInfo L1 [M-CTX]
fn index_join_explain_info_impl(
    p: &PhysicalIndexJoin,
    ctx: &PlanCtx<'_>,
    normalized: bool,
    is_index_merge_join: bool,
) -> String {
    let expr_ctx = &*ctx.expr_ctx;
    let eval_ctx = ctx.eval_ctx();
    let mut buffer = String::from(p.join_type.string());
    buffer.push_str(", inner:");
    let inner = &PhysicalPlan::children(p)[p.inner_child_idx as usize];
    if normalized {
        buffer.push_str(inner.tp());
    } else {
        buffer.push_str(&inner.explain_id(Some(ctx.vars.stmt_ctx())));
    }
    if !p.outer_join_keys.is_empty() {
        buffer.push_str(", outer key:");
        let s = explain_column_list(&*eval_ctx, &p.outer_join_keys);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }
    if !p.inner_join_keys.is_empty() {
        buffer.push_str(", inner key:");
        let s = explain_column_list(&*eval_ctx, &p.inner_join_keys);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }

    if !p.outer_hash_keys.is_empty() && !is_index_merge_join {
        let mut exprs: Vec<ExprRef> = Vec::with_capacity(p.outer_hash_keys.len());
        for i in 0..p.outer_hash_keys.len() {
            let args = vec![
                Expr::Column((*p.outer_hash_keys[i]).clone()).into_ref(),
                Expr::Column((*p.inner_hash_keys[i]).clone()).into_ref(),
            ];
            match new_function_base(expr_ctx, ast::EQ, new_field_type(TypeLonglong), args) {
                Ok(expr) => exprs.push(expr),
                Err(err) => {
                    tidb_base::log_warn!("fail to NewFunctionBase", "error" => &err);
                    // Go appends the nil expression and dereferences it below.
                    panic!("runtime error: invalid memory address or nil pointer dereference");
                }
            }
        }
        buffer.push_str(", equal cond:");
        let s = join_sorted_explain_expression_list(&*eval_ctx, &exprs, normalized);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }
    if !p.left_conditions.is_empty() {
        buffer.push_str(", left cond:");
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.left_conditions, normalized);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }
    if !p.right_conditions.is_empty() {
        buffer.push_str(", right cond:");
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.right_conditions, normalized);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }
    if !p.other_conditions.is_empty() {
        buffer.push_str(", other cond:");
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.other_conditions, normalized);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }
    buffer
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalIndexJoin.ExplainNormalizedInfo L1 [M-CTX]
pub fn index_join_explain_normalized_info(p: &PhysicalIndexJoin, ctx: &PlanCtx<'_>) -> String {
    index_join_explain_info_impl(p, ctx, true, false)
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalIndexMergeJoin.ExplainNormalizedInfo L1 [M-CTX]
pub fn index_merge_join_explain_normalized_info(
    p: &PhysicalIndexMergeJoin,
    ctx: &PlanCtx<'_>,
) -> String {
    index_join_explain_info_impl(&p.index_join, ctx, true, true)
}

/// ExplainInfo implements Plan interface.
// go: PhysicalHashJoin.ExplainInfo L1 [M-CTX]
pub fn hash_join_explain_info(p: &PhysicalHashJoin, ctx: &PlanCtx<'_>) -> String {
    hash_join_explain_info_impl(p, ctx, false)
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalHashJoin.ExplainNormalizedInfo L1 [M-CTX]
pub fn hash_join_explain_normalized_info(p: &PhysicalHashJoin, ctx: &PlanCtx<'_>) -> String {
    hash_join_explain_info_impl(p, ctx, true)
}

/// `SortedExplainNormalizedScalarFuncList(p.EqualConditions)`: the equal conditions are
/// already the `[]Expression` it converts them to (`PhysicalHashJoin` keeps them as
/// expressions, all scalar functions), so the conversion is the identity. Go's
/// `runtimeFilterList` is not carried (TiFlash MPP only, always nil here; see the type's
/// doc), so its branch never writes.
// go: PhysicalHashJoin.explainInfo L2 (the equal conditions are already expressions; runtimeFilterList is not carried, always nil)
fn hash_join_explain_info_impl(
    p: &PhysicalHashJoin,
    ctx: &PlanCtx<'_>,
    normalized: bool,
) -> String {
    let redact = ctx.vars.enable_redact_log.as_str();
    let mut buffer = String::new();

    if p.equal_conditions.is_empty() {
        if p.na_equal_conditions.is_empty() {
            buffer.push_str("CARTESIAN ");
        } else {
            buffer.push_str("Null-aware ");
        }
    }

    buffer.push_str(p.join_type.string());

    let eval_ctx = ctx.eval_ctx();
    if !p.equal_conditions.is_empty() {
        if normalized {
            buffer.push_str(", equal:");
            let s = sorted_explain_normalized_expression_list(&p.equal_conditions);
            buffer.push_str(&String::from_utf8_lossy(&s));
        } else {
            buffer.push_str(", equal:[");
            for (i, equal_conditions) in p.equal_conditions.iter().enumerate() {
                if i != 0 {
                    buffer.push(' ');
                }
                let s = equal_conditions.string_with_ctx(&*eval_ctx, redact);
                buffer.push_str(&String::from_utf8_lossy(&s));
            }
            buffer.push(']');
        }
    }
    if !p.na_equal_conditions.is_empty() {
        if normalized {
            buffer.push_str(", equal:");
            let s = sorted_explain_normalized_expression_list(&p.na_equal_conditions);
            buffer.push_str(&String::from_utf8_lossy(&s));
        } else {
            buffer.push_str(", equal:[");
            for (i, na_equal_condition) in p.na_equal_conditions.iter().enumerate() {
                if i != 0 {
                    buffer.push(' ');
                }
                let s = na_equal_condition.string_with_ctx(&*eval_ctx, redact);
                buffer.push_str(&String::from_utf8_lossy(&s));
            }
            buffer.push(']');
        }
    }
    if !p.left_conditions.is_empty() {
        if normalized {
            buffer.push_str(", left cond:");
            let s = sorted_explain_normalized_expression_list(&p.left_conditions);
            buffer.push_str(&String::from_utf8_lossy(&s));
        } else {
            buffer.push_str(", left cond:[");
            for (i, left_conditions) in p.left_conditions.iter().enumerate() {
                if i != 0 {
                    buffer.push(' ');
                }
                let s = left_conditions.string_with_ctx(&*eval_ctx, redact);
                buffer.push_str(&String::from_utf8_lossy(&s));
            }
            buffer.push(']');
        }
    }
    if !p.right_conditions.is_empty() {
        buffer.push_str(", right cond:");
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.right_conditions, normalized);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }
    if !p.other_conditions.is_empty() {
        buffer.push_str(", other cond:");
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.other_conditions, normalized);
        buffer.push_str(&String::from_utf8_lossy(&s));
    }
    let stream_cnt = p.sp.base.tiflash_fine_grained_shuffle_stream_count;
    if stream_cnt > 0 {
        buffer.push_str(&format!(", stream_count: {stream_cnt}"));
    }

    // for runtime filter: p.runtimeFilterList is always empty (see the doc).
    buffer
}

/// ExplainInfo implements Plan interface.
// go: PhysicalMergeJoin.ExplainInfo L1 [M-CTX]
pub fn merge_join_explain_info(p: &PhysicalMergeJoin, ctx: &PlanCtx<'_>) -> String {
    merge_join_explain_info_impl(p, ctx, false)
}

// go: PhysicalMergeJoin.explainInfo L1 [M-CTX]
fn merge_join_explain_info_impl(
    p: &PhysicalMergeJoin,
    ctx: &PlanCtx<'_>,
    normalized: bool,
) -> String {
    let eval_ctx = ctx.eval_ctx();
    let mut buffer = String::from(p.join_type.string());
    if !p.left_join_keys.is_empty() {
        let s = explain_column_list(&*eval_ctx, &p.left_join_keys);
        buffer.push_str(&format!(", left key:{}", String::from_utf8_lossy(&s)));
    }
    if !p.right_join_keys.is_empty() {
        let s = explain_column_list(&*eval_ctx, &p.right_join_keys);
        buffer.push_str(&format!(", right key:{}", String::from_utf8_lossy(&s)));
    }
    if !p.left_conditions.is_empty() {
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.left_conditions, normalized);
        buffer.push_str(&format!(", left cond:{}", String::from_utf8_lossy(&s)));
    }
    if !p.right_conditions.is_empty() {
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.right_conditions, normalized);
        buffer.push_str(&format!(", right cond:{}", String::from_utf8_lossy(&s)));
    }
    if !p.other_conditions.is_empty() {
        let s = join_sorted_explain_expression_list(&*eval_ctx, &p.other_conditions, normalized);
        buffer.push_str(&format!(", other cond:{}", String::from_utf8_lossy(&s)));
    }
    buffer
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalMergeJoin.ExplainNormalizedInfo L1 [M-CTX]
pub fn merge_join_explain_normalized_info(p: &PhysicalMergeJoin, ctx: &PlanCtx<'_>) -> String {
    merge_join_explain_info_impl(p, ctx, true)
}

/// ExplainInfo implements Plan interface.
// go: PhysicalTopN.ExplainInfo L1 [M-CTX]
pub fn top_n_explain_info(p: &PhysicalTopN, ctx: &PlanCtx<'_>) -> String {
    let ectx = ctx.eval_ctx();
    let mut buffer = String::new();
    if !p.get_partition_by().is_empty() {
        explain_partition_by(&*ectx, &mut buffer, p.get_partition_by(), false);
        buffer.push(' ');
    }
    if !p.by_items.is_empty() {
        // Add order by text to separate partition by. Otherwise, do not add order by to
        // avoid breaking existing TopN tests.
        if !p.get_partition_by().is_empty() {
            buffer.push_str("order by ");
        }
        explain_by_items(&*ectx, &mut buffer, &p.by_items);
    }
    match ctx.vars.enable_redact_log.as_str() {
        RedactLogDisable => {
            buffer.push_str(&format!(", offset:{}, count:{}", p.offset, p.count));
            if let Some(prefix_col) = &p.prefix_col {
                let col_s = prefix_col.column_explain_info(&*ectx, false);
                buffer.push_str(&format!(
                    ", prefix_col:{}, prefix_len:{}",
                    String::from_utf8_lossy(&col_s),
                    p.prefix_len
                ));
            }
        }
        RedactLogMarker => {
            buffer.push_str(&format!(", offset:‹{}›, count:‹{}›", p.offset, p.count));
            if let Some(prefix_col) = &p.prefix_col {
                let col_s = prefix_col.column_explain_info(&*ectx, false);
                buffer.push_str(&format!(
                    ", prefix_col:‹{}›, prefix_len:‹{}›",
                    String::from_utf8_lossy(&col_s),
                    p.prefix_len
                ));
            }
        }
        RedactLogEnable => {
            buffer.push_str(", offset:?, count:?");
            if p.prefix_col.is_some() {
                buffer.push_str(", prefix_col:?, prefix_len:?");
            }
        }
        _ => {}
    }
    buffer
}

/// ExplainNormalizedInfo implements Plan interface.
// go: PhysicalTopN.ExplainNormalizedInfo L1 [M-CTX]
pub fn top_n_explain_normalized_info(p: &PhysicalTopN, ctx: &PlanCtx<'_>) -> String {
    let ectx = ctx.eval_ctx();
    let mut buffer = String::new();
    if !p.get_partition_by().is_empty() {
        explain_partition_by(&*ectx, &mut buffer, p.get_partition_by(), true);
        buffer.push(' ');
    }
    if !p.by_items.is_empty() {
        // Add order by text to separate partition by. Otherwise, do not add order by to
        // avoid breaking existing TopN tests.
        if !p.get_partition_by().is_empty() {
            buffer.push_str("order by ");
        }
        explain_normalized_by_items(&mut buffer, &p.by_items);
    }
    buffer
}

// go: explainNormalizedByItems L1
pub fn explain_normalized_by_items(buffer: &mut String, by_items: &[ByItems]) {
    for (i, item) in by_items.iter().enumerate() {
        let s = item.expr.explain_normalized_info();
        buffer.push_str(&String::from_utf8_lossy(&s));
        if item.desc {
            buffer.push_str(":desc");
        }
        if i + 1 < by_items.len() {
            buffer.push_str(", ");
        }
    }
}

// go: PhysicalWindow.formatFrameBound L1 [M-CTX]
fn window_format_frame_bound(
    ctx: &PlanCtx<'_>,
    buffer: &mut String,
    bound: &crate::logicalop::FrameBound,
) {
    use std::fmt::Write as _;
    use tidb_parser::ast::BoundType;

    if bound.tp == BoundType::CurrentRow {
        buffer.push_str("current row");
        return;
    }
    if bound.unbounded {
        buffer.push_str("unbounded");
    } else if !bound.calc_funcs.is_empty() {
        let eval_ctx = ctx.eval_ctx();
        let sf = bound.calc_funcs[0].as_scalar_function().expect(
            "interface conversion: expression.Expression is not *expression.ScalarFunction",
        );
        match sf.func_name.l.as_str() {
            ast::DateAdd | ast::DateSub => {
                // For `interval '2:30' minute_second`.
                let arg1 = sf.get_args()[1].explain_info(&*eval_ctx);
                let arg2 = sf.get_args()[2].explain_info(&*eval_ctx);
                let _ = write!(
                    buffer,
                    "interval {} {}",
                    String::from_utf8_lossy(&arg1),
                    String::from_utf8_lossy(&arg2),
                );
            }
            ast::Plus | ast::Minus => {
                // For `1 preceding` of range frame.
                let arg1 = sf.get_args()[1].explain_info(&*eval_ctx);
                buffer.push_str(&String::from_utf8_lossy(&arg1));
            }
            _ => {}
        }
    } else {
        match ctx.vars.enable_redact_log.as_str() {
            RedactLogDisable => {
                let _ = write!(buffer, "{}", bound.num);
            }
            RedactLogMarker => {
                let _ = write!(buffer, "‹{}›", bound.num);
            }
            RedactLogEnable => {
                buffer.push('?');
            }
            _ => {}
        }
    }
    if bound.tp == BoundType::Preceding {
        buffer.push_str(" preceding");
    } else {
        buffer.push_str(" following");
    }
}

/// ExplainInfo implements Plan interface.
// go: PhysicalWindow.ExplainInfo L1 [M-CTX]
pub fn window_explain_info(p: &PhysicalWindow, ctx: &PlanCtx<'_>) -> String {
    use std::fmt::Write as _;
    use tidb_parser::ast::FrameType;

    let ectx = ctx.eval_ctx();
    let mut buffer = String::new();
    format_window_func_descs(&*ectx, &mut buffer, &p.window_func_descs, p.schema());
    buffer.push_str(" over(");
    let mut is_first = true;
    explain_partition_by(&*ectx, &mut buffer, &p.partition_by, false);
    if !p.partition_by.is_empty() {
        is_first = false;
    }
    if !p.order_by.is_empty() {
        if !is_first {
            buffer.push(' ');
        }
        buffer.push_str("order by ");
        for (i, item) in p.order_by.iter().enumerate() {
            let col_info = item.col.column_explain_info(&*ectx, false);
            let col_s = String::from_utf8_lossy(&col_info);
            if item.desc {
                let _ = write!(buffer, "{col_s} desc");
            } else {
                buffer.push_str(&col_s);
            }
            if i + 1 < p.order_by.len() {
                buffer.push_str(", ");
            }
        }
        is_first = false;
    }
    if let Some(frame) = &p.frame {
        if !is_first {
            buffer.push(' ');
        }
        if frame.tp == FrameType::Rows {
            buffer.push_str("rows");
        } else {
            buffer.push_str("range");
        }
        buffer.push_str(" between ");
        if let Some(start) = &frame.start {
            window_format_frame_bound(ctx, &mut buffer, start);
        }
        buffer.push_str(" and ");
        if let Some(end) = &frame.end {
            window_format_frame_bound(ctx, &mut buffer, end);
        }
    }
    buffer.push(')');
    if p.sp.base.tiflash_fine_grained_shuffle_stream_count > 0 {
        let _ = write!(
            buffer,
            ", stream_count: {}",
            p.sp.base.tiflash_fine_grained_shuffle_stream_count
        );
    }
    buffer
}

/// ExplainInfo implements Plan interface.
// go: PhysicalShuffle.ExplainInfo L1 [M-CTX]
pub fn shuffle_explain_info(p: &PhysicalShuffle, ctx: &PlanCtx<'_>) -> String {
    let sc = Some(ctx.vars.stmt_ctx());
    let explain_ids: Vec<String> = p.data_sources.iter().map(|ds| ds.explain_id(sc)).collect();
    format!(
        "execution info: concurrency:{}, data sources:[{}]",
        p.concurrency,
        explain_ids.join(" ")
    )
}

// go: formatWindowFuncDescs L1
pub fn format_window_func_descs(
    ctx: &dyn EvalContext,
    buffer: &mut String,
    descs: &[WindowFuncDesc],
    schema: &Schema,
) {
    let win_func_start_idx = schema.columns.len() - descs.len();
    for (i, desc) in descs.iter().enumerate() {
        if i != 0 {
            buffer.push_str(", ");
        }
        let desc_s = desc.string_with_ctx(ctx, RedactLogDisable);
        let col_s = schema.columns[win_func_start_idx + i].to_string();
        buffer.push_str(&String::from_utf8_lossy(&desc_s));
        buffer.push_str("->");
        buffer.push_str(&String::from_utf8_lossy(&col_s));
    }
}
