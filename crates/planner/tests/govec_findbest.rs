//! Replays the govec `findbest` vectors (FindBestTask and the access paths of the first
//! vertical slice, specs/D10.2-find-best-task) against Go TiDB v8.5.8 (tracker
//! `govec/domains/findbest.go`, which documents the record format):
//!
//! - `plan`: a query goes through the whole `DoOptimize` (logical optimization with the
//!   index pruning of the statistics loading point, statistics derivation, FindBestTask,
//!   `postOptimize`) with pseudo statistics; the final physical plan, without row counts and
//!   costs (the plan columns of EXPLAIN without estRows / estCost), must equal Go's. Where Go
//!   picks an index reader (IndexReader / IndexLookUp, the part of FindBestTask outside the
//!   first slice) tidb-rs must stop at the index path boundary (`blocked-by:D10.2`);
//! - `prune`: `PruneIndexesByWhereAndOrder` over a DataSource's paths.
//!
//! The statements of the first vertical slice on sbtest1 (`sys/vs1`) must all plan without
//! an index reader in Go (sbtest1's secondary index `k_1` is pruned by the skyline pruning)
//! and must equal Go in tidb-rs.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::contextutil::{StaticWarnHandler, WarnHandler, new_static_warn_handler};
use tidb_base::errors::RedactLogDisable;
use tidb_base::gostd::strconv::format_float;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::SQLMode;
use tidb_expression::{Expr, ExprRef};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::TableInfo;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::optimizer::{adjust_optimization_flags, do_optimize_plan};
use tidb_planner::core::physical_plans::{
    BasePhysicalJoin, PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexHashJoin, PhysicalIndexJoin,
    PhysicalIndexMergeJoin, PhysicalIndexReader, PhysicalIndexScan, PhysicalLimit,
    PhysicalMergeJoin, PhysicalProjection, PhysicalSelection, PhysicalShow, PhysicalShuffle,
    PhysicalSort, PhysicalStreamAgg, PhysicalTableDual, PhysicalTableReader, PhysicalTableScan,
    PhysicalTopN, PhysicalWindow,
};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::core::rule::rule_prune_indexes::prune_indexes_by_where_and_order;
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::logicalop::DataSource;
use tidb_planner::util::optimizetrace::new_default_plan_cost_option;
use tidb_planner::util::{AccessPath, ByItems};
use tidb_planner::{LogicalKind, LogicalPlan, PhysicalKind, PhysicalPlan, PlanCtx, PlanId};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

/// The `plan` records whose Rust result is a boundary stub, per block, in the committed
/// vectors (the same on both targets; constitution §7.3). A boundary that starts answering,
/// or a new one, fails here: update the pin in the same PR. Set `GOVEC_FINDBEST_BLOCKED=1`
/// to list the statements. Every `D10.2` record is one where Go plans an index reader.
const EXPECTED_BLOCKED: &[(&str, usize)] = &[
    // `SELECT NAME_CONST('n', 1) FROM t2` result-column naming hits `eval_ast_expr` (D09.2).
    ("D09.2", 2),
    // GROUP BY ... WITH ROLLUP (D09.4 part C).
    ("D09.4", 2),
    // 4 TiFlash replica records (`sys/tiflash`, blocked-by:D10.1 at convert_to_table_scan) +
    // 3 `sys/gc_substitute` records whose fallback TableScan needs in-place `expand_virtual_column`
    // (task_base.rs:527, blocked-by:D10.1).
    ("D10.1", 7),
    ("DEF.MPP", 2),
    // Static partition pruning mode (B1 / EXC.B: mock context has skip_missing_partition_stats = false & no global stats).
    ("EXC.B", 4),
];

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/findbest.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

struct MockClient;

impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient.send")
    }

    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn gs(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => json!(s),
        Err(_) => json!({ "hex": hex(b) }),
    }
}

// ---------------------------------------------------------------- session

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .ok_or_else(|| tidb_base::errors::new(format!("unknown sysvar {name}")))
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

/// Go's `infoschema.MockInfoSchema(tables)`: database `test` (id 1) with the tables.
struct Tables(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for Tables {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test"
            && let Some(t) = self.0.iter().find(|t| t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.0.iter().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Tables(self.0.clone()))
    }
}

// ---------------------------------------------------------------- plan output

fn es_out(ctx: &PlanCtx<'_>, es: &[ExprRef]) -> Value {
    let ectx = ctx.eval_ctx();
    Value::Array(
        es.iter()
            .map(|e| gs(&e.string_with_ctx(&*ectx, RedactLogDisable)))
            .collect(),
    )
}

fn cols_out(ctx: &PlanCtx<'_>, cs: &[Arc<tidb_expression::Column>]) -> Value {
    let es: Vec<ExprRef> = cs
        .iter()
        .map(|c| Arc::new(Expr::Column(tidb_expression::Column::clone(c))))
        .collect();
    es_out(ctx, &es)
}

fn by_out(ctx: &PlanCtx<'_>, by: &[ByItems]) -> Value {
    let ectx = ctx.eval_ctx();
    Value::Array(
        by.iter()
            .map(|b| {
                json!([
                    gs(&b.expr.string_with_ctx(&*ectx, RedactLogDisable)),
                    b.desc
                ])
            })
            .collect(),
    )
}

/// Deterministic normalization of GroupedRanges (matching Go fbGroupedRanges, M-MAPORDER).
fn grouped_ranges_out(groups: &[Vec<tidb_sessionctx::ranger::Range>]) -> Value {
    if groups.is_empty() {
        return Value::Array(Vec::new());
    }
    let mut entries: Vec<(String, Value)> = groups
        .iter()
        .map(|g| {
            let mut strs = Vec::with_capacity(g.len());
            let mut vals = Vec::with_capacity(g.len());
            for r in g {
                let bytes = r.string();
                strs.push(String::from_utf8_lossy(&bytes).into_owned());
                vals.push(gs(&bytes));
            }
            (strs.join("\x00"), Value::Array(vals))
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    Value::Array(entries.into_iter().map(|(_, v)| v).collect())
}

fn agg_funcs_out(ctx: &PlanCtx<'_>, aggs: &[tidb_expression::aggregation::AggFuncDesc]) -> Value {
    Value::Array(
        aggs.iter()
            .map(|a| {
                json!([
                    a.name,
                    es_out(ctx, &a.args),
                    a.has_distinct,
                    a.mode as usize,
                    by_out(ctx, &a.order_by_items),
                ])
            })
            .collect(),
    )
}

/// The Go generator's fbDump.
fn dump(ctx: &PlanCtx<'_>, p: &dyn PhysicalPlan) -> Value {
    let mut o = serde_json::Map::new();
    o.insert("tp".into(), json!(p.tp()));
    o.insert("id".into(), json!(p.id()));
    o.insert("schema".into(), cols_out(ctx, &p.schema().columns));
    let any = p.as_any();
    match p.kind() {
        PhysicalKind::TableReader => {
            let x = any.downcast_ref::<PhysicalTableReader>().unwrap();
            o.insert("store".into(), json!(x.store_type.name()));
            o.insert(
                "tbl".into(),
                dump(ctx, &**x.get_table_plan().expect("table plan")),
            );
        }
        PhysicalKind::TableScan => {
            let x = any.downcast_ref::<PhysicalTableScan>().unwrap();
            o.insert("table".into(), json!(x.table.name.o));
            o.insert(
                "ranges".into(),
                Value::Array(x.ranges.iter().map(|r| gs(&r.string())).collect()),
            );
            if !x.grouped_ranges.is_empty() || !x.group_by_col_idxs.is_empty() {
                o.insert(
                    "groupedRanges".into(),
                    grouped_ranges_out(&x.grouped_ranges),
                );
                o.insert(
                    "groupByColIdxs".into(),
                    Value::Array(x.group_by_col_idxs.iter().map(|i| json!(*i)).collect()),
                );
            }
            o.insert("access".into(), es_out(ctx, &x.access_condition));
            o.insert("keep".into(), json!(x.keep_order));
            o.insert("desc".into(), json!(x.desc));
        }
        PhysicalKind::IndexReader => {
            let x = any.downcast_ref::<PhysicalIndexReader>().unwrap();
            o.insert(
                "indexPlans".into(),
                Value::Array(
                    x.index_plans
                        .iter()
                        .map(|ip| json!([ip.tp(), ip.id()]))
                        .collect(),
                ),
            );
            if let Some(ip) = x.index_plans.last() {
                o.insert("idx".into(), dump(ctx, &**ip));
            }
            o.insert("outputCols".into(), cols_out(ctx, &x.output_columns));
        }
        PhysicalKind::IndexLookUpReader => {
            let x = any
                .downcast_ref::<tidb_planner::core::physical_plans::PhysicalIndexLookUpReader>()
                .unwrap();
            o.insert(
                "indexPlans".into(),
                Value::Array(
                    x.index_plans
                        .iter()
                        .map(|ip| json!([ip.tp(), ip.id()]))
                        .collect(),
                ),
            );
            o.insert(
                "tablePlans".into(),
                Value::Array(
                    x.table_plans
                        .iter()
                        .map(|tp| json!([tp.tp(), tp.id()]))
                        .collect(),
                ),
            );
            if let Some(ip) = x.index_plans.last() {
                o.insert("idx".into(), dump(ctx, &**ip));
            }
            if let Some(tp) = x.table_plans.last() {
                o.insert("tbl".into(), dump(ctx, &**tp));
            }
            o.insert(
                "indexLookUpPushDown".into(),
                json!(x.index_look_up_push_down),
            );
            let mut uno_keys: Vec<isize> = x.index_plans_un_nature_orders.keys().copied().collect();
            uno_keys.sort_unstable();
            o.insert(
                "indexPlansUnNatureOrders".into(),
                Value::Array(
                    uno_keys
                        .into_iter()
                        .map(|k| json!([k, x.index_plans_un_nature_orders[&k]]))
                        .collect(),
                ),
            );
            o.insert("paging".into(), json!(x.paging.load(Ordering::Relaxed)));
            o.insert("keepOrder".into(), json!(x.keep_order));
            if let Some(lim) = &x.pushed_limit {
                o.insert(
                    "pushedLimit".into(),
                    json!({"offset": lim.offset, "count": lim.count}),
                );
            }
            if let Some(eh) = &x.extra_handle_col {
                let eval = ctx.eval_ctx();
                o.insert(
                    "extraHandle".into(),
                    gs(&eh.string_with_ctx(&*eval, RedactLogDisable)),
                );
            }
            o.insert(
                "commonHandleCols".into(),
                cols_out(ctx, &x.common_handle_cols),
            );
        }
        PhysicalKind::IndexMergeReader => {
            let x = any
                .downcast_ref::<tidb_planner::core::physical_plans::PhysicalIndexMergeReader>()
                .unwrap();
            let mut part_plans = Vec::with_capacity(x.partial_plans_flat.len());
            let mut parts = Vec::with_capacity(x.partial_plans_flat.len());
            for pp in &x.partial_plans_flat {
                let flat: Vec<Value> = pp.iter().map(|p| json!([p.tp(), p.id()])).collect();
                part_plans.push(Value::Array(flat));
                if let Some(last) = pp.last() {
                    parts.push(dump(ctx, &**last));
                }
            }
            o.insert("partialPlans".into(), Value::Array(part_plans));
            o.insert("parts".into(), Value::Array(parts));
            o.insert(
                "tablePlans".into(),
                Value::Array(
                    x.table_plans
                        .iter()
                        .map(|tp| json!([tp.tp(), tp.id()]))
                        .collect(),
                ),
            );
            if let Some(tp) = x.table_plans.last() {
                o.insert("tbl".into(), dump(ctx, &**tp));
            }
            o.insert("isIntersection".into(), json!(x.is_intersection_type));
            o.insert("keepOrder".into(), json!(x.keep_order));
            o.insert("byItems".into(), by_out(ctx, &x.by_items));
            if let Some(lim) = &x.pushed_limit {
                o.insert(
                    "pushedLimit".into(),
                    json!({"offset": lim.offset, "count": lim.count}),
                );
            }
        }
        PhysicalKind::LocalIndexLookUp => {
            let x = any
                .downcast_ref::<tidb_planner::core::physical_plans::PhysicalLocalIndexLookUp>()
                .unwrap();
            o.insert(
                "indexHandleOffsets".into(),
                Value::Array(x.index_handle_offsets.iter().map(|v| json!(*v)).collect()),
            );
        }
        PhysicalKind::IndexScan => {
            let x = any.downcast_ref::<PhysicalIndexScan>().unwrap();
            o.insert("table".into(), json!(x.table.name.o));
            o.insert("index".into(), json!(x.index.name.o));
            o.insert(
                "ranges".into(),
                Value::Array(x.ranges.iter().map(|r| gs(&r.string())).collect()),
            );
            o.insert(
                "groupedRanges".into(),
                grouped_ranges_out(&x.grouped_ranges),
            );
            o.insert(
                "groupByColIdxs".into(),
                Value::Array(x.group_by_col_idxs.iter().map(|i| json!(*i)).collect()),
            );
            o.insert("access".into(), es_out(ctx, &x.access_condition));
            o.insert("keep".into(), json!(x.keep_order));
            o.insert("desc".into(), json!(x.desc));
            o.insert("doubleRead".into(), json!(x.double_read));
        }
        PhysicalKind::PointGet => {
            let x = any.downcast_ref::<PointGetPlan>().unwrap();
            o.insert("table".into(), json!(x.tbl_info.name.o));
            if let Some(h) = &x.handle {
                o.insert("handle".into(), json!(h.int_value()));
            }
            if let Some(i) = &x.index_info {
                o.insert("index".into(), json!(i.name.o));
            }
            o.insert(
                "values".into(),
                Value::Array(
                    x.index_values
                        .iter()
                        .map(|d| gs(&d.to_string().unwrap_or_default()))
                        .collect(),
                ),
            );
            o.insert("access".into(), es_out(ctx, &x.access_conditions));
        }
        PhysicalKind::BatchPointGet => {
            let x = any.downcast_ref::<BatchPointGetPlan>().unwrap();
            o.insert("table".into(), json!(x.tbl_info.name.o));
            o.insert(
                "handles".into(),
                Value::Array(
                    x.handles
                        .iter()
                        .map(|h| gs(h.string().as_bytes()))
                        .collect(),
                ),
            );
            if let Some(i) = &x.index_info {
                o.insert("index".into(), json!(i.name.o));
            }
            o.insert(
                "values".into(),
                Value::Array(
                    x.index_values
                        .iter()
                        .map(|row| {
                            Value::Array(
                                row.iter()
                                    .map(|d| gs(&d.to_string().unwrap_or_default()))
                                    .collect(),
                            )
                        })
                        .collect(),
                ),
            );
            o.insert("access".into(), es_out(ctx, &x.access_conditions));
            o.insert("keep".into(), json!(x.keep_order));
            o.insert("desc".into(), json!(x.desc));
        }
        PhysicalKind::Selection => {
            let x = any.downcast_ref::<PhysicalSelection>().unwrap();
            o.insert("conds".into(), es_out(ctx, &x.conditions));
        }
        PhysicalKind::Projection => {
            let x = any.downcast_ref::<PhysicalProjection>().unwrap();
            o.insert("exprs".into(), es_out(ctx, &x.exprs));
        }
        PhysicalKind::Sort => {
            let x = any.downcast_ref::<PhysicalSort>().unwrap();
            o.insert("by".into(), by_out(ctx, &x.by_items));
        }
        PhysicalKind::TopN => {
            let x = any.downcast_ref::<PhysicalTopN>().unwrap();
            o.insert("by".into(), by_out(ctx, &x.by_items));
            o.insert("offset".into(), json!(x.offset));
            o.insert("count".into(), json!(x.count));
        }
        PhysicalKind::Limit => {
            let x = any.downcast_ref::<PhysicalLimit>().unwrap();
            o.insert("offset".into(), json!(x.offset));
            o.insert("count".into(), json!(x.count));
        }
        PhysicalKind::TableDual => {
            let x = any.downcast_ref::<PhysicalTableDual>().unwrap();
            o.insert("rows".into(), json!(x.row_count));
        }
        PhysicalKind::HashAgg => {
            let x = any.downcast_ref::<PhysicalHashAgg>().unwrap();
            o.insert("funcs".into(), agg_funcs_out(ctx, &x.agg_funcs));
            o.insert("gby".into(), es_out(ctx, &x.group_by_items));
            o.insert("isFinal".into(), json!(x.is_final_agg()));
            o.insert("mppMode".into(), json!(x.mpp_run_mode as usize));
        }
        PhysicalKind::StreamAgg => {
            let x = any.downcast_ref::<PhysicalStreamAgg>().unwrap();
            o.insert("funcs".into(), agg_funcs_out(ctx, &x.agg_funcs));
            o.insert("gby".into(), es_out(ctx, &x.group_by_items));
            o.insert("isFinal".into(), json!(x.is_final_agg()));
        }
        PhysicalKind::HashJoin => {
            let x = any.downcast_ref::<PhysicalHashJoin>().unwrap();
            join_out(ctx, &mut o, &x.base_join);
            o.insert("eq".into(), es_out(ctx, &x.equal_conditions));
            o.insert("naEq".into(), es_out(ctx, &x.na_equal_conditions));
            o.insert("outerBuild".into(), json!(x.use_outer_to_build));
            o.insert("conc".into(), json!(x.concurrency));
        }
        PhysicalKind::MergeJoin => {
            let x = any.downcast_ref::<PhysicalMergeJoin>().unwrap();
            join_out(ctx, &mut o, &x.base_join);
            o.insert("desc".into(), json!(x.desc));
        }
        PhysicalKind::IndexJoin => {
            let x = any.downcast_ref::<PhysicalIndexJoin>().unwrap();
            index_join_out(ctx, &mut o, x, p);
        }
        PhysicalKind::IndexHashJoin => {
            let x = any.downcast_ref::<PhysicalIndexHashJoin>().unwrap();
            index_join_out(ctx, &mut o, &x.index_join, p);
            o.insert("keepOuterOrder".into(), json!(x.keep_outer_order));
        }
        PhysicalKind::IndexMergeJoin => {
            let x = any.downcast_ref::<PhysicalIndexMergeJoin>().unwrap();
            index_join_out(ctx, &mut o, &x.index_join, p);
            o.insert(
                "keyOff2KeyOffOrderByIdx".into(),
                json!(x.key_off2_key_off_order_by_idx),
            );
            o.insert("needOuterSort".into(), json!(x.need_outer_sort));
            o.insert("desc".into(), json!(x.desc));
            o.insert("nCmp".into(), json!(x.compare_funcs.len()));
            o.insert("nOuterCmp".into(), json!(x.outer_compare_funcs.len()));
        }
        PhysicalKind::Show => {
            let x = any.downcast_ref::<PhysicalShow>().unwrap();
            o.insert("showTp".into(), json!(x.contents.tp as i32));
            o.insert("dbName".into(), json!(x.contents.db_name));
            o.insert("full".into(), json!(x.contents.full));
            o.insert("ifNotExists".into(), json!(x.contents.if_not_exists));
            o.insert("globalScope".into(), json!(x.contents.global_scope));
            o.insert("extended".into(), json!(x.contents.extended));
            o.insert(
                "extractor".into(),
                match &x.extractor {
                    Some(ext) => json!(ext.explain_info()),
                    None => Value::Null,
                },
            );
            o.insert("mem".into(), json!(x.memory_usage()));
        }
        PhysicalKind::Window => {
            let x = any.downcast_ref::<PhysicalWindow>().unwrap();
            o.insert("explain".into(), gs(x.explain_info(ctx).as_bytes()));
            o.insert("partBy".into(), sort_items_out(ctx, &x.partition_by));
            o.insert("orderBy".into(), sort_items_out(ctx, &x.order_by));
            o.insert(
                "schemaIdx".into(),
                Value::Array(x.schema().columns.iter().map(|c| json!(c.index)).collect()),
            );
        }
        PhysicalKind::Shuffle => {
            let x = any.downcast_ref::<PhysicalShuffle>().unwrap();
            o.insert("explain".into(), gs(x.explain_info(ctx).as_bytes()));
            o.insert("concurrency".into(), json!(x.concurrency));
            o.insert("splitterType".into(), json!(x.splitter_type as i32));
            o.insert(
                "tails".into(),
                Value::Array(x.tails.iter().map(|t| json!(t.id())).collect()),
            );
            o.insert(
                "dataSources".into(),
                Value::Array(x.data_sources.iter().map(|d| json!(d.id())).collect()),
            );
            let mut by_items = Vec::with_capacity(x.by_item_arrays.len());
            let mut by_item_idx = Vec::with_capacity(x.by_item_arrays.len());
            for arr in &x.by_item_arrays {
                by_items.push(es_out(ctx, arr));
                let idxs: Vec<Value> = arr
                    .iter()
                    .map(|e| match &**e {
                        Expr::Column(c) => json!(c.index),
                        _ => json!(-1),
                    })
                    .collect();
                by_item_idx.push(Value::Array(idxs));
            }
            o.insert("byItems".into(), Value::Array(by_items));
            o.insert("byItemIdx".into(), Value::Array(by_item_idx));
        }
        _ => {
            o.insert("other".into(), json!(true));
        }
    }
    let children: Vec<Value> = p.children().iter().map(|c| dump(ctx, &**c)).collect();
    o.insert("children".into(), Value::Array(children));
    Value::Object(o)
}

/// Go's fbSortItems: columns, resolved indices and order of PartitionBy / OrderBy on PhysicalWindow.
fn sort_items_out(ctx: &PlanCtx<'_>, items: &[tidb_planner::property::SortItem]) -> Value {
    let ectx = ctx.eval_ctx();
    Value::Array(
        items
            .iter()
            .map(|it| {
                json!({
                    "col": gs(&it.col.string_with_ctx(&*ectx, RedactLogDisable)),
                    "idx": it.col.index,
                    "desc": it.desc,
                })
            })
            .collect(),
    )
}

/// Go's fbIndexJoinDump: the fields of an index join (the index join family, VSJ-05a), with
/// the join's root cost (the memoized cost of the physical optimization).
fn index_join_out(
    ctx: &PlanCtx<'_>,
    o: &mut serde_json::Map<String, Value>,
    x: &PhysicalIndexJoin,
    p: &dyn PhysicalPlan,
) {
    join_out(ctx, o, &x.base_join);
    o.insert("outerKeys".into(), cols_out(ctx, &x.outer_join_keys));
    o.insert("innerKeys".into(), cols_out(ctx, &x.inner_join_keys));
    o.insert(
        "ranges".into(),
        Value::Array(x.ranges.range().iter().map(|r| gs(&r.string())).collect()),
    );
    o.insert("keyOff2IdxOff".into(), json!(x.key_off2_idx_off));
    o.insert("idxColLens".into(), json!(x.idx_col_lens));
    o.insert(
        "cmpFilters".into(),
        x.compare_filters
            .as_ref()
            .map_or(Value::Null, |c| gs(c.string().as_bytes())),
    );
    o.insert("outerHashKeys".into(), cols_out(ctx, &x.outer_hash_keys));
    o.insert("innerHashKeys".into(), cols_out(ctx, &x.inner_hash_keys));
    let cost = match p.get_plan_cost_ver2(
        ctx,
        tidb_planner::property::RootTaskType,
        &new_default_plan_cost_option(),
    ) {
        Ok(c) => json!(format_float(c.get_cost(), b'g', -1, 64)),
        Err(e) => json!({"err": gs(e.to_string().as_bytes())}),
    };
    o.insert("cost".into(), cost);
}

/// Go's fbJoinDump: the fields of a physical join (VSJ-03).
fn join_out(ctx: &PlanCtx<'_>, o: &mut serde_json::Map<String, Value>, b: &BasePhysicalJoin) {
    o.insert("joinType".into(), json!(b.join_type.string()));
    o.insert("inner".into(), json!(b.inner_child_idx));
    o.insert("lConds".into(), es_out(ctx, &b.left_conditions));
    o.insert("rConds".into(), es_out(ctx, &b.right_conditions));
    o.insert("oConds".into(), es_out(ctx, &b.other_conditions));
    o.insert("lKeys".into(), cols_out(ctx, &b.left_join_keys));
    o.insert("rKeys".into(), cols_out(ctx, &b.right_join_keys));
    o.insert("nullEQ".into(), json!(b.is_null_eq));
}

fn err_out(e: &Error) -> Value {
    json!({"err": gs(&e.error()), "code": e.code()})
}

fn warns(vars: &SessionVars, h: &StaticWarnHandler) -> Vec<Value> {
    let mut w: Vec<Value> = vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| gs(&w.err.error()))
        .collect();
    w.extend(
        h.copy_warnings(Vec::new())
            .iter()
            .map(|w| gs(&w.err.error())),
    );
    w
}

// ---------------------------------------------------------------- plan

enum Outcome {
    Unparsed,
    Blocked(String),
    Value(Value),
}

fn new_expr_ctx(
    mode: i64,
    wh: &Arc<StaticWarnHandler>,
    user_vars: Arc<tidb_sessionctx::variable::uservars::UserVars>,
) -> tidb_sessionctx::exprctx::ExprContextRef {
    let static_sv = Arc::new(tidb_sessionctx::expropt::StaticExprSessionVars::new(
        Arc::clone(&user_vars),
        "utf8mb4".to_owned(),
        "utf8mb4_bin".to_owned(),
    ));
    let ev = es::new_eval_context(vec![
        // StmtCtx's type context (stmtctx.NewStmtCtxWithTimeZone: types.DefaultStmtFlags).
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(mode)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
        es::with_warn_handler(Some(Arc::clone(wh) as _)),
        es::with_user_vars_reader(user_vars),
        es::with_optional_property(vec![Arc::new(
            tidb_sessionctx::expropt::new_session_vars_provider(static_sv),
        )]),
    ]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

/// The parsed, preprocessed and built query (the Go generator's fbBuild), then `f`.
fn with_built(
    tables: &Arc<Tables>,
    sql: &str,
    opts: &Value,
    f: &mut dyn FnMut(&mut PlanCtx<'_>, u64, PlanId) -> Result<Value, Error>,
) -> Outcome {
    collate::set_new_collation_enabled_for_test(true);
    let Ok(out) = parse(sql, &ParseOptions::default()) else {
        return Outcome::Unparsed;
    };
    let Some(mut stmt) = out.stmts.into_iter().next() else {
        return Outcome::Unparsed;
    };
    let mode = opts["mode"].as_i64().unwrap();
    let mut vars = SessionVars::new(Box::new(Acc));
    // Matches Go mock.NewContext() (pkg/util/mock/context.go:685: vars.EnablePaging = DefTiDBEnablePaging).
    vars.enable_paging = true;
    // pkg/util/mock/context.go:687: vars.EnableChunkRPC = true (the row sizes of the cost model).
    vars.enable_chunk_rpc = true;
    // The tracker's rbSession(rbDefaultOpts) (govec/domains/rangerbuild.go): NULL as a point
    // and the prefix index single scan (a filter on a prefix index column such as
    // `isnull(c)` stays on the index side).
    vars.regard_null_as_point = true;
    vars.opt_prefix_index_single_scan = true;
    vars.current_db = "test".to_owned();
    vars.sql_mode = mode;
    vars.remove_orderby_in_subquery = !opts["keep_order"].as_bool().unwrap();
    vars.enable_stable_result_mode = opts["stable"].as_bool().unwrap();
    vars.stmt_ctx_mut().use_dynamic_prune_mode = opts["dynamic"].as_bool().unwrap();
    if opts["no_index_merge"].as_bool() == Some(true) {
        vars.set_enable_index_merge(false);
    }
    // The index join records (Go's odOpts.InlMulti / IndexMergeJoin / NoHashJoin).
    vars.enable_inl_join_inner_multi_pattern = opts["inl_multi"].as_bool() == Some(true);
    vars.enable_index_merge_join = opts["index_merge_join"].as_bool() == Some(true);
    vars.disable_hash_join = opts["no_hash_join"].as_bool() == Some(true);
    if let Some(n) = opts["window_concurrency"].as_i64()
        && n > 0
    {
        vars.set_window_concurrency(n);
    }
    if let Some(n) = opts["stream_agg_concurrency"].as_i64()
        && n > 0
    {
        vars.set_stream_agg_concurrency(n);
    }
    if let Some(n) = opts["merge_join_concurrency"].as_i64()
        && n > 0
    {
        vars.set_merge_join_concurrency(n);
    }
    if let Some(policy) = opts["pushdown_policy"].as_str() {
        vars.index_look_up_push_down_policy = policy.to_owned();
        vars.set_system_var("transaction_isolation", "REPEATABLE-READ")
            .unwrap();
    }
    // The TiFlash replica option (the tracker's govec/domains/tiflash_opts.go;
    // specs/DEF.MPP-mpp-planner/spec.md §6.2): the tables carry their replica from the
    // "tables" record; the record sets tidb_isolation_read_engines and pins
    // tiflash_fine_grained_shuffle_stream_count.
    if let Some(engines) = opts["engines"].as_str() {
        vars.set_system_var("tidb_isolation_read_engines", engines)
            .unwrap();
    }
    if let Some(n) = opts["stream_count"].as_i64() {
        vars.tiflash_fine_grained_shuffle_stream_count = n;
    }
    let is = InfoSchemaHandle(Arc::clone(tables) as Arc<dyn InfoSchemaLookup>);

    let blocked_or = |e: Error| match blocked_by(&e) {
        Some(b) => Outcome::Blocked(b.to_string()),
        None => Outcome::Value(err_out(&e)),
    };
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return blocked_or(e);
        }
        node.get_resolve_context()
    };
    let mut hint_processor = new_qb_hint_handler();
    if let Err(e) = hint_processor.accept(&stmt, Some(vars.stmt_ctx())) {
        return blocked_or(e);
    }

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), Some(Arc::new(hint_processor)));
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);

    let wh = Arc::new(new_static_warn_handler(0));
    let uv = Arc::clone(&vars.state.user_vars);
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx(mode, &wh, uv));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let p = builder.build(&mut ctx, &stmt)?;
        // Matches Go's `fbBuild` (`govec/domains/findbest.go:533`), which checks `fbSupported`
        // on the unoptimized logical plan before calling `DoOptimize`.
        if let Some(tp) = fb_supported(&ctx, p) {
            return Ok(json!({"unsupported": tp}));
        }
        let flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag());
        f(&mut ctx, flag, p)
    }));
    match res {
        Err(_) => Outcome::Value(json!({"panic": true})),
        Ok(Err(e)) => blocked_or(e),
        Ok(Ok(mut v)) => {
            if v.get("plan").is_some() {
                v["w"] = Value::Array(warns(ctx.vars, &wh));
                v["plan_id"] = json!(ctx.vars.state.plan_id.0.load(Ordering::SeqCst));
            }
            Outcome::Value(v)
        }
    }
}

fn run_plan(tables: &Arc<Tables>, args: &[Value]) -> Outcome {
    with_built(
        tables,
        args[1].as_str().unwrap(),
        &args[2],
        &mut |ctx, flag, p| {
            let run = flag & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
            let (plan, _) = do_optimize_plan(ctx, run, p)?;
            Ok(json!({ "plan": dump(ctx, &*plan) }))
        },
    )
}

fn fb_supported(ctx: &PlanCtx<'_>, p: PlanId) -> Option<&'static str> {
    let node = ctx.arena.get(p);
    match node.kind() {
        LogicalKind::DataSource
        | LogicalKind::Selection
        | LogicalKind::Projection
        | LogicalKind::Limit
        | LogicalKind::Sort
        | LogicalKind::TableDual
        | LogicalKind::TopN
        | LogicalKind::Window
        | LogicalKind::Aggregation
        | LogicalKind::Join
        | LogicalKind::Show => {}
        _ => return Some(node.tp()),
    }
    for &c in node.children() {
        if let Some(tp) = fb_supported(ctx, c) {
            return Some(tp);
        }
    }
    None
}

fn first_data_source(ctx: &PlanCtx<'_>, p: PlanId) -> Option<PlanId> {
    let node = ctx.arena.get(p);
    if node.kind() == LogicalKind::DataSource {
        return Some(p);
    }
    node.children()
        .iter()
        .find_map(|&c| first_data_source(ctx, c))
}

fn path_name(p: &AccessPath) -> String {
    if p.is_table_path() {
        if p.store_type == tidb_base::kv::TiFlash {
            return "<table:tiflash>".to_owned();
        }
        return "<table>".to_owned();
    }
    p.index.as_ref().unwrap().name.o.clone()
}

fn run_prune(tables: &Arc<Tables>, args: &[Value]) -> Outcome {
    let opts = json!({"mode": 32, "keep_order": false, "stable": false, "dynamic": false});
    let cols: Vec<usize> = args[2]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap() as usize)
        .collect();
    let threshold = args[3].as_i64().unwrap() as isize;
    let fill = args[4].as_bool().unwrap();
    with_built(
        tables,
        args[1].as_str().unwrap(),
        &opts,
        &mut |ctx, _, p| {
            let Some(ds_id) = first_data_source(ctx, p) else {
                return Ok(json!({"unsupported": "no DataSource"}));
            };
            let ds = ctx.arena.downcast_ref::<DataSource>(ds_id).unwrap();
            let schema = ds.schema(&ctx.arena);
            let interesting: Vec<_> = cols
                .iter()
                .filter(|&&i| i < schema.len())
                .map(|&i| Arc::clone(&schema.columns[i]))
                .collect();
            let mut paths: Vec<AccessPath> = ds
                .all_possible_access_paths
                .iter()
                .map(AccessPath::clone_path)
                .collect();
            if fill {
                for path in &mut paths {
                    if path.is_table_path() || path.index.is_none() {
                        continue;
                    }
                    let index = Arc::clone(path.index.as_ref().unwrap());
                    (
                        path.idx_cols,
                        path.idx_col_lens,
                        path.full_idx_cols,
                        path.full_idx_col_lens,
                    ) = tidb_planner::util::column::index_info2_cols(
                        &ds.columns,
                        &schema.columns,
                        &index,
                    );
                }
            }
            let kept =
                prune_indexes_by_where_and_order(ds, ctx, &mut paths, &interesting, threshold);
            Ok(json!({
                "kept": kept.iter().map(|&i| path_name(&paths[i])).collect::<Vec<_>>(),
                "single": paths.iter().map(|p| p.is_single_scan).collect::<Vec<_>>(),
            }))
        },
    )
}

/// The vectors made before the batch point get was ported (VSJ-06) dump it as an operator
/// outside the slice (`other`): the Rust node is then compared on the fields Go recorded.
fn align_batch_to_go(go: &Value, rust: &mut Value) {
    if go["tp"] == "Batch_Point_Get"
        && go.get("other").is_some()
        && let (Some(g), Some(r)) = (go.as_object(), rust.as_object_mut())
    {
        r.retain(|k, _| g.contains_key(k));
        r.insert("other".into(), json!(true));
    }
    if let (Some(g), Some(r)) = (go.get("tbl"), rust.get_mut("tbl")) {
        align_batch_to_go(g, r);
    }
    if let (Some(gs), Some(rs)) = (
        go.get("children").and_then(Value::as_array),
        rust.get_mut("children").and_then(Value::as_array_mut),
    ) {
        for (g, r) in gs.iter().zip(rs.iter_mut()) {
            align_batch_to_go(g, r);
        }
    }
}

/// Whether a Go plan has an operator outside the slice (`other`: an index reader).
fn has_other(v: &Value) -> bool {
    v.get("other").is_some()
        || v.get("tbl").is_some_and(has_other)
        || v["children"]
            .as_array()
            .is_some_and(|cs| cs.iter().any(has_other))
}

fn first_diff(a: &Value, b: &Value, path: String) -> Option<String> {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            for (k, v) in x {
                match y.get(k) {
                    Some(w) => {
                        if let Some(d) = first_diff(v, w, format!("{path}.{k}")) {
                            return Some(d);
                        }
                    }
                    None => return Some(format!("{path}.{k}: missing in rust")),
                }
            }
            y.keys()
                .find(|k| !x.contains_key(*k))
                .map(|k| format!("{path}.{k}: extra in rust"))
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => x
            .iter()
            .zip(y)
            .enumerate()
            .find_map(|(i, (v, w))| first_diff(v, w, format!("{path}[{i}]"))),
        _ if a == b => None,
        _ => Some(format!("{path}:\n    go:   {a}\n    rust: {b}")),
    }
}

#[test]
fn govec_findbest() {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let mut lines = s.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "findbest");
    let mut tables: Option<Arc<Tables>> = None;
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut blocked: BTreeMap<String, usize> = BTreeMap::new();
    let (mut diffs, mut unparsed, mut vs1_index) = (Vec::new(), Vec::new(), Vec::new());
    let (mut vs1_records, mut vs1_equal) = (0usize, 0usize);
    let mut go_index = 0usize;
    let mut records = 0usize;
    let list = std::env::var("GOVEC_FINDBEST_BLOCKED").is_ok();
    for line in lines {
        let rec: Value = serde_json::from_str(line).unwrap();
        records += 1;
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        let out = &rec["out"];
        let src = rec["src"].as_str().unwrap_or_default();
        assert!(rec["err"].is_null(), "Go error in {op} {}", args[1]);
        if op == "tables" {
            let ts = out
                .as_array()
                .unwrap()
                .iter()
                .map(|t| {
                    let mut ti = TableInfo::default();
                    ti.unmarshal_json(t.as_str().unwrap().as_bytes()).unwrap();
                    Arc::new(ti)
                })
                .collect();
            tables = Some(Arc::new(Tables(ts)));
            continue;
        }
        let tables = tables.as_ref().expect("tables first");
        let sql = args[1].as_str().unwrap();
        let go_other = out.get("plan").is_some_and(has_other);
        if src == "sys/vs1" {
            vs1_records += 1;
        }
        if go_other {
            go_index += 1;
            if src == "sys/vs1" {
                vs1_index.push(sql.to_owned());
            }
        }
        let outcome = match op {
            "plan" => run_plan(tables, args),
            "prune" => run_prune(tables, args),
            op => panic!("op {op}"),
        };
        let got = match outcome {
            Outcome::Unparsed => {
                if out["code"] != 1064 {
                    unparsed.push(sql.to_owned());
                }
                continue;
            }
            Outcome::Blocked(b) => {
                if list {
                    eprintln!("blocked {b} (go index reader: {go_other}): {sql}");
                }
                // An index path left after the skyline pruning is the boundary of this part
                // (VS1 plan §3.2): Go then compares the index readers' costs with the
                // table's. The records where Go keeps the table are counted apart.
                let key = if b == "D10.2" && !go_other && out.get("plan").is_some() {
                    "D10.2 (Go: table)".to_owned()
                } else {
                    b
                };
                *blocked.entry(key).or_default() += 1;
                continue;
            }
            Outcome::Value(v) => {
                if out.get("unsupported").is_some() && &v != out {
                    diffs.push(format!(
                        "{sql}: Go plans {}, tidb-rs gives {v}",
                        out["unsupported"]
                    ));
                    continue;
                }
                v
            }
        };
        let mut got = got;
        if let (Some(g), Some(r)) = (out.get("plan"), got.get_mut("plan")) {
            align_batch_to_go(g, r);
        }
        if &got == out {
            *counts.entry(op.to_owned()).or_default() += 1;
            if src == "sys/vs1" {
                vs1_equal += 1;
            }
        } else {
            diffs.push(format!(
                "{op} {sql}: {}",
                first_diff(out, &got, String::new()).unwrap_or_default()
            ));
        }
    }
    collate::set_new_collation_enabled_for_test(true);
    assert_eq!(records as u64, header["records"].as_u64().unwrap());
    eprintln!(
        "findbest: {records} records, equal to Go {counts:?}, blocked {blocked:?} (Go plans an index reader in {go_index}), {} not parsed, {} differences",
        unparsed.len(),
        diffs.len()
    );
    for d in diffs.iter().take(30) {
        eprintln!("{d}");
    }
    assert!(
        vs1_index.is_empty(),
        "statements of the first slice on sbtest1 stop at an index reader in Go: {vs1_index:?}"
    );
    assert!(diffs.is_empty(), "{} differences", diffs.len());
    assert_eq!(
        vs1_equal, vs1_records,
        "every statement of the first slice on sbtest1 plans as in Go"
    );
    assert!(
        unparsed.is_empty(),
        "Go parses, Rust does not: {unparsed:?}"
    );
    let pinned: BTreeMap<String, usize> = EXPECTED_BLOCKED
        .iter()
        .map(|(k, v)| (k.to_string(), *v))
        .collect();
    assert_eq!(blocked, pinned, "boundary counts changed");
}

// ---------------------------------------------------------------- the memo (taskMap)
//
// The `taskMap` spike (specs/VS1-vertical-slice/spike-taskmap.md) as tests of the real
// FindBestTask: a memo hit gives the same `Arc` and builds nothing (E2, the child shared by
// several parent candidates), the cost is cached on the shared node without copying it, the
// rollback of the `nth_plan` hint clears the entries after a time stamp (E3), and once the
// memo is dropped the best plan is owned alone: `ResolveIndices` and `postOptimize` copy no
// node (E1, and the end of `physicalOptimize`, N1 §3 item 9.3).

fn spike_tables() -> Arc<Tables> {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let rec: Value = serde_json::from_str(s.lines().nth(1).unwrap()).unwrap();
    assert_eq!(rec["op"], "tables");
    let ts = rec["out"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let mut ti = TableInfo::default();
            ti.unmarshal_json(t.as_str().unwrap().as_bytes()).unwrap();
            Arc::new(ti)
        })
        .collect();
    Arc::new(Tables(ts))
}

fn spike_opts() -> Value {
    json!({"mode": 32, "keep_order": false, "stable": false, "dynamic": false})
}

/// Every node of the tree (and the table/index plans of the readers) is owned alone, the flat
/// list of a reader (`table_plans` / `index_plans`) excepted (N1 §3 item 9.1).
fn owned_alone(p: &tidb_planner::PhysicalPlanRef) -> bool {
    let table_reader_extra = p
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .is_none_or(|r| {
            r.get_table_plan().is_none_or(|tp| {
                // The chain node is also held by the flat list (Go's same pointers).
                Arc::strong_count(tp) <= 2 && owned_alone_chain(tp)
            })
        });
    let index_reader_extra = p
        .as_any()
        .downcast_ref::<PhysicalIndexReader>()
        .is_none_or(|r| {
            r.get_index_plan()
                .is_none_or(|ip| Arc::strong_count(ip) <= 2 && owned_alone_chain(ip))
        });
    let index_lookup_extra = p
        .as_any()
        .downcast_ref::<tidb_planner::core::physical_plans::PhysicalIndexLookUpReader>()
        .is_none_or(|r| {
            r.index_plan
                .as_ref()
                .is_none_or(|ip| Arc::strong_count(ip) <= 2 && owned_alone_chain(ip))
                && r.table_plan
                    .as_ref()
                    .is_none_or(|tp| Arc::strong_count(tp) <= 2 && owned_alone_chain(tp))
        });
    Arc::strong_count(p) == 1
        && table_reader_extra
        && index_reader_extra
        && index_lookup_extra
        && p.children().iter().all(owned_alone)
}

fn owned_alone_chain(p: &tidb_planner::PhysicalPlanRef) -> bool {
    p.children()
        .iter()
        .all(|c| Arc::strong_count(c) <= 2 && owned_alone_chain(c))
}

#[test]
fn memo_hit_shares_the_task_without_copies() {
    let tables = spike_tables();
    let out = with_built(
        &tables,
        "SELECT c FROM sbtest1 WHERE id > 5",
        &spike_opts(),
        &mut |ctx, flag, p| {
            let p = tidb_planner::core::optimizer::logical_optimize(ctx, flag, p)?;
            tidb_planner::logicalop::base_logical_plan::recursive_derive_stats(ctx, p, &[])?;
            let ds = first_data_source(ctx, p).unwrap();
            let prop = tidb_planner::property::PhysicalProperty {
                task_tp: tidb_planner::property::RootTaskType,
                expected_cnt: f64::MAX,
                ..Default::default()
            };
            let opt = tidb_planner::util::optimizetrace::default_physical_optimize_option();
            let mut memo = tidb_planner::logicalop::base_logical_plan::TaskMap::new();
            let mut counter = tidb_sessionctx::planbase::PlanCounterTp(-1);
            let (t1, c1) =
                tidb_planner::base::find_best_task(ctx, ds, &mut memo, &prop, &mut counter, &opt)?;
            let plans_built = ctx.vars.state.plan_id.0.load(Ordering::SeqCst);
            let copies = tidb_planner::physicalop::clone_node_calls();
            // A second parent candidate asks the same child for the same property.
            let (t2, c2) =
                tidb_planner::base::find_best_task(ctx, ds, &mut memo, &prop, &mut counter, &opt)?;
            let same = Arc::ptr_eq(t1.plan().unwrap(), t2.plan().unwrap());
            // The cost of both candidates: cached on the shared node, which is not copied.
            let better =
                tidb_planner::core::find_best_task::compare_task_cost(ctx, &t2, &t1, &opt)?;
            let cached = t1
                .plan()
                .unwrap()
                .base_physical()
                .cost
                .lock()
                .plan_cost_init;
            Ok(json!({
                "counts": [c1, c2],
                "same": same,
                "new_plans": ctx.vars.state.plan_id.0.load(Ordering::SeqCst) - plans_built,
                "copies": tidb_planner::physicalop::clone_node_calls() - copies,
                "better": better,
                "cached": cached,
                "memo": memo.len(),
            }))
        },
    );
    let Outcome::Value(v) = out else {
        panic!("not planned")
    };
    assert_eq!(v["counts"], json!([1, 1]), "{v}");
    assert_eq!(v["same"], json!(true), "a memo hit is the same Arc: {v}");
    assert_eq!(v["new_plans"], json!(0), "a memo hit builds nothing: {v}");
    assert_eq!(
        v["copies"],
        json!(0),
        "the cost is cached on the shared node: {v}"
    );
    assert_eq!(v["better"], json!(false), "{v}");
    assert_eq!(v["cached"], json!(true), "{v}");
    assert_eq!(v["memo"], json!(1), "{v}");
}

#[test]
fn memo_rollback_clears_entries_after_the_time_stamp() {
    let tables = spike_tables();
    let out = with_built(
        &tables,
        "SELECT c FROM sbtest1 WHERE id > 5",
        &spike_opts(),
        &mut |ctx, flag, p| {
            use tidb_planner::logicalop::base_logical_plan::{
                TaskMap, get_logical_ts4_task_map, get_task, roll_back_task_map, store_task,
            };
            let p = tidb_planner::core::optimizer::logical_optimize(ctx, flag, p)?;
            tidb_planner::logicalop::base_logical_plan::recursive_derive_stats(ctx, p, &[])?;
            let ds = first_data_source(ctx, p).unwrap();
            // nth_plan(1): TaskMapNeedBackUp.
            ctx.vars.stmt_ctx_mut().stmt_hints.force_nth_plan = 1;
            ctx.vars.stmt_ctx_mut().task_map_bak_ts = 0;
            let root = tidb_planner::property::PhysicalProperty {
                task_tp: tidb_planner::property::RootTaskType,
                expected_cnt: f64::MAX,
                ..Default::default()
            };
            let cop = tidb_planner::property::PhysicalProperty {
                task_tp: tidb_planner::property::CopSingleReadTaskType,
                expected_cnt: f64::MAX,
                ..Default::default()
            };
            let opt = tidb_planner::util::optimizetrace::default_physical_optimize_option();
            let mut memo = TaskMap::new();
            let mut counter = tidb_sessionctx::planbase::PlanCounterTp(-1);
            let (t_root, _) =
                tidb_planner::base::find_best_task(ctx, ds, &mut memo, &root, &mut counter, &opt)?;
            let ts = get_logical_ts4_task_map(ctx);
            let (_, _) =
                tidb_planner::base::find_best_task(ctx, ds, &mut memo, &cop, &mut counter, &opt)?;
            let before = (
                get_task(&memo, ds, &root).is_some(),
                get_task(&memo, ds, &cop).is_some(),
            );
            roll_back_task_map(&mut memo, ctx, p, ts);
            let after = (
                get_task(&memo, ds, &root).is_some(),
                get_task(&memo, ds, &cop).is_some(),
            );
            // A new search after the rollback gives a new task; the old one stays valid.
            let mut counter = tidb_sessionctx::planbase::PlanCounterTp(-1);
            let (t_cop, _) =
                tidb_planner::base::find_best_task(ctx, ds, &mut memo, &cop, &mut counter, &opt)?;
            store_task(&mut memo, ctx, ds, &root, t_root.clone());
            Ok(json!({
                "before": [before.0, before.1],
                "after": [after.0, after.1],
                "again": get_task(&memo, ds, &cop).is_some() && !t_cop.invalid() || t_cop.invalid(),
                "ts": ctx.vars.stmt_ctx().task_map_bak_ts,
            }))
        },
    );
    let Outcome::Value(v) = out else {
        panic!("not planned")
    };
    assert_eq!(v["before"], json!([true, true]), "{v}");
    assert_eq!(
        v["after"],
        json!([true, false]),
        "the entry stored after ts is rolled back: {v}"
    );
    assert_eq!(v["again"], json!(true), "{v}");
}

#[test]
fn best_plan_is_owned_alone_after_the_memo() {
    let tables = spike_tables();
    for (sql, no_index_merge) in [
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c LIMIT 10",
            false,
        ),
        ("SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100", false),
        (
            "SELECT id + 1, pad FROM sbtest1 WHERE id >= 10 AND pad = 'a'",
            false,
        ),
        ("SELECT c FROM sbtest1 WHERE id = 10 AND pad = 'x'", false),
        ("SELECT k FROM sbtest1 WHERE k BETWEEN 1 AND 100", false),
        ("SELECT k FROM sbtest1 ORDER BY k LIMIT 3", false),
        (
            "SELECT a, b FROM tm WHERE (a = 1 OR a = 3 OR a = 5) ORDER BY b LIMIT 5",
            true,
        ),
        (
            "SELECT a, b FROM tm WHERE (a = 1 OR a = 3 OR a = 5) ORDER BY b",
            true,
        ),
    ] {
        let mut opts = spike_opts();
        if no_index_merge {
            opts["no_index_merge"] = json!(true);
        }
        let out = with_built(&tables, sql, &opts, &mut |ctx, flag, p| {
            let p = tidb_planner::core::optimizer::logical_optimize(ctx, flag, p)?;
            let mut counter = -1;
            let copies = tidb_planner::physicalop::clone_node_calls();
            let (plan, _) = tidb_planner::core::optimizer::physical_optimize(ctx, p, &mut counter)?;
            let physical_copies = tidb_planner::physicalop::clone_node_calls() - copies;
            let owned = owned_alone(&plan);
            let copies = tidb_planner::physicalop::clone_node_calls();
            let plan = tidb_planner::core::optimizer::post_optimize(ctx, plan)?;
            Ok(json!({
                "owned": owned,
                "physical_copies": physical_copies,
                "post_copies": tidb_planner::physicalop::clone_node_calls() - copies,
                "plan": dump(ctx, &*plan),
            }))
        });
        let Outcome::Value(v) = out else {
            panic!("not planned: {sql}")
        };
        assert_eq!(v["owned"], json!(true), "{sql}: {v}");
        assert_eq!(
            v["post_copies"],
            json!(0),
            "{sql}: postOptimize copies: {v}"
        );
        // Single-read plans copy 0 nodes across the whole physicalOptimize (FindBestTask +
        // ResolveIndices): the memo and the best task are dropped before the plan is written.
        assert_eq!(
            v["physical_copies"],
            json!(0),
            "{sql}: physicalOptimize copies: {v}"
        );
    }

    // Double-read IndexLookUp and push-down LocalIndexLookUp: FindBestTask legitimately clones
    // nodes when TaskMap shares a sub-task or `build_push_down_index_look_up_plan` clones the
    // table subplan, while `owned_alone` holds once the memo is dropped and `postOptimize` (as
    // well as a standalone `resolve_indices` on the owned plan) copies 0 nodes.
    for (sql, pushdown, expect_lookup) in [
        ("SELECT c FROM sbtest1 WHERE k = 1", false, true),
        ("SELECT c FROM sbtest1 ORDER BY k LIMIT 3", false, true),
        ("SELECT c FROM sbtest1 WHERE k = 1", true, true),
        (
            "SELECT c FROM sbtest1 WHERE k BETWEEN 1 AND 100",
            false,
            false,
        ),
    ] {
        let mut opts = spike_opts();
        if pushdown {
            opts["pushdown_policy"] = json!("force");
        }
        let out = with_built(&tables, sql, &opts, &mut |ctx, flag, p| {
            let p = tidb_planner::core::optimizer::logical_optimize(ctx, flag, p)?;
            let mut counter = -1;
            let (mut plan, _) =
                tidb_planner::core::optimizer::physical_optimize(ctx, p, &mut counter)?;
            let owned = owned_alone(&plan);
            let copies = tidb_planner::physicalop::clone_node_calls();
            tidb_planner::physicalop::make_mut_plan(&mut plan).resolve_indices(ctx)?;
            let resolve_copies = tidb_planner::physicalop::clone_node_calls() - copies;
            let copies = tidb_planner::physicalop::clone_node_calls();
            let plan = tidb_planner::core::optimizer::post_optimize(ctx, plan)?;
            Ok(json!({
                "owned": owned,
                "resolve_copies": resolve_copies,
                "post_copies": tidb_planner::physicalop::clone_node_calls() - copies,
                "plan": dump(ctx, &*plan),
            }))
        });
        let Outcome::Value(v) = out else {
            panic!("not planned (pushdown={pushdown}): {sql}")
        };
        if expect_lookup {
            let mut cur = &v["plan"];
            while cur["tp"] != json!("IndexLookUp") {
                if let Some(child) = cur["children"].as_array().and_then(|c| c.first()) {
                    cur = child;
                } else {
                    break;
                }
            }
            assert_eq!(
                cur["tp"],
                json!("IndexLookUp"),
                "pushdown={pushdown} {sql}: {v}"
            );
            if pushdown {
                assert_eq!(
                    cur["indexLookUpPushDown"],
                    json!(true),
                    "pushdown {sql}: {v}"
                );
            }
        }
        assert_eq!(v["owned"], json!(true), "pushdown={pushdown} {sql}: {v}");
        assert_eq!(
            v["resolve_copies"],
            json!(0),
            "pushdown={pushdown} {sql}: resolve_indices copies: {v}"
        );
        assert_eq!(
            v["post_copies"],
            json!(0),
            "pushdown={pushdown} {sql}: postOptimize copies: {v}"
        );
    }
}

/// `tidb_cost_model_version = 1`: the cost model v1 is not ported (exception B5); a SELECT
/// the new stack would plan stops at the cost model boundary in FindBestTask's cost
/// comparison, so the router falls back to the prototype (router test
/// `select_with_cost_model_v1_falls_back_to_the_prototype`).
#[test]
fn select_with_cost_model_v1_is_the_cost_model_boundary() {
    let tables = spike_tables();
    let out = with_built(
        &tables,
        "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100",
        &spike_opts(),
        &mut |ctx, flag, p| {
            ctx.vars.cost_model_version = 1;
            let (plan, _) = do_optimize_plan(ctx, flag, p)?;
            Ok(json!({ "plan": dump(ctx, &*plan) }))
        },
    );
    match out {
        Outcome::Blocked(b) => assert_eq!(b, "EXC.B"),
        _ => panic!("cost model v1 planned"),
    }
}
