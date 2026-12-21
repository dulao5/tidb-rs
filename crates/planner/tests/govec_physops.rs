//! Replay of the govec domain `physops` (tracker `govec/domains/physops.go`): the pure
//! helpers of the physical operators and tasks, and `exhaustPhysicalPlans` of the logical
//! Limit, TopN, Sort, Selection and Projection over a DataSource or a TableDual, and of the
//! logical Join over two of them (`exhaust_join`, `specs/D10.3-physical-join/spec.md` §7),
//! compared with Go v8.5.8's results (`specs/D10.1-physical-plans/spec.md` §6).

use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use std::sync::atomic::Ordering;

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::gostd::strconv::format_float;
use tidb_base::kv;
use tidb_base::mysql::{TypeLonglong, TypeTiny, TypeVarchar};
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, new_agg_func_desc};
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::{
    Column, Constant, CorrSlot, CorrelatedColumn, Expr, ExprRef, Schema, new_schema,
};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, TableCacheStatusEnable, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_planner::base::exhaust_physical_plans;
use tidb_planner::core::exhaust_physical_plans::match_items;
use tidb_planner::core::physical_plans::{
    BasePhysicalJoin, NominalSort, PhysicalHashAgg, PhysicalHashJoin, PhysicalLimit,
    PhysicalMergeJoin, PhysicalProjection, PhysicalSelection, PhysicalSort, PhysicalStreamAgg,
    PhysicalTableReader, PhysicalTableScan, PhysicalTopN, ReadReqType, expand_virtual_column,
    new_physical_hash_agg,
};
use tidb_planner::core::task::{
    AggInfo, attach2_task, build_final_mode_aggregation, calc_paging_cost, check_agg_can_push_cop,
    compute_partial_cursor_offset, gen_first_row_agg_for_group_by, get_avg_row_size,
    remove_unnecessary_first_row,
};
use tidb_planner::core::task_base::{CopTask, RootTask, Task};
use tidb_planner::logicalop::{
    DataSource, JoinType, LogicalAggregation, LogicalJoin, LogicalLimit, LogicalProjection,
    LogicalSelection, LogicalSort, LogicalTableDual, LogicalTopN,
};
use tidb_planner::property::{
    MPPPartitionColumn, MPPPartitionType, PartialOrderInfo, PhysicalProperty, SortItem, StatsInfo,
    TaskType,
};
use tidb_planner::util::{AccessPath, ByItems};
use tidb_planner::{LogicalPlan, PhysicalPlan, PhysicalPlanRef, PlanCtx, PlanId};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::datum::new_string_datum;
use tidb_types::field_type::new_field_type;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/physops.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

struct Acc;

impl GlobalVarAccessor for Acc {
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

/// Go's `mock.Client`: every request type `kv.RequestTypeSupportedChecker` accepts.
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

/// Go's `strconv.FormatFloat(f, 'g', -1, 64)`.
fn f(x: f64) -> String {
    format_float(x, b'g', -1, 64)
}

fn col(uid: i64, id: i64) -> Arc<Column> {
    Arc::new(Column {
        unique_id: uid,
        id,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
}

fn col_expr(uid: i64) -> ExprRef {
    Arc::new(Expr::Column((*col(uid, uid)).clone()))
}

fn one() -> ExprRef {
    Arc::new(Expr::Constant(tidb_expression::constant::new_one()))
}

fn sort_items(v: &Value) -> Vec<SortItem> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|it| {
                    let uid = it[0].as_i64().unwrap();
                    SortItem {
                        col: col(uid, uid),
                        desc: it[1].as_bool().unwrap(),
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

fn by_items(v: &Value) -> Vec<ByItems> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|it| ByItems {
                    expr: if it[0] == "k" {
                        one()
                    } else {
                        col_expr(it[1].as_i64().unwrap())
                    },
                    desc: it[2].as_bool().unwrap(),
                })
                .collect()
        })
        .unwrap_or_default()
}

fn stats(rows: f64) -> Option<Arc<StatsInfo>> {
    Some(Arc::new(StatsInfo {
        row_count: rows,
        ..Default::default()
    }))
}

fn expand(args: &[Value]) -> Value {
    let deps: std::collections::HashMap<i64, i64> = args[3]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (v[0].as_i64().unwrap(), v[1].as_i64().unwrap()))
        .collect();
    fn mk(deps: &std::collections::HashMap<i64, i64>, id: i64, uid: i64) -> Arc<Column> {
        let mut c = (*col(uid, id)).clone();
        if let Some(&d) = deps.get(&id) {
            c.virtual_expr = Some(Arc::new(Expr::Column((*mk(deps, d, 1000 + d)).clone())));
        }
        Arc::new(c)
    }
    let mut schema = new_schema(
        args[0]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| mk(&deps, s[0].as_i64().unwrap(), s[1].as_i64().unwrap()))
            .collect(),
    );
    let info = |v: &Value| -> Vec<Arc<ColumnInfo>> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|id| {
                Arc::new(ColumnInfo {
                    id: id.as_i64().unwrap(),
                    ..Default::default()
                })
            })
            .collect()
    };
    let cols = expand_virtual_column(&info(&args[1]), &mut schema, &info(&args[2]));
    json!({
        "cols": cols.iter().map(|c| c.id).collect::<Vec<_>>(),
        "schema": schema.columns.iter().map(|c| vec![c.id, c.unique_id]).collect::<Vec<_>>(),
    })
}

fn new_ctx(vars: &mut SessionVars) -> PlanCtx<'_> {
    let mut ctx = PlanCtx::new(vars, es::new_expr_context(Vec::new()));
    ctx.client = Some(Arc::new(MockClient));
    ctx
}

fn paging(args: &[Value]) -> Value {
    let index_rows: f64 = args[0].as_str().unwrap().parse().unwrap();
    let mut vars = SessionVars::new(Box::new(Acc));
    if let Some(v) = args[3].as_str().filter(|v| !v.is_empty()) {
        vars.seek_factor = v.parse().unwrap();
    }
    if let Some(v) = args[4].as_str().filter(|v| !v.is_empty()) {
        vars.cpu_factor = v.parse().unwrap();
    }
    let ctx = new_ctx(&mut vars);
    let mut children: Vec<PhysicalPlanRef> = Vec::new();
    for r in args[1].as_array().unwrap() {
        let mut ts = PhysicalTableScan::default().init(&ctx, 0);
        ts.set_stats(stats(r.as_str().unwrap().parse().unwrap()));
        children.push(Arc::new(ts));
    }
    let mut sel = PhysicalSelection::default().init(&ctx, stats(index_rows), 0, Vec::new());
    sel.set_children(children);
    json!(f(calc_paging_cost(&ctx, &sel, args[2].as_u64().unwrap())))
}

fn avg_row_size(args: &[Value]) -> Value {
    let cols: Vec<Arc<Column>> = args[0]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, ft)| {
            let mut tp: FieldType = new_field_type(ft[0].as_u64().unwrap() as u8);
            tp.set_flag(ft[1].as_u64().unwrap() as _);
            tp.set_flen(ft[2].as_i64().unwrap() as isize);
            tp.set_decimal(ft[3].as_i64().unwrap() as isize);
            Arc::new(Column {
                unique_id: i as i64 + 1,
                ret_type: Arc::new(tp),
                ..Column::default()
            })
        })
        .collect();
    json!(f(get_avg_row_size(
        &StatsInfo {
            row_count: 1.0,
            ..Default::default()
        },
        &cols
    )))
}

fn data_source(ctx: &mut PlanCtx<'_>, child: &str) -> PlanId {
    let mut tbl = TableInfo {
        id: 100,
        ..Default::default()
    };
    if child == "ds_cached" {
        tbl.table_cache_status_type = TableCacheStatusEnable;
    }
    let mut ds = DataSource::init(
        ctx,
        Arc::new(tbl),
        CIStr::default(),
        Vec::new(),
        new_schema(vec![col(1, 1), col(2, 2), col(3, 3)]),
        0,
    );
    ds.possible_access_paths = vec![AccessPath {
        store_type: kv::TiKV,
        ..Default::default()
    }];
    if child == "ds_flash" {
        ds.possible_access_paths.push(AccessPath {
            store_type: kv::TiFlash,
            ..Default::default()
        });
    }
    ds.base.plan.set_stats(stats(1000.0));
    ctx.arena.alloc(Box::new(ds))
}

fn items_out(items: &[SortItem]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|s| json!([s.col.unique_id, s.desc]))
            .collect(),
    )
}

fn uid_of(e: &ExprRef) -> Value {
    match &**e {
        Expr::Column(c) => json!(c.unique_id),
        _ => Value::Null,
    }
}

fn by_out(by: &[ByItems]) -> Value {
    Value::Array(
        by.iter()
            .map(|b| json!([uid_of(&b.expr), b.desc]))
            .collect(),
    )
}

fn schema_out(s: &Schema) -> Value {
    Value::Array(s.columns.iter().map(|c| json!(c.unique_id)).collect())
}

fn prop_out(p: Option<&Arc<PhysicalProperty>>) -> Value {
    let Some(p) = p else {
        return Value::Null;
    };
    let mut o = json!({
        "tp": p.task_tp.0, "exp": f(p.expected_cnt), "sort": items_out(&p.sort_items),
        "reject": p.reject_sort, "cte": p.cte_producer_status.0,
        "advisory": items_out(&p.advisory_sort_items),
        "part": p.partial_order_info.as_ref().map(|i| items_out(&i.sort_items)),
        "vec": p.vector_prop.vector_helper.is_some(),
    });
    if p.mpp_partition_tp.0 != 0 || !p.mpp_partition_cols.is_empty() {
        o["mpp_tp"] = json!(p.mpp_partition_tp.0);
        o["mpp_cols"] = Value::Array(
            p.mpp_partition_cols
                .iter()
                .map(|c| json!(c.col.unique_id))
                .collect(),
        );
    }
    o
}

fn candidate(p: &PhysicalPlanRef) -> Value {
    let mut o = json!({
        "tp": p.tp(), "nominal": false, "rows": f(p.stats_info().unwrap().row_count),
        "child": prop_out(p.get_child_req_props(0)),
    });
    let a = p.as_any();
    if let Some(x) = a.downcast_ref::<PhysicalLimit>() {
        o["offset"] = json!(x.offset);
        o["count"] = json!(x.count);
        o["part_by"] = json!(x.get_partition_by().len());
        o["schema"] = schema_out(x.schema());
    } else if let Some(x) = a.downcast_ref::<PhysicalTopN>() {
        o["offset"] = json!(x.offset);
        o["count"] = json!(x.count);
        o["by"] = by_out(&x.by_items);
    } else if let Some(x) = a.downcast_ref::<PhysicalSort>() {
        o["by"] = by_out(&x.by_items);
    } else if let Some(x) = a.downcast_ref::<NominalSort>() {
        o["nominal"] = json!(true);
        o["only"] = json!(x.only_column);
        o["by"] = by_out(&x.by_items);
    } else if let Some(x) = a.downcast_ref::<PhysicalSelection>() {
        o["conds"] = Value::Array(x.conditions.iter().map(uid_of).collect());
    } else if let Some(x) = a.downcast_ref::<PhysicalProjection>() {
        o["exprs"] = Value::Array(x.exprs.iter().map(uid_of).collect());
        o["schema"] = schema_out(x.schema());
    } else if let Some(x) = a.downcast_ref::<PhysicalHashAgg>() {
        o["is_final"] = json!(x.is_final_agg());
        o["mpp_mode"] = json!(x.mpp_run_mode as usize);
        o["n_funcs"] = json!(x.agg_funcs.len());
        o["gby"] = Value::Array(x.group_by_items.iter().map(uid_of).collect());
        o["schema"] = schema_out(x.schema());
    } else if let Some(x) = a.downcast_ref::<PhysicalStreamAgg>() {
        o["is_final"] = json!(x.is_final_agg());
        o["n_funcs"] = json!(x.agg_funcs.len());
        o["gby"] = Value::Array(x.group_by_items.iter().map(uid_of).collect());
        o["schema"] = schema_out(x.schema());
    }
    o
}

fn agg_mode(n: i64) -> AggFunctionMode {
    match n {
        0 => AggFunctionMode::CompleteMode,
        1 => AggFunctionMode::FinalMode,
        2 => AggFunctionMode::Partial1Mode,
        3 => AggFunctionMode::Partial2Mode,
        4 => AggFunctionMode::DedupMode,
        _ => panic!("unknown agg mode {n}"),
    }
}

fn build_agg_funcs(ctx: &PlanCtx<'_>, specs: &Value) -> (Vec<AggFuncDesc>, Vec<Arc<Column>>) {
    let mut agg_funcs = Vec::new();
    let mut schema_cols = Vec::new();
    for (i, sp) in specs.as_array().into_iter().flatten().enumerate() {
        let name = sp[0].as_str().unwrap();
        let uid = sp[1].as_i64().unwrap();
        let has_dist = sp[2].as_bool().unwrap();
        let mode = agg_mode(sp[3].as_i64().unwrap());
        let has_order = sp.get(4).and_then(Value::as_bool).unwrap_or(false);
        let arg_expr: ExprRef = if uid == 0 {
            one()
        } else if uid < 0 {
            Arc::new(Expr::CorrelatedColumn(CorrelatedColumn {
                column: (*col(50, 50)).clone(),
                slot: CorrSlot(0),
            }))
        } else {
            col_expr(uid)
        };
        let mut args = vec![Arc::clone(&arg_expr)];
        if name == "group_concat" {
            args.push(Arc::new(Expr::Constant(Constant::new(
                new_string_datum(b",".to_vec()),
                new_field_type(TypeVarchar),
            ))));
        }
        let mut desc = new_agg_func_desc(&*ctx.expr_ctx, name, args, has_dist).unwrap();
        desc.mode = mode;
        if has_order {
            desc.order_by_items = vec![ByItems {
                expr: col_expr(1),
                desc: false,
            }];
        }
        if name == "firstrow"
            && let Expr::Column(c) = &*arg_expr
        {
            schema_cols.push(Arc::new(c.clone()));
            agg_funcs.push(desc);
            continue;
        }
        schema_cols.push(Arc::new(Column {
            unique_id: 100 + i as i64,
            ret_type: Arc::clone(&desc.ret_tp),
            ..Column::default()
        }));
        agg_funcs.push(desc);
    }
    (agg_funcs, schema_cols)
}

fn build_gby(specs: &Value) -> Vec<ExprRef> {
    specs
        .as_array()
        .into_iter()
        .flatten()
        .map(|g| {
            let kind = g[0].as_str().unwrap();
            let uid = g[1].as_i64().unwrap();
            match kind {
                "k" => one(),
                "cor" => Arc::new(Expr::CorrelatedColumn(CorrelatedColumn {
                    column: (*col(51, 51)).clone(),
                    slot: CorrSlot(0),
                })),
                _ => col_expr(uid),
            }
        })
        .collect()
}

fn exhaust(c: &Value) -> Result<Value, Error> {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.allow_mpp_execution = c["mpp"].as_bool().unwrap();
    vars.limit_push_down_threshold = c["threshold"].as_i64().unwrap();
    if c["partial"].as_bool().unwrap() {
        vars.opt_partial_ordered_index_for_top_n = "COST".to_owned();
    }
    vars.allow_projection_push_down = c["proj_push"].as_bool().unwrap();
    if let Some(v) = c.get("allow_dist_push").and_then(Value::as_bool) {
        vars.allow_distinct_agg_push_down = v;
    }
    if let Some(v) = c.get("skew_dist_agg").and_then(Value::as_bool) {
        vars.enable_skew_distinct_agg = v;
    }
    let mut ctx = new_ctx(&mut vars);

    let child = match c["child"].as_str().unwrap() {
        "dual" => {
            let mut d = LogicalTableDual::init(&ctx, 0);
            d.sp.set_schema(Some(new_schema(vec![col(1, 1), col(2, 2), col(3, 3)])));
            d.base.plan.set_stats(stats(1.0));
            ctx.arena.alloc(Box::new(d))
        }
        "sel_ds" => {
            let ds = data_source(&mut ctx, "ds");
            let mut s = LogicalSelection::init(vec![col_expr(1)], &ctx, 0);
            s.set_children(vec![ds]);
            s.base.plan.set_stats(stats(500.0));
            ctx.arena.alloc(Box::new(s))
        }
        other => data_source(&mut ctx, other),
    };
    let offset = c["offset"].as_u64().unwrap();
    let count = c["count"].as_u64().unwrap();
    let prefer = c["prefer"].as_bool().unwrap();
    let mut lp: Box<dyn LogicalPlan> = match c["op"].as_str().unwrap() {
        "limit" => {
            let mut l = LogicalLimit::init(offset, count, &ctx, 0);
            l.prefer_limit_to_cop = prefer;
            Box::new(l)
        }
        "topn" => {
            let mut t = LogicalTopN::init(by_items(&c["by"]), offset, count, &ctx, 0);
            t.prefer_limit_to_cop = prefer;
            Box::new(t)
        }
        "sort" => Box::new(LogicalSort::init(by_items(&c["by"]), &ctx, 0)),
        "sel" => Box::new(LogicalSelection::init(
            by_items(&c["by"]).into_iter().map(|b| b.expr).collect(),
            &ctx,
            0,
        )),
        "proj" => {
            let mut exprs = Vec::new();
            let mut cols = Vec::new();
            for (i, e) in c["exprs"].as_array().unwrap().iter().enumerate() {
                exprs.push(if e[0] == "k" {
                    one()
                } else {
                    col_expr(e[1].as_i64().unwrap())
                });
                cols.push(col(100 + i as i64, 0));
            }
            let mut p = LogicalProjection::init(exprs, &ctx, 0);
            p.sp.set_schema(Some(new_schema(cols)));
            Box::new(p)
        }
        "agg" => {
            let (agg_funcs, schema_cols) = build_agg_funcs(&ctx, &c["agg_funcs"]);
            let gby = build_gby(&c["gby"]);
            let mut la = LogicalAggregation::init(agg_funcs, gby, &mut ctx, 0);
            la.prefer_agg_type = c
                .get("prefer_agg_type")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            la.prefer_agg_to_cop = prefer;
            la.no_cop_push_down = c
                .get("no_cop_push")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            la.sp.set_schema(Some(new_schema(schema_cols)));
            if let Some(pp) = c.get("poss_props").and_then(Value::as_array) {
                la.possible_properties = pp
                    .iter()
                    .map(|grp| {
                        grp.as_array()
                            .unwrap()
                            .iter()
                            .map(|u| {
                                let id = u.as_i64().unwrap();
                                col(id, id)
                            })
                            .collect()
                    })
                    .collect();
            }
            Box::new(la)
        }
        op => panic!("op {op}"),
    };
    lp.set_children(vec![child]);
    lp.base_mut()
        .plan
        .set_stats(stats(c["rows"].as_str().unwrap().parse().unwrap()));
    let id = ctx.arena.alloc(lp);
    let mut prop = PhysicalProperty {
        task_tp: TaskType(c["prop_tp"].as_i64().unwrap() as isize),
        sort_items: sort_items(&c["prop_sort"]),
        expected_cnt: c["prop_exp"].as_str().unwrap().parse().unwrap(),
        reject_sort: c["reject"].as_bool().unwrap(),
        can_add_enforcer: c
            .get("can_add_enforcer")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        ..Default::default()
    };
    if let Some(tp) = c.get("mpp_part_tp").and_then(Value::as_i64)
        && tp != 0
    {
        prop.mpp_partition_tp = MPPPartitionType(tp as isize);
    }
    if let Some(cols) = c.get("mpp_part_cols").and_then(Value::as_array) {
        prop.mpp_partition_cols = cols
            .iter()
            .map(|u| {
                let id = u.as_i64().unwrap();
                Arc::new(MPPPartitionColumn {
                    col: col(id, id),
                    collate_id: 0,
                })
            })
            .collect();
    }
    if !c["prop_part"].is_null() {
        prop.partial_order_info = Some(Arc::new(PartialOrderInfo {
            sort_items: sort_items(&c["prop_part"]),
        }));
    }
    let (plans, hint) = exhaust_physical_plans(&mut ctx, id, &prop)?;
    let prefer_after = ctx
        .arena
        .downcast_ref::<LogicalLimit>(id)
        .map(|l| l.prefer_limit_to_cop)
        .or_else(|| {
            ctx.arena
                .downcast_ref::<LogicalTopN>(id)
                .map(|t| t.prefer_limit_to_cop)
        })
        .or_else(|| {
            ctx.arena
                .downcast_ref::<LogicalAggregation>(id)
                .map(|a| a.prefer_agg_to_cop)
        })
        .unwrap_or(false);
    let warnings: Vec<String> = ctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| w.err.to_string())
        .collect();
    Ok(json!({
        "plans": plans.iter().map(candidate).collect::<Vec<_>>(),
        "hint": hint,
        "prefer": prefer_after,
        "warnings": warnings,
    }))
}

fn agg_desc_dump(descs: &[AggFuncDesc]) -> Value {
    Value::Array(
        descs
            .iter()
            .map(|d| {
                let arg_uids: Vec<Value> = d
                    .args
                    .iter()
                    .map(|a| match &**a {
                        Expr::Column(c) => json!(c.unique_id),
                        Expr::CorrelatedColumn(c) => json!(-c.column.unique_id),
                        _ => Value::Null,
                    })
                    .collect();
                json!([
                    d.name,
                    d.mode as usize,
                    d.has_distinct,
                    arg_uids,
                    d.order_by_items.len(),
                    d.ret_tp.get_type(),
                ])
            })
            .collect(),
    )
}

fn task_plan_dump(p: Option<&PhysicalPlanRef>) -> Value {
    let Some(p) = p else {
        return Value::Null;
    };
    let mut o = json!({
        "tp": p.tp(),
        "schema": schema_out(p.schema()),
    });
    let a = p.as_any();
    if let Some(x) = a.downcast_ref::<PhysicalHashAgg>() {
        o["is_final"] = json!(x.is_final_agg());
        o["funcs"] = agg_desc_dump(&x.agg_funcs);
        o["gby"] = Value::Array(x.group_by_items.iter().map(uid_of).collect());
    } else if let Some(x) = a.downcast_ref::<PhysicalStreamAgg>() {
        o["is_final"] = json!(x.is_final_agg());
        o["funcs"] = agg_desc_dump(&x.agg_funcs);
        o["gby"] = Value::Array(x.group_by_items.iter().map(uid_of).collect());
    } else if let Some(x) = a.downcast_ref::<PhysicalTableReader>() {
        o["tbl"] = task_plan_dump(x.get_table_plan());
    }
    o["children"] = Value::Array(
        p.children()
            .iter()
            .map(|c| task_plan_dump(Some(c)))
            .collect(),
    );
    o
}

fn agg_push(c: &Value) -> Result<Value, Error> {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.allow_distinct_agg_push_down = c["allow_distinct"].as_bool().unwrap();
    vars.set_hash_agg_partial_concurrency(c["partial_conc"].as_i64().unwrap());
    vars.set_hash_agg_final_concurrency(c["final_conc"].as_i64().unwrap());
    let mut ctx = new_ctx(&mut vars);

    let (agg_funcs, schema_cols) = build_agg_funcs(&ctx, &c["agg_funcs"]);
    let gby = build_gby(&c["gby"]);
    let schema = new_schema(schema_cols);

    let can_push = json!({
        "tikv": check_agg_can_push_cop(&ctx, &agg_funcs, &gby, kv::TiKV)?,
        "tiflash": check_agg_can_push_cop(&ctx, &agg_funcs, &gby, kv::TiFlash)?,
        "tidb": check_agg_can_push_cop(&ctx, &agg_funcs, &gby, kv::TiDB)?,
    });

    let offsets: Vec<isize> = agg_funcs
        .iter()
        .map(|af| compute_partial_cursor_offset(&af.name))
        .collect();

    let gen_first_rows = gen_first_row_agg_for_group_by(&ctx, &gby)?;

    ctx.vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let orig = AggInfo {
        agg_funcs: agg_funcs.clone(),
        group_by_items: gby.clone(),
        schema: schema.clone_schema(),
    };
    let (partial_opt, mut final_agg, fr_map) = build_final_mode_aggregation(
        &ctx,
        orig,
        c["partial_is_cop"].as_bool().unwrap(),
        c["is_mpp"].as_bool().unwrap(),
    );
    let bfma_out = if let Some(mut partial) = partial_opt {
        partial.agg_funcs = remove_unnecessary_first_row(
            &ctx,
            &final_agg.group_by_items,
            partial.agg_funcs,
            &partial.group_by_items,
            &mut partial.schema,
            &fr_map,
            &mut final_agg.agg_funcs,
        );
        json!({
            "partial_funcs": agg_desc_dump(&partial.agg_funcs),
            "partial_gby": Value::Array(partial.group_by_items.iter().map(uid_of).collect()),
            "partial_schema": schema_out(&partial.schema),
            "final_funcs": agg_desc_dump(&final_agg.agg_funcs),
            "final_gby": Value::Array(final_agg.group_by_items.iter().map(uid_of).collect()),
            "final_schema": schema_out(&final_agg.schema),
            "fr_map_len": fr_map.len(),
        })
    } else {
        Value::Null
    };

    ctx.vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    ctx.vars.state.plan_id.0.store(0, Ordering::SeqCst);
    let mut la = LogicalAggregation::init(agg_funcs.clone(), gby.clone(), &mut ctx, 0);
    la.sp.set_schema(Some(schema.clone_schema()));
    la.base.plan.set_stats(stats(100.0));

    let mut ts = PhysicalTableScan {
        table: Arc::new(TableInfo {
            id: 100,
            ..Default::default()
        }),
        store_type: kv::TiKV,
        ..Default::default()
    }
    .init(&ctx, 0);
    ts.set_schema(new_schema(vec![col(1, 1), col(2, 2), col(3, 3)]));
    ts.set_stats(stats(1000.0));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let mut is_final = false;
    let mut cor_uids: Vec<i64> = Vec::new();
    let mut divisor = Value::Null;
    let agg_plan: Option<PhysicalPlanRef> = if c["stream"].as_bool().unwrap() {
        la.prefer_agg_type = tidb_planner::hint::hint::PreferStreamAgg;
        let ds = data_source(&mut ctx, "ds");
        la.set_children(vec![ds]);
        let la_id = ctx.arena.alloc(Box::new(la));
        let (ps, _) = exhaust_physical_plans(
            &mut ctx,
            la_id,
            &PhysicalProperty {
                task_tp: tidb_planner::property::RootTaskType,
                expected_cnt: 100.0,
                ..Default::default()
            },
        )?;
        let mut sa_opt = ps
            .into_iter()
            .find(|p| p.as_any().is::<PhysicalStreamAgg>());
        if sa_opt.is_none() {
            let (ps2, _) = exhaust_physical_plans(
                &mut ctx,
                la_id,
                &PhysicalProperty {
                    task_tp: tidb_planner::property::RootTaskType,
                    expected_cnt: 100.0,
                    can_add_enforcer: true,
                    ..Default::default()
                },
            )?;
            sa_opt = ps2
                .into_iter()
                .find(|p| p.as_any().is::<PhysicalStreamAgg>());
        }
        if let Some(mut sa_ref) = sa_opt {
            let sa = tidb_planner::make_mut_plan(&mut sa_ref)
                .as_any_mut()
                .downcast_mut::<PhysicalStreamAgg>()
                .unwrap();
            sa.agg_funcs = agg_funcs;
            sa.group_by_items = gby;
            sa.set_schema(schema.clone_schema());
            is_final = sa.is_final_agg();
            cor_uids = sa
                .extract_correlated_cols()
                .into_iter()
                .map(|c| c.column.unique_id)
                .collect();
            Some(sa_ref)
        } else {
            None
        }
    } else {
        let mut ha = new_physical_hash_agg(
            &ctx,
            &la,
            stats(100.0),
            Some(Arc::new(PhysicalProperty {
                expected_cnt: 100.0,
                ..Default::default()
            })),
        );
        ha.set_schema(schema.clone_schema());
        is_final = ha.is_final_agg();
        cor_uids = ha
            .extract_correlated_cols()
            .into_iter()
            .map(|c| c.column.unique_id)
            .collect();
        let (d0, c0) = ha.cpu_cost_divisor(&ctx, false);
        let (d1, c1) = ha.cpu_cost_divisor(&ctx, true);
        divisor = json!([f(d0), f(c0), f(d1), f(c1)]);
        Some(Arc::new(ha))
    };

    let attach_out = if let Some(agg_p) = agg_plan {
        let task = if c["cop_task"].as_bool().unwrap() {
            Task::Cop(CopTask {
                table_plan: Some(ts_ref),
                index_plan_finished: true,
                keep_order: c["keep_order"].as_bool().unwrap(),
                tbl_cols: vec![col(1, 1), col(2, 2), col(3, 3)].into(),
                ..Default::default()
            })
        } else {
            let mut reader = PhysicalTableReader {
                table_plan: Some(ts_ref),
                store_type: kv::TiKV,
                ..Default::default()
            }
            .init(&ctx, 0);
            reader.set_stats(stats(1000.0));
            let mut rt = RootTask::default();
            rt.set_plan(Arc::new(reader));
            Task::Root(rt)
        };
        let res = attach2_task(&ctx, agg_p, &[task])?;
        if res.invalid() {
            json!({"invalid": true})
        } else {
            json!({"invalid": false, "plan": task_plan_dump(res.plan())})
        }
    } else {
        Value::Null
    };

    Ok(json!({
        "can_push": can_push,
        "offsets": offsets,
        "gen_first_rows": agg_desc_dump(&gen_first_rows),
        "bfma": bfma_out,
        "is_final": is_final,
        "cor_uids": cor_uids,
        "divisor": divisor,
        "attach": attach_out,
    }))
}

// ---------------------------------------------------------------- exhaust_join (VSJ-03)

fn col_id(uid: i64) -> i64 {
    (uid - 1) % 10 + 1
}

fn join_child(ctx: &mut PlanCtx<'_>, kind: &str, base: i64, rows: &str) -> PlanId {
    let cols = vec![col(base + 1, 1), col(base + 2, 2), col(base + 3, 3)];
    let r: f64 = rows.parse().unwrap();
    let mk_ds = |ctx: &mut PlanCtx<'_>, flash: bool| {
        let mut ds = DataSource::init(
            ctx,
            Arc::new(TableInfo {
                id: 100 + base,
                ..Default::default()
            }),
            CIStr::default(),
            Vec::new(),
            new_schema(cols.clone()),
            0,
        );
        ds.possible_access_paths = vec![AccessPath {
            store_type: kv::TiKV,
            ..Default::default()
        }];
        if flash {
            ds.possible_access_paths.push(AccessPath {
                store_type: kv::TiFlash,
                ..Default::default()
            });
        }
        ds.base.plan.set_stats(stats(r));
        ctx.arena.alloc(Box::new(ds))
    };
    match kind {
        "dual" => {
            let mut d = LogicalTableDual::init(ctx, 0);
            d.sp.set_schema(Some(new_schema(cols.clone())));
            d.base.plan.set_stats(stats(r));
            ctx.arena.alloc(Box::new(d))
        }
        "sel_ds" => {
            let ds = mk_ds(ctx, false);
            let mut s = LogicalSelection::init(vec![col_expr(base + 1)], ctx, 0);
            s.set_children(vec![ds]);
            s.base.plan.set_stats(stats(r / 2.0));
            ctx.arena.alloc(Box::new(s))
        }
        other => mk_ds(ctx, other == "ds_flash"),
    }
}

fn join_eq(ctx: &PlanCtx<'_>, name: &str, l: i64, r: i64) -> ExprRef {
    let f = new_function_internal(
        &*ctx.expr_ctx,
        name,
        new_field_type(TypeTiny),
        vec![
            Arc::new(Expr::Column((*col(l, col_id(l))).clone())),
            Arc::new(Expr::Column((*col(r, col_id(r))).clone())),
        ],
    )
    .unwrap();
    assert!(f.as_scalar_function().is_some());
    f
}

fn join_cols(v: &Value) -> Vec<ExprRef> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|u| {
                    let u = u.as_i64().unwrap();
                    Arc::new(Expr::Column((*col(u, col_id(u))).clone()))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn join_props(v: &Value) -> Vec<Vec<Arc<Column>>> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|ps| {
                    ps.as_array()
                        .unwrap()
                        .iter()
                        .map(|u| {
                            let u = u.as_i64().unwrap();
                            col(u, col_id(u))
                        })
                        .collect()
                })
                .collect()
        })
        .unwrap_or_default()
}

fn join_schema(jt: JoinType) -> Schema {
    let mut cols = vec![col(1, 1), col(2, 2), col(3, 3)];
    match jt {
        JoinType::SemiJoin | JoinType::AntiSemiJoin => {}
        JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => cols.push(col(99, 0)),
        _ => cols.extend([col(11, 1), col(12, 2), col(13, 3)]),
    }
    new_schema(cols)
}

fn join_type_of(n: i64) -> JoinType {
    match n {
        0 => JoinType::InnerJoin,
        1 => JoinType::LeftOuterJoin,
        2 => JoinType::RightOuterJoin,
        3 => JoinType::SemiJoin,
        4 => JoinType::AntiSemiJoin,
        5 => JoinType::LeftOuterSemiJoin,
        6 => JoinType::AntiLeftOuterSemiJoin,
        _ => panic!("join type {n}"),
    }
}

fn exhaust_join(c: &Value) -> Result<Value, Error> {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.allow_mpp_execution = c["mpp"].as_bool().unwrap();
    vars.disable_hash_join = c["no_hash"].as_bool().unwrap();
    vars.set_hash_join_concurrency(c["hash_conc"].as_i64().unwrap());
    let mut ctx = new_ctx(&mut vars);

    let left = join_child(
        &mut ctx,
        c["left"].as_str().unwrap(),
        0,
        c["l_rows"].as_str().unwrap(),
    );
    let right = join_child(
        &mut ctx,
        c["right"].as_str().unwrap(),
        10,
        c["r_rows"].as_str().unwrap(),
    );
    let jt = join_type_of(c["join_type"].as_i64().unwrap());
    let mut j = LogicalJoin::init(&mut ctx, 0);
    j.join_type = jt;
    j.prefer_join_type = c["prefer"].as_u64().unwrap();
    j.set_children(vec![left, right]);
    j.sp.set_schema(Some(join_schema(jt)));
    j.base
        .plan
        .set_stats(stats(c["rows"].as_str().unwrap().parse().unwrap()));
    for e in c["eq"].as_array().into_iter().flatten() {
        let name = if e[2].as_bool().unwrap() {
            "nulleq"
        } else {
            "eq"
        };
        j.equal_conditions.push(join_eq(
            &ctx,
            name,
            e[0].as_i64().unwrap(),
            e[1].as_i64().unwrap(),
        ));
    }
    for e in c["na_eq"].as_array().into_iter().flatten() {
        j.na_eq_conditions.push(join_eq(
            &ctx,
            "eq",
            e[0].as_i64().unwrap(),
            e[1].as_i64().unwrap(),
        ));
    }
    j.left_conditions = join_cols(&c["l_conds"]);
    j.right_conditions = join_cols(&c["r_conds"]);
    j.other_conditions = join_cols(&c["o_conds"]);
    j.left_properties = join_props(&c["l_props"]);
    j.right_properties = join_props(&c["r_props"]);
    let id = ctx.arena.alloc(Box::new(j));
    let prop = PhysicalProperty {
        task_tp: TaskType(c["prop_tp"].as_i64().unwrap() as isize),
        sort_items: sort_items(&c["prop_sort"]),
        expected_cnt: c["prop_exp"].as_str().unwrap().parse().unwrap(),
        reject_sort: c["reject"].as_bool().unwrap(),
        can_add_enforcer: c["enforcer"].as_bool().unwrap(),
        mpp_partition_tp: MPPPartitionType(c["mpp_part_tp"].as_i64().unwrap() as isize),
        ..Default::default()
    };
    let (plans, hint) = exhaust_physical_plans(&mut ctx, id, &prop)?;
    let prefer_after = ctx
        .arena
        .downcast_ref::<LogicalJoin>(id)
        .unwrap()
        .prefer_join_type;
    let warnings: Vec<String> = ctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| w.err.to_string())
        .collect();
    Ok(json!({
        "plans": plans.iter().map(join_candidate).collect::<Vec<_>>(),
        "hint": hint,
        "prefer": prefer_after,
        "warnings": warnings,
    }))
}

fn uids(cols: &[Arc<Column>]) -> Value {
    Value::Array(cols.iter().map(|c| json!(c.unique_id)).collect())
}

fn exprs_out(es: &[ExprRef]) -> Value {
    Value::Array(es.iter().map(uid_of).collect())
}

fn sf_args(fs: &[ExprRef]) -> Value {
    Value::Array(
        fs.iter()
            .map(|f| {
                let sf = f.as_scalar_function().unwrap();
                let mut a = vec![json!(sf.func_name.l)];
                a.extend(sf.get_args().iter().map(uid_of));
                Value::Array(a)
            })
            .collect(),
    )
}

fn base_join_out(o: &mut Value, b: &BasePhysicalJoin) {
    o["join_type"] = json!(b.join_type as u8);
    o["inner"] = json!(b.inner_child_idx);
    o["l_conds"] = exprs_out(&b.left_conditions);
    o["r_conds"] = exprs_out(&b.right_conditions);
    o["o_conds"] = exprs_out(&b.other_conditions);
    o["l_keys"] = uids(&b.left_join_keys);
    o["r_keys"] = uids(&b.right_join_keys);
    o["outer_keys"] = uids(&b.outer_join_keys);
    o["inner_keys"] = uids(&b.inner_join_keys);
    o["l_na"] = uids(&b.left_na_join_keys);
    o["r_na"] = uids(&b.right_na_join_keys);
    o["null_eq"] = json!(b.is_null_eq);
    o["n_default"] = json!(b.default_values.len());
}

fn join_candidate(p: &PhysicalPlanRef) -> Value {
    let mut o = candidate(p);
    o["child1"] = prop_out(p.get_child_req_props(1));
    o["schema"] = schema_out(p.schema());
    let a = p.as_any();
    if let Some(x) = a.downcast_ref::<PhysicalHashJoin>() {
        base_join_out(&mut o, &x.base_join);
        o["conc"] = json!(x.concurrency);
        o["eq"] = sf_args(&x.equal_conditions);
        o["na_eq"] = sf_args(&x.na_equal_conditions);
        o["outer_build"] = json!(x.use_outer_to_build);
        o["right_build"] = json!(x.right_is_build_side());
        o["store"] = json!(x.store_tp.0);
    } else if let Some(x) = a.downcast_ref::<PhysicalMergeJoin>() {
        base_join_out(&mut o, &x.base_join);
        o["desc"] = json!(x.desc);
        o["n_cmp"] = json!(x.compare_funcs.len());
    }
    o
}

fn replay(op: &str, args: &[Value]) -> Value {
    match op {
        "read_req" => json!(ReadReqType(args[0].as_u64().unwrap() as u8).name()),
        "expand" => expand(args),
        "match_items" => json!(match_items(
            &PhysicalProperty {
                sort_items: sort_items(&args[0]),
                ..Default::default()
            },
            &by_items(&args[1])
        )),
        "paging" => paging(args),
        "avg_row_size" => avg_row_size(args),
        "exhaust" => exhaust(&args[0]).expect("exhaust"),
        "agg_push" => agg_push(&args[0]).expect("agg_push"),
        "exhaust_join" => exhaust_join(&args[0]).expect("exhaust_join"),
        _ => panic!("unknown op {op}"),
    }
}

#[test]
fn govec_physops() {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let mut lines = s.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "physops");
    let mut by_op: std::collections::BTreeMap<String, usize> = Default::default();
    let mut candidates = 0usize;
    let mut diffs = Vec::new();
    for line in lines {
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        assert!(rec["err"].is_null(), "a Go error or panic record: {line}");
        let got = match catch_unwind(AssertUnwindSafe(|| replay(op, args))) {
            Ok(g) => g,
            Err(e) => {
                let msg = e
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default();
                diffs.push(format!("{} {op} {args:?}: panic {msg}", rec["src"]));
                continue;
            }
        };
        if got == rec["out"] {
            *by_op.entry(op.to_owned()).or_default() += 1;
            if op == "exhaust" || op == "exhaust_join" {
                candidates += got["plans"].as_array().unwrap().len();
            }
        } else {
            diffs.push(format!(
                "{} {op} {}:\n  go   {}\n  rust {got}",
                rec["src"],
                serde_json::to_string(args).unwrap(),
                rec["out"]
            ));
        }
    }
    eprintln!(
        "physops: equal to Go {by_op:?} ({candidates} exhaust candidates), {} differences",
        diffs.len()
    );
    for d in diffs.iter().take(10) {
        eprintln!("{d}");
    }
    assert!(diffs.is_empty(), "{} differences", diffs.len());
}
