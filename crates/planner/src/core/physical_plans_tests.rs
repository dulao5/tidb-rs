//! Unit tests of the physical operators, the tasks, `Attach2Task` and
//! `exhaustPhysicalPlans` of the first vertical slice (`physical_plans.rs`,
//! `task_base.rs`, `task.rs`, `exhaust_physical_plans.rs`, `initialize.rs`).
//!
//! The expected values are Go v8.5.8's behaviour read off the code (the functions are
//! small); the plan-level comparison with Go comes with `FindBestTask` (the EXPLAIN plan
//! vectors of the FindBestTask task).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::kv;
use tidb_base::mysql::TypeLonglong;
use tidb_expression::{Column, Expr, ExprRef, Schema, new_schema};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, ExtraHandleID, TableInfo};
use tidb_parser::model::CIStr;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use crate::base::{LogicalPlan, PhysicalKind, PhysicalPlan, exhaust_physical_plans};
use crate::core::exhaust_physical_plans::match_items;
use crate::core::find_best_task::get_prop_by_order_by_items;
use crate::core::initialize::{flatten_list_push_down_plan, flatten_tree_push_down_plan};
use crate::core::physical_plans::*;
use crate::core::plan::enforce_property;
use crate::core::task::{attach_plan2_task, attach2_task, calc_paging_cost, extract_rows};
use crate::core::task_base::{CopTask, RootTask, Task};
use crate::logicalop::{DataSource, LogicalLimit, LogicalSort, LogicalTableDual, LogicalTopN};
use crate::physicalop::PhysicalPlanRef;
use crate::property::{
    CopMultiReadTaskType, CopSingleReadTaskType, MppTaskType, PhysicalProperty, RootTaskType,
    SortItem, StatsInfo,
};
use crate::util::{AccessPath, ByItems};
use crate::{PlanCtx, PlanId};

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

fn session() -> SessionVars {
    SessionVars::new(Box::new(Acc))
}

fn ctx_of(vars: &mut SessionVars) -> PlanCtx<'_> {
    let mut ctx = PlanCtx::new(vars, es::new_expr_context(Vec::new()));
    ctx.client = Some(Arc::new(MockClient));
    ctx
}

fn col(uid: i64) -> Arc<Column> {
    Arc::new(Column {
        unique_id: uid,
        id: uid,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
}

fn col_expr(c: &Arc<Column>) -> ExprRef {
    Arc::new(Expr::Column((**c).clone()))
}

fn stats(rows: f64) -> Option<Arc<StatsInfo>> {
    Some(Arc::new(StatsInfo {
        row_count: rows,
        ..Default::default()
    }))
}

/// A TiKV table scan of `t` with columns 1, 2 and `rows` rows.
fn table_scan(ctx: &PlanCtx<'_>, rows: f64) -> PhysicalPlanRef {
    let mut ts = PhysicalTableScan {
        table: Arc::new(TableInfo {
            name: CIStr::new("t"),
            ..Default::default()
        }),
        columns: vec![
            Arc::new(ColumnInfo {
                id: 1,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                ..Default::default()
            }),
        ]
        .into(),
        store_type: kv::TiKV,
        ..Default::default()
    }
    .init(ctx, 0);
    ts.set_schema(new_schema(vec![col(1), col(2)]));
    ts.set_stats(stats(rows));
    Arc::new(ts)
}

/// The cop task of a table read (as `convertToTableScan` builds it).
fn table_cop_task(ctx: &PlanCtx<'_>, rows: f64) -> CopTask {
    CopTask {
        table_plan: Some(table_scan(ctx, rows)),
        index_plan_finished: true,
        ..Default::default()
    }
}

fn root_plan(t: &Task) -> &PhysicalPlanRef {
    let Task::Root(r) = t else {
        panic!("not a root task: {t:?}");
    };
    r.get_plan().expect("plan")
}

fn kinds(p: &PhysicalPlanRef) -> Vec<PhysicalKind> {
    let mut out = vec![p.kind()];
    let mut cur = p;
    loop {
        if let Some(r) = cur.as_any().downcast_ref::<PhysicalTableReader>() {
            cur = r.table_plan.as_ref().expect("table plan");
        } else if let Some(c) = cur.children().first() {
            cur = c;
        } else {
            break;
        }
        out.push(cur.kind());
    }
    out
}

#[test]
fn read_req_type_names() {
    assert_eq!(Cop.name(), "cop");
    assert_eq!(BatchCop.name(), "batchCop");
    assert_eq!(MPP.name(), "mpp");
    assert_eq!(ReadReqType(9).name(), "cop");
}

/// `flattenTreePushDownPlan`'s doc example: [H, E, C, F, G, D, B, A], with the map of the
/// children whose parent is not next to them.
#[test]
fn flatten_push_down_plans_follow_go_order() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let node = |id: i32, children: Vec<PhysicalPlanRef>| -> PhysicalPlanRef {
        let mut p = PhysicalSelection::default().init(&ctx, None, 0, Vec::new());
        p.set_id(id);
        p.set_children(children);
        Arc::new(p)
    };
    let h = node(8, vec![]);
    let e = node(5, vec![h]);
    let c = node(3, vec![e]);
    let f = node(6, vec![]);
    let g = node(7, vec![]);
    let d = node(4, vec![f, g]);
    let b = node(2, vec![c, d]);
    let a = node(1, vec![b]);
    let (plans, map) = flatten_tree_push_down_plan(&a);
    let ids: Vec<i32> = plans.iter().map(|p| p.id()).collect();
    assert_eq!(ids, [8, 5, 3, 6, 7, 4, 2, 1]);
    let mut map: Vec<(isize, isize)> = map.expect("map").into_iter().collect();
    map.sort();
    // C (2) -> B (6), F (3) -> D (5).
    assert_eq!(map, [(2, 6), (3, 5)]);

    let list = flatten_list_push_down_plan(&node(10, vec![node(11, vec![node(12, vec![])])]));
    let ids: Vec<i32> = list.iter().map(|p| p.id()).collect();
    assert_eq!(ids, [12, 11, 10]);
    let (_, map) = flatten_tree_push_down_plan(&node(10, vec![node(11, vec![])]));
    assert!(
        map.is_none(),
        "Go's map stays nil without a multi-child node"
    );
}

#[test]
fn expand_virtual_column_moves_extra_columns_and_adds_base_columns() {
    let info = |id: i64| {
        Arc::new(ColumnInfo {
            id,
            ..Default::default()
        })
    };
    let table_cols = vec![info(1), info(2), info(3)];
    // No virtual column: same columns and schema.
    let mut schema = new_schema(vec![col(1), col(2)]);
    let cols = expand_virtual_column(&table_cols[..2], &mut schema, &table_cols);
    assert_eq!(cols.len(), 2);
    assert_eq!(schema.len(), 2);

    // Column 2 is virtual on column 3; the extra handle stays last.
    let mut v = (*col(2)).clone();
    v.virtual_expr = Some(col_expr(&col(3)));
    let handle = Arc::new(Column {
        unique_id: 100,
        id: ExtraHandleID as i64,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    });
    let mut schema = new_schema(vec![col(1), Arc::new(v), Arc::clone(&handle)]);
    let handle_info = info(ExtraHandleID as i64);
    let cols = expand_virtual_column(&[info(1), info(2), handle_info], &mut schema, &table_cols);
    let ids: Vec<i64> = cols.iter().map(|c| c.id).collect();
    assert_eq!(ids, [1, 2, 3, ExtraHandleID as i64]);
    let ids: Vec<i64> = schema.columns.iter().map(|c| c.id).collect();
    assert_eq!(ids, [1, 2, 3, ExtraHandleID as i64]);
}

#[test]
fn root_task_copy_drops_is_empty_and_invalid_task() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut r = RootTask::default();
    assert!(r.invalid());
    assert!(Task::invalid_task().invalid());
    r.set_plan(table_scan(&ctx, 10.0));
    r.set_empty(true);
    assert!(
        !r.copy().is_empty(),
        "Go's RootTask.Copy does not copy isEmpty"
    );
    assert!(r.clone().is_empty());
    assert_eq!(r.count(), 10.0);
    assert!(Task::Cop(CopTask::default()).invalid());
}

/// `attachPlan2Task` moves the task's plan under `p` without another reference.
#[test]
fn attach_plan2_task_moves_the_child() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let cop = table_cop_task(&ctx, 10.0);
    let sel = PhysicalSelection::default().init(&ctx, stats(5.0), 0, Vec::new());
    let t = attach_plan2_task(Arc::new(sel), Task::Cop(cop));
    let Task::Cop(cop) = &t else { panic!() };
    let top = cop.table_plan.as_ref().unwrap();
    assert_eq!(top.kind(), PhysicalKind::Selection);
    assert_eq!(Arc::strong_count(top), 1);
    assert_eq!(Arc::strong_count(&top.children()[0]), 1);
    assert_eq!(t.count(), 5.0);

    // Not finished: the index side.
    let mut cop = CopTask {
        index_plan: Some(table_scan(&ctx, 3.0)),
        ..Default::default()
    };
    cop.index_plan_finished = false;
    let sel = PhysicalSelection::default().init(&ctx, stats(2.0), 0, Vec::new());
    let Task::Cop(cop) = attach_plan2_task(Arc::new(sel), Task::Cop(cop)) else {
        panic!()
    };
    assert_eq!(cop.index_plan.unwrap().kind(), PhysicalKind::Selection);
}

#[test]
fn cop_task_converts_to_a_table_reader() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let cop = table_cop_task(&ctx, 10.0);
    let t = Task::Cop(cop.clone()).convert_to_root_task(&ctx).unwrap();
    let p = root_plan(&t);
    assert_eq!(p.kind(), PhysicalKind::TableReader);
    let r = p.as_any().downcast_ref::<PhysicalTableReader>().unwrap();
    assert_eq!(r.store_type, kv::TiKV);
    assert_eq!(r.read_req_type, Cop);
    assert_eq!(r.table_plans.len(), 1);
    assert_eq!(r.schema().len(), 2);
    assert_eq!(p.stats_info().unwrap().row_count, 10.0);
    assert_eq!(r.get_table_scan().unwrap().columns.len(), 2);
    // The cop task is unchanged (Go converts a copy).
    assert!(cop.table_plan.is_some());

    // A single-read index cop task converts to a PhysicalIndexReader.
    let mut is = PhysicalIndexScan {
        table: Arc::new(TableInfo {
            name: CIStr::new("t"),
            ..Default::default()
        }),
        data_source_schema: Some(new_schema(vec![col(1)])),
        ..Default::default()
    }
    .init(&ctx, 0);
    is.set_schema(new_schema(vec![col(1)]));
    is.set_stats(stats(4.0));
    let idx_cop = CopTask {
        index_plan: Some(Arc::new(is)),
        ..Default::default()
    };
    let idx_root = Task::Cop(idx_cop).convert_to_root_task(&ctx).unwrap();
    let idx_p = root_plan(&idx_root);
    assert_eq!(idx_p.kind(), PhysicalKind::IndexReader);
    let ir = idx_p
        .as_any()
        .downcast_ref::<PhysicalIndexReader>()
        .unwrap();
    assert_eq!(ir.index_plans.len(), 1);
    assert_eq!(ir.schema().len(), 1);
    assert_eq!(ir.output_columns.len(), 1);

    // Double-read cop task converts to a PhysicalIndexLookUpReader (part 2B).
    let lookup_cop = CopTask {
        index_plan: Some(Arc::new(
            PhysicalIndexScan {
                table: Arc::new(TableInfo::default()),
                index: Arc::new(tidb_model::IndexInfo {
                    id: 1,
                    name: CIStr::new("idx_a"),
                    ..Default::default()
                }),
                data_source_schema: Some(new_schema(vec![col(1)])),
                ..Default::default()
            }
            .init(&ctx, 0),
        )),
        table_plan: Some(table_scan(&ctx, 1.0)),
        ..Default::default()
    };
    let lookup_root = Task::Cop(lookup_cop).convert_to_root_task(&ctx).unwrap();
    let lookup_p = root_plan(&lookup_root);
    assert_eq!(lookup_p.kind(), PhysicalKind::IndexLookUpReader);
    let ilr = lookup_p
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
        .unwrap();
    assert_eq!(ilr.index_plans.len(), 1);
    assert_eq!(ilr.table_plans.len(), 1);
    let ts_leaf = ilr.table_plans[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .unwrap();
    assert!(ts_leaf.is_child_of_index_look_up);

    // An index merge cop task converts to PhysicalIndexMergeReader with table_plans[0] marked as TableRowIDScan.
    let merge_cop = CopTask {
        idx_merge_part_plans: Some(vec![table_scan(&ctx, 1.0)]),
        table_plan: Some(table_scan(&ctx, 1.0)),
        index_plan_finished: true,
        ..Default::default()
    };
    let merge_t = Task::Cop(merge_cop).convert_to_root_task(&ctx).unwrap();
    let merge_p = root_plan(&merge_t);
    assert_eq!(merge_p.kind(), PhysicalKind::IndexMergeReader);
    let imr = merge_p
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
        .unwrap();
    assert_eq!(imr.partial_plans.len(), 1);
    assert_eq!(imr.table_plans.len(), 1);
    let im_ts = imr.table_plans[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .unwrap();
    assert!(im_ts.is_child_of_index_look_up);
}

/// Limit over a table cop task: a pushed-down limit of offset + count in the cop task, the
/// reader, then the root limit (`PhysicalLimit.Attach2Task`, the normal case).
#[test]
fn limit_attach_pushes_offset_plus_count_into_the_cop_task() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let cop = table_cop_task(&ctx, 1000.0);
    let limit = PhysicalLimit {
        offset: 5,
        count: 10,
        ..Default::default()
    }
    .init(&ctx, stats(10.0), 0, Vec::new());
    let t = attach2_task(&ctx, Arc::new(limit), &[Task::Cop(cop)]).unwrap();
    let p = root_plan(&t);
    assert_eq!(
        kinds(p),
        [
            PhysicalKind::Limit,
            PhysicalKind::TableReader,
            PhysicalKind::Limit,
            PhysicalKind::TableScan
        ]
    );
    let r = p.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .unwrap();
    let pushed = r.table_plan.as_ref().unwrap();
    let pushed_limit = pushed.as_any().downcast_ref::<PhysicalLimit>().unwrap();
    assert_eq!((pushed_limit.offset, pushed_limit.count), (0, 15));
    assert_eq!(pushed.stats_info().unwrap().row_count, 15.0);
    assert_eq!(
        pushed.schema().len(),
        2,
        "the pushed limit takes its child's schema"
    );
    assert_eq!(r.stats_info().unwrap().row_count, 15.0);

    // With PARTITION BY the root limit is skipped.
    let cop = table_cop_task(&ctx, 1000.0);
    let limit = PhysicalLimit {
        count: 1,
        partition_by: vec![SortItem {
            col: col(1),
            desc: false,
        }],
        ..Default::default()
    }
    .init(&ctx, stats(1.0), 0, Vec::new());
    let t = attach2_task(&ctx, Arc::new(limit), &[Task::Cop(cop)]).unwrap();
    assert_eq!(root_plan(&t).kind(), PhysicalKind::TableReader);

    // An index merge cop task attaches PhysicalLimit and pushes Limit down to each partial plan.
    let cop = CopTask {
        idx_merge_part_plans: Some(vec![table_scan(&ctx, 100.0)]),
        ..Default::default()
    };
    let limit = PhysicalLimit {
        offset: 2,
        count: 5,
        ..Default::default()
    }
    .init(&ctx, stats(5.0), 0, Vec::new());
    let t = attach2_task(&ctx, Arc::new(limit), &[Task::Cop(cop)]).unwrap();
    let p = root_plan(&t);
    assert_eq!(p.kind(), PhysicalKind::Limit);
    let imr = p.children()[0]
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
        .expect("IndexMergeReader under root Limit");
    assert_eq!(imr.partial_plans_flat[0].len(), 2);
    let pushed_lim = imr.partial_plans_flat[0][1]
        .as_any()
        .downcast_ref::<PhysicalLimit>()
        .expect("pushed Limit on partial plan");
    assert_eq!(pushed_lim.offset, 0);
    assert_eq!(pushed_lim.count, 7);
}

#[test]
fn top_n_attach_pushes_a_top_n_into_the_table_plan() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let cop = table_cop_task(&ctx, 1000.0);
    let req = Arc::new(PhysicalProperty {
        task_tp: CopSingleReadTaskType,
        expected_cnt: f64::MAX,
        ..Default::default()
    });
    let top_n = PhysicalTopN {
        by_items: vec![ByItems {
            expr: col_expr(&col(1)),
            desc: true,
        }],
        offset: 2,
        count: 3,
        ..Default::default()
    }
    .init(&ctx, stats(3.0), 0, vec![Some(req)]);
    let t = attach2_task(&ctx, Arc::new(top_n), &[Task::Cop(cop)]).unwrap();
    let p = root_plan(&t);
    assert_eq!(
        kinds(p),
        [
            PhysicalKind::TopN,
            PhysicalKind::TableReader,
            PhysicalKind::TopN,
            PhysicalKind::TableScan
        ]
    );
    let r = p.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .unwrap();
    let pushed = r.table_plan.as_ref().unwrap();
    let pushed_top_n = pushed.as_any().downcast_ref::<PhysicalTopN>().unwrap();
    assert_eq!((pushed_top_n.offset, pushed_top_n.count), (0, 5));
    assert!(pushed_top_n.by_items[0].desc);
    assert_eq!(pushed.stats_info().unwrap().row_count, 5.0);
    assert_eq!(
        pushed.get_child_req_props(0).unwrap().task_tp,
        CopSingleReadTaskType
    );

    // Without columns in the ORDER BY items nothing is pushed.
    let cop = table_cop_task(&ctx, 1000.0);
    let top_n = PhysicalTopN {
        by_items: vec![ByItems {
            expr: Arc::new(Expr::Constant(tidb_expression::constant::new_one())),
            desc: false,
        }],
        count: 3,
        ..Default::default()
    }
    .init(&ctx, stats(3.0), 0, vec![None]);
    let t = attach2_task(&ctx, Arc::new(top_n), &[Task::Cop(cop)]).unwrap();
    assert_eq!(
        kinds(root_plan(&t)),
        [
            PhysicalKind::TopN,
            PhysicalKind::TableReader,
            PhysicalKind::TableScan
        ]
    );
}

#[test]
fn selection_projection_sort_attach() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    // Selection: converted to a root task first.
    let sel = PhysicalSelection::default().init(&ctx, stats(4.0), 0, Vec::new());
    let t = attach2_task(&ctx, Arc::new(sel), &[Task::Cop(table_cop_task(&ctx, 8.0))]).unwrap();
    assert_eq!(
        kinds(root_plan(&t)),
        [
            PhysicalKind::Selection,
            PhysicalKind::TableReader,
            PhysicalKind::TableScan
        ]
    );

    // Projection of columns: pushed into the cop task.
    let mut proj = PhysicalProjection {
        exprs: vec![col_expr(&col(1))].into(),
        ..Default::default()
    }
    .init(&ctx, stats(8.0), 0, Vec::new());
    proj.set_schema(new_schema(vec![col(1)]));
    let t = attach2_task(
        &ctx,
        Arc::new(proj),
        &[Task::Cop(table_cop_task(&ctx, 8.0))],
    )
    .unwrap();
    let Task::Cop(cop) = &t else { panic!("{t:?}") };
    assert_eq!(
        cop.table_plan.as_ref().unwrap().kind(),
        PhysicalKind::Projection
    );

    // Projection over an empty root task keeps it empty.
    let mut root = RootTask::default();
    root.set_plan(table_scan(&ctx, 0.0));
    root.set_empty(true);
    let proj = PhysicalProjection::default().init(&ctx, stats(0.0), 0, Vec::new());
    let t = attach2_task(&ctx, Arc::new(proj), &[Task::Root(root.clone())]).unwrap();
    let Task::Root(r) = &t else { panic!() };
    assert!(r.is_empty());

    // Sort attaches to a copy; a NominalSort of columns only returns the task itself.
    let sort = PhysicalSort::default().init(&ctx, stats(0.0), 0, Vec::new());
    let t = attach2_task(&ctx, Arc::new(sort), &[Task::Root(root.clone())]).unwrap();
    let Task::Root(r) = &t else { panic!() };
    assert_eq!(r.get_plan().unwrap().kind(), PhysicalKind::Sort);
    assert!(!r.is_empty());
    let ns = NominalSort {
        only_column: true,
        ..Default::default()
    }
    .init(&ctx, stats(0.0), 0, Vec::new());
    let t = attach2_task(&ctx, Arc::new(ns), &[Task::Root(root.clone())]).unwrap();
    let Task::Root(r) = &t else { panic!() };
    assert_eq!(r.get_plan().unwrap().kind(), PhysicalKind::TableScan);
    assert!(r.is_empty(), "the task itself, not a copy");
}

#[test]
fn enforce_property_adds_a_root_sort() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let prop = PhysicalProperty {
        task_tp: RootTaskType,
        sort_items: vec![SortItem {
            col: col(2),
            desc: true,
        }],
        ..Default::default()
    };
    let t = enforce_property(&prop, Task::Cop(table_cop_task(&ctx, 7.0)), &ctx).unwrap();
    let p = root_plan(&t);
    assert_eq!(
        kinds(p),
        [
            PhysicalKind::Sort,
            PhysicalKind::TableReader,
            PhysicalKind::TableScan
        ]
    );
    let sort = p.as_any().downcast_ref::<PhysicalSort>().unwrap();
    assert!(sort.by_items[0].desc);
    assert_eq!(p.stats_info().unwrap().row_count, 7.0);
    // No sort items: the task as is.
    let t = enforce_property(
        &PhysicalProperty::default(),
        Task::Cop(table_cop_task(&ctx, 7.0)),
        &ctx,
    )
    .unwrap();
    assert!(matches!(t, Task::Cop(_)));
}

#[test]
fn paging_cost_and_rows() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut sel = PhysicalSelection::default().init(&ctx, stats(10.0), 0, Vec::new());
    sel.set_children(vec![table_scan(&ctx, 100.0)]);
    assert_eq!(extract_rows(&sel), 100.0);
    // seekCnt(10) = 1 (minPagingSize 128), selectivity 0.1:
    // max((1*seek + 10*cpu) * 0.1 - seek, 0).
    let seek = ctx.vars.get_seek_factor(None);
    let cpu = ctx.vars.get_cpu_factor();
    let want = ((seek + 10.0 * cpu) * 0.1 - seek).max(0.0);
    assert_eq!(calc_paging_cost(&ctx, &sel, 10), want);
    assert_eq!(calc_paging_cost(&ctx, &sel, 0), 0.0);
}

#[test]
fn match_items_and_order_by_props() {
    let by = vec![
        ByItems {
            expr: col_expr(&col(1)),
            desc: false,
        },
        ByItems {
            expr: col_expr(&col(2)),
            desc: true,
        },
    ];
    let prop = get_prop_by_order_by_items(&by).unwrap();
    assert_eq!(prop.sort_items.len(), 2);
    assert!(match_items(&prop, &by));
    assert!(match_items(&PhysicalProperty::default(), &by));
    let mut prefix = prop.clone();
    prefix.sort_items.truncate(1);
    assert!(match_items(&prefix, &by));
    assert!(!match_items(&prop, &by[..1]));
    let mut wrong = prop.clone();
    wrong.sort_items[1].desc = false;
    assert!(!match_items(&wrong, &by));
    let consts = vec![ByItems {
        expr: Arc::new(Expr::Constant(tidb_expression::constant::new_one())),
        desc: false,
    }];
    assert!(get_prop_by_order_by_items(&consts).is_none());
}

/// A logical `op` over `child`, with `rows` derived rows.
fn with_child(ctx: &mut PlanCtx<'_>, op: Box<dyn LogicalPlan>, child: PlanId, rows: f64) -> PlanId {
    let id = ctx.arena.alloc(op);
    let p = ctx.arena.get_mut(id);
    p.set_children(vec![child]);
    p.base_mut().plan.set_stats(stats(rows));
    id
}

fn dual(ctx: &mut PlanCtx<'_>) -> PlanId {
    let mut d = LogicalTableDual::init(ctx, 0);
    d.sp.set_schema(Some(new_schema(vec![col(1), col(2)])));
    d.base.plan.set_stats(stats(1.0));
    ctx.arena.alloc(Box::new(d))
}

fn data_source(ctx: &mut PlanCtx<'_>) -> PlanId {
    let mut ds = DataSource::init(
        ctx,
        Arc::new(TableInfo::default()),
        CIStr::new("test"),
        Vec::new(),
        new_schema(vec![col(1), col(2)]),
        0,
    );
    ds.possible_access_paths = vec![AccessPath {
        store_type: kv::TiKV,
        ..Default::default()
    }];
    ds.base.plan.set_stats(stats(1000.0));
    ctx.arena.alloc(Box::new(ds))
}

fn task_types(plans: &[PhysicalPlanRef]) -> Vec<(PhysicalKind, isize)> {
    plans
        .iter()
        .map(|p| (p.kind(), p.get_child_req_props(0).unwrap().task_tp.0))
        .collect()
}

#[test]
fn exhaust_limit() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let d = dual(&mut ctx);
    let op = Box::new(LogicalLimit::init(1, 2, &ctx, 0));
    let limit = with_child(&mut ctx, op, d, 1.0);
    let (plans, hint_can_work) =
        exhaust_physical_plans(&mut ctx, limit, &PhysicalProperty::default()).unwrap();
    assert!(hint_can_work);
    // The dual cannot go to TiKV: the root candidate is added; no TiFlash path.
    assert_eq!(
        task_types(&plans),
        [
            (PhysicalKind::Limit, CopSingleReadTaskType.0),
            (PhysicalKind::Limit, CopMultiReadTaskType.0),
            (PhysicalKind::Limit, RootTaskType.0)
        ]
    );
    let l = plans[0].as_any().downcast_ref::<PhysicalLimit>().unwrap();
    assert_eq!((l.offset, l.count), (1, 2));
    assert_eq!(plans[0].get_child_req_props(0).unwrap().expected_cnt, 3.0);
    assert_eq!(plans[0].schema().len(), 2);
    // A sort property cannot be provided by a limit.
    let sorted = PhysicalProperty {
        sort_items: vec![SortItem {
            col: col(1),
            desc: false,
        }],
        ..Default::default()
    };
    let (plans, _) = exhaust_physical_plans(&mut ctx, limit, &sorted).unwrap();
    assert!(plans.is_empty());

    // Over a TiKV data source the limit is always pushed: no root candidate.
    let ds = data_source(&mut ctx);
    let op = Box::new(LogicalLimit::init(0, 2, &ctx, 0));
    let limit = with_child(&mut ctx, op, ds, 2.0);
    let (plans, _) = exhaust_physical_plans(&mut ctx, limit, &PhysicalProperty::default()).unwrap();
    assert_eq!(
        task_types(&plans),
        [
            (PhysicalKind::Limit, CopSingleReadTaskType.0),
            (PhysicalKind::Limit, CopMultiReadTaskType.0)
        ]
    );
}

#[test]
fn exhaust_sort() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let d = dual(&mut ctx);
    let by = vec![ByItems {
        expr: col_expr(&col(1)),
        desc: false,
    }];
    let op = Box::new(LogicalSort::init(by, &ctx, 0));
    let sort = with_child(&mut ctx, op, d, 100.0);
    let prop = PhysicalProperty {
        task_tp: RootTaskType,
        expected_cnt: 10.0,
        ..Default::default()
    };
    let (plans, _) = exhaust_physical_plans(&mut ctx, sort, &prop).unwrap();
    assert_eq!(plans.len(), 2);
    assert_eq!(plans[0].kind(), PhysicalKind::Sort);
    let child = plans[0].get_child_req_props(0).unwrap();
    assert!(child.reject_sort);
    assert_eq!(child.expected_cnt, f64::MAX);
    assert_eq!(plans[0].stats_info().unwrap().row_count, 10.0);
    assert_eq!(plans[1].kind(), PhysicalKind::NominalSort);
    let ns = plans[1].as_any().downcast_ref::<NominalSort>().unwrap();
    assert!(ns.only_column);
    let child = plans[1].get_child_req_props(0).unwrap();
    assert_eq!(child.sort_items.len(), 1);
    assert_eq!(child.expected_cnt, 10.0);
    // A cop property: no candidate.
    let cop = PhysicalProperty {
        task_tp: CopSingleReadTaskType,
        ..Default::default()
    };
    assert!(
        exhaust_physical_plans(&mut ctx, sort, &cop)
            .unwrap()
            .0
            .is_empty()
    );
}

#[test]
fn exhaust_top_n_over_a_data_source() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let ds = data_source(&mut ctx);
    let by = vec![ByItems {
        expr: col_expr(&col(1)),
        desc: false,
    }];
    let op = Box::new(LogicalTopN::init(by, 0, 10, &ctx, 0));
    let top_n = with_child(&mut ctx, op, ds, 10.0);
    let (plans, _) = exhaust_physical_plans(&mut ctx, top_n, &PhysicalProperty::default()).unwrap();
    // TopN: below the push-down threshold (100) and pushable to TiKV: no root candidate; the
    // extra advisory candidate on the multi-read task; MPP allowed by default. Then the
    // limits of the ordered child.
    assert_eq!(
        task_types(&plans),
        [
            (PhysicalKind::TopN, CopSingleReadTaskType.0),
            (PhysicalKind::TopN, CopMultiReadTaskType.0),
            (PhysicalKind::TopN, CopMultiReadTaskType.0),
            (PhysicalKind::TopN, MppTaskType.0),
            (PhysicalKind::Limit, CopSingleReadTaskType.0),
            (PhysicalKind::Limit, CopMultiReadTaskType.0)
        ]
    );
    assert!(
        plans[1]
            .get_child_req_props(0)
            .unwrap()
            .advisory_sort_items
            .is_empty()
    );
    assert_eq!(
        plans[2]
            .get_child_req_props(0)
            .unwrap()
            .advisory_sort_items
            .len(),
        1
    );
    let limit_prop = plans[4].get_child_req_props(0).unwrap();
    assert_eq!(limit_prop.sort_items.len(), 1);
    assert_eq!(limit_prop.expected_cnt, 10.0);
    // A required order the TopN does not give: no candidate.
    let other = PhysicalProperty {
        sort_items: vec![SortItem {
            col: col(2),
            desc: false,
        }],
        ..Default::default()
    };
    assert!(
        exhaust_physical_plans(&mut ctx, top_n, &other)
            .unwrap()
            .0
            .is_empty()
    );
}

#[test]
fn safe_clone_recovers_a_panic() {
    #[derive(Clone, Default)]
    struct Boom {
        base: crate::physicalop::BasePhysicalPlan,
    }
    impl PhysicalPlan for Boom {
        crate::physical_plan_boilerplate!(TableDual);
        fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
            panic!("boom");
        }
    }
    let err = safe_clone(&Boom::default()).unwrap_err();
    assert_eq!(err.to_string(), "boom");
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let c = safe_clone(table_scan(&ctx, 1.0).as_ref()).unwrap();
    assert_eq!(c.kind(), PhysicalKind::TableScan);
}

#[test]
fn clones_follow_go() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut sel = PhysicalSelection {
        conditions: vec![col_expr(&col(1))].into(),
        from_data_source: true,
        ..Default::default()
    }
    .init(&ctx, stats(1.0), 0, Vec::new());
    sel.set_children(vec![table_scan(&ctx, 1.0)]);
    let c = sel.clone_plan().unwrap();
    let c = c.as_any().downcast_ref::<PhysicalSelection>().unwrap();
    assert!(
        !c.from_data_source,
        "Go's Clone does not copy fromDataSource"
    );
    assert_eq!(c.conditions.len(), 1);
    assert_eq!(c.children().len(), 1);
    assert!(!Arc::ptr_eq(&c.children()[0], &sel.children()[0]));

    let mut reader = PhysicalTableReader {
        table_plan: Some(table_scan(&ctx, 1.0)),
        plan_part_info: Some(Arc::new(PhysPlanPartInfo::default())),
        ..Default::default()
    }
    .init(&ctx, 0);
    reader.set_stats(stats(1.0));
    let c = reader.clone_plan().unwrap();
    let c = c.as_any().downcast_ref::<PhysicalTableReader>().unwrap();
    assert_eq!(c.table_plans.len(), 1);
    assert!(
        c.plan_part_info.is_none(),
        "Go's Clone leaves PlanPartInfo nil"
    );
    assert_eq!(c.schema().len(), 2);
}

#[test]
fn collect_plan_stats_version_reads_the_scans() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut ts = PhysicalTableScan {
        table: Arc::new(TableInfo {
            name: CIStr::new("T1"),
            ..Default::default()
        }),
        ..Default::default()
    }
    .init(&ctx, 0);
    ts.set_stats(Some(Arc::new(StatsInfo {
        stats_version: 7,
        ..Default::default()
    })));
    ts.set_schema(Schema::default());
    let reader = PhysicalTableReader {
        table_plan: Some(Arc::new(ts)),
        ..Default::default()
    }
    .init(&ctx, 0);
    let mut m = std::collections::HashMap::new();
    collect_plan_stats_version(&reader, &mut m);
    assert_eq!(m.get("T1"), Some(&7));
}

#[test]
fn group_ranges_by_cols_deterministic_order() {
    use crate::core::find_best_task::group_ranges_by_cols;
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::new_int_datum;

    let mk = |a: i64, b: i64| Range {
        low_val: vec![new_int_datum(a), new_int_datum(b)],
        high_val: vec![new_int_datum(a), new_int_datum(b + 10)],
        collators: vec![
            tidb_types::collate::get_binary_collator(),
            tidb_types::collate::get_binary_collator(),
        ],
        ..Default::default()
    };

    // Empty input -> empty output.
    assert!(group_ranges_by_cols(&[], &[0]).unwrap().is_empty());

    // Multi-group deterministic first-appearance order: 2, 1, 3.
    let ranges = vec![mk(2, 10), mk(1, 5), mk(2, 20), mk(3, 1), mk(1, 7)];
    let groups = group_ranges_by_cols(&ranges, &[0]).unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].len(), 2);
    assert_eq!(groups[0][0].low_val[0].get_int64(), 2);
    assert_eq!(groups[0][0].low_val[1].get_int64(), 10);
    assert_eq!(groups[0][1].low_val[1].get_int64(), 20);
    assert_eq!(groups[1].len(), 2);
    assert_eq!(groups[1][0].low_val[0].get_int64(), 1);
    assert_eq!(groups[1][0].low_val[1].get_int64(), 5);
    assert_eq!(groups[1][1].low_val[1].get_int64(), 7);
    assert_eq!(groups[2].len(), 1);
    assert_eq!(groups[2][0].low_val[0].get_int64(), 3);

    // Grouping by multiple columns [0, 1] separates distinct (a, b) pairs.
    let multi = group_ranges_by_cols(&[mk(2, 10), mk(2, 20), mk(2, 10)], &[0, 1]).unwrap();
    assert_eq!(multi.len(), 2);
    assert_eq!(multi[0].len(), 2);
    assert_eq!(multi[1].len(), 1);

    // Single group preserves all ranges in order.
    let single = group_ranges_by_cols(&[mk(5, 1), mk(5, 2)], &[0]).unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].len(), 2);
}

#[test]
fn adjust_row_count_for_index_scan_by_limit_matches_go() {
    use crate::cardinality::cross_estimation::adjust_row_count_for_index_scan_by_limit;
    use crate::util::AccessPath;
    use tidb_statistics::table::pseudo_table;

    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let tbl_info = TableInfo {
        id: 1,
        name: CIStr::new("t"),
        ..Default::default()
    };
    let stats_tbl = pseudo_table(&tbl_info, false, false);
    let ds_stats = |rows: f64| StatsInfo {
        row_count: rows,
        ..Default::default()
    };

    // Normal adjustment without filters: min(100, 10) = 10.
    let path = AccessPath {
        count_after_access: 100.0,
        ..Default::default()
    };
    let got = adjust_row_count_for_index_scan_by_limit(
        &ctx,
        &ds_stats(100.0),
        &ds_stats(100.0),
        &stats_tbl,
        &path,
        10.0,
        false,
    )
    .unwrap();
    assert_eq!(got, 10.0);

    // 0/0 produces NaN; Go's math.Min(NaN, 0.0) returns NaN (not 0.0 like Rust f64::min).
    let zero_path = AccessPath {
        count_after_access: 0.0,
        ..Default::default()
    };
    let got_nan = adjust_row_count_for_index_scan_by_limit(
        &ctx,
        &ds_stats(0.0),
        &ds_stats(0.0),
        &stats_tbl,
        &zero_path,
        10.0,
        false,
    )
    .unwrap();
    assert!(
        got_nan.is_nan(),
        "Go math.Min(NaN, 0) must return NaN, got {got_nan}"
    );

    // With table filters and positive order_ratio: exercises the M-FMA branch.
    let filter_path = AccessPath {
        count_after_access: 1000.0,
        count_after_index: 500.0,
        table_filters: vec![col_expr(&col(1))],
        ..Default::default()
    };
    let mut vars_ratio = session();
    vars_ratio.correlation_exp_factor = 0;
    vars_ratio.opt_ordering_idx_sel_ratio = 0.25;
    let ctx_ratio = ctx_of(&mut vars_ratio);
    let got_fma = adjust_row_count_for_index_scan_by_limit(
        &ctx_ratio,
        &ds_stats(100.0),
        &ds_stats(1000.0),
        &stats_tbl,
        &filter_path,
        10.0,
        false,
    )
    .unwrap();
    // sel = 100 / 1000 = 0.1; base = min(10 / 0.1 / 1.0, 1000) = 100;
    // row_count += (1000 - 100) * 0.25 = 100 + 225 = 325.
    assert!((got_fma - 325.0).abs() < 1e-9, "got {got_fma}");
}

#[test]
fn physical_index_scan_to_pb_and_check_cover_index() {
    use crate::core::plan_to_pb::check_cover_index;
    use tidb_model::{IndexColumn, IndexInfo};
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::planctx::BuildPBContext;
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::{Datum, new_int_datum};

    let mut vars = session();
    let ctx = ctx_of(&mut vars);

    let idx_info = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("uk_a"),
        unique: true,
        columns: Some(vec![IndexColumn {
            name: CIStr::new("a"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        ..Default::default()
    });
    let non_unique_idx = IndexInfo {
        unique: false,
        ..(*idx_info).clone()
    };
    // 2-column unique index queried by only 1 column (prefix of composite unique key) -> false.
    let composite_uk = IndexInfo {
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("a"),
                offset: 1,
                length: UnspecifiedLength,
                ..Default::default()
            },
            IndexColumn {
                name: CIStr::new("b"),
                offset: 2,
                length: UnspecifiedLength,
                ..Default::default()
            },
        ]),
        ..(*idx_info).clone()
    };

    let pt_range = Range {
        low_val: vec![new_int_datum(5)],
        high_val: vec![new_int_datum(5)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let non_pt_range = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(10)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let null_range = Range {
        low_val: vec![Datum::default()],
        high_val: vec![new_int_datum(5)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let high_null_range = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![Datum::default()],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    assert!(!check_cover_index(
        &non_unique_idx,
        std::slice::from_ref(&pt_range)
    ));
    assert!(check_cover_index(
        &idx_info,
        std::slice::from_ref(&pt_range)
    ));
    assert!(check_cover_index(&idx_info, &[non_pt_range]));
    assert!(!check_cover_index(
        &composite_uk,
        std::slice::from_ref(&pt_range)
    ));
    assert!(!check_cover_index(&idx_info, &[null_range]));
    assert!(!check_cover_index(&idx_info, &[high_null_range]));

    // ToPB wire bytes: ExecutorId must remain unset (None), fine-grained shuffle fields set to 0.
    let col_a_info = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("a"),
        state: tidb_model::StatePublic,
        field_type: new_field_type(TypeLonglong),
        ..Default::default()
    });
    let mut is = PhysicalIndexScan {
        table: Arc::new(TableInfo {
            id: 42,
            name: CIStr::new("t"),
            pk_is_handle: true,
            columns: Some(vec![Arc::clone(&col_a_info)]),
            ..Default::default()
        }),
        index: Arc::clone(&idx_info),
        columns: vec![col_a_info].into(),
        ranges: vec![pt_range],
        desc: true,
        ..Default::default()
    }
    .init(&ctx, 0);
    is.set_schema(new_schema(vec![col(2)]));

    let expr_ctx: tidb_sessionctx::exprctx::BuildContextRef =
        Arc::<dyn tidb_expression::context::AggFuncBuildContext>::clone(&ctx.expr_ctx);
    let bctx = BuildPBContext {
        expr_ctx,
        client: Arc::new(MockClient),
        tiflash_fast_scan: false,
        tiflash_fine_grained_shuffle_batch_size: 0,
        group_concat_max_len: 1024,
        in_explain_stmt: false,
        warn_handler: None,
        extra_warnghandler: None,
        corr_values: None,
    };
    let exec = is.to_pb(&bctx, kv::TiKV).unwrap();
    assert_eq!(exec.get_tp(), tipb::ExecType::TypeIndexScan);
    assert!(
        !exec.has_executor_id(),
        "PhysicalIndexScan::to_pb must leave executor_id unset"
    );
    assert_eq!(exec.get_fine_grained_shuffle_stream_count(), 0);
    assert_eq!(exec.get_fine_grained_shuffle_batch_size(), 0);
    let idx_pb = exec.get_idx_scan();
    assert_eq!(idx_pb.get_table_id(), 42);
    assert_eq!(idx_pb.get_index_id(), 2);
    assert!(idx_pb.get_desc());
    assert!(idx_pb.get_unique());
}

#[test]
fn physical_index_reader_memory_usage_and_resolve_indices() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);

    let c1 = col(10);
    let c2 = col(20);
    let mut is = PhysicalIndexScan {
        table: Arc::new(TableInfo {
            id: 7,
            name: CIStr::new("t"),
            ..Default::default()
        }),
        data_source_schema: Some(new_schema(vec![Arc::clone(&c1)])),
        ..Default::default()
    }
    .init(&ctx, 0);
    is.set_schema(new_schema(vec![Arc::clone(&c1), Arc::clone(&c2)]));
    is.set_stats(Some(Arc::new(StatsInfo {
        stats_version: 11,
        ..Default::default()
    })));
    let scan_mem = is.memory_usage();
    let is_ref: PhysicalPlanRef = Arc::new(is);

    // MemoryUsage matches Go physical_plans.go:428-445: sums sp + IndexPlans + OutputColumns
    // (discarding index_plan.memory_usage()). PhysicalIndexReader::init sets schema and
    // output_columns from is.data_source_schema.
    let mut reader = PhysicalIndexReader {
        index_plan: Some(Arc::clone(&is_ref)),
        ..Default::default()
    }
    .init(&ctx, 0);
    assert_eq!(reader.output_columns.len(), 1);
    let base_mem = reader.sp.memory_usage() + reader.output_columns[0].memory_usage();
    assert_eq!(reader.memory_usage(), base_mem + scan_mem);
    reader.index_plans.clear();
    assert_eq!(reader.memory_usage(), base_mem);

    // collect_plan_stats_version walks IndexReader -> IndexScan.
    let mut ver_map = std::collections::HashMap::new();
    collect_plan_stats_version(&reader, &mut ver_map);
    assert_eq!(ver_map.get("t"), Some(&11));

    // ResolveIndices: when index_plan is IndexScan, reader schema Index is NOT copied from
    // index_plan; output_columns resolves via virtual_expr fallback when a duplicate virtual
    // expression column (ScalarFunction) exists in index_plan.schema().
    let virt_fn = tidb_expression::scalar_function::new_function(
        &*ctx.expr_ctx,
        tidb_expression::scalar_function::ast_func::Plus,
        new_field_type(TypeLonglong),
        vec![
            col_expr(&c1),
            Arc::new(Expr::Constant(tidb_expression::new_one())),
        ],
    )
    .unwrap();
    let mut idx_virt_col = (*col(20)).clone();
    idx_virt_col.virtual_expr = Some(Arc::clone(&virt_fn));
    let mut is_virt = PhysicalIndexScan {
        table: Arc::new(TableInfo {
            id: 7,
            name: CIStr::new("t"),
            ..Default::default()
        }),
        data_source_schema: Some(new_schema(vec![Arc::clone(&c1)])),
        ..Default::default()
    }
    .init(&ctx, 0);
    is_virt.set_schema(new_schema(vec![Arc::clone(&c1), Arc::new(idx_virt_col)]));
    let mut out_virt_col = (*col(99)).clone();
    out_virt_col.virtual_expr = Some(virt_fn);
    let mut r_scan = PhysicalIndexReader {
        index_plan: Some(Arc::new(is_virt)),
        ..Default::default()
    }
    .init(&ctx, 0);
    r_scan.output_columns = vec![Arc::new(out_virt_col)].into();
    let mut s_col = (*c1).clone();
    s_col.index = 7;
    r_scan
        .sp
        .set_schema(Some(new_schema(vec![Arc::new(s_col)])));
    r_scan.resolve_indices(&ctx).unwrap();
    assert_eq!(r_scan.index_plans.len(), 1);
    assert_eq!(r_scan.schema().columns[0].index, 7);
    assert_eq!(
        r_scan.output_columns[0].index, 1,
        "virtual_expr fallback resolves to duplicate column at index 1 in index_plan schema"
    );

    // ResolveIndices: when index_plan is Projection, reader schema copies resolved Index.
    let mut proj = PhysicalProjection {
        exprs: vec![col_expr(&c2)].into(),
        ..Default::default()
    }
    .init(&ctx, stats(1.0), 0, Vec::new());
    proj.set_children(vec![Arc::clone(&is_ref)]);
    proj.set_schema(new_schema(vec![Arc::clone(&c2)]));
    let mut r_proj = PhysicalIndexReader {
        index_plan: Some(Arc::new(proj)),
        ..Default::default()
    }
    .init(&ctx, 0);
    let mut r_proj_col = (*c2).clone();
    r_proj_col.index = 99;
    r_proj
        .sp
        .set_schema(Some(new_schema(vec![Arc::new(r_proj_col)])));
    r_proj.resolve_indices(&ctx).unwrap();
    assert_eq!(r_proj.schema().columns[0].index, 0);
    assert_eq!(r_proj.output_columns[0].index, 0);
}

#[test]
fn is_point_get_with_pk_or_unique_key_by_auto_commit_readers() {
    use crate::core::common_plans::is_point_get_with_pk_or_unique_key_by_auto_commit;
    use tidb_model::{IndexColumn, IndexInfo};
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::new_int_datum;

    let mut vars = session();
    vars.set_status_flag(tidb_base::mysql::ServerStatusAutocommit, true);
    let ctx = ctx_of(&mut vars);

    let pt = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(1)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let rng = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(2)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let uk = Arc::new(IndexInfo {
        unique: true,
        columns: Some(vec![IndexColumn {
            name: CIStr::new("a"),
            offset: 0,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        ..Default::default()
    });
    let non_uk = Arc::new(IndexInfo {
        unique: false,
        ..(*uk).clone()
    });

    // Unique index point scan -> true; non-unique -> false; unique range -> false.
    let mk_idx_reader = |idx: Arc<IndexInfo>, ranges: Vec<Range>| -> PhysicalPlanRef {
        let mut is = PhysicalIndexScan {
            index: idx,
            ranges,
            ..Default::default()
        }
        .init(&ctx, 0);
        is.set_schema(new_schema(vec![col(1)]));
        Arc::new(
            PhysicalIndexReader {
                index_plan: Some(Arc::new(is)),
                ..Default::default()
            }
            .init(&ctx, 0),
        )
    };
    let uk_pt_reader = mk_idx_reader(Arc::clone(&uk), vec![pt.clone()]);
    assert!(is_point_get_with_pk_or_unique_key_by_auto_commit(ctx.vars, &*uk_pt_reader).unwrap());
    let non_uk_reader = mk_idx_reader(non_uk, vec![pt.clone()]);
    assert!(!is_point_get_with_pk_or_unique_key_by_auto_commit(ctx.vars, &*non_uk_reader).unwrap());
    let uk_rng_reader = mk_idx_reader(uk, vec![rng.clone()]);
    assert!(!is_point_get_with_pk_or_unique_key_by_auto_commit(ctx.vars, &*uk_rng_reader).unwrap());

    // Projection wrapping unique IndexReader -> true.
    let mut proj = PhysicalProjection::default().init(&ctx, stats(1.0), 0, Vec::new());
    proj.set_children(vec![Arc::clone(&uk_pt_reader)]);
    assert!(is_point_get_with_pk_or_unique_key_by_auto_commit(ctx.vars, &proj).unwrap());

    // TableReader: int PK point -> true; range -> false; 2-col common handle with 1-col point -> false.
    let mk_tbl_reader = |common_handle: bool, ranges: Vec<Range>| -> PhysicalPlanRef {
        let indices = if common_handle {
            Some(vec![Arc::new(IndexInfo {
                primary: true,
                unique: true,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("a"),
                        offset: 0,
                        length: UnspecifiedLength,
                        ..Default::default()
                    },
                    IndexColumn {
                        name: CIStr::new("b"),
                        offset: 1,
                        length: UnspecifiedLength,
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            })])
        } else {
            None
        };
        let mut ts = PhysicalTableScan {
            table: Arc::new(TableInfo {
                pk_is_handle: !common_handle,
                is_common_handle: common_handle,
                indices,
                ..Default::default()
            }),
            ranges,
            ..Default::default()
        }
        .init(&ctx, 0);
        ts.set_schema(new_schema(vec![col(1)]));
        Arc::new(
            PhysicalTableReader {
                table_plan: Some(Arc::new(ts)),
                ..Default::default()
            }
            .init(&ctx, 0),
        )
    };
    assert!(
        is_point_get_with_pk_or_unique_key_by_auto_commit(
            ctx.vars,
            &*mk_tbl_reader(false, vec![pt.clone()])
        )
        .unwrap()
    );
    assert!(
        !is_point_get_with_pk_or_unique_key_by_auto_commit(
            ctx.vars,
            &*mk_tbl_reader(false, vec![rng])
        )
        .unwrap()
    );
    assert!(
        !is_point_get_with_pk_or_unique_key_by_auto_commit(
            ctx.vars,
            &*mk_tbl_reader(true, vec![pt])
        )
        .unwrap()
    );
    let pt2 = Range {
        low_val: vec![new_int_datum(1), new_int_datum(2)],
        high_val: vec![new_int_datum(1), new_int_datum(2)],
        collators: vec![
            tidb_types::collate::get_binary_collator(),
            tidb_types::collate::get_binary_collator(),
        ],
        ..Default::default()
    };
    assert!(
        is_point_get_with_pk_or_unique_key_by_auto_commit(
            ctx.vars,
            &*mk_tbl_reader(true, vec![pt2])
        )
        .unwrap()
    );
}

#[test]
fn match_property_group_ranges_guards() {
    use crate::core::find_best_task::match_property;
    use crate::property::{
        PhysicalProperty, PropMatched, PropMatchedNeedMergeSort, PropNotMatched, SortItem,
    };
    use crate::util::path::AccessPath;
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::new_int_datum;

    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let c_a = col(1);
    let c_b = col(2);
    let ds = DataSource::init(
        &ctx,
        Arc::new(TableInfo::default()),
        CIStr::new("test"),
        Vec::new(),
        new_schema(vec![Arc::clone(&c_a), Arc::clone(&c_b)]),
        0,
    );
    let prop = PhysicalProperty {
        sort_items: vec![SortItem {
            col: Arc::clone(&c_b),
            desc: false,
        }],
        ..Default::default()
    };
    let make_path = |n_points: usize| -> AccessPath {
        let mut ranges = Vec::with_capacity(n_points);
        for i in 0..n_points {
            let d = new_int_datum((i * 2) as i64);
            ranges.push(Range {
                low_val: vec![d.clone(), new_int_datum(0)],
                high_val: vec![d, new_int_datum(100)],
                collators: vec![
                    tidb_types::collate::get_binary_collator(),
                    tidb_types::collate::get_binary_collator(),
                ],
                ..Default::default()
            });
        }
        AccessPath {
            ranges,
            idx_cols: vec![Arc::clone(&c_a), Arc::clone(&c_b)],
            idx_col_lens: vec![UnspecifiedLength, UnspecifiedLength],
            eq_cond_count: 0,
            ..Default::default()
        }
    };

    // Empty ranges: trivially all-point loop, but Go keeps PropMatched without setting group fields.
    let mut empty = make_path(0);
    assert_eq!(
        match_property(&ds, &ctx, &mut empty, &prop).unwrap(),
        PropMatched
    );
    assert!(empty.grouped_ranges.is_empty());
    assert!(empty.group_by_col_idxs.is_empty());

    // 2048 distinct groups: matched with merge sort.
    let mut at_cap = make_path(2048);
    assert_eq!(
        match_property(&ds, &ctx, &mut at_cap, &prop).unwrap(),
        PropMatchedNeedMergeSort
    );
    assert_eq!(at_cap.grouped_ranges.len(), 2048);
    assert_eq!(at_cap.group_by_col_idxs, vec![0]);

    // 2049 distinct groups: exceeds maxGroupCount (2048) -> PropNotMatched, fields untouched.
    let mut over_cap = make_path(2049);
    assert_eq!(
        match_property(&ds, &ctx, &mut over_cap, &prop).unwrap(),
        PropNotMatched
    );
    assert!(over_cap.grouped_ranges.is_empty());
    assert!(over_cap.group_by_col_idxs.is_empty());
}

#[test]
fn physical_index_lookup_and_local_lookup_unit_parity() {
    use crate::core::physical_plans::{
        PhysicalIndexLookUpReader, PhysicalLocalIndexLookUp, add_extra_phys_tbl_id_column,
        build_push_down_index_look_up_plan, collect_plan_stats_version,
    };
    use crate::util::path::{
        INDEX_LOOK_UP_PUSH_DOWN_BY_HINT, INDEX_LOOK_UP_PUSH_DOWN_BY_SYS_VAR,
        INDEX_LOOK_UP_PUSH_DOWN_NONE,
    };
    use std::collections::HashMap;
    use std::sync::atomic::Ordering;
    use tidb_model::{ExtraHandleID, ExtraPhysTblID, IndexInfo, PartitionInfo};
    use tidb_sessionctx::planctx::BuildPBContext;

    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let c1 = col(1);
    let c2 = col(2);
    let mut is = PhysicalIndexScan {
        table: Arc::new(TableInfo {
            name: CIStr::new("t_lu"),
            ..Default::default()
        }),
        index: Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_c1"),
            ..Default::default()
        }),
        data_source_schema: Some(new_schema(vec![Arc::clone(&c1), Arc::clone(&c2)])),
        ..Default::default()
    }
    .init(&ctx, 0);
    is.set_schema(new_schema(vec![Arc::clone(&c1)]));
    is.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        stats_version: 77,
        ..Default::default()
    })));
    let is_ref: PhysicalPlanRef = Arc::new(is);

    let mut ts = PhysicalTableScan {
        table: Arc::new(TableInfo {
            name: CIStr::new("t_lu"),
            ..Default::default()
        }),
        ..Default::default()
    }
    .init(&ctx, 0);
    ts.set_schema(new_schema(vec![Arc::clone(&c1), Arc::clone(&c2)]));
    ts.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        stats_version: 88,
        ..Default::default()
    })));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    // 1. Standard IndexLookUpReader: Init sets table_plans[0].is_child_of_index_look_up = true
    // without CoW splitting table_plan and table_plans[0].
    let reader = PhysicalIndexLookUpReader {
        index_plan: Some(Arc::clone(&is_ref)),
        table_plan: Some(Arc::clone(&ts_ref)),
        expected_cnt: 100,
        ..Default::default()
    }
    .init(&ctx, 0, INDEX_LOOK_UP_PUSH_DOWN_NONE);
    assert!(!reader.index_look_up_push_down);
    assert!(Arc::ptr_eq(
        reader.table_plan.as_ref().unwrap(),
        &reader.table_plans[0]
    ));
    assert!(
        reader.table_plans[0]
            .as_any()
            .downcast_ref::<PhysicalTableScan>()
            .unwrap()
            .is_child_of_index_look_up
    );
    assert!(reader.index_plans_un_nature_orders.is_empty());
    reader.load_table_stats(&ctx).unwrap();
    assert!(
        ctx.vars
            .stmt_ctx()
            .get_used_stats_info(false)
            .and_then(|u| u.get_used_info(0))
            .is_some()
    );

    // collect_plan_stats_version walks index_plan only (77, not table_plan 88).
    let mut sv = HashMap::new();
    collect_plan_stats_version(&reader, &mut sv);
    assert_eq!(sv.get("t_lu"), Some(&77));

    // MemoryUsage matches Go formula: sp + 3*1 + part(0) + 8 + 8*uno + index_plan + table_plan.
    let expected_mem = reader.sp.memory_usage()
        + 3
        + 8
        + reader.index_plan.as_ref().unwrap().memory_usage()
        + reader.table_plan.as_ref().unwrap().memory_usage();
    assert_eq!(reader.memory_usage(), expected_mem);

    // Clone copies structure and resets paging / keep_order / expected_cnt per Go.
    reader.paging.store(true, Ordering::Relaxed);
    let cloned = reader.clone_plan().unwrap();
    let cloned_r = cloned
        .as_any()
        .downcast_ref::<PhysicalIndexLookUpReader>()
        .unwrap();
    assert!(!cloned_r.paging.load(Ordering::Relaxed));
    assert_eq!(cloned_r.expected_cnt, 0);

    // 2. Push-down IndexLookUpReader -> PhysicalLocalIndexLookUp inside index_plan tree.
    let mut pushed = PhysicalIndexLookUpReader {
        index_plan: Some(Arc::clone(&is_ref)),
        table_plan: Some(Arc::clone(&ts_ref)),
        ..Default::default()
    }
    .init(&ctx, 0, INDEX_LOOK_UP_PUSH_DOWN_BY_SYS_VAR);
    assert!(pushed.index_look_up_push_down);
    assert_eq!(
        pushed.index_plan.as_ref().unwrap().kind(),
        PhysicalKind::LocalIndexLookUp
    );
    assert_eq!(pushed.index_plans.len(), 3);
    assert_eq!(pushed.index_plans[0].kind(), PhysicalKind::IndexScan);
    assert_eq!(pushed.index_plans[1].kind(), PhysicalKind::TableScan);
    assert_eq!(pushed.index_plans[2].kind(), PhysicalKind::LocalIndexLookUp);
    assert_eq!(pushed.index_plans_un_nature_orders.get(&0), Some(&2));
    // table_plan row count is scaled to 0 when pushed down.
    assert_eq!(pushed.table_plan.as_ref().unwrap().stats_count(), 0.0);

    // ResolveIndices on pushed-down IndexLookUpReader syncs PhysicalLocalIndexLookUp.schema()
    // column indices from children[1] (TableRowIDScan), matching Go's shared *Schema (N1 §3.3).
    pushed.resolve_indices(&ctx).unwrap();
    let local_after = pushed
        .index_plan
        .as_ref()
        .unwrap()
        .as_any()
        .downcast_ref::<PhysicalLocalIndexLookUp>()
        .unwrap();
    for (i, col) in local_after.schema().columns.iter().enumerate() {
        assert_eq!(col.index, i as isize);
    }

    // PhysicalLocalIndexLookUp: ToPB omits ExecutorId and KeepOrder; non-TiKV fails.
    let local = pushed
        .index_plan
        .as_ref()
        .unwrap()
        .as_any()
        .downcast_ref::<PhysicalLocalIndexLookUp>()
        .unwrap();
    assert_eq!(local.index_handle_offsets, vec![0]);
    assert_eq!(local.explain_info(&ctx), "index handle offsets:[0]");
    assert_eq!(local.memory_usage(), local.sp.memory_usage() + 24 + 4);
    let expr_ctx: tidb_sessionctx::exprctx::BuildContextRef =
        Arc::<dyn tidb_expression::context::AggFuncBuildContext>::clone(&ctx.expr_ctx);
    let bctx = BuildPBContext {
        expr_ctx,
        client: Arc::new(MockClient),
        tiflash_fast_scan: false,
        tiflash_fine_grained_shuffle_batch_size: 0,
        group_concat_max_len: 1024,
        in_explain_stmt: false,
        warn_handler: None,
        extra_warnghandler: None,
        corr_values: None,
    };
    let pb_exec = local.to_pb(&bctx, kv::TiKV).unwrap();
    assert_eq!(pb_exec.get_tp(), tipb::ExecType::TypeIndexLookUp);
    assert!(!pb_exec.has_executor_id());
    assert_eq!(pb_exec.get_fine_grained_shuffle_stream_count(), 0);
    assert_eq!(pb_exec.get_fine_grained_shuffle_batch_size(), 0);
    assert_eq!(pb_exec.get_index_lookup().get_index_handle_offsets(), &[0]);
    assert!(local.to_pb(&bctx, kv::TiFlash).is_err());

    // 3. keep_order + INDEX_LOOK_UP_PUSH_DOWN_BY_HINT appends Go hint warning and skips push-down.
    let warn_before = ctx.vars.stmt_ctx().warning_count();
    let kept = PhysicalIndexLookUpReader {
        index_plan: Some(Arc::clone(&is_ref)),
        table_plan: Some(Arc::clone(&ts_ref)),
        keep_order: true,
        ..Default::default()
    }
    .init(&ctx, 0, INDEX_LOOK_UP_PUSH_DOWN_BY_HINT);
    assert!(!kept.index_look_up_push_down);
    assert_eq!(ctx.vars.stmt_ctx().warning_count(), warn_before + 1);

    // 4. build_push_down_index_look_up_plan edge cases: trailing ExtraPhysTblID skipped,
    // missing handle returns Err, non-TableScan leaf returns Err (no production panic).
    let mut is_extra = PhysicalIndexScan::default().init(&ctx, 0);
    is_extra.set_schema(new_schema(vec![
        Arc::new(Column {
            id: ExtraHandleID as i64,
            unique_id: 10,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Default::default()
        }),
        Arc::new(Column {
            id: ExtraPhysTblID as i64,
            unique_id: 11,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Default::default()
        }),
    ]));
    let built =
        build_push_down_index_look_up_plan(&ctx, Arc::new(is_extra), &ts_ref, false).unwrap();
    let built_local = built
        .as_any()
        .downcast_ref::<PhysicalLocalIndexLookUp>()
        .unwrap();
    assert_eq!(built_local.index_handle_offsets, vec![0]);

    let mut is_no_handle = PhysicalIndexScan::default().init(&ctx, 0);
    is_no_handle.set_schema(new_schema(vec![Arc::new(Column {
        id: ExtraPhysTblID as i64,
        unique_id: 12,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Default::default()
    })]));
    assert!(
        build_push_down_index_look_up_plan(&ctx, Arc::new(is_no_handle), &ts_ref, false).is_err()
    );
    // Non-TableScan leaf returns Err instead of panicking.
    let bad_leaf: PhysicalPlanRef = Arc::new(PhysicalTableDual::default().init(&ctx, None, 0));
    assert!(
        build_push_down_index_look_up_plan(&ctx, Arc::clone(&is_ref), &bad_leaf, false).is_err()
    );

    // 5. AddExtraPhysTblIDColumn is idempotent, and PhysicalIndexScan::need_extra_output_col.
    let (cols, sch, added) =
        add_extra_phys_tbl_id_column(&ctx, Default::default(), Schema::default());
    assert!(added);
    assert_eq!(cols.len(), 1);
    assert_eq!(sch.len(), 1);
    let (_, _, added_again) = add_extra_phys_tbl_id_column(&ctx, cols, sch);
    assert!(!added_again);

    let mut is_part = PhysicalIndexScan {
        table: Arc::new(TableInfo {
            partition: Some(Box::new(PartitionInfo::default())),
            ..Default::default()
        }),
        index: Arc::new(IndexInfo {
            global: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(is_part.need_extra_output_col(&ctx));
    is_part.index = Arc::new(IndexInfo {
        global: false,
        ..Default::default()
    });
    assert!(!is_part.need_extra_output_col(&ctx));
}

#[test]
fn check_index_lookup_pushdown_supported_all_reasons() {
    use crate::core::planbuilder::check_index_look_up_push_down_supported;
    use tidb_model::{IndexInfo, TableCacheStatusEnable, TempTableLocal};

    let mut vars = session();
    vars.set_system_var("transaction_isolation", "REPEATABLE-READ")
        .unwrap();
    let mut tbl = TableInfo::default();
    let mut idx = IndexInfo::default();

    // Baseline: REPEATABLE-READ, leader read, normal table/index -> supported.
    assert!(check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, false
    ));
    assert_eq!(vars.stmt_ctx().warning_count(), 0);

    // 1. Old common handle version.
    tbl.is_common_handle = true;
    tbl.common_handle_version = 0;
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, false
    ));
    assert_eq!(vars.stmt_ctx().warning_count(), 1);
    tbl.common_handle_version = 1;
    assert!(check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));

    // 2. Global index.
    idx.global = true;
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    idx.global = false;

    // 3. Temp table.
    tbl.temp_table_type = TempTableLocal;
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    tbl.temp_table_type = tidb_model::TempTableNone;

    // 4. Cached table.
    tbl.table_cache_status_type = TableCacheStatusEnable;
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    tbl.table_cache_status_type = tidb_model::TableCacheStatusDisable;

    // 5. MV index.
    idx.mv_index = true;
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    idx.mv_index = false;

    // 6. Isolation != REPEATABLE-READ.
    vars.state.txn_ctx.isolation.clear();
    vars.set_system_var("transaction_isolation", "READ-COMMITTED")
        .unwrap();
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    vars.state.txn_ctx.isolation.clear();
    vars.set_system_var("transaction_isolation", "REPEATABLE-READ")
        .unwrap();

    // 7. Non-leader read.
    vars.stmt_ctx_mut().is_read_only = true;
    vars.set_replica_read(tidb_kv::option::ReplicaReadFollower);
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    vars.set_replica_read(tidb_kv::option::ReplicaReadLeader);

    // 8. Stale read.
    vars.state.txn_ctx.is_staleness = true;
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    vars.state.txn_ctx.is_staleness = false;

    // 9. Historical read (snapshot_ts != 0).
    vars.snapshot_ts = 12345;
    assert!(!check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
    vars.snapshot_ts = 0;
    assert!(check_index_look_up_push_down_supported(
        &mut vars, &tbl, &idx, true
    ));
}

#[test]
fn physical_agg_init_clone_memory_and_boundaries() {
    use crate::core::physical_plans::{BasePhysicalAgg, PhysicalHashAgg, PhysicalStreamAgg};
    use crate::core::task::attach2_task;
    use crate::core::task_base::{MppTask, Task};
    use tidb_expression::aggregation::{AggFunctionMode, new_agg_func_desc};
    use tidb_sessionctx::planctx::BuildPBContext;

    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let c1 = col(1);
    let c1_expr = col_expr(&c1);
    let sum_desc = new_agg_func_desc(&*ctx.expr_ctx, "sum", vec![Arc::clone(&c1_expr)], false)
        .expect("sum desc");
    let count_dist = new_agg_func_desc(&*ctx.expr_ctx, "count", vec![Arc::clone(&c1_expr)], true)
        .expect("count distinct desc");
    let st = stats(42.0);

    // 1. BasePhysicalAgg::init
    let base_init = BasePhysicalAgg {
        agg_funcs: vec![sum_desc.clone(), count_dist.clone()],
        group_by_items: vec![Arc::clone(&c1_expr)],
        ..Default::default()
    }
    .init(&ctx, st.clone(), 0);
    assert_eq!(base_init.sp.base.plan.tp(), "HashAgg");
    assert_eq!(base_init.num_distinct_func(), 1);
    assert!(base_init.get_agg_func_cost_factor(false) > 0.0);
    assert!(base_init.get_agg_func_cost_factor(true) > 0.0);

    // 2. PhysicalHashAgg: init_for_hash, get_pointer, clone_plan, clone_for_plan_cache_with_self, memory_usage, ToPB boundary, MPP boundary
    let mut ha = BasePhysicalAgg {
        agg_funcs: vec![sum_desc.clone(), count_dist.clone()],
        group_by_items: vec![Arc::clone(&c1_expr)],
        ..Default::default()
    }
    .init_for_hash(&ctx, st.clone(), 0, Vec::new());
    ha.set_schema(new_schema(vec![col(10), col(11)]));
    assert_eq!(ha.tp(), "HashAgg");
    assert_eq!(ha.get_pointer().agg_funcs.len(), 2);
    assert!(ha.is_final_agg());
    assert!(ha.memory_usage() > 0);
    assert_eq!(ha.memory_usage(), ha.base_agg.memory_usage());
    let ha_cloned = ha.clone_plan().expect("hash agg clone");
    let ha_cloned_ref = ha_cloned
        .as_any()
        .downcast_ref::<PhysicalHashAgg>()
        .unwrap();
    assert_eq!(ha_cloned_ref.agg_funcs.len(), 2);
    assert_eq!(ha_cloned_ref.group_by_items.len(), 1);
    let ha_pc = ha
        .base_agg
        .clone_for_plan_cache_with_self()
        .expect("plan cache clone");
    assert_eq!(ha_pc.agg_funcs.len(), 2);

    // 3. PhysicalStreamAgg: init_for_stream, get_pointer, clone_plan, memory_usage, ToPB boundary
    let mut partial_sum = sum_desc;
    partial_sum.mode = AggFunctionMode::Partial1Mode;
    let mut sa = BasePhysicalAgg {
        agg_funcs: vec![partial_sum],
        group_by_items: vec![Arc::clone(&c1_expr)],
        ..Default::default()
    }
    .init_for_stream(&ctx, st, 0, Vec::new());
    sa.set_schema(new_schema(vec![col(12)]));
    assert_eq!(sa.tp(), "StreamAgg");
    assert_eq!(sa.get_pointer().agg_funcs.len(), 1);
    assert!(!sa.is_final_agg());
    assert_eq!(sa.memory_usage(), sa.base_agg.memory_usage());
    let sa_cloned = sa.clone_plan().expect("stream agg clone");
    let sa_cloned_ref = sa_cloned
        .as_any()
        .downcast_ref::<PhysicalStreamAgg>()
        .unwrap();
    assert_eq!(sa_cloned_ref.agg_funcs.len(), 1);

    // 4. ToPB for PhysicalHashAgg and PhysicalStreamAgg (D10.9)
    let expr_ctx: tidb_sessionctx::exprctx::BuildContextRef =
        Arc::<dyn tidb_expression::context::AggFuncBuildContext>::clone(&ctx.expr_ctx);
    let bctx = BuildPBContext {
        expr_ctx,
        client: Arc::new(MockClient),
        tiflash_fast_scan: false,
        tiflash_fine_grained_shuffle_batch_size: 0,
        group_concat_max_len: 1024,
        in_explain_stmt: false,
        warn_handler: None,
        extra_warnghandler: None,
        corr_values: None,
    };
    let ha_pb = ha.to_pb(&bctx, tidb_base::kv::TiKV).expect("hash agg ToPB");
    assert_eq!(ha_pb.get_tp(), tipb::ExecType::TypeAggregation);
    assert_eq!(ha_pb.get_aggregation().get_agg_func().len(), 2);
    assert_eq!(ha_pb.get_aggregation().get_group_by().len(), 1);
    let sa_pb = sa
        .to_pb(&bctx, tidb_base::kv::TiKV)
        .expect("stream agg ToPB");
    assert_eq!(sa_pb.get_tp(), tipb::ExecType::TypeStreamAgg);
    assert_eq!(sa_pb.get_aggregation().get_agg_func().len(), 1);
    assert_eq!(sa_pb.get_aggregation().get_group_by().len(), 1);

    // 4b. CloneForPlanCache and instance_cacheable (A3)
    assert!(ha.instance_cacheable());
    assert!(sa.instance_cacheable());
    let ha_pc_plan = ha
        .clone_for_plan_cache()
        .expect("hash agg CloneForPlanCache");
    assert_eq!(ha_pc_plan.kind(), PhysicalKind::HashAgg);
    let sa_pc_plan = sa
        .clone_for_plan_cache()
        .expect("stream agg CloneForPlanCache");
    assert_eq!(sa_pc_plan.kind(), PhysicalKind::StreamAgg);

    // 4c. clone_aggregation (plan_clone_utils.go): preserves initialized OutputNames even when
    // single child has distinct OutputNames, and resets BaseLogicalPlan.max_one_row to false.
    let mut child_dual = crate::logicalop::LogicalTableDual::init(&ctx, 0);
    child_dual.sp.set_output_names(
        vec![Arc::new(tidb_types::field_name::FieldName {
            col_name: tidb_parser::model::CIStr::new("child_col"),
            ..Default::default()
        })]
        .into(),
    );
    let child_dual_id = ctx.arena.alloc(Box::new(child_dual));

    let mut orig_la = crate::logicalop::LogicalAggregation::init(
        ha.agg_funcs.clone(),
        ha.group_by_items.clone(),
        &mut ctx,
        0,
    );
    orig_la.base.children = vec![child_dual_id];
    orig_la.base.max_one_row = true;
    orig_la.sp.set_output_names(
        vec![
            Arc::new(tidb_types::field_name::FieldName {
                col_name: tidb_parser::model::CIStr::new("agg_sum"),
                ..Default::default()
            }),
            Arc::new(tidb_types::field_name::FieldName {
                col_name: tidb_parser::model::CIStr::new("agg_cnt"),
                ..Default::default()
            }),
        ]
        .into(),
    );
    let orig_la_id = ctx.arena.alloc(Box::new(orig_la));
    let orig_plan_id = ctx.arena.get(orig_la_id).id();
    let cloned_la_id =
        crate::core::plan_clone_utils::clone_aggregation(&mut ctx, orig_la_id, &mut |_, c| Some(c))
            .expect("clone_aggregation");
    assert_ne!(cloned_la_id, orig_la_id);
    assert_ne!(ctx.arena.get(cloned_la_id).id(), orig_plan_id);
    let cloned_la = ctx
        .arena
        .downcast_ref::<crate::logicalop::LogicalAggregation>(cloned_la_id)
        .unwrap();
    assert_eq!(cloned_la.agg_funcs.len(), 2);
    assert_eq!(cloned_la.group_by_items.len(), 1);
    assert!(
        !cloned_la.base.max_one_row,
        "Go NewBaseLogicalPlan resets max_one_row to false"
    );
    let cloned_names: Vec<&str> = cloned_la
        .output_names(&ctx.arena)
        .iter()
        .map(|n| n.col_name.l.as_str())
        .collect();
    assert_eq!(
        cloned_names,
        vec!["agg_sum", "agg_cnt"],
        "clone_aggregation must preserve agg OutputNames instead of propagating child OutputNames"
    );

    // 5. PhysicalHashAgg.Attach2Task on MppTask hits DEF.MPP boundary
    let ha_ref: PhysicalPlanRef = Arc::new(ha);
    let mpp_err = attach2_task(&ctx, ha_ref, &[Task::Mpp(MppTask::default())]).unwrap_err();
    assert_eq!(blocked_by(&mpp_err), Some("DEF.MPP"));
}

#[test]
fn aggregation_plan_cache_rebuild_copy_on_path_and_zero_copy() {
    use crate::core::plan_cache_heap_size::{plan_cache_value_heap_size, plan_structure_hash};
    use crate::core::plan_cache_rebuild::rebuild_plan4_cached_plan;
    use crate::core::plan_cache_utils::new_plan_cache_value;
    use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, BaseFuncDesc};
    use tidb_expression::constant::{Constant, ParamMarker};
    use tidb_expression::scalar_function::{ast_func, new_function};
    use tidb_expression::{Expr, ExprRef, new_schema};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::ranger::types::Range;
    use tidb_types::datum::{Datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    fn make_ctx<'a>(vars: &'a mut SessionVars, params: &[Datum]) -> PlanCtx<'a> {
        let ev = es::new_eval_context(vec![es::with_param_list(params)]);
        let ectx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        PlanCtx::new(vars, ectx)
    }

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.stmt_ctx_mut().plan_cache_tracker.enable_plan_cache();
    let mut ctx = make_ctx(&mut vars, &[new_int_datum(1), new_int_datum(10)]);

    let pk_ft = Arc::new(new_field_type(tidb_base::mysql::TypeLong));
    let id_col = Arc::new(Column {
        id: 1,
        unique_id: 1,
        ret_type: Arc::clone(&pk_ft),
        index: 0,
        ..Default::default()
    });
    let k_col = Arc::new(Column {
        id: 2,
        unique_id: 2,
        ret_type: Arc::clone(&pk_ft),
        index: 1,
        ..Default::default()
    });
    let mut tbl = TableInfo {
        id: 100,
        name: CIStr::new("sbtest1"),
        pk_is_handle: true,
        ..Default::default()
    };
    let mut id_info = tidb_model::ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: (*pk_ft).clone(),
        ..Default::default()
    };
    id_info.field_type.add_flag(tidb_base::mysql::PriKeyFlag);
    let k_info = tidb_model::ColumnInfo {
        id: 2,
        name: CIStr::new("k"),
        offset: 1,
        field_type: (*pk_ft).clone(),
        ..Default::default()
    };
    tbl.columns = Some(vec![Arc::new(id_info), Arc::new(k_info)]);

    // Parameterized access conditions: id >= ?0 AND id <= ?1.
    let param_expr = |order: i64, val: i64| -> ExprRef {
        let mut c = Constant::new(new_int_datum(val), (*pk_ft).clone());
        c.param_marker = Some(ParamMarker { order });
        Arc::new(Expr::Constant(c))
    };
    let ge = new_function(
        &*ctx.expr_ctx,
        ast_func::GE,
        new_field_type(tidb_base::mysql::TypeTiny),
        vec![Arc::new(Expr::Column((*id_col).clone())), param_expr(0, 1)],
    )
    .unwrap();
    let le = new_function(
        &*ctx.expr_ctx,
        ast_func::LE,
        new_field_type(tidb_base::mysql::TypeTiny),
        vec![Arc::new(Expr::Column((*id_col).clone())), param_expr(1, 10)],
    )
    .unwrap();

    // Build FinalAgg -> TableReader -> PartialAgg -> TableScan.
    let mut ts = PhysicalTableScan {
        table: Arc::new(tbl),
        access_condition: vec![ge, le].into(),
        ranges: vec![Range {
            low_val: vec![new_int_datum(1)],
            high_val: vec![new_int_datum(10)],
            low_exclude: false,
            high_exclude: false,
            collators: vec![tidb_types::collate::get_binary_collator()],
        }],
        ..Default::default()
    }
    .init(&ctx, 0);
    ts.set_schema(new_schema(vec![Arc::clone(&id_col), Arc::clone(&k_col)]));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let sum_ft = Arc::new(new_field_type(tidb_base::mysql::TypeNewDecimal));
    let partial_agg_func = AggFuncDesc {
        base: BaseFuncDesc::from_parts(
            "sum".to_owned(),
            vec![Arc::new(Expr::Column((*k_col).clone())) as ExprRef],
            Some(Arc::clone(&sum_ft)),
        ),
        mode: AggFunctionMode::Partial1Mode,
        has_distinct: false,
        order_by_items: Vec::new(),
        grouping_id: 0,
    };
    let mut partial_agg = BasePhysicalAgg {
        agg_funcs: vec![partial_agg_func],
        group_by_items: Vec::new(),
        ..Default::default()
    }
    .init_for_stream(&ctx, None, 0, Vec::new());
    let partial_col = Arc::new(Column {
        unique_id: 10,
        ret_type: Arc::clone(&sum_ft),
        index: 0,
        ..Default::default()
    });
    partial_agg.set_schema(new_schema(vec![Arc::clone(&partial_col)]));
    partial_agg.set_children(vec![Arc::clone(&ts_ref)]);
    let partial_ref: PhysicalPlanRef = Arc::new(partial_agg);

    let mut reader = PhysicalTableReader {
        table_plan: Some(Arc::clone(&partial_ref)),
        table_plans: vec![Arc::clone(&ts_ref), Arc::clone(&partial_ref)],
        store_type: tidb_base::kv::TiKV,
        ..Default::default()
    }
    .init(&ctx, 0);
    reader.set_schema(new_schema(vec![Arc::clone(&partial_col)]));
    let reader_ref: PhysicalPlanRef = Arc::new(reader);

    let final_agg_func = AggFuncDesc {
        base: BaseFuncDesc::from_parts(
            "sum".to_owned(),
            vec![Arc::new(Expr::Column((*partial_col).clone())) as ExprRef],
            Some(Arc::clone(&sum_ft)),
        ),
        mode: AggFunctionMode::FinalMode,
        has_distinct: false,
        order_by_items: Vec::new(),
        grouping_id: 0,
    };
    let mut final_agg = BasePhysicalAgg {
        agg_funcs: vec![final_agg_func],
        group_by_items: Vec::new(),
        ..Default::default()
    }
    .init_for_stream(&ctx, None, 0, Vec::new());
    final_agg.set_schema(new_schema(vec![Arc::new(Column {
        unique_id: 11,
        ret_type: Arc::clone(&sum_ft),
        index: 0,
        ..Default::default()
    })]));
    final_agg.set_children(vec![Arc::clone(&reader_ref)]);
    let root: PhysicalPlanRef = Arc::new(final_agg);

    // 1. Seal & heap size succeed for aggregation plan.
    let pcv = new_plan_cache_value(
        &root,
        &tidb_types::field_name::NameSlice::new(),
        &[],
        &Default::default(),
    )
    .expect("aggregation plan is instance_cacheable");
    assert!(pcv.memory_usage() > 0);
    assert_eq!(pcv.memory_usage(), plan_cache_value_heap_size(&pcv));
    let hash_before = plan_structure_hash(&*pcv.plan);

    // 2. Same parameters => zero copy (Arc::ptr_eq all the way down).
    let same = rebuild_plan4_cached_plan(&mut ctx, &pcv.plan)
        .unwrap()
        .expect("rebuild same params");
    assert!(Arc::ptr_eq(&same, &pcv.plan));

    // 3. Different parameters => copy-on-path rebuilds TableScan.ranges and leaves cache intact.
    let mut vars2 = SessionVars::new(Box::new(Acc));
    vars2.stmt_ctx_mut().plan_cache_tracker.enable_plan_cache();
    let mut ctx2 = make_ctx(&mut vars2, &[new_int_datum(20), new_int_datum(30)]);
    let rebuilt = rebuild_plan4_cached_plan(&mut ctx2, &pcv.plan)
        .unwrap()
        .expect("rebuild new params");
    assert!(!Arc::ptr_eq(&rebuilt, &pcv.plan));
    assert_eq!(plan_structure_hash(&*pcv.plan), hash_before);
    let rebuilt_reader = rebuilt.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .unwrap();
    let rebuilt_ts = rebuilt_reader.table_plans[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .unwrap();
    assert_eq!(rebuilt_ts.ranges.len(), 1);
    assert_eq!(rebuilt_ts.ranges[0].low_val[0].get_int64(), 20);
    assert_eq!(rebuilt_ts.ranges[0].high_val[0].get_int64(), 30);
    // Cached scan still has original [1, 10].
    let cached_reader = pcv.plan.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .unwrap();
    let cached_ts = cached_reader.table_plans[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .unwrap();
    assert_eq!(cached_ts.ranges[0].low_val[0].get_int64(), 1);
    assert_eq!(cached_ts.ranges[0].high_val[0].get_int64(), 10);
}

/// `ResolveCorrelatedColumns` of an int handle scan (`physical_plans.go:1099-1126`): the
/// access condition `t.id = <correlated column>` gives the point range of the value in the
/// caller's evaluation state, and a new value gives a new range; the shared plan keeps its
/// own ranges (D12.7 spec §6 item 7).
#[test]
fn resolve_correlated_columns_builds_the_int_handle_range_of_the_current_value() {
    use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeTiny};
    use tidb_expression::{CorrSlot, CorrelatedColumn, EvalState};
    use tidb_types::datum::new_int_datum;

    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut pk_ft = new_field_type(TypeLonglong);
    pk_ft.set_flag(NotNullFlag | PriKeyFlag);
    let cor = CorrelatedColumn {
        column: (*col(1)).clone(),
        slot: CorrSlot(1),
    };
    let cond = tidb_expression::scalar_function::new_function_internal(
        &*ctx.expr_ctx,
        "eq",
        new_field_type(TypeTiny),
        vec![
            col_expr(&col(11)),
            Arc::new(Expr::CorrelatedColumn(cor.clone())),
        ],
    )
    .unwrap();
    let ts = PhysicalTableScan {
        table: Arc::new(TableInfo {
            pk_is_handle: true,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 11,
                field_type: pk_ft,
                ..Default::default()
            })]),
            ..Default::default()
        }),
        access_condition: vec![cond].into(),
        store_type: kv::TiKV,
        ..Default::default()
    };
    let ranger_ctx = ctx.ranger_ctx();
    let ranges_of = |v: i64| -> Vec<String> {
        let mut st = EvalState::new();
        st.set_correlated(&cor, new_int_datum(v));
        ts.resolve_correlated_columns(&ranger_ctx, &st)
            .unwrap()
            .iter()
            .map(|r| String::from_utf8(r.string()).unwrap())
            .collect()
    };
    assert_eq!(ranges_of(5), vec!["[5,5]"]);
    assert_eq!(ranges_of(-3), vec!["[-3,-3]"]);
    assert!(ts.ranges.is_empty());
}

#[test]
fn physical_index_merge_reader_im1a_unit_parity() {
    use crate::core::common_plans::Explain;
    use crate::core::encode::normalize_plan;
    use crate::core::flat_plan::{OperatorLabel, flatten_physical_plan};
    use crate::core::hint_utils::gen_hints_from_physical_plan;
    use crate::core::optimizer::propagate_probe_parents;
    use crate::core::physical_plans::{
        PhysicalIndexMergeReader, PhysicalIndexScan, PhysicalSelection, PushedDownLimit,
    };
    use crate::core::plan_cache_heap_size::{
        plan_cache_value_heap_size, plan_structure_hash, seal_plan,
    };
    use crate::core::plan_cache_rebuild::rebuild_plan4_cached_plan;
    use crate::core::plan_cache_utils::new_plan_cache_value;
    use crate::core::plan_cacheable_checker::is_physical_plan_cacheable;
    use crate::physicalop::physical_plan_reads_kv;
    use crate::util::ByItems;
    use crate::util::handle_cols::new_int_handle_cols;
    use crate::util::optimizetrace::PhysicalOptimizeOp;
    use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeTiny};
    use tidb_expression::{Constant, CorrSlot, CorrelatedColumn, ParamMarker};
    use tidb_model::{IndexColumn, IndexInfo};
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::ranger::types::{Range, full_int_range};
    use tidb_types::datum::{Datum, new_int_datum};

    fn make_ctx<'a>(vars: &'a mut SessionVars, params: &[Datum]) -> PlanCtx<'a> {
        let ev = es::new_eval_context(vec![es::with_param_list(params)]);
        let ectx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        PlanCtx::new(vars, ectx)
    }

    let mut vars = session();
    vars.stmt_ctx_mut().plan_cache_tracker.enable_plan_cache();
    let ctx = make_ctx(&mut vars, &[new_int_datum(5)]);

    let mut pk_ft = new_field_type(TypeLonglong);
    pk_ft.set_flag(NotNullFlag | PriKeyFlag);
    let mut c1_raw = (*col(1)).clone();
    c1_raw.index = 99; // sentinel unresolved index
    let c1 = Arc::new(c1_raw);
    let mut c2_raw = (*col(2)).clone();
    c2_raw.index = 99;
    let c2 = Arc::new(c2_raw);

    let tbl = Arc::new(TableInfo {
        id: 42,
        name: CIStr::new("t_im"),
        pk_is_handle: true,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                field_type: pk_ft.clone(),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("b"),
                field_type: new_field_type(TypeLonglong),
                ..Default::default()
            }),
        ]),
        ..Default::default()
    });
    let idx1 = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_b"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("b"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        ..Default::default()
    });

    let point_range = Range {
        low_val: vec![new_int_datum(5)],
        high_val: vec![new_int_datum(5)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    // Partial plan 0: IndexScan with keep_order by_items + data_source_schema != is.schema()
    let is1_cond = tidb_expression::scalar_function::new_function_internal(
        &*ctx.expr_ctx,
        "eq",
        new_field_type(TypeTiny),
        vec![
            col_expr(&c2),
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(5),
                new_field_type(TypeLonglong),
            ))),
        ],
    )
    .unwrap();
    let by_item_orig = ByItems {
        expr: Arc::new(Expr::Column((*c2).clone())),
        desc: true,
    };
    let mut is1 = PhysicalIndexScan {
        table: Arc::clone(&tbl),
        index: Arc::clone(&idx1),
        access_condition: vec![is1_cond].into(),
        idx_cols: vec![Arc::clone(&c2)].into(),
        idx_col_lens: vec![UnspecifiedLength].into(),
        ranges: vec![point_range.clone()],
        by_items: vec![by_item_orig.clone()],
        data_source_schema: Some(new_schema(vec![Arc::clone(&c1), Arc::clone(&c2)])),
        ..Default::default()
    }
    .init(&ctx, 0);
    is1.set_schema(new_schema(vec![Arc::clone(&c2)]));
    is1.set_stats(Some(Arc::new(StatsInfo {
        row_count: 10.0,
        stats_version: 55,
        ..Default::default()
    })));
    let is1_ref: PhysicalPlanRef = Arc::new(is1);

    // Partial plan 1: TableScan with correlated column in a Selection above it + parameterized access_condition
    let mut param_c = Constant::new(new_int_datum(5), new_field_type(TypeLonglong));
    param_c.param_marker = Some(ParamMarker { order: 0 });
    let param = Arc::new(Expr::Constant(param_c));
    let access_cond = tidb_expression::scalar_function::new_function_internal(
        &*ctx.expr_ctx,
        "eq",
        new_field_type(TypeTiny),
        vec![col_expr(&c1), param],
    )
    .unwrap();
    let mut ts_part = PhysicalTableScan {
        table: Arc::clone(&tbl),
        store_type: kv::TiKV,
        ranges: vec![point_range.clone()],
        access_condition: vec![access_cond].into(),
        ..Default::default()
    }
    .init(&ctx, 0);
    ts_part.set_schema(new_schema(vec![Arc::clone(&c1)]));
    ts_part.set_stats(Some(Arc::new(StatsInfo {
        row_count: 20.0,
        stats_version: 55,
        ..Default::default()
    })));
    let cor = CorrelatedColumn {
        column: (*c2).clone(),
        slot: CorrSlot(7),
    };
    let sel_cond = tidb_expression::scalar_function::new_function_internal(
        &*ctx.expr_ctx,
        "eq",
        new_field_type(TypeTiny),
        vec![col_expr(&c1), Arc::new(Expr::CorrelatedColumn(cor))],
    )
    .unwrap();
    let mut sel_part = PhysicalSelection {
        conditions: vec![sel_cond].into(),
        ..Default::default()
    }
    .init(&ctx, ts_part.stats_info().cloned(), 0, Vec::new());
    sel_part.set_children(vec![Arc::new(ts_part)]);
    let part1_ref: PhysicalPlanRef = Arc::new(sel_part);

    // Table plan: PhysicalTableScan (TableRowIDScan has empty ranges) with IntHandleCols
    let mut ts_tbl = PhysicalTableScan {
        table: Arc::clone(&tbl),
        store_type: kv::TiKV,
        is_child_of_index_look_up: true,
        handle_cols: Some(new_int_handle_cols(Arc::clone(&c1))),
        ..Default::default()
    }
    .init(&ctx, 0);
    ts_tbl.set_schema(new_schema(vec![Arc::clone(&c1), Arc::clone(&c2)]));
    ts_tbl.set_stats(Some(Arc::new(StatsInfo {
        row_count: 25.0,
        stats_version: 55,
        ..Default::default()
    })));
    let ts_tbl_ref: PhysicalPlanRef = Arc::new(ts_tbl);

    // 1. Init with table_plan = Some + keep_order = true (offset=1 so gen_hints_from_physical_plan generates QB name)
    let mut im = PhysicalIndexMergeReader {
        is_intersection_type: false,
        partial_plans: vec![Arc::clone(&is1_ref), Arc::clone(&part1_ref)],
        table_plan: Some(Arc::clone(&ts_tbl_ref)),
        keep_order: true,
        ..Default::default()
    }
    .init(&ctx, 1);
    assert_eq!(im.kind(), PhysicalKind::IndexMergeReader);
    assert_eq!(im.tp(), "IndexMerge");
    assert!(physical_plan_reads_kv(&im));
    assert_eq!(im.stats_count(), 25.0);
    assert_eq!(im.schema().columns.len(), 2);
    assert_eq!(im.partial_plans_flat.len(), 2);
    assert_eq!(im.partial_plans_flat[0].len(), 1);
    assert_eq!(im.partial_plans_flat[1].len(), 2);
    assert_eq!(im.table_plans.len(), 1);
    assert!(im.handle_cols.is_some());
    assert_eq!(im.by_items.len(), 1);
    assert!(im.by_items[0].desc);

    // 2. Init with table_plan = None: ScaleByExpectCnt clamps totalRowCount (30) to partial[0].row_count (10),
    // preserves stats_version, and uses data_source_schema (2 cols) rather than is.schema() (1 col).
    let im_notbl = PhysicalIndexMergeReader {
        partial_plans: vec![Arc::clone(&is1_ref), Arc::clone(&part1_ref)],
        table_plan: None,
        ..Default::default()
    }
    .init(&ctx, 0);
    assert_eq!(im_notbl.stats_count(), 10.0);
    assert_eq!(im_notbl.stats_info().unwrap().stats_version, 55);
    assert_eq!(im_notbl.schema().columns.len(), 2);

    // 3. MemoryUsage (exact Go formula), ExtractCorrelatedCols, BuildPlanTrace, AppendChildCandidate, LoadTableStats
    let expected_mem = im.sp.memory_usage()
        + im.table_plan.as_ref().unwrap().memory_usage()
        + im.partial_plans_flat
            .iter()
            .flatten()
            .map(|p| p.memory_usage())
            .sum::<i64>()
        + im.table_plans.iter().map(|p| p.memory_usage()).sum::<i64>()
        + im.partial_plans
            .iter()
            .map(|p| p.memory_usage())
            .sum::<i64>();
    assert_eq!(im.memory_usage(), expected_mem);
    // part1_ref is Selection(cor) over TableScan, visited via partial_plans AND partial_plans_flat
    assert_eq!(im.extract_correlated_cols().len(), 2);
    let trace = im.build_plan_trace(&ctx);
    assert_eq!(trace.children.len(), 3); // table_plan + 2 partial_plans
    let tracer = Arc::new(parking_lot::Mutex::new(
        tidb_execdetails::tracing::opt_trace::PhysicalOptimizeTracer {
            candidates: Some(std::collections::BTreeMap::new()),
            ..Default::default()
        },
    ));
    let mut opt_op = PhysicalOptimizeOp::default();
    opt_op.with_enable_optimize_tracer(Some(Arc::clone(&tracer)));
    opt_op.append_candidate(tidb_execdetails::tracing::opt_trace::CandidatePlanTrace {
        plan_trace: Some(im.build_plan_trace(&ctx)),
        ..Default::default()
    });
    im.append_child_candidate(&ctx, &opt_op);
    assert_eq!(tracer.lock().candidates.as_ref().unwrap().len(), 5);
    im.load_table_stats(&ctx).unwrap();

    // 4. ExplainInfo / ExplainNormalizedInfo / accessObject
    assert_eq!(im.explain_info(&ctx), "type: union");
    assert_eq!(im.explain_normalized_info(&ctx), "");
    im.is_intersection_type = true;
    im.pushed_limit = Some(PushedDownLimit {
        offset: 5,
        count: 10,
    });
    assert_eq!(
        im.explain_info(&ctx),
        "type: intersection, limit embedded(offset:5, count:10)"
    );
    assert_eq!(im.access_object(&ctx).unwrap().to_string(), "");

    // 5. ResolveIndices: resolves table_plan, copies indices to self.schema, resolves handle_cols,
    // and DELIBERATELY leaves by_items untouched (sentinel index 99 stays 99).
    im.resolve_indices(&ctx).unwrap();
    assert_eq!(im.schema().columns[0].index, 0);
    assert_eq!(im.schema().columns[1].index, 1);
    assert_eq!(
        im.handle_cols.as_ref().unwrap().get_col(0).unwrap().index,
        0
    );
    if let Expr::Column(by_col) = im.by_items[0].expr.as_ref() {
        assert_eq!(
            by_col.index, 99,
            "PhysicalIndexMergeReader::resolve_indices must NOT resolve by_items"
        );
    } else {
        panic!("expected column in by_items");
    }

    // 6. FlatPlan, Encode/Normalize, HintUtils, EXPLAIN DOT
    let im_ref: PhysicalPlanRef = Arc::new(im.clone());
    let flat = flatten_physical_plan(Some(&im_ref), false).unwrap();
    assert_eq!(flat.main.0[0].origin.kind(), PhysicalKind::IndexMergeReader);
    assert_eq!(flat.main.0[1].label, OperatorLabel::BuildSide);
    assert!(!flat.main.0[1].is_last_child);
    let last_probe = flat
        .main
        .0
        .iter()
        .find(|n| n.label == OperatorLabel::ProbeSide)
        .expect("table_plan must be ProbeSide");
    assert!(last_probe.is_last_child);

    let (norm, digest) = normalize_plan(&ctx, &im_ref);
    assert!(!norm.is_empty());
    assert_eq!(norm.lines().count(), 5);
    assert!(!digest.bytes().is_empty());

    let hints = gen_hints_from_physical_plan(ctx.vars, Some(&im_ref));
    assert_eq!(hints.len(), 1);
    assert_eq!(hints[0].hint_name.l, "use_index_merge");
    assert_eq!(hints[0].tables[0].db_name.o, "");
    assert_eq!(hints[0].tables[0].table_name.o, "t_im");
    let idx_names: Vec<&str> = hints[0].indexes.iter().map(|s| s.o.as_str()).collect();
    assert_eq!(idx_names, vec!["idx_b", "PRIMARY"]);

    let exp = Explain {
        target_plan: Some(Arc::clone(&im_ref)),
        format: "dot".to_owned(),
        ..Default::default()
    };
    let dot_rows = exp.render_result(&ctx).unwrap();
    assert!(dot_rows[0][0].contains("IndexMerge_"));

    // 7. PlanCacheableChecker:
    // (a) range-scan partial plans + empty-range TableRowIDScan table_plan => cacheable!
    let (ok, reason) = is_physical_plan_cacheable(ctx.vars, &im_ref, 1, 0, false).unwrap();
    assert!(ok, "expected cacheable, got: {reason}");
    // (b) access_mv_index: cacheable under default Fix45798=ON, uncacheable when Fix45798=OFF
    let mut im_mv = im.clone();
    im_mv.access_mv_index = true;
    let im_mv_ref: PhysicalPlanRef = Arc::new(im_mv);
    let (ok_default, _) = is_physical_plan_cacheable(ctx.vars, &im_mv_ref, 1, 0, false).unwrap();
    assert!(ok_default);
    let mut vars_no_gc = session();
    vars_no_gc
        .state
        .optimizer_fix_control
        .insert(crate::util::fixcontrol::Fix45798, "OFF".to_owned());
    let (ok, reason) = is_physical_plan_cacheable(&vars_no_gc, &im_mv_ref, 1, 0, false).unwrap();
    assert!(!ok);
    assert_eq!(
        reason,
        "the plan with IndexMerge accessing Multi-Valued Index is un-cacheable"
    );
    // (c) partial TableScan with full range => uncacheable (exercises TableScan is_full_scan)
    let mut ts_full = PhysicalTableScan {
        table: Arc::clone(&tbl),
        store_type: kv::TiKV,
        ranges: full_int_range(false),
        ..Default::default()
    }
    .init(&ctx, 0);
    ts_full.set_schema(new_schema(vec![Arc::clone(&c1)]));
    ts_full.set_stats(Some(Arc::new(StatsInfo {
        row_count: 100.0,
        ..Default::default()
    })));
    let im_full: PhysicalPlanRef = Arc::new(
        PhysicalIndexMergeReader {
            partial_plans: vec![Arc::clone(&is1_ref), Arc::new(ts_full)],
            table_plan: Some(Arc::clone(&ts_tbl_ref)),
            ..Default::default()
        }
        .init(&ctx, 0),
    );
    let (ok, reason) = is_physical_plan_cacheable(ctx.vars, &im_full, 1, 0, false).unwrap();
    assert!(!ok);
    assert_eq!(reason, "IndexMerge plan with full-scan is un-cacheable");

    // 8. PlanCache heap size, seal_plan, plan_structure_hash, instance_cacheable, rebuild_plan4_cached_plan (N1 CoW)
    assert!(im_ref.instance_cacheable());
    seal_plan(im_ref.as_ref());
    assert!(im_ref.base_physical().is_sealed());
    assert!(
        im.partial_plans[0].base_physical().is_sealed()
            && im.table_plan.as_ref().unwrap().base_physical().is_sealed()
    );
    let pcv = new_plan_cache_value(
        &im_ref,
        &tidb_types::field_name::NameSlice::new(),
        &[],
        &Default::default(),
    )
    .expect("IndexMergeReader plan is instance_cacheable");
    assert!(plan_cache_value_heap_size(&pcv) > 0);
    let h_inter = plan_structure_hash(im_ref.as_ref());
    let mut im_union = im.clone();
    im_union.is_intersection_type = false;
    assert_ne!(h_inter, plan_structure_hash(&im_union));

    // rebuild_plan4_cached_plan with new param value 99 updates partial_plans[1] & partial_plans_flat[1] via CoW
    let mut vars2 = session();
    vars2.stmt_ctx_mut().plan_cache_tracker.enable_plan_cache();
    let mut ctx2 = make_ctx(&mut vars2, &[new_int_datum(99)]);
    let rebuilt = rebuild_plan4_cached_plan(&mut ctx2, &pcv.plan)
        .unwrap()
        .expect("rebuild IndexMergeReader with new param");
    assert!(!Arc::ptr_eq(&rebuilt, &pcv.plan));
    let rebuilt_im = rebuilt
        .as_any()
        .downcast_ref::<PhysicalIndexMergeReader>()
        .unwrap();
    let rebuilt_ts = rebuilt_im.partial_plans_flat[1][0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .unwrap();
    assert_eq!(rebuilt_ts.ranges[0].low_val[0].get_int64(), 99);
    // Original sealed cached plan retains range [5, 5].
    let orig_ts = pcv
        .plan
        .as_any()
        .downcast_ref::<PhysicalIndexMergeReader>()
        .unwrap()
        .partial_plans_flat[1][0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .unwrap();
    assert_eq!(orig_ts.ranges[0].low_val[0].get_int64(), 5);

    // 9. propagate_probe_parents propagates and clears probe parents across partial_plans + table_plan
    let mut prop_plan = Arc::new(im_union) as PhysicalPlanRef;
    let dummy_probe = crate::physicalop::base_physical_plan::ProbeParent {
        kind: PhysicalKind::Apply,
        outer_child_id: 1,
        outer_child_stats: None,
    };
    propagate_probe_parents(&mut prop_plan, &[dummy_probe]);
    let prop_im = prop_plan
        .as_any()
        .downcast_ref::<PhysicalIndexMergeReader>()
        .unwrap();
    assert_eq!(
        prop_im.partial_plans[0]
            .base_physical()
            .probe_parents()
            .len(),
        1
    );
    assert_eq!(
        prop_im
            .table_plan
            .as_ref()
            .unwrap()
            .base_physical()
            .probe_parents()
            .len(),
        1
    );
    propagate_probe_parents(&mut prop_plan, &[]);
    let cleared_im = prop_plan
        .as_any()
        .downcast_ref::<PhysicalIndexMergeReader>()
        .unwrap();
    assert!(
        cleared_im.partial_plans[0]
            .base_physical()
            .probe_parents()
            .is_empty()
    );
    assert!(
        cleared_im
            .table_plan
            .as_ref()
            .unwrap()
            .base_physical()
            .probe_parents()
            .is_empty()
    );
}

/// `PhysicalHashJoin.CanUseHashJoinV2`: only an inner, left outer or right outer join with at
/// least one equal key, no null-aware key and no `<=>` key can run on hash join v2; every
/// other hash join runs on v1 in Go v8.5.8 even with `tidb_hash_join_version = optimized`.
#[test]
fn can_use_hash_join_v2_follows_go() {
    use crate::logicalop::JoinType;
    let key = |id: i64| {
        Arc::new(Column {
            unique_id: id,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        })
    };
    // (join type, equal keys, null-aware keys, IsNullEQ) -> CanUseHashJoinV2
    let join = |tp: JoinType, keys: usize, na_keys: usize, null_eq: &[bool]| {
        let p = PhysicalHashJoin {
            base_join: BasePhysicalJoin {
                join_type: tp,
                left_join_keys: (0..keys).map(|i| key(i as i64 + 1)).collect(),
                right_join_keys: (0..keys).map(|i| key(i as i64 + 11)).collect(),
                left_na_join_keys: (0..na_keys).map(|i| key(i as i64 + 21)).collect(),
                right_na_join_keys: (0..na_keys).map(|i| key(i as i64 + 31)).collect(),
                is_null_eq: null_eq.to_vec(),
                ..BasePhysicalJoin::default()
            },
            ..PhysicalHashJoin::default()
        };
        p.can_use_hash_join_v2()
    };
    for tp in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::RightOuterJoin,
    ] {
        assert!(join(tp, 1, 0, &[false]), "{tp:?}");
        assert!(join(tp, 2, 0, &[false, false]), "{tp:?}");
        // cross join: no equal key
        assert!(!join(tp, 0, 0, &[]), "{tp:?}");
        // null-aware keys (only planned for the semi joins, but checked for every type)
        assert!(!join(tp, 1, 1, &[false]), "{tp:?}");
        assert!(!join(tp, 0, 1, &[]), "{tp:?}");
        // `<=>` on any key
        assert!(!join(tp, 1, 0, &[true]), "{tp:?}");
        assert!(!join(tp, 2, 0, &[false, true]), "{tp:?}");
    }
    for tp in [
        JoinType::SemiJoin,
        JoinType::AntiSemiJoin,
        JoinType::LeftOuterSemiJoin,
        JoinType::AntiLeftOuterSemiJoin,
    ] {
        assert!(!join(tp, 1, 0, &[false]), "{tp:?}");
        assert!(!join(tp, 0, 1, &[]), "{tp:?}");
        assert!(!join(tp, 0, 0, &[]), "{tp:?}");
    }
}

#[test]
fn d101_s1_small_helpers_and_cop_task_cow_virtual_expansion() {
    use crate::core::common_plans::{Explain, Simple, SimpleKillStmt, SimpleStmt};
    use crate::core::physical_plans::{PhysicalApply, PhysicalLimit, build_merge_join_plan};
    use crate::logicalop::JoinType;

    let mut vars = session();
    let ctx = ctx_of(&mut vars);

    // 1. PhysicalApply.PhysicalJoinImplement returns false.
    let apply = PhysicalApply::default();
    assert!(!apply.physical_join_implement());

    // 2. BuildMergeJoinPlan initializes a PhysicalMergeJoin with default values [1, 1].
    let mj = build_merge_join_plan(&ctx, JoinType::InnerJoin, vec![col(1)], vec![col(2)]);
    assert_eq!(mj.base_join.join_type, JoinType::InnerJoin);
    assert_eq!(mj.base_join.default_values.len(), 2);
    assert_eq!(mj.base_join.default_values[0].get_int64(), 1);
    assert_eq!(mj.base_join.default_values[1].get_int64(), 1);
    assert_eq!(mj.base_join.left_join_keys.len(), 1);
    assert_eq!(mj.base_join.right_join_keys.len(), 1);

    // 3. Simple.MemoryUsage includes baseSchemaProducer + interface + bool + uint64.
    let simple = Simple::from_stmt(
        SimpleStmt::Kill(SimpleKillStmt {
            query: true,
            connection_id: 42,
            tidb_extension: false,
            expr_func_name: None,
            expr_invalid: false,
        }),
        0,
        None,
    );
    assert!(simple.memory_usage() > 0);

    // 4. GetExplainAnalyzeRowsForPlan renders rows for a valid Explain plan.
    let dual = PhysicalTableDual {
        row_count: 1,
        ..Default::default()
    }
    .init(&ctx, stats(1.0), 0);
    let mut exp = Explain {
        target_plan: Some(Arc::new(dual)),
        format: tidb_types::explain_format::ExplainFormatBrief.to_owned(),
        ..Default::default()
    };
    let rows = exp.get_explain_analyze_rows_for_plan(&ctx);
    assert!(!rows.is_empty(), "expected rendered explain rows");

    // 5. CopTask.convertToRootTaskImpl with PhysicalLimit -> PhysicalTableScan expands virtual
    //    column base dependencies via copy-on-write, refreshes PhysicalLimit's schema, and
    //    emulates Go's shared-scan in-place aliasing (`task_base.go:355-374`): the 1st conversion
    //    wraps TableReader in an extra Projection(origin_schema), while a 2nd conversion of a
    //    task sharing the same TableScan still expands its copy-on-write columns/schema (and
    //    refreshes PhysicalLimit) without injecting a duplicate extra Projection.
    let mk_col_info = |id: i64, name: &str| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            ..Default::default()
        })
    };
    let table_cols = vec![mk_col_info(1, "a"), mk_col_info(2, "v")];
    let mut v_col = (*col(2)).clone();
    v_col.virtual_expr = Some(col_expr(&col(1)));
    let v_col = Arc::new(v_col);
    let mut ts = PhysicalTableScan {
        table: Arc::new(TableInfo {
            id: 1,
            columns: Some(table_cols.clone()),
            ..Default::default()
        }),
        columns: tidb_model::ColInfos::from(vec![Arc::clone(&table_cols[1])]),
        ..Default::default()
    }
    .init(&ctx, 0);
    ts.set_schema(new_schema(vec![Arc::clone(&v_col)]));
    ts.set_stats(stats(10.0));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);

    let mut lim = PhysicalLimit {
        count: 5,
        ..Default::default()
    }
    .init(&ctx, stats(5.0), 0, Vec::new());
    lim.set_schema(ts_ref.schema().clone_schema());
    lim.set_children(vec![Arc::clone(&ts_ref)]);

    let cop = CopTask {
        table_plan: Some(Arc::new(lim)),
        index_plan_finished: true,
        ..Default::default()
    };
    let root1 = cop.convert_to_root_task(&ctx).unwrap();
    let root2 = cop.convert_to_root_task(&ctx).unwrap();

    // Original CopTask's TableScan stays unmutated on its columns/schema, but carries the
    // shared `virtual_cols_expanded` flag set by the 1st conversion.
    assert_eq!(
        ts_ref.schema().len(),
        1,
        "shared source TableScan columns/schema stay unmutated"
    );
    assert!(
        ts_ref
            .as_any()
            .downcast_ref::<PhysicalTableScan>()
            .unwrap()
            .virtual_cols_expanded
            .load(std::sync::atomic::Ordering::Relaxed),
        "1st conversion must mark shared TableScan as virtual_cols_expanded"
    );

    // 1st conversion: extra PhysicalProjection([v]) -> PhysicalTableReader([v, a]).
    let p1 = root1.plan().expect("root1 plan");
    let proj1 = p1
        .as_any()
        .downcast_ref::<PhysicalProjection>()
        .expect("1st conversion must add extra PhysicalProjection above TableReader");
    assert_eq!(proj1.schema().len(), 1, "origin_schema keeps only [v]");
    let tr1 = proj1.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .expect("expected PhysicalTableReader child");
    assert_eq!(tr1.schema().len(), 2, "TableReader schema must be [v, a]");
    let tp1 = tr1.table_plan.as_ref().expect("table_plan");
    assert_eq!(tp1.kind(), PhysicalKind::Limit);
    assert_eq!(
        tp1.schema().len(),
        2,
        "pushed-down PhysicalLimit schema must be refreshed to [v, a]"
    );
    let leaf1 = tp1.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .expect("PhysicalTableScan leaf");
    assert_eq!(leaf1.columns.len(), 2);
    assert_eq!(leaf1.schema().len(), 2);

    // 2nd conversion of a task sharing the same TableScan: NO duplicate extra Projection
    // (matches Go task_base.go:366-373), while still expanding its own copy-on-write scan/Limit.
    let p2 = root2.plan().expect("root2 plan");
    let tr2 = p2
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .expect("2nd conversion of shared scan must NOT add a duplicate PhysicalProjection");
    assert_eq!(
        tr2.schema().len(),
        2,
        "2nd conversion TableReader schema must still be expanded [v, a]"
    );
    let tp2 = tr2.table_plan.as_ref().expect("table_plan");
    assert_eq!(tp2.kind(), PhysicalKind::Limit);
    assert_eq!(
        tp2.schema().len(),
        2,
        "2nd conversion pushed-down PhysicalLimit schema must still be refreshed to [v, a]"
    );
    let leaf2 = tp2.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .expect("PhysicalTableScan leaf");
    assert_eq!(leaf2.columns.len(), 2);
    assert_eq!(leaf2.schema().len(), 2);

    // 6. Pre-conversion structural copy-on-write (`make_mut_plan`, e.g. `set_stats` in
    //    `task.rs:1394`) still shares the `Arc<AtomicBool>` with the original `CopTask`, whereas
    //    an explicit deep `clone_plan()` detaches an independent `Arc<AtomicBool>`.
    let mut ts_cow = PhysicalTableScan {
        table: Arc::new(TableInfo {
            id: 2,
            columns: Some(table_cols.clone()),
            ..Default::default()
        }),
        columns: tidb_model::ColInfos::from(vec![Arc::clone(&table_cols[1])]),
        ..Default::default()
    }
    .init(&ctx, 0);
    ts_cow.set_schema(new_schema(vec![Arc::clone(&v_col)]));
    ts_cow.set_stats(stats(20.0));
    let ts_cow_ref: PhysicalPlanRef = Arc::new(ts_cow);
    let ts_deep = ts_cow_ref.clone_plan().unwrap();

    // Mutate copy 1 via `make_mut_plan` BEFORE any conversion (as `task.rs:1394` does).
    let mut ts_copy1 = Arc::clone(&ts_cow_ref);
    crate::make_mut_plan(&mut ts_copy1).set_stats(stats(5.0));
    assert!(!Arc::ptr_eq(&ts_copy1, &ts_cow_ref));

    let cop_a = CopTask {
        table_plan: Some(ts_copy1),
        index_plan_finished: true,
        ..Default::default()
    };
    let cop_b = CopTask {
        table_plan: Some(Arc::clone(&ts_cow_ref)),
        index_plan_finished: true,
        ..Default::default()
    };
    let cop_deep = CopTask {
        table_plan: Some(ts_deep),
        index_plan_finished: true,
        ..Default::default()
    };

    // First conversion on `cop_a` adds Projection; second conversion on `cop_b` sees the shared
    // `Arc<AtomicBool>` and skips duplicate Projection; deep clone `cop_deep` is independent.
    let ra = cop_a.convert_to_root_task(&ctx).unwrap();
    let rb = cop_b.convert_to_root_task(&ctx).unwrap();
    let rd = cop_deep.convert_to_root_task(&ctx).unwrap();
    assert_eq!(ra.plan().unwrap().kind(), PhysicalKind::Projection);
    assert_eq!(rb.plan().unwrap().kind(), PhysicalKind::TableReader);
    assert_eq!(rd.plan().unwrap().kind(), PhysicalKind::Projection);
}

#[test]
fn d109_closeout_simple_wrapper_encode_plan_and_get_stats_info() {
    use crate::PlanId;
    use crate::core::common_plans::{
        Explain, PhysicalSimpleWrapper, Simple, SimpleKillStmt, SimpleStmt,
    };
    use crate::core::encode::{encode_flat_plan, encode_plan};
    use crate::core::flat_plan::flatten_physical_plan;
    use crate::core::physical_plans::{PhysicalCTE, PhysicalTableDual, PhysicalUnionAll};
    use crate::core::util::{PhysicalSchemaProducer, get_stats_info};
    use crate::logicalop::CTEClass;
    use crate::physicalop::new_base_physical_plan;
    use tidb_base::kv::TiKV;
    use tidb_observe::plancodec::codec::decode_plan;
    use tidb_parser::model::CIStr;

    let mut vars = session();
    let ctx = ctx_of(&mut vars);

    // 1. PhysicalSimpleWrapper.MemoryUsage = BasePhysicalPlan.MemoryUsage + Inner.MemoryUsage.
    let inner = Simple::from_stmt(
        SimpleStmt::Kill(SimpleKillStmt {
            query: true,
            connection_id: 99,
            tidb_extension: false,
            expr_func_name: None,
            expr_invalid: false,
        }),
        0,
        None,
    );
    let base = new_base_physical_plan(&ctx, "Simple", 0);
    let expected_mem = base.memory_usage() + inner.memory_usage();
    let wrapper = PhysicalSimpleWrapper {
        base,
        inner: inner.clone(),
    };
    assert_eq!(wrapper.memory_usage(), expected_mem);
    assert!(wrapper.memory_usage() > inner.memory_usage());

    // 2. GetStatsInfo: None / non-physical Simple -> empty; TableReader(TableScan) -> table stats version.
    assert!(get_stats_info(None).is_empty());
    assert!(get_stats_info(Some(&inner)).is_empty());
    let mut ts = PhysicalTableScan {
        table: Arc::new(TableInfo {
            id: 42,
            name: CIStr::new("t_stats"),
            ..Default::default()
        }),
        db_name: CIStr::new("test"),
        ..Default::default()
    }
    .init(&ctx, 0);
    let ts_stats = StatsInfo {
        row_count: 10.0,
        stats_version: 123456,
        ..Default::default()
    };
    ts.set_stats(Some(Arc::new(ts_stats)));
    let ts_ref: PhysicalPlanRef = Arc::new(ts);
    let mut tr = PhysicalTableReader {
        table_plan: Some(Arc::clone(&ts_ref)),
        table_plans: vec![ts_ref],
        store_type: TiKV,
        ..Default::default()
    }
    .init(&ctx, 0);
    tr.set_stats(stats(10.0));
    let tr_ref: PhysicalPlanRef = Arc::new(tr);
    let stats_map = get_stats_info(Some(tr_ref.as_ref()));
    assert_eq!(stats_map.get("t_stats"), Some(&123456));

    // 3. EncodePlan: None -> ""; TableReader matches EncodeFlatPlan; Explain unwraps TargetPlan.
    assert_eq!(encode_plan(&ctx, None), "");
    let encoded_tree = encode_plan(&ctx, Some(&tr_ref));
    let flat = flatten_physical_plan(Some(&tr_ref), false);
    let encoded_flat = encode_flat_plan(&ctx, flat.as_ref());
    assert_eq!(encoded_tree, encoded_flat);

    let explain: PhysicalPlanRef = Arc::new(Explain {
        target_plan: Some(Arc::clone(&tr_ref)),
        format: tidb_types::explain_format::ExplainFormatBrief.to_owned(),
        ..Default::default()
    });
    assert_eq!(encode_plan(&ctx, Some(&explain)), encoded_tree);

    // 4. EncodePlan with duplicate PhysicalCTE references deduplicates CTE definition by IDForStorage
    //    and encodes both SeedPlan and RecurPlan.
    let seed: PhysicalPlanRef = Arc::new(
        PhysicalTableDual {
            row_count: 1,
            ..Default::default()
        }
        .init(&ctx, stats(1.0), 0),
    );
    let recur: PhysicalPlanRef = Arc::new(
        PhysicalTableDual {
            row_count: 2,
            ..Default::default()
        }
        .init(&ctx, stats(2.0), 0),
    );
    let cte_class = Arc::new(parking_lot::Mutex::new(CTEClass {
        is_distinct: false,
        seed_part_logical_plan: PlanId(0),
        recursive_part_logical_plan: None,
        seed_part_physical_plan: Some(Arc::clone(&seed)),
        recursive_part_physical_plan: Some(Arc::clone(&recur)),
        id_for_storage: 7,
        opt_flag: 0,
        has_limit: false,
        limit_beg: 0,
        limit_end: 0,
        is_in_apply: false,
        push_down_predicates: Vec::new(),
        column_map: Default::default(),
        is_outer_most_cte: true,
    }));
    let cte1: PhysicalPlanRef = Arc::new(
        PhysicalCTE {
            sp: PhysicalSchemaProducer::default(),
            seed_plan: Some(Arc::clone(&seed)),
            recur_plan: Some(Arc::clone(&recur)),
            cte: Arc::clone(&cte_class),
            cte_name: CIStr::new("c"),
            cte_as_name: CIStr::new("c1"),
        }
        .init(&ctx, stats(3.0)),
    );
    let cte2: PhysicalPlanRef = Arc::new(
        PhysicalCTE {
            sp: PhysicalSchemaProducer::default(),
            seed_plan: Some(Arc::clone(&seed)),
            recur_plan: Some(Arc::clone(&recur)),
            cte: Arc::clone(&cte_class),
            cte_name: CIStr::new("c"),
            cte_as_name: CIStr::new("c2"),
        }
        .init(&ctx, stats(3.0)),
    );
    let mut union_all = PhysicalUnionAll::default().init(&ctx, stats(6.0), 0, Vec::new());
    union_all.set_children(vec![cte1, cte2]);
    let union_ref: PhysicalPlanRef = Arc::new(union_all);

    let cte_encoded = encode_plan(&ctx, Some(&union_ref));
    let decoded = String::from_utf8(decode_plan(&cte_encoded).expect("decode CTE plan")).unwrap();
    let cte_def_lines = decoded
        .lines()
        .filter(|l| l.trim_start().starts_with("CTE_7 "))
        .count();
    assert_eq!(
        cte_def_lines, 1,
        "CTE definition with id_for_storage=7 must be encoded exactly once, got:\n{decoded}"
    );
    assert!(
        decoded.contains("Recursive CTE")
            && decoded.contains("rows:1")
            && decoded.contains("rows:2"),
        "CTE seed/recur plans must be encoded, got:\n{decoded}"
    );
}

/// `EXPLAIN FOR CONNECTION` whose target is an `Execute` plan: Go's `flattenRecursively` sets
/// `InExecute`, and `EncodeFlatPlan` then gives no encoded plan (the parameters are gone).
#[test]
fn explain_of_an_execute_target_has_no_encoded_plan() {
    use crate::core::common_plans::Explain;
    use crate::core::encode::encode_flat_plan;
    use crate::core::flat_plan::flatten_physical_plan;

    let mut vars = session();
    let vars_params = vars.state.plan_cache_params.share();
    let ctx = ctx_of(&mut vars);
    let mut base = crate::physicalop::new_base_physical_plan(&ctx, "TableDual", 0);
    base.plan
        .set_stats(Some(Arc::new(crate::property::StatsInfo {
            row_count: 1.0,
            ..Default::default()
        })));
    let dual: PhysicalPlanRef = Arc::new(PhysicalTableDual {
        sp: crate::core::util::PhysicalSchemaProducer::new(base),
        ..Default::default()
    });
    for in_execute in [false, true] {
        let explain: PhysicalPlanRef = Arc::new(Explain {
            target_plan: Some(Arc::clone(&dual)),
            execute_params: in_execute.then(|| Arc::clone(&vars_params)),
            ..Default::default()
        });
        let flat = flatten_physical_plan(Some(&explain), false).unwrap();
        assert!(flat.in_explain);
        assert_eq!(flat.in_execute, in_execute);
        assert_eq!(encode_flat_plan(&ctx, Some(&flat)).is_empty(), in_execute);
    }
}
