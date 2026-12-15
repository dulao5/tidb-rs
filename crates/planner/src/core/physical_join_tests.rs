//! Unit tests of the physical HashJoin / MergeJoin (VS-Join VSJ-03,
//! `specs/D10.3-physical-join/spec.md` §7): the index join boundary of
//! `exhaustPhysicalPlans4LogicalJoin` (§4.4), the MPP boundary, `Attach2Task`, the merge
//! join shuffle, `ResolveIndices`, `BuildPhysicalJoinSchema` and the clones.
//!
//! The candidates, costs and resolved indices themselves are compared with Go v8.5.8 by the
//! govec domains physops (`exhaust_join`), costver2 (`join`), findbest / postprocess (the
//! join records, with every logical rule since the join logical optimization methods,
//! VS-Join work item VSJ-01) and postprocess (`join_resolve`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::kv;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeLonglong, TypeTiny, has_not_null_flag};
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::{Column, Expr, ExprRef, new_schema};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, IndexInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use crate::base::{LogicalPlan, PhysicalKind, PhysicalPlan, exhaust_physical_plans};
use crate::core::physical_plans::*;
use crate::core::plan::optimize_by_shuffle4_merge_join;
use crate::core::task::attach2_task;
use crate::core::task_base::{RootTask, Task};
use crate::core::util::build_physical_join_schema;
use crate::hint::hint::{PreferLeftAsINLJInner, PreferMergeJoin};
use crate::logicalop::{DataSource, JoinType, LogicalJoin};
use crate::physicalop::PhysicalPlanRef;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::AccessPath;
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

pub(super) fn session() -> SessionVars {
    SessionVars::new(Box::new(Acc))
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

pub(super) fn ctx_of(vars: &mut SessionVars) -> PlanCtx<'_> {
    let mut ctx = PlanCtx::new(vars, es::new_expr_context(Vec::new()));
    ctx.client = Some(Arc::new(MockClient));
    ctx
}

pub(super) fn col(uid: i64) -> Arc<Column> {
    Arc::new(Column {
        unique_id: uid,
        id: uid,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
}

pub(super) fn col_expr(uid: i64) -> ExprRef {
    Arc::new(Expr::Column((*col(uid)).clone()))
}

pub(super) fn stats(rows: f64) -> Option<Arc<StatsInfo>> {
    Some(Arc::new(StatsInfo {
        row_count: rows,
        ..Default::default()
    }))
}

pub(super) fn eq(ctx: &PlanCtx<'_>, l: i64, r: i64) -> ExprRef {
    new_function_internal(
        &*ctx.expr_ctx,
        "eq",
        new_field_type(TypeTiny),
        vec![col_expr(l), col_expr(r)],
    )
    .unwrap()
}

/// A DataSource with columns `base+1`, `base+2`; `index_on` gives it an index path whose
/// column is that UniqueID; `flash` adds a TiFlash path.
pub(super) fn data_source(
    ctx: &mut PlanCtx<'_>,
    base: i64,
    index_on: Option<i64>,
    flash: bool,
) -> PlanId {
    let mut ds = DataSource::init(
        ctx,
        Arc::new(TableInfo::default()),
        CIStr::new("test"),
        Vec::new(),
        new_schema(vec![col(base + 1), col(base + 2)]),
        0,
    );
    ds.possible_access_paths = vec![AccessPath {
        store_type: kv::TiKV,
        ..Default::default()
    }];
    if let Some(uid) = index_on {
        ds.possible_access_paths.push(AccessPath {
            store_type: kv::TiKV,
            index: Some(Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("idx"),
                ..Default::default()
            })),
            idx_cols: vec![col(uid)],
            ..Default::default()
        });
    }
    if flash {
        ds.possible_access_paths.push(AccessPath {
            store_type: kv::TiFlash,
            ..Default::default()
        });
    }
    ds.base.plan.set_stats(stats(1000.0));
    ctx.arena.alloc(Box::new(ds))
}

/// `t1 JOIN t2 ON t1.c1 = t2.c11` (columns 1, 2 and 11, 12).
pub(super) fn join(ctx: &mut PlanCtx<'_>, left: PlanId, right: PlanId, prefer: u64) -> PlanId {
    let mut j = LogicalJoin::init(ctx, 0);
    j.prefer_join_type = prefer;
    j.set_children(vec![left, right]);
    j.sp.set_schema(Some(new_schema(vec![col(1), col(2), col(11), col(12)])));
    j.base.plan.set_stats(stats(100.0));
    j.equal_conditions = vec![eq(ctx, 1, 11)];
    j.left_properties = vec![vec![col(1)]];
    j.right_properties = vec![vec![col(11)]];
    ctx.arena.alloc(Box::new(j))
}

fn kinds(plans: &[PhysicalPlanRef]) -> Vec<PhysicalKind> {
    plans.iter().map(|p| p.kind()).collect()
}

#[test]
fn exhaust_join_without_an_index_plans_hash_and_merge_joins() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source(&mut ctx, 10, None, false);
    let j = join(&mut ctx, l, r, 0);
    let (plans, hint_can_work) =
        exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    assert!(hint_can_work);
    // GetMergeJoin (one left property), then getHashJoins (both build sides of an inner
    // join): no index join candidate is provable, so none is asked for.
    assert_eq!(
        kinds(&plans),
        vec![
            PhysicalKind::MergeJoin,
            PhysicalKind::HashJoin,
            PhysicalKind::HashJoin
        ]
    );
    let hj = plans[1]
        .as_any()
        .downcast_ref::<PhysicalHashJoin>()
        .unwrap();
    assert_eq!(hj.left_join_keys[0].unique_id, 1);
    assert_eq!(hj.right_join_keys[0].unique_id, 11);
    assert_eq!(hj.equal_conditions.len(), 1);
}

/// A DataSource of `t2 (c11, c12)` whose int primary key is the handle (`PKIsHandle`), on
/// column `pk_uid` (11 or 12).
pub(super) fn data_source_with_int_pk(ctx: &mut PlanCtx<'_>, pk_uid: i64) -> PlanId {
    let col_info = |uid: i64| {
        let mut ft = new_field_type(TypeLonglong);
        if uid == pk_uid {
            ft.set_flag(NotNullFlag | PriKeyFlag);
        }
        Arc::new(ColumnInfo {
            id: uid,
            field_type: ft,
            ..Default::default()
        })
    };
    let mut ds = DataSource::init(
        ctx,
        Arc::new(TableInfo {
            pk_is_handle: true,
            ..Default::default()
        }),
        CIStr::new("test"),
        vec![col_info(11), col_info(12)],
        new_schema(vec![col(11), col(12)]),
        0,
    );
    ds.possible_access_paths = vec![AccessPath {
        store_type: kv::TiKV,
        is_int_handle_path: true,
        ..Default::default()
    }];
    ds.base.plan.set_stats(stats(1000.0));
    ctx.arena.alloc(Box::new(ds))
}

/// The most common index join (`orders JOIN customer ON o.c_id = c.id`): the inner table's
/// int primary key is the join key, so `buildIndexJoinInner2TableScan` gives the index join
/// and the index hash join over a table scan of the handle (the int handle's full range is
/// shadowed: the joins get Go's empty `ranges`), and the index merge join over a keep-order
/// scan; the hint and session variable filters leave the index merge join out by default.
#[test]
fn exhaust_join_on_the_inner_int_primary_key_gives_the_index_joins() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source_with_int_pk(&mut ctx, 11);
    let j = join(&mut ctx, l, r, 0);
    let (plans, _) = exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    let kinds: Vec<_> = plans.iter().map(|p| p.kind()).collect();
    // getMergeJoin, the index join and index hash join of each outer side (t1 outer: the
    // int handle of t2), the hash joins; tidb_enable_index_merge_join is off.
    assert_eq!(
        kinds,
        vec![
            PhysicalKind::MergeJoin,
            PhysicalKind::IndexJoin,
            PhysicalKind::IndexHashJoin,
            PhysicalKind::HashJoin,
            PhysicalKind::HashJoin,
        ]
    );
    let ij = plans[1]
        .as_any()
        .downcast_ref::<PhysicalIndexJoin>()
        .unwrap();
    assert_eq!(ij.inner_child_idx, 1);
    assert_eq!(ij.key_off2_idx_off, vec![0]);
    // Go's shadowed `ranges`: the int handle path leaves the join's ranges empty.
    assert!(ij.ranges.range().is_empty());
    assert!(ij.get_child_req_props(1).is_none());
    let inner = ij.inner_plan.as_ref().unwrap();
    assert_eq!(inner.kind(), PhysicalKind::TableReader);
    let ihj = plans[2]
        .as_any()
        .downcast_ref::<PhysicalIndexHashJoin>()
        .unwrap();
    assert!(!ihj.keep_outer_order);
    assert_ne!(ihj.id(), ij.id());

    // With tidb_enable_index_merge_join the index merge join over a keep-order scan joins.
    ctx.vars.enable_index_merge_join = true;
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source_with_int_pk(&mut ctx, 11);
    let j = join(&mut ctx, l, r, 0);
    let (plans, _) = exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    let imj = plans
        .iter()
        .find(|p| p.kind() == PhysicalKind::IndexMergeJoin)
        .expect("an index merge join");
    let imj = imj
        .as_any()
        .downcast_ref::<PhysicalIndexMergeJoin>()
        .unwrap();
    assert_eq!(imj.key_off2_key_off_order_by_idx, vec![0]);
    // No sort items: the outer keys are not a prefix of them, so the outer side is sorted.
    assert!(imj.need_outer_sort);
    assert_eq!(imj.compare_funcs.len(), 1);
    ctx.vars.enable_index_merge_join = false;

    // The int primary key is not a join key (t2.c12): no table-scan inner side.
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source_with_int_pk(&mut ctx, 12);
    let j = join(&mut ctx, l, r, 0);
    let (plans, _) = exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    assert!(plans.iter().all(|p| !matches!(
        p.kind(),
        PhysicalKind::IndexJoin | PhysicalKind::IndexHashJoin | PhysicalKind::IndexMergeJoin
    )));
}

/// `INL_JOIN` without any index join candidate warns with the hint restored to its SQL text
/// (`handleForceIndexJoinHints`, `Restore2JoinHint`) and falls back to other join candidates.
#[test]
fn exhaust_join_with_an_inapplicable_index_join_hint_warns() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source(&mut ctx, 10, None, false);
    let j = join(&mut ctx, l, r, PreferLeftAsINLJInner);
    let (plans, hint_can_handle) =
        exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    assert!(!hint_can_handle);
    assert!(!plans.is_empty());
    let warns = ctx.vars.stmt_ctx().get_warnings();
    assert!(
        warns.iter().any(|w| w.err.to_string().contains("INL_JOIN")
            && w.err.to_string().contains("inapplicable")),
        "expected inapplicable INL_JOIN warning, got {warns:?}"
    );
}

#[test]
fn exhaust_join_over_tiflash_with_mpp_is_the_mpp_boundary() {
    let mut vars = session();
    vars.allow_mpp_execution = true;
    let mut ctx = ctx_of(&mut vars);
    let l = data_source(&mut ctx, 0, None, true);
    let r = data_source(&mut ctx, 10, None, true);
    let j = join(&mut ctx, l, r, 0);
    let err = exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap_err();
    assert_eq!(blocked_by(&err), Some("DEF.MPP"));
}

#[test]
fn exhaust_join_over_tiflash_cte_seed_is_the_mpp_boundary() {
    let mut vars = session();
    vars.allow_mpp_execution = true;
    let mut ctx = ctx_of(&mut vars);
    let seed = data_source(&mut ctx, 0, None, true);
    let cls = Arc::new(parking_lot::Mutex::new(crate::logicalop::CTEClass {
        is_distinct: false,
        seed_part_logical_plan: seed,
        recursive_part_logical_plan: None,
        seed_part_physical_plan: None,
        recursive_part_physical_plan: None,
        id_for_storage: 1,
        opt_flag: 0,
        has_limit: false,
        limit_beg: 0,
        limit_end: 0,
        is_in_apply: false,
        push_down_predicates: Vec::new(),
        column_map: Default::default(),
        is_outer_most_cte: true,
    }));
    let seed_stat = Arc::new(parking_lot::Mutex::new(None));
    let cte_l = {
        let mut c = crate::logicalop::LogicalCTE::init(
            &mut ctx,
            0,
            Arc::clone(&cls),
            CIStr::new("c1"),
            CIStr::new("c"),
            Arc::clone(&seed_stat),
        );
        c.sp.set_schema(Some(new_schema(vec![col(1), col(2)])));
        ctx.arena.alloc(Box::new(c))
    };
    let cte_r = {
        let mut c = crate::logicalop::LogicalCTE::init(
            &mut ctx,
            0,
            cls,
            CIStr::new("c2"),
            CIStr::new("c"),
            seed_stat,
        );
        c.sp.set_schema(Some(new_schema(vec![col(11), col(12)])));
        ctx.arena.alloc(Box::new(c))
    };
    let j = join(&mut ctx, cte_l, cte_r, 0);
    let err = exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap_err();
    assert_eq!(blocked_by(&err), Some("DEF.MPP"));
}

#[test]
fn exhaust_join_merge_join_hint_keeps_only_merge_joins() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source(&mut ctx, 10, None, false);
    let j = join(&mut ctx, l, r, PreferMergeJoin);
    let (plans, hint_can_work) =
        exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    assert!(hint_can_work);
    // The merge join of the left property, then getEnforcedMergeJoin (the hint is set);
    // no hash join.
    assert_eq!(
        kinds(&plans),
        vec![PhysicalKind::MergeJoin, PhysicalKind::MergeJoin]
    );
}

/// A PhysicalTableDual over the columns.
fn dual(ctx: &PlanCtx<'_>, uids: &[i64]) -> PhysicalPlanRef {
    let mut d = PhysicalTableDual::default().init(ctx, stats(1.0), 0);
    d.set_schema(new_schema(uids.iter().map(|u| col(*u)).collect()));
    Arc::new(d)
}

fn root_task(p: PhysicalPlanRef) -> Task {
    let mut t = RootTask::default();
    t.set_plan(p);
    Task::Root(t)
}

#[test]
fn hash_join_attach2_task_puts_the_join_over_both_root_tasks() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let hj: PhysicalPlanRef =
        Arc::new(PhysicalHashJoin::default().init(&ctx, stats(1.0), 0, Vec::new()));
    let tasks = [root_task(dual(&ctx, &[1])), root_task(dual(&ctx, &[11]))];
    let t = attach2_task(&ctx, hj, &tasks).unwrap();
    let Task::Root(t) = t else {
        panic!("a root task")
    };
    let p = t.get_plan().unwrap();
    assert_eq!(p.kind(), PhysicalKind::HashJoin);
    assert_eq!(p.children().len(), 2);
    assert_eq!(p.children()[1].schema().columns[0].unique_id, 11);

    // attach2TaskForTiFlash is MPP only: the boundary.
    let tiflash: PhysicalPlanRef = Arc::new(
        PhysicalHashJoin {
            store_tp: kv::TiFlash,
            ..Default::default()
        }
        .init(&ctx, stats(1.0), 0, Vec::new()),
    );
    let err = attach2_task(&ctx, tiflash, &tasks).unwrap_err();
    assert_eq!(blocked_by(&err), Some("DEF.MPP"));
}

#[test]
fn merge_join_attach2_task_and_shuffle() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mj: PhysicalPlanRef = Arc::new(PhysicalMergeJoin::default().init(&ctx, stats(1.0), 0));
    let tasks = [root_task(dual(&ctx, &[1])), root_task(dual(&ctx, &[11]))];
    let Task::Root(t) = attach2_task(&ctx, mj, &tasks).unwrap() else {
        panic!("a root task")
    };
    let p = t.get_plan().unwrap();
    assert_eq!(p.kind(), PhysicalKind::MergeJoin);
    let mj = p.as_any().downcast_ref::<PhysicalMergeJoin>().unwrap();
    // The default merge join concurrency (1): no shuffle.
    assert!(optimize_by_shuffle4_merge_join(mj, &ctx).is_none());
    drop(ctx);

    vars.set_merge_join_concurrency(4);
    let ctx = ctx_of(&mut vars);
    let mut mj = PhysicalMergeJoin::default().init(&ctx, stats(1.0), 0);
    // Children that are not sorts: no shuffle (Go returns nil).
    mj.set_children(vec![dual(&ctx, &[1]), dual(&ctx, &[11])]);
    assert!(optimize_by_shuffle4_merge_join(&mj, &ctx).is_none());
    // Two sorts: builds a PhysicalShuffle with concurrency 4 and both tails/data sources.
    let sort = |c: PhysicalPlanRef| -> PhysicalPlanRef {
        let mut s = PhysicalSort::default().init(&ctx, stats(1.0), 0, Vec::new());
        s.set_children(vec![c]);
        Arc::new(s)
    };
    let l_ds = dual(&ctx, &[1]);
    let r_ds = dual(&ctx, &[11]);
    let l_sort = sort(Arc::clone(&l_ds));
    let r_sort = sort(Arc::clone(&r_ds));
    mj.set_children(vec![Arc::clone(&l_sort), Arc::clone(&r_sort)]);
    let shuffle = optimize_by_shuffle4_merge_join(&mj, &ctx).expect("must build PhysicalShuffle");
    assert_eq!(shuffle.concurrency, 4);
    assert_eq!(shuffle.tails.len(), 2);
    assert_eq!(shuffle.data_sources.len(), 2);
    assert_eq!(shuffle.tails[0].id(), l_sort.id());
    assert_eq!(shuffle.tails[1].id(), r_sort.id());
    assert_eq!(shuffle.data_sources[0].id(), l_ds.id());
    assert_eq!(shuffle.data_sources[1].id(), r_ds.id());
    assert_eq!(shuffle.by_item_arrays.len(), 2);
}

fn index_of(e: &ExprRef) -> isize {
    e.as_column().unwrap().index
}

#[test]
fn hash_join_resolve_indices_maps_columns_by_marking() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut hj = PhysicalHashJoin {
        base_join: BasePhysicalJoin {
            left_join_keys: vec![col(2)],
            right_join_keys: vec![col(11)],
            other_conditions: vec![col_expr(11)],
            ..Default::default()
        },
        equal_conditions: vec![eq(&ctx, 2, 11)],
        ..Default::default()
    }
    .init(&ctx, stats(1.0), 0, Vec::new());
    hj.set_children(vec![dual(&ctx, &[1, 2]), dual(&ctx, &[11])]);
    // The output columns out of order: the hash join maps them.
    hj.set_schema(new_schema(vec![col(11), col(1), col(2)]));
    hj.resolve_indices(&ctx).unwrap();
    assert_eq!(hj.left_join_keys[0].index, 1);
    assert_eq!(hj.right_join_keys[0].index, 0);
    assert_eq!(index_of(&hj.other_conditions[0]), 2);
    let args = hj.equal_conditions[0]
        .as_scalar_function()
        .unwrap()
        .get_args();
    assert_eq!((index_of(&args[0]), index_of(&args[1])), (1, 0));
    let idx: Vec<isize> = hj.schema().columns.iter().map(|c| c.index).collect();
    assert_eq!(idx, vec![2, 0, 1]);

    // A column no child has.
    hj.set_schema(new_schema(vec![col(1), col(99)]));
    let err = hj.resolve_indices(&ctx).unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot find the reference from its child(ren)"),
        "{err}"
    );
}

#[test]
fn merge_join_resolve_indices_is_ordered_and_skips_the_match_column() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut mj = PhysicalMergeJoin {
        base_join: BasePhysicalJoin {
            join_type: JoinType::LeftOuterSemiJoin,
            left_join_keys: vec![col(1)],
            right_join_keys: vec![col(11)],
            ..Default::default()
        },
        ..Default::default()
    }
    .init(&ctx, stats(1.0), 0);
    // [col1, col1, col2]: the duplicates resolve to their own positions.
    mj.set_children(vec![dual(&ctx, &[1, 1, 2]), dual(&ctx, &[11])]);
    // A left outer semi join's last column is the match flag: not resolved, so it keeps
    // its index (7 here) instead of failing.
    let mut flag = (*col(50)).clone();
    flag.index = 7;
    mj.set_schema(new_schema(vec![col(1), col(1), col(2), Arc::new(flag)]));
    mj.resolve_indices(&ctx).unwrap();
    let idx: Vec<isize> = mj.schema().columns.iter().map(|c| c.index).collect();
    assert_eq!(idx, vec![0, 1, 2, 7]);
    assert_eq!(mj.right_join_keys[0].index, 0);

    // Out of order: the merge join only moves forward, so a column before is not found.
    mj.set_schema(new_schema(vec![col(2), col(1), col(50)]));
    assert!(mj.resolve_indices(&ctx).is_err());
}

#[test]
fn physical_join_schema_resets_the_not_null_flag_of_the_inner_side() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let not_null = |uid: i64| {
        let mut ft = new_field_type(TypeLonglong);
        ft.add_flag(NotNullFlag);
        Arc::new(Column {
            unique_id: uid,
            ret_type: Arc::new(ft),
            ..Column::default()
        })
    };
    let child = |c: Arc<Column>| -> PhysicalPlanRef {
        let mut d = PhysicalTableDual::default().init(&ctx, stats(1.0), 0);
        d.set_schema(new_schema(vec![c]));
        Arc::new(d)
    };
    let mut hj = PhysicalHashJoin::default().init(&ctx, stats(1.0), 0, Vec::new());
    hj.set_children(vec![child(not_null(1)), child(not_null(11))]);
    let s = build_physical_join_schema(JoinType::LeftOuterJoin, &hj);
    assert!(has_not_null_flag(s.columns[0].ret_type.get_flag()));
    assert!(!has_not_null_flag(s.columns[1].ret_type.get_flag()));
    let s = build_physical_join_schema(JoinType::RightOuterJoin, &hj);
    assert!(!has_not_null_flag(s.columns[0].ret_type.get_flag()));
    assert!(has_not_null_flag(s.columns[1].ret_type.get_flag()));
    assert_eq!(
        build_physical_join_schema(JoinType::SemiJoin, &hj).len(),
        1,
        "a semi join outputs the left columns"
    );
}

#[test]
fn hash_join_clone_drops_is_null_eq_as_go() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let hj = PhysicalHashJoin {
        base_join: BasePhysicalJoin {
            left_join_keys: vec![col(1)],
            right_join_keys: vec![col(11)],
            is_null_eq: vec![true],
            ..Default::default()
        },
        concurrency: 5,
        ..Default::default()
    }
    .init(&ctx, stats(1.0), 0, Vec::new());
    let c = hj.clone_plan().unwrap();
    let c = c.as_any().downcast_ref::<PhysicalHashJoin>().unwrap();
    // basePhysicalJoin.cloneWithSelf copies the keys but not IsNullEQ (Go v8.5.8).
    assert_eq!(c.left_join_keys.len(), 1);
    assert!(c.is_null_eq.is_empty());
    assert_eq!(c.concurrency, 5);
}

#[test]
fn join_memory_usage_counts_the_key_slices_as_go() {
    let base = BasePhysicalJoin::default();
    let empty = base.memory_usage();
    // Go counts cap(RightNAJoinKeys) twice and not cap(RightJoinKeys).
    let with_right_keys = BasePhysicalJoin {
        right_join_keys: Vec::with_capacity(4),
        ..Default::default()
    };
    assert_eq!(with_right_keys.memory_usage(), empty);
    let with_right_na_keys = BasePhysicalJoin {
        right_na_join_keys: Vec::with_capacity(4),
        ..Default::default()
    };
    assert_eq!(with_right_na_keys.memory_usage(), empty + 2 * 4 * 8);
    let with_left_keys = BasePhysicalJoin {
        left_join_keys: Vec::with_capacity(4),
        ..Default::default()
    };
    assert_eq!(with_left_keys.memory_usage(), empty + 4 * 8);
}

#[test]
fn hash_join_extracts_the_correlated_columns_of_every_condition() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let cor = |uid: i64| -> ExprRef {
        Arc::new(Expr::CorrelatedColumn(tidb_expression::CorrelatedColumn {
            column: (*col(uid)).clone(),
            slot: tidb_expression::CorrSlot(uid),
        }))
    };
    let hj = PhysicalHashJoin {
        base_join: BasePhysicalJoin {
            left_conditions: vec![cor(31)],
            right_conditions: vec![col_expr(11)],
            other_conditions: vec![cor(33)],
            ..Default::default()
        },
        equal_conditions: vec![eq(&ctx, 1, 11)],
        na_equal_conditions: vec![cor(30)],
        ..Default::default()
    };
    let uids: Vec<i64> = hj
        .extract_correlated_cols()
        .iter()
        .map(|c| c.column.unique_id)
        .collect();
    // EqualConditions, NAEqualConditions, then left, right, other conditions.
    assert_eq!(uids, vec![30, 31, 33]);
}
