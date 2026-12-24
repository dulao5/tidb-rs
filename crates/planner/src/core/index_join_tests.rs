//! Unit tests of the index join paths that planning a statement does not reach
//! (VS-Join VSJ-05a, `specs/D10.3-physical-join/spec.md` §11): the column manager's
//! `CompareRow` / `BuildRangesByRow` (called by the index join executors), its `Copy` /
//! `MemoryUsage` (plan cloning and the instance plan cache), the mutable range's
//! `CloneForPlanCache` / `Rebuild` and the rebuild of a cached index join plan (the plan
//! cache), the clones of the three index joins, and the scan-ratio pruning (non-pseudo
//! statistics, which the govec records do not have).
//!
//! Planning itself (candidates, ranges, compare filters, costs, resolved indices) is compared
//! with Go v8.5.8 by the govec domains findbest and postprocess (the index join records).

use std::sync::Arc;

use tidb_base::contextutil::new_plan_cache_tracker;
use tidb_base::kv;
use tidb_base::mysql::{TypeLonglong, TypeTiny};
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_expression::constant::{Constant, ParamMarker};
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::{Column, EvalState, Expr, new_schema};
use tidb_model::IndexInfo;
use tidb_parser::model::CIStr;
use tidb_parser::types::UnspecifiedLength;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_types::datum::{Datum, new_int_datum};
use tidb_types::field_type::new_field_type;

use super::physical_join_tests::{
    col, col_expr, ctx_of, data_source, data_source_with_int_pk, join, session, stats,
};
use crate::PlanCtx;
use crate::base::{PhysicalKind, PhysicalPlan, exhaust_physical_plans};
use crate::core::index_join_path::{
    ColWithCmpFuncManager, IndexJoinPathInfo, IndexJoinRanges, index_join_path_build,
    index_join_path_range_info,
};
use crate::core::physical_plans::{
    BasePhysicalJoin, PhysicalIndexHashJoin, PhysicalIndexJoin, PhysicalIndexMergeJoin,
    PhysicalIndexReader, PhysicalIndexScan, PhysicalTableDual,
};
use crate::core::plan_cache_rebuild::rebuild_range;
use crate::logicalop::LogicalJoin;
use crate::physicalop::PhysicalPlanRef;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::AccessPath;
use tidb_statistics::HistColl;

/// A BIGINT column with UniqueID `uid` at offset `index` of its row.
fn col_at(uid: i64, index: isize) -> Arc<Column> {
    Arc::new(Column {
        index,
        ..(*col(uid)).clone()
    })
}

fn range_strings(r: &IndexJoinRanges) -> Vec<String> {
    r.range()
        .iter()
        .map(|r| String::from_utf8(r.string()).unwrap())
        .collect()
}

/// The manager of `t2.c12 > t1.c1 and t2.c12 <= t1.c1 and t2.c12 < t1.c2` on the next
/// index column `t2.c12` (`indexJoinPathBuildColManager`).
fn manager() -> ColWithCmpFuncManager {
    let mut cwc = ColWithCmpFuncManager {
        target_col: Some(col(12)),
        col_length: UnspecifiedLength,
        affected_col_schema: Some(new_schema(Vec::new())),
        ..Default::default()
    };
    cwc.append_new_expr(
        "gt",
        Arc::new(Expr::Column((*col_at(1, 0)).clone())),
        &[col_at(1, 0)],
    );
    cwc.append_new_expr(
        "le",
        Arc::new(Expr::Column((*col_at(1, 0)).clone())),
        &[col_at(1, 0)],
    );
    cwc.append_new_expr(
        "lt",
        Arc::new(Expr::Column((*col_at(2, 1)).clone())),
        &[col_at(2, 1)],
    );
    cwc
}

#[test]
fn col_manager_appends_each_affected_column_once() {
    let cwc = manager();
    assert_eq!(cwc.op_type, vec!["gt", "le", "lt"]);
    assert_eq!(cwc.op_arg.len(), 3);
    // One empty constant of the target column's type per expression.
    assert_eq!(cwc.tmp_constant.len(), 3);
    assert!(cwc.tmp_constant.iter().all(|c| c.value.is_null()));
    assert_eq!(cwc.tmp_constant[0].ret_type.get_type(), TypeLonglong);
    // t1.c1 is affected twice but appended (with its compare function) once.
    let schema = cwc.affected_col_schema.as_ref().unwrap();
    let uids: Vec<i64> = schema.columns.iter().map(|c| c.unique_id).collect();
    assert_eq!(uids, vec![1, 2]);
    assert_eq!(cwc.compare_funcs.len(), 2);
    assert!(cwc.compare_funcs.iter().all(Option::is_some));
    assert_eq!(
        cwc.string(),
        "gt(Column#12, Column#1) le(Column#12, Column#1) lt(Column#12, Column#2)"
    );
}

#[test]
fn col_manager_copy_is_independent_and_counts_no_spare_capacity() {
    let cwc = manager();
    let mut copied = cwc.copy();
    assert_eq!(copied.string(), cwc.string());
    assert_eq!(copied.col_length, cwc.col_length);
    assert_eq!(copied.compare_funcs.len(), cwc.compare_funcs.len());
    // Go counts the capacities of the slices; a copy holds no spare capacity (make + copy,
    // Schema.Clone), so it counts at most the original's memory, and a copy of the copy the
    // same.
    assert!(copied.memory_usage() <= cwc.memory_usage());
    assert_eq!(copied.copy().memory_usage(), copied.memory_usage());
    assert!(copied.memory_usage() > ColWithCmpFuncManager::default().memory_usage());
    // The copy owns its schema and expressions.
    copied.append_new_expr("ge", col_expr(3), &[col_at(3, 2)]);
    assert_eq!(cwc.op_type.len(), 3);
    assert_eq!(cwc.affected_col_schema.as_ref().unwrap().len(), 2);
    assert_eq!(copied.affected_col_schema.as_ref().unwrap().len(), 3);
}

#[test]
fn col_manager_compares_rows_on_the_affected_columns_in_order() {
    let cwc = manager();
    let ft = new_field_type(TypeLonglong);
    let mut chk = new_chunk_with_capacity(&[&ft, &ft], 4);
    for (c1, c2) in [(1, 9), (1, 9), (1, 3), (2, 0)] {
        chk.append_int64(0, c1);
        chk.append_int64(1, c2);
    }
    let row = |i| chk.get_row(i);
    assert_eq!(cwc.compare_row(row(0), row(1)), 0);
    // c1 ties, c2 decides.
    assert_eq!(cwc.compare_row(row(0), row(2)), 1);
    assert_eq!(cwc.compare_row(row(2), row(0)), -1);
    // c1 decides first.
    assert_eq!(cwc.compare_row(row(0), row(3)), -1);
}

#[test]
fn col_manager_builds_the_ranges_of_an_outer_row() {
    let mut vars = session();
    let ctx = ctx_of(&mut vars);
    let mut cwc = manager();
    let ft = new_field_type(TypeLonglong);
    let mut chk = new_chunk_with_capacity(&[&ft, &ft], 1);
    chk.append_int64(0, 3);
    chk.append_int64(1, 10);
    // c12 > 3 and c12 <= 3 and c12 < 10: empty.
    let ranges = cwc
        .build_ranges_by_row(&ctx.ranger_ctx(), &EvalState::new(), chk.get_row(0))
        .unwrap();
    assert!(ranges.is_empty());
    // The constants hold the values of the row, as Go's shared TmpConstant.
    let values: Vec<i64> = cwc
        .tmp_constant
        .iter()
        .map(|c| c.value.get_int64())
        .collect();
    assert_eq!(values, vec![3, 3, 10]);

    // c12 > 3 and c12 < 10 (drop the `le`).
    cwc.op_type.remove(1);
    cwc.op_arg.remove(1);
    cwc.tmp_constant.remove(1);
    let ranges = cwc
        .build_ranges_by_row(&ctx.ranger_ctx(), &EvalState::new(), chk.get_row(0))
        .unwrap();
    let ranges: Vec<String> = ranges
        .iter()
        .map(|r| String::from_utf8(r.string()).unwrap())
        .collect();
    assert_eq!(ranges, vec!["(3,10)"]);
}

/// A PlanCtx with the parameter values `params`, whose statement uses the plan cache when
/// `use_cache`.
fn param_ctx<'a>(vars: &'a mut SessionVars, params: &[Datum], use_cache: bool) -> PlanCtx<'a> {
    let tracker = Arc::new(new_plan_cache_tracker(None));
    if use_cache {
        tracker.enable_plan_cache();
    }
    let eval = es::new_eval_context(vec![es::with_param_list(params)]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(eval),
        es::with_plan_cache_tracker(tracker),
    ]);
    PlanCtx::new(vars, expr_ctx)
}

/// `t1 JOIN t2 ON t1.c1 = t2.c11 WHERE t2.c12 <op> ?` over the index `t2(c11, c12)`.
fn param_join_path(ctx: &PlanCtx<'_>, op: &str) -> (Arc<AccessPath>, Arc<IndexJoinPathInfo>) {
    let path = Arc::new(AccessPath {
        store_type: kv::TiKV,
        index: Some(Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx"),
            ..Default::default()
        })),
        idx_cols: vec![col(11), col(12)],
        idx_col_lens: vec![UnspecifiedLength, UnspecifiedLength],
        ..Default::default()
    });
    let mut param = Constant::new(new_int_datum(5), new_field_type(TypeLonglong));
    param.param_marker = Some(ParamMarker { order: 0 });
    let pushed = new_function_internal(
        &*ctx.expr_ctx,
        op,
        new_field_type(TypeTiny),
        vec![col_expr(12), Arc::new(Expr::Constant(param))],
    )
    .unwrap();
    let info = Arc::new(IndexJoinPathInfo {
        join_other_conditions: Vec::new(),
        outer_join_keys: vec![col(1)],
        inner_join_keys: vec![col(11)],
        inner_schema: new_schema(vec![col(11), col(12)]),
        inner_pushed_conditions: vec![pushed],
        inner_stats: stats(1000.0),
    });
    (path, info)
}

#[test]
fn mutable_range_is_cloned_and_rebuilt_with_the_new_parameters() {
    let mut vars = session();
    let ctx = param_ctx(&mut vars, &[new_int_datum(5)], true);
    let (path, info) = param_join_path(&ctx, "eq");
    let (res, empty) = index_join_path_build(&ctx, &path, &info, false).unwrap();
    assert!(!empty);
    let res = res.unwrap();
    // The access condition holds a parameter: the ranges are rebuilt for each execution.
    let IndexJoinRanges::Mutable(m) = &res.chosen_ranges else {
        panic!("a mutable range");
    };
    assert_eq!(range_strings(&res.chosen_ranges), vec!["[NULL 5,NULL 5]"]);
    assert!(m.range_info.is_empty());

    let mut cloned = res.chosen_ranges.clone_for_plan_cache();
    assert_eq!(range_strings(&cloned), range_strings(&res.chosen_ranges));

    // A new execution with `? = 7` rebuilds the clone only.
    drop(ctx);
    let ctx = param_ctx(&mut vars, &[new_int_datum(7)], true);
    cloned.rebuild(&ctx).unwrap();
    assert_eq!(range_strings(&cloned), vec!["[NULL 7,NULL 7]"]);
    assert_eq!(range_strings(&res.chosen_ranges), vec!["[NULL 5,NULL 5]"]);
    let IndexJoinRanges::Mutable(m) = &cloned else {
        panic!("a mutable range");
    };
    assert_eq!(m.range_info, "[eq(Column#11, Column#1) eq(Column#12, 7)]");

    // `? = NULL` gives an empty range: the plan is optimized again.
    drop(ctx);
    let ctx = param_ctx(&mut vars, &[Datum::default()], true);
    let err = cloned.rebuild(&ctx).unwrap_err();
    assert_eq!(err.to_string(), "failed to rebuild range: empty range");
}

#[test]
fn ranges_without_parameters_are_not_rebuilt() {
    let mut vars = session();
    // The plan cache is not used: the ranges are fixed.
    let ctx = param_ctx(&mut vars, &[new_int_datum(5)], false);
    let (path, info) = param_join_path(&ctx, "eq");
    let (res, _) = index_join_path_build(&ctx, &path, &info, false).unwrap();
    let mut ranges = res.unwrap().chosen_ranges;
    assert!(matches!(ranges, IndexJoinRanges::Ranges(_)));
    let cloned = ranges.clone_for_plan_cache();
    ranges.rebuild(&ctx).unwrap();
    assert_eq!(range_strings(&ranges), range_strings(&cloned));
}

#[test]
fn index_join_clones_are_deep_and_count_memory_as_go() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    ctx.vars.enable_index_merge_join = true;
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source_with_int_pk(&mut ctx, 11);
    let j = join(&mut ctx, l, r, 0);
    let (plans, _) = exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    let find = |k| plans.iter().find(|p| p.kind() == k).unwrap();

    let ij = find(PhysicalKind::IndexJoin);
    let ij_ref = ij.as_any().downcast_ref::<PhysicalIndexJoin>().unwrap();
    let c = ij.clone_plan().unwrap();
    let c_ref = c.as_any().downcast_ref::<PhysicalIndexJoin>().unwrap();
    assert_eq!(c.kind(), PhysicalKind::IndexJoin);
    assert_eq!(c_ref.key_off2_idx_off, ij_ref.key_off2_idx_off);
    assert_eq!(c_ref.inner_child_idx, ij_ref.inner_child_idx);
    // The inner plan is cloned, not shared.
    let (a, b) = (
        c_ref.inner_plan.as_ref().unwrap(),
        ij_ref.inner_plan.as_ref().unwrap(),
    );
    assert!(!Arc::ptr_eq(a, b));
    assert_eq!(a.kind(), b.kind());
    // Go counts the capacities; a clone holds no spare capacity, a clone of it the same.
    assert!(c.memory_usage() <= ij.memory_usage());
    assert_eq!(c.clone_plan().unwrap().memory_usage(), c.memory_usage());

    let ihj = find(PhysicalKind::IndexHashJoin);
    let c = ihj.clone_plan().unwrap();
    assert_eq!(c.kind(), PhysicalKind::IndexHashJoin);
    let (c_ref, ihj_ref) = (
        c.as_any().downcast_ref::<PhysicalIndexHashJoin>().unwrap(),
        ihj.as_any()
            .downcast_ref::<PhysicalIndexHashJoin>()
            .unwrap(),
    );
    assert_eq!(c_ref.keep_outer_order, ihj_ref.keep_outer_order);
    // The index hash join adds its bool to the index join.
    assert_eq!(ihj.memory_usage(), ihj_ref.index_join.memory_usage() + 1);

    // Go has no PhysicalIndexMergeJoin.Clone: the promoted PhysicalIndexJoin.Clone returns
    // an index join (the merge join fields are lost).
    let imj = find(PhysicalKind::IndexMergeJoin);
    let imj_ref = imj
        .as_any()
        .downcast_ref::<PhysicalIndexMergeJoin>()
        .unwrap();
    let c = imj.clone_plan().unwrap();
    assert_eq!(c.kind(), PhysicalKind::IndexJoin);
    assert!(imj.memory_usage() > imj_ref.index_join.memory_usage());
    ctx.vars.enable_index_merge_join = false;
}

/// A cached index join plan of `t1 JOIN t2 ON t1.c1 = t2.c11 AND t2.c12 > ?` (`? = 5`): the
/// index join over a dual outer side and an index reader of `t2(c11, c12)` on the inner
/// side, as `constructIndexJoin` / `constructInnerIndexScanTask` build it (the inner scan
/// has the template ranges and the range info, no access condition).
fn cached_index_join(ctx: &PlanCtx<'_>) -> PhysicalPlanRef {
    let (path, info) = param_join_path(ctx, "gt");
    let (res, _) = index_join_path_build(ctx, &path, &info, false).unwrap();
    let res = res.unwrap();
    assert!(matches!(res.chosen_ranges, IndexJoinRanges::Mutable(_)));
    let range_info = index_join_path_range_info(ctx, &info.outer_join_keys, &res);
    let mut is = PhysicalIndexScan {
        idx_cols: path.idx_cols.clone().into(),
        idx_col_lens: path.idx_col_lens.clone().into(),
        ranges: res.chosen_ranges.range().to_vec(),
        range_info,
        ..Default::default()
    }
    .init(ctx, 0);
    is.set_schema(new_schema(vec![col(11), col(12)]));
    let mut ir = PhysicalIndexReader {
        index_plan: Some(Arc::new(is)),
        ..Default::default()
    }
    .init(ctx, 0);
    ir.set_schema(new_schema(vec![col(11), col(12)]));
    let inner: PhysicalPlanRef = Arc::new(ir);
    let mut dual = PhysicalTableDual::default().init(ctx, stats(1.0), 0);
    dual.set_schema(new_schema(vec![col(1), col(2)]));
    let mut ij = PhysicalIndexJoin {
        base_join: BasePhysicalJoin {
            inner_child_idx: 1,
            outer_join_keys: vec![col(1)],
            inner_join_keys: vec![col(11)],
            ..Default::default()
        },
        inner_plan: Some(Arc::clone(&inner)),
        ranges: res.chosen_ranges,
        key_off2_idx_off: vec![0],
        ..Default::default()
    }
    .init(ctx, stats(10.0), 0, vec![None, None]);
    ij.set_schema(new_schema(vec![col(1), col(2), col(11), col(12)]));
    ij.set_children(vec![Arc::new(dual), inner]);
    Arc::new(ij)
}

/// The inner index scan of an index join built by [`cached_index_join`].
fn inner_scan(p: &PhysicalPlanRef) -> &PhysicalIndexScan {
    let ij = p.as_any().downcast_ref::<PhysicalIndexJoin>().unwrap();
    let ir = p.children()[ij.inner_child_idx as usize]
        .as_any()
        .downcast_ref::<PhysicalIndexReader>()
        .unwrap();
    ir.index_plans[0]
        .as_any()
        .downcast_ref::<PhysicalIndexScan>()
        .unwrap()
}

fn strings(ranges: &[tidb_sessionctx::ranger::types::Range]) -> Vec<String> {
    ranges
        .iter()
        .map(|r| String::from_utf8(r.string()).unwrap())
        .collect()
}

/// `rebuildRange` of a cached index join (`plan_cache_rebuild.go:86-101`): the mutable
/// range is rebuilt for the new parameter (`x.Ranges.Rebuild`) and written into the inner
/// scan (`updateRange`, ranges and range info); the inner scan is then rebuilt from its own
/// (empty) access conditions, which overwrites its ranges with the full range but keeps the
/// range info (Go v8.5.8, spec §11.9 item 12).
#[test]
fn cached_index_join_rebuilds_its_ranges_and_the_inner_scan_for_new_parameters() {
    let mut vars = session();
    let ctx = param_ctx(&mut vars, &[new_int_datum(5)], true);
    let cached = cached_index_join(&ctx);
    let ij = cached.as_any().downcast_ref::<PhysicalIndexJoin>().unwrap();
    assert_eq!(strings(ij.ranges.range()), vec!["(NULL 5,NULL +inf]"]);
    let old_info = inner_scan(&cached).range_info.clone();
    assert_eq!(old_info, "[eq(Column#11, Column#1) gt(Column#12, 5)]");
    drop(ctx);

    let ctx = param_ctx(&mut vars, &[new_int_datum(7)], true);
    let mut ctx = ctx;
    let mut p = Arc::clone(&cached);
    rebuild_range(&mut ctx, &mut p).unwrap();
    // The index join's own ranges and range info follow the new parameter.
    let ij = p.as_any().downcast_ref::<PhysicalIndexJoin>().unwrap();
    assert_eq!(strings(ij.ranges.range()), vec!["(NULL 7,NULL +inf]"]);
    let IndexJoinRanges::Mutable(m) = &ij.ranges else {
        panic!("a mutable range");
    };
    let new_info = "[eq(Column#11, Column#1) gt(Column#12, 7)]";
    assert_eq!(m.range_info, new_info);
    // updateRange wrote the new range info into the inner scan; its ranges were rebuilt
    // again from its access conditions (none): the full range.
    let is = inner_scan(&p);
    assert_eq!(is.range_info, new_info);
    assert_eq!(strings(&is.ranges), vec!["[NULL,+inf]"]);
    // innerPlan follows the new inner child.
    assert!(Arc::ptr_eq(
        ij.inner_plan.as_ref().unwrap(),
        &p.children()[1]
    ));
    // The cached plan is untouched.
    assert_eq!(inner_scan(&cached).range_info, old_info);
    let cached_ij = cached.as_any().downcast_ref::<PhysicalIndexJoin>().unwrap();
    assert_eq!(
        strings(cached_ij.ranges.range()),
        vec!["(NULL 5,NULL +inf]"]
    );
}

/// Statistics of `rows` rows with a histogram collection of `realtime_count`.
fn hist_stats(rows: f64, realtime_count: i64, pseudo: bool) -> Option<Arc<StatsInfo>> {
    let mut coll = HistColl::default();
    coll.realtime_count = realtime_count;
    coll.pseudo = pseudo;
    Some(Arc::new(StatsInfo {
        row_count: rows,
        hist_coll: Some(Arc::new(coll)),
        ..Default::default()
    }))
}

/// The index join candidates of `t1 JOIN t2 ON t1.c1 = t2.c11` (t2's int handle) with 1000
/// outer rows, `equal_cond_out_cnt` join rows, t2's real-time count `inner_count` and
/// `tidb_opt_index_join_max_scan_rows_ratio = threshold` (non-pseudo statistics on both
/// sides unless `pseudo_inner`).
fn index_joins_with_scan_ratio(
    threshold: f64,
    equal_cond_out_cnt: f64,
    inner_count: i64,
    pseudo_inner: bool,
) -> usize {
    let mut vars = session();
    vars.index_join_max_scan_rows_ratio = threshold;
    let mut ctx = ctx_of(&mut vars);
    let l = data_source(&mut ctx, 0, None, false);
    let r = data_source_with_int_pk(&mut ctx, 11);
    ctx.arena
        .get_mut(l)
        .base_mut()
        .plan
        .set_stats(hist_stats(1000.0, 1000, false));
    ctx.arena
        .get_mut(r)
        .base_mut()
        .plan
        .set_stats(hist_stats(1000.0, inner_count, pseudo_inner));
    let j = join(&mut ctx, l, r, 0);
    ctx.arena
        .downcast_mut::<LogicalJoin>(j)
        .unwrap()
        .equal_cond_out_cnt = equal_cond_out_cnt;
    let (plans, _) = exhaust_physical_plans(&mut ctx, j, &PhysicalProperty::default()).unwrap();
    plans
        .iter()
        .filter(|p| {
            matches!(
                p.kind(),
                PhysicalKind::IndexJoin
                    | PhysicalKind::IndexHashJoin
                    | PhysicalKind::IndexMergeJoin
            )
        })
        .count()
}

/// `shouldPruneIndexJoinByScanRatio` (`exhaust_physical_plans.go:815-839`): with a hash
/// join candidate and no index join hint, the index joins are dropped when
/// `(buildRows + buildRows*probeRowsOne) / (buildRows + innerFullScanRows) >= threshold`,
/// only with a positive threshold, non-pseudo statistics, at least 100 build rows and
/// 100000 index join probe rows.
#[test]
fn index_joins_are_pruned_by_the_scan_ratio() {
    // 1000 outer rows, 200 rows per probe: 201000 / (1000 + 1000) = 100.5 >= 10.
    assert_eq!(index_joins_with_scan_ratio(10.0, 200_000.0, 1000, false), 0);
    // The same ratio under the threshold 200 keeps them.
    assert_eq!(
        index_joins_with_scan_ratio(200.0, 200_000.0, 1000, false),
        2
    );
    // A large inner table: 201000 / (1000 + 1000000) < 10.
    assert_eq!(
        index_joins_with_scan_ratio(10.0, 200_000.0, 1_000_000, false),
        2
    );
    // The gates: threshold 0 (the default), fewer than 100000 probe rows, pseudo inner
    // statistics (with the same real-time count), an unknown inner real-time count.
    assert_eq!(index_joins_with_scan_ratio(0.0, 200_000.0, 1000, false), 2);
    assert_eq!(index_joins_with_scan_ratio(10.0, 99_000.0, 1000, false), 2);
    assert_eq!(index_joins_with_scan_ratio(10.0, 200_000.0, 1000, true), 2);
    assert_eq!(index_joins_with_scan_ratio(10.0, 200_000.0, 0, false), 2);
}
