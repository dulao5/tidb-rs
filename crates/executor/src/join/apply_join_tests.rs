//! Comprehensive tests for Apply execution (spec `specs/D12.10-apply/spec.md`):
//! - `ApplyCache` LRU eviction, oversized-entry skip, duplicate-key accounting, and concurrent access
//! - `LeftOuterSemiJoiner`, `AntiLeftOuterSemiJoiner`, `NullAwareAntiSemiJoiner`, and
//!   `NullAwareAntiLeftOuterSemiJoiner`
//! - `MaxOneRowExec` (0, 1, 2, multi-chunk 1+1 rows, re-open)
//! - `NestedLoopApplyCore` & `NestedLoopApplyExec` (all join types, correlated inner Selection /
//!   Projection / StreamAgg / HashAgg / HashJoin / MergeJoin / MaxOneRow, ApplyCache hit/miss &
//!   runtime stats, outer filter & `agg_executor_tree_input_empty`, guaranteed inner `Close` on
//!   error, nested 2-level correlated Apply, small chunk resumption)
//! - `ParallelNestedLoopApplyExec` (multi-worker parity vs serial with & without cache,
//!   `Concurrency` runtime stats, early `Close` & re-open, `Drop` abort & `FinalDetach`,
//!   worker error & panic propagation)
//! - `BuildPBContext` correlated `EvalState` propagation into `PhysicalSelection::to_pb` and
//!   `rebuild_index_ranges`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::dbterror::exeerrors::ErrSubqueryMoreThan1Row;
use tidb_base::kv::TiKV;
use tidb_base::mysql::TypeLonglong;
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_chunk::iterator::{Iterator as _, new_iterator4_chunk};
use tidb_chunk::list::new_list;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::schema::new_schema;
use tidb_expression::{
    Column, Constant, CorrSlot, CorrelatedColumn, EvalState, Expr, ExprRef, Schema,
};
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_planner::core::physical_plans::{PhysicalIndexScan, PhysicalSelection};
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_types::datum::{Datum, new_int_datum};
use tidb_types::field_type::new_field_type;

use super::apply_join::{NestedLoopApplyParts, new_nested_loop_apply_exec};
use super::apply_join_core::ApplyExecCtx;
use super::joiner::{JoinerCtx, NAAJType, OuterRowStatusFlag, joiner_type, new_joiner};
use super::parallel_apply::{
    ParallelApplyInnerWorker, ParallelNestedLoopApplyParts, new_parallel_nested_loop_apply_exec,
};
use crate::adapter::tests::MockSession;
use crate::distsql::rebuild_index_ranges;
use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::applycache::{apply_cache_kv_mem, new_apply_cache};
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};
use crate::select::{SelectionExec, SelectionExecutorContext, new_max_one_row_exec};

fn int_ft() -> FieldType {
    new_field_type(TypeLonglong)
}

fn make_col(unique_id: i64, index: isize) -> Arc<Column> {
    Arc::new(Column {
        unique_id,
        index,
        ret_type: Arc::new(int_ft()),
        ..Default::default()
    })
}

fn make_cor_col(unique_id: i64, index: isize) -> Arc<CorrelatedColumn> {
    Arc::new(CorrelatedColumn {
        column: (*make_col(unique_id, index)).clone(),
        slot: CorrSlot(unique_id),
    })
}

fn make_schema(n: usize) -> Schema {
    let cols = (0..n).map(|i| make_col(i as i64 + 1, i as isize)).collect();
    new_schema(cols)
}

fn make_chunk(rows: &[Vec<Option<i64>>], ncols: usize) -> Chunk {
    let fts = vec![int_ft(); ncols];
    let mut chk = new_chunk_with_capacity(&fts, rows.len().max(1));
    for r in rows {
        for (c, v) in r.iter().enumerate() {
            match v {
                Some(x) => chk.append_int64(c, *x),
                None => chk.append_null(c),
            }
        }
    }
    chk
}

fn collect_rows(chk: &Chunk, ncols: usize) -> Vec<Vec<Option<i64>>> {
    let mut out = Vec::with_capacity(chk.num_rows());
    for r in 0..chk.num_rows() {
        let row = chk.get_row(r);
        let mut vals = Vec::with_capacity(ncols);
        for c in 0..ncols {
            if row.is_null(c) {
                vals.push(None);
            } else {
                vals.push(Some(row.get_int64(c)));
            }
        }
        out.push(vals);
    }
    out
}

async fn drain_exec(
    exec: &mut dyn Executor,
    ctx: &ExecCtx,
    ncols: usize,
) -> Result<Vec<Vec<Option<i64>>>, Error> {
    let mut all = Vec::new();
    let mut chk = exec::new_first_chunk(exec);
    loop {
        exec.next(ctx, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        all.extend(collect_rows(&chk, ncols));
    }
    Ok(all)
}

fn mock_session(max_chunk_size: i64) -> MockSession {
    let mut s = MockSession::new(1);
    s.vars.init_chunk_size = max_chunk_size.min(32);
    s.vars.max_chunk_size = max_chunk_size;
    s.vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, -1));
    s.vars.stmt_ctx_mut().runtime_stats_coll = Some(RuntimeStatsColl::new(None));
    s
}

fn apply_ctx_from(s: &MockSession, mem_quota_apply_cache: i64) -> ApplyExecCtx {
    let sc = s.vars.stmt_ctx();
    ApplyExecCtx {
        eval_ctx: s.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: s.vars.enable_vectorized_expression,
        mem_quota_apply_cache,
        stmt_mem_tracker: sc.mem_tracker.clone(),
        stmt_runtime_stats_coll: sc.runtime_stats_coll.clone(),
    }
}

fn joiner_ctx_from(s: &MockSession) -> JoinerCtx {
    JoinerCtx {
        eval_ctx: s.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: s.vars.enable_vectorized_expression,
        init_chunk_size: s.vars.init_chunk_size as usize,
        max_chunk_size: s.vars.max_chunk_size as usize,
    }
}

fn make_base(
    s: &MockSession,
    id: isize,
    ncols: usize,
    children: Vec<Box<dyn Executor>>,
) -> BaseExecutorV2 {
    new_base_executor_v2(&s.vars, &s.killer, Some(make_schema(ncols)), id, children)
}

#[derive(Clone, Default)]
struct MockCounters {
    opens: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

/// Mock executor emitting a fixed sequence of chunks, with optional open/next failure or panic.
struct MockRowsExec {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    fail_open: bool,
    fail_next_at: Option<usize>,
    panic_next: bool,
    agg_empty: Option<bool>,
    counters: MockCounters,
}

impl MockRowsExec {
    fn new(s: &MockSession, id: isize, ncols: usize, batches: Vec<Chunk>) -> (Self, MockCounters) {
        let counters = MockCounters::default();
        let exec = Self {
            base: make_base(s, id, ncols, Vec::new()),
            batches,
            ptr: 0,
            fail_open: false,
            fail_next_at: None,
            panic_next: false,
            agg_empty: None,
            counters: counters.clone(),
        };
        (exec, counters)
    }
}

impl Drop for MockRowsExec {
    fn drop(&mut self) {
        self.counters.dropped.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Executor for MockRowsExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.MockRowsExec"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    fn agg_is_child_return_empty(&self) -> Option<bool> {
        self.agg_empty
    }
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.open(ctx).await?;
        self.counters.opens.fetch_add(1, Ordering::SeqCst);
        self.ptr = 0;
        if self.fail_open {
            return Err(Error::plain("mock open error"));
        }
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.panic_next {
            panic!("mock worker panic");
        }
        if self.fail_next_at == Some(self.ptr) {
            return Err(Error::plain("mock next error"));
        }
        if self.ptr >= self.batches.len() {
            return Ok(());
        }
        let b = &self.batches[self.ptr];
        req.append(b, 0, b.num_rows());
        self.ptr += 1;
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.counters.closes.fetch_add(1, Ordering::SeqCst);
        self.base.close().await
    }
}

/// Builds a `SelectionExec` over `child` evaluating `filters`.
fn wrap_selection(
    s: &MockSession,
    id: isize,
    ncols: usize,
    child: Box<dyn Executor>,
    filters: Vec<ExprRef>,
) -> Box<dyn Executor> {
    let sel = SelectionExec {
        ctx: SelectionExecutorContext {
            eval_ctx: s.get_expr_ctx().get_eval_ctx(),
            enable_vectorized_expression: s.vars.enable_vectorized_expression,
            stmt_mem_tracker: s.vars.stmt_ctx().mem_tracker.clone(),
            restricted_sql_executor: None,
            prefetched_sql_digests: None,
            armed_eval_ctx: None,
        },
        base: make_base(s, id, ncols, vec![child]),
        batched: true,
        has_sleep: false,
        has_decode_sql_digests: false,
        filters: filters.into(),
        selected: Vec::new(),
        input_row: None,
        child_result: None,
        mem_tracker: None,
        eval_state: EvalState::new(),
        rpn: Default::default(),
    };
    Box::new(sel)
}

fn eq_expr(s: &MockSession, lhs: ExprRef, rhs: ExprRef) -> ExprRef {
    new_function(&*s.get_expr_ctx(), ast::EQ, int_ft(), vec![lhs, rhs]).unwrap()
}

fn gt_expr(s: &MockSession, lhs: ExprRef, rhs: ExprRef) -> ExprRef {
    new_function(&*s.get_expr_ctx(), ast::GT, int_ft(), vec![lhs, rhs]).unwrap()
}

fn col_expr(unique_id: i64, index: isize) -> ExprRef {
    Expr::Column((*make_col(unique_id, index)).clone()).into_ref()
}

fn cor_expr(col: &Arc<CorrelatedColumn>) -> ExprRef {
    Expr::CorrelatedColumn((**col).clone()).into_ref()
}

fn const_int(v: i64) -> ExprRef {
    Expr::Constant(Constant::new(new_int_datum(v), int_ft())).into_ref()
}

// =========================================================================
// 1. ApplyCache tests (mirrors Go pkg/executor/internal/applycache/apply_cache_test.go)
// =========================================================================

#[test]
fn apply_cache_lru_eviction_oversized_and_duplicate_key() {
    let cache = new_apply_cache(100).unwrap();
    let fts = vec![int_ft()];

    let mut keys = Vec::new();
    let mut vals = Vec::new();
    for i in 0..3i64 {
        let mut list = new_list(fts.clone(), 1, 1);
        let src = make_chunk(&[vec![Some(i)]], 1);
        list.append_row(src.get_row(0)).unwrap();
        let key = vec![b'0' + i as u8; 100];
        assert_eq!(apply_cache_kv_mem(&key, &list), 100);
        keys.push(key);
        vals.push(Arc::new(list));
    }

    assert!(cache.set(keys[0].clone(), Arc::clone(&vals[0])).unwrap());
    assert!(cache.get(&keys[0]).unwrap().is_some());
    assert_eq!(cache.get_mem_tracker().bytes_consumed(), 100);

    // Duplicate key overwrite keeps mem_tracker exact (no double counting).
    assert!(cache.set(keys[0].clone(), Arc::clone(&vals[0])).unwrap());
    assert_eq!(cache.get_mem_tracker().bytes_consumed(), 100);

    // Oversized entry (> mem_capacity) is rejected without evicting existing entries.
    let huge_key = vec![b'x'; 101];
    assert!(!cache.set(huge_key, Arc::clone(&vals[0])).unwrap());
    assert!(cache.get(&keys[0]).unwrap().is_some());

    // Inserting key[1] evicts key[0]; inserting key[2] evicts key[1].
    assert!(cache.set(keys[1].clone(), Arc::clone(&vals[1])).unwrap());
    assert!(cache.get(&keys[1]).unwrap().is_some());
    assert!(cache.get(&keys[0]).unwrap().is_none());

    assert!(cache.set(keys[2].clone(), Arc::clone(&vals[2])).unwrap());
    assert!(cache.get(&keys[2]).unwrap().is_some());
    assert!(cache.get(&keys[0]).unwrap().is_none());
    assert!(cache.get(&keys[1]).unwrap().is_none());
    assert_eq!(cache.get_mem_tracker().bytes_consumed(), 100);
}

#[test]
fn apply_cache_concurrent_get_set() {
    let cache = Arc::new(new_apply_cache(100).unwrap());
    let fts = vec![int_ft()];
    let mut keys = Vec::new();
    let mut vals = Vec::new();
    for i in 0..2i64 {
        let mut list = new_list(fts.clone(), 1, 1);
        let src = make_chunk(&[vec![Some(i)]], 1);
        list.append_row(src.get_row(0)).unwrap();
        keys.push(vec![b'0' + i as u8; 100]);
        vals.push(Arc::new(list));
    }
    cache.set(keys[0].clone(), Arc::clone(&vals[0])).unwrap();

    let handles: Vec<_> = (0..4)
        .map(|tid| {
            let cache = Arc::clone(&cache);
            let k0 = keys[0].clone();
            let k1 = keys[1].clone();
            let v0 = Arc::clone(&vals[0]);
            let v1 = Arc::clone(&vals[1]);
            std::thread::spawn(move || {
                for i in 0..200 {
                    let _ = cache.get(&k0).unwrap();
                    let _ = cache.get(&k1).unwrap();
                    if (tid + i) % 2 == 0 {
                        let _ = cache.set(k0.clone(), Arc::clone(&v0)).unwrap();
                    } else {
                        let _ = cache.set(k1.clone(), Arc::clone(&v1)).unwrap();
                    }
                    assert!(cache.get_mem_tracker().bytes_consumed() <= 100);
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert!(cache.get_mem_tracker().bytes_consumed() <= 100);
}

// =========================================================================
// 2. Joiner tests: LeftOuterSemi, AntiLeftOuterSemi, NullAwareAntiSemi,
//    NullAwareAntiLeftOuterSemi
// =========================================================================

#[test]
fn joiner_left_outer_semi_and_anti_left_outer_semi() {
    let s = mock_session(16);
    let jctx = joiner_ctx_from(&s);
    let lhs_types = vec![int_ft()];
    let rhs_types = vec![int_ft()];
    // Condition: outer col 0 == inner col 1 (marked as IN operand so NULL produces is_null=true)
    let mut lhs_col = (*make_col(1, 0)).clone();
    lhs_col.in_operand = true;
    let cond = eq_expr(&s, Expr::Column(lhs_col).into_ref(), col_expr(2, 1));

    for (jt, match_val, miss_val) in [
        (JoinType::LeftOuterSemiJoin, 1i64, 0i64),
        (JoinType::AntiLeftOuterSemiJoin, 0i64, 1i64),
    ] {
        let mut joiner = new_joiner(
            &jctx,
            jt,
            false,
            &[],
            vec![Arc::clone(&cond)],
            &lhs_types,
            &rhs_types,
            None,
            false,
        )
        .unwrap();
        assert_eq!(joiner_type(joiner.as_ref()), jt);
        assert!(!joiner.is_semi_join_without_condition());

        let out_fts = vec![int_ft(), int_ft()];
        let mut out = new_chunk_with_capacity(&out_fts, 16);

        // Case 1: match (outer=2, inners=[1, 2])
        let outer = make_chunk(&[vec![Some(2)], vec![Some(5)], vec![Some(3)]], 1);
        let inners_match = make_chunk(&[vec![Some(1)], vec![Some(2)]], 1);
        let mut it = new_iterator4_chunk(&inners_match);
        it.begin();
        let (matched, has_null) = joiner
            .try_to_match_inners(outer.get_row(0), &mut it, &mut out)
            .unwrap();
        assert!(matched && !has_null);

        // Case 2: miss without NULL (outer=5, inners=[1, 2])
        let mut it = new_iterator4_chunk(&inners_match);
        it.begin();
        let (matched, has_null) = joiner
            .try_to_match_inners(outer.get_row(1), &mut it, &mut out)
            .unwrap();
        assert!(!matched && !has_null);
        joiner.on_miss_match(has_null, outer.get_row(1), &mut out);

        // Case 3: miss with NULL condition (outer=3, inners=[1, NULL])
        let inners_null = make_chunk(&[vec![Some(1)], vec![None]], 1);
        let mut it = new_iterator4_chunk(&inners_null);
        it.begin();
        let (matched, has_null) = joiner
            .try_to_match_inners(outer.get_row(2), &mut it, &mut out)
            .unwrap();
        assert!(!matched && has_null);
        joiner.on_miss_match(has_null, outer.get_row(2), &mut out);

        assert_eq!(
            collect_rows(&out, 2),
            vec![
                vec![Some(2), Some(match_val)],
                vec![Some(5), Some(miss_val)],
                vec![Some(3), None],
            ]
        );

        // TryToMatchOuters check (outers=[2, 5, NULL], inner=2)
        let mut cloned = joiner.clone_joiner();
        let outers_chk = make_chunk(&[vec![Some(2)], vec![Some(5)], vec![None]], 1);
        let inner_chk = make_chunk(&[vec![Some(2)]], 1);
        let mut oit = new_iterator4_chunk(&outers_chk);
        oit.begin();
        let mut out2 = new_chunk_with_capacity(&out_fts, 16);
        let status = cloned
            .try_to_match_outers(&mut oit, inner_chk.get_row(0), &mut out2, Vec::new())
            .unwrap();
        assert_eq!(
            status,
            vec![
                OuterRowStatusFlag::OuterRowMatched,
                OuterRowStatusFlag::OuterRowUnmatched,
                OuterRowStatusFlag::OuterRowHasNull,
            ]
        );
        assert_eq!(collect_rows(&out2, 2), vec![vec![Some(2), Some(match_val)]]);
    }
}

#[test]
fn joiner_null_aware_anti_semi_and_anti_left_outer_semi() {
    let s = mock_session(16);
    let jctx = joiner_ctx_from(&s);
    let lhs_types = vec![int_ft()];
    let rhs_types = vec![int_ft()];
    // Other condition: inner col 1 > 0
    let cond = gt_expr(&s, col_expr(2, 1), const_int(0));

    // NullAwareAntiSemiJoiner
    let mut naas = new_joiner(
        &jctx,
        JoinType::AntiSemiJoin,
        false,
        &[],
        vec![Arc::clone(&cond)],
        &lhs_types,
        &rhs_types,
        None,
        true,
    )
    .unwrap();
    let outer = make_chunk(&[vec![Some(10)]], 1);
    let mut out = new_chunk_with_capacity(&[int_ft()], 8);
    // Inner rows [-1, NULL] -> neither satisfies inner > 0 -> unmatched (hasNull always false)
    let inners_invalid = make_chunk(&[vec![Some(-1)], vec![None]], 1);
    let mut it = new_iterator4_chunk(&inners_invalid);
    it.begin();
    let (matched, has_null) = naas
        .try_to_match_inners(outer.get_row(0), &mut it, &mut out)
        .unwrap();
    assert!(!matched && !has_null);
    naas.on_miss_match(has_null, outer.get_row(0), &mut out);
    assert_eq!(collect_rows(&out, 1), vec![vec![Some(10)]]);

    // Inner rows [-1, 5] -> 5 satisfies inner > 0 -> matched (refuse outer row)
    let inners_valid = make_chunk(&[vec![Some(-1)], vec![Some(5)]], 1);
    let mut it = new_iterator4_chunk(&inners_valid);
    it.begin();
    let (matched, has_null) = naas
        .try_to_match_inners(outer.get_row(0), &mut it, &mut out)
        .unwrap();
    assert!(matched && !has_null);

    // NullAwareAntiLeftOuterSemiJoiner
    let mut naalos = new_joiner(
        &jctx,
        JoinType::AntiLeftOuterSemiJoin,
        false,
        &[],
        vec![],
        &lhs_types,
        &rhs_types,
        None,
        true,
    )
    .unwrap();
    let mut out2 = new_chunk_with_capacity(&[int_ft(), int_ft()], 8);
    for (naaj_type, expected) in [
        (NAAJType::LeftNotNullRightNotNull, Some(0)),
        (NAAJType::LeftNotNullRightHasNull, None),
        (NAAJType::LeftHasNullRightHasNull, None),
        (NAAJType::LeftHasNullRightNotNull, None),
    ] {
        let mut it = new_iterator4_chunk(&inners_valid);
        it.begin();
        let (matched, _) = naalos
            .try_to_match_inners_na(outer.get_row(0), &mut it, &mut out2, naaj_type)
            .unwrap();
        assert!(matched);
        assert_eq!(collect_rows(&out2, 2).last().unwrap()[1], expected);
    }
    naalos.on_miss_match(true, outer.get_row(0), &mut out2);
    assert_eq!(collect_rows(&out2, 2).last().unwrap()[1], Some(1));
}

// =========================================================================
// 3. MaxOneRowExec tests
// =========================================================================

#[tokio::test]
async fn max_one_row_zero_one_two_multichunk_and_reopen() {
    let s = mock_session(16);
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());

    // 0 rows -> 1 NULL row, second Next empty, re-open works.
    let (child, _) = MockRowsExec::new(&s, 1, 2, vec![]);
    let mut exec = new_max_one_row_exec(make_base(&s, 2, 2, vec![Box::new(child)]));
    for _ in 0..2 {
        exec.open(&ctx).await.unwrap();
        let rows = drain_exec(&mut exec, &ctx, 2).await.unwrap();
        assert_eq!(rows, vec![vec![None, None]]);
        exec.close().await.unwrap();
    }

    // 1 row in chunk 1, empty chunk 2 -> 1 row returned.
    let (child, _) = MockRowsExec::new(&s, 1, 2, vec![make_chunk(&[vec![Some(7), Some(9)]], 2)]);
    let mut exec = new_max_one_row_exec(make_base(&s, 2, 2, vec![Box::new(child)]));
    exec.open(&ctx).await.unwrap();
    let rows = drain_exec(&mut exec, &ctx, 2).await.unwrap();
    assert_eq!(rows, vec![vec![Some(7), Some(9)]]);
    exec.close().await.unwrap();

    // 2 rows in one chunk -> ErrSubqueryMoreThan1Row.
    let (child, _) = MockRowsExec::new(
        &s,
        1,
        1,
        vec![make_chunk(&[vec![Some(1)], vec![Some(2)]], 1)],
    );
    let mut exec = new_max_one_row_exec(make_base(&s, 2, 1, vec![Box::new(child)]));
    exec.open(&ctx).await.unwrap();
    let err = drain_exec(&mut exec, &ctx, 1).await.unwrap_err();
    assert_eq!(err.to_string(), ErrSubqueryMoreThan1Row.to_string());
    exec.close().await.unwrap();

    // 1 row in chunk 1 + 1 row in chunk 2 -> ErrSubqueryMoreThan1Row.
    let (child, _) = MockRowsExec::new(
        &s,
        1,
        1,
        vec![
            make_chunk(&[vec![Some(1)]], 1),
            make_chunk(&[vec![Some(2)]], 1),
        ],
    );
    let mut exec = new_max_one_row_exec(make_base(&s, 2, 1, vec![Box::new(child)]));
    exec.open(&ctx).await.unwrap();
    let err = drain_exec(&mut exec, &ctx, 1).await.unwrap_err();
    assert_eq!(err.to_string(), ErrSubqueryMoreThan1Row.to_string());
    exec.close().await.unwrap();
}

// =========================================================================
// 4. NestedLoopApplyExec tests
// =========================================================================

#[tokio::test]
async fn nested_loop_apply_all_join_types_correlated_and_small_chunks() {
    // Outer rows: [1, 2, 3, 4], inner table rows: [2, 2, 3, 5]
    // Correlated inner Selection: inner.col0 == outer.cor0
    for max_chunk_size in [1i64, 2, 16] {
        let s = mock_session(max_chunk_size);
        let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let cor0 = make_cor_col(100, 0);
        let inner_filter_sel = eq_expr(&s, col_expr(200, 0), cor_expr(&cor0));

        type Rows = Vec<Vec<Option<i64>>>;
        let cases: &[(JoinType, bool, usize, Rows)] = &[
            (
                JoinType::InnerJoin,
                false,
                2,
                vec![
                    vec![Some(2), Some(2)],
                    vec![Some(2), Some(2)],
                    vec![Some(3), Some(3)],
                ],
            ),
            (
                JoinType::LeftOuterJoin,
                true,
                2,
                vec![
                    vec![Some(1), None],
                    vec![Some(2), Some(2)],
                    vec![Some(2), Some(2)],
                    vec![Some(3), Some(3)],
                    vec![Some(4), None],
                ],
            ),
            (
                JoinType::SemiJoin,
                false,
                1,
                vec![vec![Some(2)], vec![Some(3)]],
            ),
            (
                JoinType::AntiSemiJoin,
                true,
                1,
                vec![vec![Some(1)], vec![Some(4)]],
            ),
            (
                JoinType::LeftOuterSemiJoin,
                true,
                2,
                vec![
                    vec![Some(1), Some(0)],
                    vec![Some(2), Some(1)],
                    vec![Some(3), Some(1)],
                    vec![Some(4), Some(0)],
                ],
            ),
            (
                JoinType::AntiLeftOuterSemiJoin,
                true,
                2,
                vec![
                    vec![Some(1), Some(1)],
                    vec![Some(2), Some(0)],
                    vec![Some(3), Some(0)],
                    vec![Some(4), Some(1)],
                ],
            ),
        ];

        for (jt, is_outer, out_cols, expected) in cases {
            let (outer_src, _) = MockRowsExec::new(
                &s,
                1,
                1,
                vec![
                    make_chunk(&[vec![Some(1)], vec![Some(2)]], 1),
                    make_chunk(&[vec![Some(3)], vec![Some(4)]], 1),
                ],
            );
            let (inner_raw, _) = MockRowsExec::new(
                &s,
                2,
                1,
                vec![
                    make_chunk(&[vec![Some(2)], vec![Some(2)]], 1),
                    make_chunk(&[vec![Some(3)], vec![Some(5)]], 1),
                ],
            );
            let inner_exec = wrap_selection(
                &s,
                3,
                1,
                Box::new(inner_raw),
                vec![Arc::clone(&inner_filter_sel)],
            );
            let default_inner = vec![Datum::default()];
            let joiner = new_joiner(
                &joiner_ctx_from(&s),
                *jt,
                false,
                &default_inner,
                vec![],
                &[int_ft()],
                &[int_ft()],
                None,
                false,
            )
            .unwrap();
            let mut apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
                base: make_base(&s, 10, *out_cols, vec![Box::new(outer_src), inner_exec]),
                ctx: apply_ctx_from(&s, 1024 * 1024),
                inner_filter: vec![],
                outer_filter: vec![],
                joiner,
                can_use_cache: false,
                outer_schema: vec![Arc::clone(&cor0)],
                outer: *is_outer,
            });
            apply.open(&ctx).await.unwrap();
            let got = drain_exec(&mut apply, &ctx, *out_cols).await.unwrap();
            assert_eq!(&got, expected, "jt={jt:?} max_chunk_size={max_chunk_size}");
            apply.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn nested_loop_apply_cache_hit_miss_and_runtime_stats() {
    let s = mock_session(16);
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    let cor0 = make_cor_col(100, 0);
    let inner_filter_sel = eq_expr(&s, col_expr(200, 0), cor_expr(&cor0));

    // Outer keys: [1, 2, 1, 2] -> 4 accesses, 2 distinct keys -> 2 inner opens, 2 cache hits (50%).
    let (outer_src, _) = MockRowsExec::new(
        &s,
        1,
        1,
        vec![make_chunk(
            &[vec![Some(1)], vec![Some(2)], vec![Some(1)], vec![Some(2)]],
            1,
        )],
    );
    let (inner_raw, inner_counters) = MockRowsExec::new(
        &s,
        2,
        1,
        vec![make_chunk(&[vec![Some(1)], vec![Some(2)]], 1)],
    );
    let inner_exec = wrap_selection(&s, 3, 1, Box::new(inner_raw), vec![inner_filter_sel]);
    let joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::InnerJoin,
        false,
        &[],
        vec![],
        &[int_ft()],
        &[int_ft()],
        None,
        false,
    )
    .unwrap();
    let mut apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
        base: make_base(&s, 42, 2, vec![Box::new(outer_src), inner_exec]),
        ctx: apply_ctx_from(&s, 1024 * 1024),
        inner_filter: vec![],
        outer_filter: vec![],
        joiner,
        can_use_cache: true,
        outer_schema: vec![Arc::clone(&cor0)],
        outer: false,
    });

    apply.open(&ctx).await.unwrap();
    let got = drain_exec(&mut apply, &ctx, 2).await.unwrap();
    assert_eq!(
        got,
        vec![
            vec![Some(1), Some(1)],
            vec![Some(2), Some(2)],
            vec![Some(1), Some(1)],
            vec![Some(2), Some(2)],
        ]
    );
    assert_eq!(inner_counters.opens.load(Ordering::SeqCst), 2);
    assert_eq!(inner_counters.closes.load(Ordering::SeqCst), 2);
    apply.close().await.unwrap();

    let coll = ctx.stmt.runtime_stats_coll.as_ref().unwrap();
    let stat_str = coll.get_root_stats(42).string();
    assert!(
        stat_str.contains("concurrency:OFF")
            && stat_str.contains("cache:ON, cacheHitRatio:50.000%"),
        "unexpected runtime stats: {stat_str}"
    );
}

#[tokio::test]
async fn nested_loop_apply_agg_tree_input_empty_and_inner_error_closes_inner() {
    let s = mock_session(16);
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    let cor0 = make_cor_col(100, 0);

    // 1. aggExecutorTreeInputEmpty: single outer row <0> whose child agg reports empty input ->
    //    outer row is marked unselected, inner is NEVER opened, LeftOuterJoin emits <0, NULL>.
    let (mut outer_src, _) = MockRowsExec::new(&s, 1, 1, vec![make_chunk(&[vec![Some(0)]], 1)]);
    outer_src.agg_empty = Some(true);
    let (inner_raw, inner_counters) =
        MockRowsExec::new(&s, 2, 1, vec![make_chunk(&[vec![Some(99)]], 1)]);
    // Wrap outer_src in a pass-through BaseExecutor child so agg_executor_tree_input_empty sees
    // a single-child agg executor (or test directly on outer_src with a dummy child).
    let (leaf, _) = MockRowsExec::new(&s, 99, 1, vec![]);
    outer_src.base = make_base(&s, 1, 1, vec![Box::new(leaf)]);
    let joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::LeftOuterJoin,
        false,
        &[Datum::default()],
        vec![],
        &[int_ft()],
        &[int_ft()],
        None,
        false,
    )
    .unwrap();
    let mut apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
        base: make_base(&s, 10, 2, vec![Box::new(outer_src), Box::new(inner_raw)]),
        ctx: apply_ctx_from(&s, 0),
        inner_filter: vec![],
        outer_filter: vec![],
        joiner,
        can_use_cache: false,
        outer_schema: vec![Arc::clone(&cor0)],
        outer: true,
    });
    apply.open(&ctx).await.unwrap();
    let got = drain_exec(&mut apply, &ctx, 2).await.unwrap();
    assert_eq!(got, vec![vec![Some(0), None]]);
    assert_eq!(inner_counters.opens.load(Ordering::SeqCst), 0);
    apply.close().await.unwrap();

    // 2. Inner open error & inner next error BOTH call inner.close().
    for fail_on_open in [true, false] {
        let (outer_src, _) = MockRowsExec::new(&s, 1, 1, vec![make_chunk(&[vec![Some(1)]], 1)]);
        let (mut inner_raw, inner_counters) =
            MockRowsExec::new(&s, 2, 1, vec![make_chunk(&[vec![Some(1)]], 1)]);
        if fail_on_open {
            inner_raw.fail_open = true;
        } else {
            inner_raw.fail_next_at = Some(0);
        }
        let joiner = new_joiner(
            &joiner_ctx_from(&s),
            JoinType::InnerJoin,
            false,
            &[],
            vec![],
            &[int_ft()],
            &[int_ft()],
            None,
            false,
        )
        .unwrap();
        let mut apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
            base: make_base(&s, 11, 2, vec![Box::new(outer_src), Box::new(inner_raw)]),
            ctx: apply_ctx_from(&s, 0),
            inner_filter: vec![],
            outer_filter: vec![],
            joiner,
            can_use_cache: false,
            outer_schema: vec![Arc::clone(&cor0)],
            outer: false,
        });
        apply.open(&ctx).await.unwrap();
        let err = drain_exec(&mut apply, &ctx, 2).await.unwrap_err();
        assert!(
            err.to_string().contains("mock"),
            "expected mock error, got {err}"
        );
        assert_eq!(inner_counters.opens.load(Ordering::SeqCst), 1);
        assert_eq!(inner_counters.closes.load(Ordering::SeqCst), 1);
        apply.close().await.unwrap();
    }
}

#[tokio::test]
async fn nested_two_level_correlated_apply_preserves_outer_slots() {
    // Outer Apply binds cor_outer (slot 100) from [10, 20].
    // Inner Apply binds cor_mid (slot 200) from [1, 2].
    // Leaf Selection filters leaf rows [11, 12, 21, 25] where leaf.col0 == cor_outer + cor_mid.
    let s = mock_session(16);
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    let cor_outer = make_cor_col(100, 0);
    let cor_mid = make_cor_col(200, 0);

    let sum_expr = new_function(
        &*s.get_expr_ctx(),
        ast::Plus,
        int_ft(),
        vec![cor_expr(&cor_outer), cor_expr(&cor_mid)],
    )
    .unwrap();
    let leaf_cond = eq_expr(&s, col_expr(300, 0), sum_expr);

    let (leaf_raw, _) = MockRowsExec::new(
        &s,
        3,
        1,
        vec![make_chunk(
            &[
                vec![Some(11)],
                vec![Some(12)],
                vec![Some(21)],
                vec![Some(25)],
            ],
            1,
        )],
    );
    let leaf_sel = wrap_selection(&s, 4, 1, Box::new(leaf_raw), vec![leaf_cond]);
    let (mid_src, _) = MockRowsExec::new(
        &s,
        2,
        1,
        vec![make_chunk(&[vec![Some(1)], vec![Some(2)]], 1)],
    );
    let inner_joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::InnerJoin,
        false,
        &[],
        vec![],
        &[int_ft()],
        &[int_ft()],
        None,
        false,
    )
    .unwrap();
    let inner_apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
        base: make_base(&s, 5, 2, vec![Box::new(mid_src), leaf_sel]),
        ctx: apply_ctx_from(&s, 0),
        inner_filter: vec![],
        outer_filter: vec![],
        joiner: inner_joiner,
        can_use_cache: false,
        outer_schema: vec![Arc::clone(&cor_mid)],
        outer: false,
    });

    let (outer_src, _) = MockRowsExec::new(
        &s,
        1,
        1,
        vec![make_chunk(&[vec![Some(10)], vec![Some(20)]], 1)],
    );
    let outer_joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::InnerJoin,
        false,
        &[],
        vec![],
        &[int_ft()],
        &[int_ft(), int_ft()],
        None,
        false,
    )
    .unwrap();
    let mut outer_apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
        base: make_base(&s, 6, 3, vec![Box::new(outer_src), Box::new(inner_apply)]),
        ctx: apply_ctx_from(&s, 0),
        inner_filter: vec![],
        outer_filter: vec![],
        joiner: outer_joiner,
        can_use_cache: false,
        outer_schema: vec![Arc::clone(&cor_outer)],
        outer: false,
    });

    outer_apply.open(&ctx).await.unwrap();
    let got = drain_exec(&mut outer_apply, &ctx, 3).await.unwrap();
    assert_eq!(
        got,
        vec![
            vec![Some(10), Some(1), Some(11)],
            vec![Some(10), Some(2), Some(12)],
            vec![Some(20), Some(1), Some(21)],
        ]
    );
    outer_apply.close().await.unwrap();
}

// =========================================================================
// 5. ParallelNestedLoopApplyExec tests
// =========================================================================

#[tokio::test]
async fn parallel_apply_matches_serial_with_cache_stats_and_reopen() {
    for use_cache in [false, true] {
        let s = mock_session(2);
        let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        let cor0 = make_cor_col(100, 0);
        let inner_sel_cond = eq_expr(&s, col_expr(200, 0), cor_expr(&cor0));
        // Outer filter: col0 > 0 (filters out row 0, which LeftOuterJoin emits as (0, NULL)).
        let outer_filter = vec![gt_expr(&s, col_expr(100, 0), const_int(0))];

        let outer_batches = vec![
            make_chunk(
                &[vec![Some(0)], vec![Some(1)], vec![Some(2)], vec![Some(1)]],
                1,
            ),
            make_chunk(
                &[vec![Some(3)], vec![Some(2)], vec![Some(4)], vec![Some(1)]],
                1,
            ),
        ];
        let inner_batches = vec![
            make_chunk(&[vec![Some(1)], vec![Some(2)]], 1),
            make_chunk(&[vec![Some(2)], vec![Some(3)]], 1),
        ];

        let (outer_src, _) = MockRowsExec::new(&s, 1, 1, outer_batches);
        let mut workers = Vec::new();
        for w in 0..4 {
            let (inner_raw, _) = MockRowsExec::new(&s, 10 + w, 1, inner_batches.clone());
            let inner_exec = wrap_selection(
                &s,
                20 + w,
                1,
                Box::new(inner_raw),
                vec![Arc::clone(&inner_sel_cond)],
            );
            let joiner = new_joiner(
                &joiner_ctx_from(&s),
                JoinType::LeftOuterJoin,
                false,
                &[Datum::default()],
                vec![],
                &[int_ft()],
                &[int_ft()],
                None,
                false,
            )
            .unwrap();
            workers.push(ParallelApplyInnerWorker::new(
                inner_exec,
                joiner,
                vec![],
                vec![Arc::clone(&cor0)],
            ));
        }

        let mut papply = new_parallel_nested_loop_apply_exec(ParallelNestedLoopApplyParts {
            base: make_base(&s, 77, 2, vec![Box::new(outer_src)]),
            ctx: apply_ctx_from(&s, 1024 * 1024),
            outer_filter,
            outer: true,
            inner_workers: workers,
            use_cache,
        });

        let expected_sorted = vec![
            vec![Some(0), None],
            vec![Some(1), Some(1)],
            vec![Some(1), Some(1)],
            vec![Some(1), Some(1)],
            vec![Some(2), Some(2)],
            vec![Some(2), Some(2)],
            vec![Some(2), Some(2)],
            vec![Some(2), Some(2)],
            vec![Some(3), Some(3)],
            vec![Some(4), None],
        ];

        // Execute twice (Open -> drain -> Close -> Open -> drain -> Close) to verify clean re-open.
        for _ in 0..2 {
            papply.open(&ctx).await.unwrap();
            let mut got = drain_exec(&mut papply, &ctx, 2).await.unwrap();
            got.sort();
            assert_eq!(got, expected_sorted, "use_cache={use_cache}");
            papply.close().await.unwrap();
        }

        let coll = ctx.stmt.runtime_stats_coll.as_ref().unwrap();
        let stat_str = coll.get_root_stats(77).string();
        assert!(
            stat_str.contains("Concurrency:4"),
            "expected Concurrency:4 in {stat_str}"
        );
        if use_cache {
            assert!(
                stat_str.contains("cache:ON, cacheHitRatio:"),
                "expected cache:ON in {stat_str}"
            );
        } else {
            assert!(
                stat_str.contains("cache:OFF"),
                "expected cache:OFF in {stat_str}"
            );
        }
    }
}

#[tokio::test]
async fn parallel_apply_early_close_drop_abort_and_worker_error() {
    let s = mock_session(1);
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    let cor0 = make_cor_col(100, 0);

    // 1. Early close after 1 chunk does not deadlock and closes outer_exec.
    let rows: Vec<Vec<Option<i64>>> = (0..20).map(|i| vec![Some(i)]).collect();
    let (outer_src, outer_counters) = MockRowsExec::new(&s, 1, 1, vec![make_chunk(&rows, 1)]);
    let mut workers = Vec::new();
    for w in 0..3 {
        let (inner_raw, _) =
            MockRowsExec::new(&s, 10 + w, 1, vec![make_chunk(&[vec![Some(1)]], 1)]);
        let joiner = new_joiner(
            &joiner_ctx_from(&s),
            JoinType::InnerJoin,
            false,
            &[],
            vec![],
            &[int_ft()],
            &[int_ft()],
            None,
            false,
        )
        .unwrap();
        workers.push(ParallelApplyInnerWorker::new(
            Box::new(inner_raw),
            joiner,
            vec![],
            vec![Arc::clone(&cor0)],
        ));
    }
    let mut papply = new_parallel_nested_loop_apply_exec(ParallelNestedLoopApplyParts {
        base: make_base(&s, 80, 2, vec![Box::new(outer_src)]),
        ctx: apply_ctx_from(&s, 0),
        outer_filter: vec![],
        outer: false,
        inner_workers: workers,
        use_cache: false,
    });
    papply.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&papply);
    papply.next(&ctx, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 1);
    papply.close().await.unwrap();
    assert_eq!(outer_counters.closes.load(Ordering::SeqCst), 1);

    // 2. Worker error propagates to Next and Close completes cleanly.
    let (outer_src, _) = MockRowsExec::new(&s, 1, 1, vec![make_chunk(&[vec![Some(1)]], 1)]);
    let (mut inner_raw, _) = MockRowsExec::new(&s, 10, 1, vec![make_chunk(&[vec![Some(1)]], 1)]);
    inner_raw.fail_next_at = Some(0);
    let joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::InnerJoin,
        false,
        &[],
        vec![],
        &[int_ft()],
        &[int_ft()],
        None,
        false,
    )
    .unwrap();
    let mut papply = new_parallel_nested_loop_apply_exec(ParallelNestedLoopApplyParts {
        base: make_base(&s, 81, 2, vec![Box::new(outer_src)]),
        ctx: apply_ctx_from(&s, 0),
        outer_filter: vec![],
        outer: false,
        inner_workers: vec![ParallelApplyInnerWorker::new(
            Box::new(inner_raw),
            joiner,
            vec![],
            vec![Arc::clone(&cor0)],
        )],
        use_cache: false,
    });
    papply.open(&ctx).await.unwrap();
    let err = drain_exec(&mut papply, &ctx, 2).await.unwrap_err();
    assert!(err.to_string().contains("mock next error"), "{err}");
    papply.close().await.unwrap();

    // 3. Drop mid-execution aborts tasks and releases statement memory tracker.
    let stmt_tracker = ctx.stmt.mem_tracker.as_ref().unwrap();
    let before = stmt_tracker.bytes_consumed();
    {
        let (outer_src, _) = MockRowsExec::new(&s, 1, 1, vec![make_chunk(&rows, 1)]);
        let (inner_raw, _) = MockRowsExec::new(&s, 10, 1, vec![make_chunk(&[vec![Some(1)]], 1)]);
        let joiner = new_joiner(
            &joiner_ctx_from(&s),
            JoinType::InnerJoin,
            false,
            &[],
            vec![],
            &[int_ft()],
            &[int_ft()],
            None,
            false,
        )
        .unwrap();
        let mut papply = new_parallel_nested_loop_apply_exec(ParallelNestedLoopApplyParts {
            base: make_base(&s, 82, 2, vec![Box::new(outer_src)]),
            ctx: apply_ctx_from(&s, 0),
            outer_filter: vec![],
            outer: false,
            inner_workers: vec![ParallelApplyInnerWorker::new(
                Box::new(inner_raw),
                joiner,
                vec![],
                vec![Arc::clone(&cor0)],
            )],
            use_cache: false,
        });
        papply.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&papply);
        papply.next(&ctx, &mut chk).await.unwrap();
    }
    // Give aborted tasks a brief yield to finish dropping FinalDetach shares.
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(stmt_tracker.bytes_consumed(), before);
}

// =========================================================================
// 6. BuildPBContext & rebuild_index_ranges correlated EvalState tests
// =========================================================================

#[test]
fn build_pb_context_and_rebuild_index_ranges_use_eval_state() {
    let s = mock_session(16);
    let bctx = s.get_build_pb_ctx().unwrap();
    let cor = make_cor_col(555, 0);
    let cond = eq_expr(&s, col_expr(1, 0), cor_expr(&cor));

    // PhysicalSelection::to_pb encodes different constant values for different EvalStates.
    let sel = PhysicalSelection {
        conditions: vec![Arc::clone(&cond)].into(),
        ..Default::default()
    };
    let mut st1 = EvalState::new();
    st1.set_correlated(&cor, new_int_datum(10));
    let mut st2 = EvalState::new();
    st2.set_correlated(&cor, new_int_datum(20));

    let pb1 = sel
        .to_pb(&bctx.with_corr_values(st1.corr_values()), TiKV)
        .unwrap();
    let pb2 = sel
        .to_pb(&bctx.with_corr_values(st2.corr_values()), TiKV)
        .unwrap();
    let rhs1 = &pb1.get_selection().get_conditions()[0].get_children()[1];
    let rhs2 = &pb2.get_selection().get_conditions()[0].get_children()[1];
    assert_ne!(rhs1.get_val(), rhs2.get_val());

    // rebuild_index_ranges substitutes correlated column with current EvalState datum.
    let col0 = make_col(1, 0);
    let is = PhysicalIndexScan {
        access_condition: vec![cond].into(),
        ..Default::default()
    };
    let rctx = s.get_ranger_ctx();
    let r1 = rebuild_index_ranges(
        &*s.get_expr_ctx(),
        &st1,
        &rctx,
        &is,
        &[Arc::clone(&col0)],
        &[-1],
    )
    .unwrap();
    let r2 = rebuild_index_ranges(&*s.get_expr_ctx(), &st2, &rctx, &is, &[col0], &[-1]).unwrap();
    assert_eq!(r1.len(), 1);
    assert_eq!(r2.len(), 1);
    assert_eq!(r1[0].low_val[0].get_int64(), 10);
    assert_eq!(r1[0].high_val[0].get_int64(), 10);
    assert_eq!(r2[0].low_val[0].get_int64(), 20);
    assert_eq!(r2[0].high_val[0].get_int64(), 20);
}

#[tokio::test]
async fn apply_mem_tracker_zeroes_on_close_reopen_and_drop() {
    let s = mock_session(1);
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    let stmt_tracker = ctx.stmt.mem_tracker.as_ref().unwrap();
    let cor0 = make_cor_col(100, 0);

    // 1. Serial NestedLoopApplyExec with multi-chunk cached lists: Close and re-Open both
    //    return stmt_tracker to 0 and do not double-count cached lists across misses.
    let (outer_src, _) = MockRowsExec::new(
        &s,
        1,
        1,
        vec![make_chunk(
            &[vec![Some(1)], vec![Some(2)], vec![Some(3)]],
            1,
        )],
    );
    let (inner_raw, _) = MockRowsExec::new(
        &s,
        2,
        1,
        vec![
            make_chunk(&[vec![Some(10)]], 1),
            make_chunk(&[vec![Some(20)]], 1),
            make_chunk(&[vec![Some(30)]], 1),
        ],
    );
    let joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::InnerJoin,
        false,
        &[],
        vec![],
        &[int_ft()],
        &[int_ft()],
        None,
        false,
    )
    .unwrap();
    let mut apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
        base: make_base(&s, 91, 2, vec![Box::new(outer_src), Box::new(inner_raw)]),
        ctx: apply_ctx_from(&s, 1024 * 1024),
        inner_filter: vec![],
        outer_filter: vec![],
        joiner,
        can_use_cache: true,
        outer_schema: vec![Arc::clone(&cor0)],
        outer: false,
    });
    let before = stmt_tracker.bytes_consumed();
    for _ in 0..2 {
        apply.open(&ctx).await.unwrap();
        let rows = drain_exec(&mut apply, &ctx, 2).await.unwrap();
        assert_eq!(rows.len(), 9);
        assert!(stmt_tracker.bytes_consumed() > before);
        apply.close().await.unwrap();
        assert_eq!(stmt_tracker.bytes_consumed(), before);
    }

    // 2. Serial NestedLoopApplyExec dropped mid-execution without Close zeroes stmt_tracker.
    {
        let (outer_src, _) = MockRowsExec::new(
            &s,
            1,
            1,
            vec![make_chunk(&[vec![Some(1)], vec![Some(2)]], 1)],
        );
        let (inner_raw, _) = MockRowsExec::new(
            &s,
            2,
            1,
            vec![
                make_chunk(&[vec![Some(10)]], 1),
                make_chunk(&[vec![Some(20)]], 1),
            ],
        );
        let joiner = new_joiner(
            &joiner_ctx_from(&s),
            JoinType::InnerJoin,
            false,
            &[],
            vec![],
            &[int_ft()],
            &[int_ft()],
            None,
            false,
        )
        .unwrap();
        let mut apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
            base: make_base(&s, 92, 2, vec![Box::new(outer_src), Box::new(inner_raw)]),
            ctx: apply_ctx_from(&s, 1024 * 1024),
            inner_filter: vec![],
            outer_filter: vec![],
            joiner,
            can_use_cache: true,
            outer_schema: vec![Arc::clone(&cor0)],
            outer: false,
        });
        apply.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&apply);
        apply.next(&ctx, &mut chk).await.unwrap();
        assert!(stmt_tracker.bytes_consumed() > before);
    }
    assert_eq!(stmt_tracker.bytes_consumed(), before);

    // 3. ParallelNestedLoopApplyExec zeroes stmt_tracker immediately on Close and across re-Open.
    let (outer_src, _) = MockRowsExec::new(
        &s,
        1,
        1,
        vec![make_chunk(&[vec![Some(1)], vec![Some(2)]], 1)],
    );
    let (inner_raw, _) = MockRowsExec::new(
        &s,
        2,
        1,
        vec![
            make_chunk(&[vec![Some(10)]], 1),
            make_chunk(&[vec![Some(20)]], 1),
        ],
    );
    let joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::InnerJoin,
        false,
        &[],
        vec![],
        &[int_ft()],
        &[int_ft()],
        None,
        false,
    )
    .unwrap();
    let mut papply = new_parallel_nested_loop_apply_exec(ParallelNestedLoopApplyParts {
        base: make_base(&s, 93, 2, vec![Box::new(outer_src)]),
        ctx: apply_ctx_from(&s, 1024 * 1024),
        outer_filter: vec![],
        outer: false,
        inner_workers: vec![ParallelApplyInnerWorker::new(
            Box::new(inner_raw),
            joiner,
            vec![],
            vec![Arc::clone(&cor0)],
        )],
        use_cache: true,
    });
    for _ in 0..2 {
        papply.open(&ctx).await.unwrap();
        let rows = drain_exec(&mut papply, &ctx, 2).await.unwrap();
        assert_eq!(rows.len(), 4);
        papply.close().await.unwrap();
        assert_eq!(stmt_tracker.bytes_consumed(), before);
    }
}

/// Regression test for Go v8.5.8 wrong-rows bug (`dulao5/tidb-rs#930`, R63):
/// when `OnMissMatch` fills the final slot of `req` (`max_chunk_size = 1` / `RequiredRows = 1`),
/// both `ParallelNestedLoopApplyExec` and `NestedLoopApplyExec` must return `req` immediately
/// without consuming the next outer row or overfilling `req`, so the following matching outer row
/// executes its inner subquery instead of being mis-emitted as unmatched.
#[tokio::test]
async fn apply_on_miss_match_chunk_full_boundary_runs_next_outer_inner() {
    let s = mock_session(1);
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    let cor_k = make_cor_col(101, 1);

    // 1. ParallelNestedLoopApplyExec (concurrency=1 and concurrency=2), LeftOuterJoin, RequiredRows=1:
    //    outer rows alternate unmatched (k=0) and matched (k=1); every chunk must have <= 1 row,
    //    and every k=1 row must match inner id=100 (never emitted as NULL).
    let outer_rows = vec![
        vec![Some(1), Some(0)],
        vec![Some(2), Some(1)],
        vec![Some(3), Some(0)],
        vec![Some(4), Some(1)],
    ];
    let inner_rows = vec![vec![Some(100), Some(1)]];

    for concurrency in [1usize, 2usize] {
        let (outer_src, _) = MockRowsExec::new(&s, 1, 2, vec![make_chunk(&outer_rows, 2)]);
        let mut workers = Vec::with_capacity(concurrency);
        for w in 0..concurrency {
            let (inner_raw, _) =
                MockRowsExec::new(&s, 10 + w as isize, 2, vec![make_chunk(&inner_rows, 2)]);
            let inner_sel = wrap_selection(
                &s,
                20 + w as isize,
                2,
                Box::new(inner_raw),
                vec![eq_expr(&s, col_expr(2, 1), cor_expr(&cor_k))],
            );
            let joiner = new_joiner(
                &joiner_ctx_from(&s),
                JoinType::LeftOuterJoin,
                false,
                &[Datum::default(), Datum::default()],
                vec![],
                &[int_ft(), int_ft()],
                &[int_ft(), int_ft()],
                None,
                false,
            )
            .unwrap();
            workers.push(ParallelApplyInnerWorker::new(
                inner_sel,
                joiner,
                vec![],
                vec![Arc::clone(&cor_k)],
            ));
        }

        let mut papply = new_parallel_nested_loop_apply_exec(ParallelNestedLoopApplyParts {
            base: make_base(&s, 30, 4, vec![Box::new(outer_src)]),
            ctx: apply_ctx_from(&s, 1024 * 1024),
            outer_filter: vec![],
            outer: true,
            inner_workers: workers,
            use_cache: false,
        });
        papply.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&papply);
        chk.set_required_rows(1, 1);
        let mut got = Vec::new();
        loop {
            papply.next(&ctx, &mut chk).await.unwrap();
            assert!(
                chk.num_rows() <= 1,
                "parallel apply overfilled RequiredRows=1: got {} rows",
                chk.num_rows()
            );
            if chk.num_rows() == 0 {
                break;
            }
            got.extend(collect_rows(&chk, 4));
        }
        papply.close().await.unwrap();
        got.sort_by_key(|r| r[0]);
        assert_eq!(
            got,
            vec![
                vec![Some(1), Some(0), None, None],
                vec![Some(2), Some(1), Some(100), Some(1)],
                vec![Some(3), Some(0), None, None],
                vec![Some(4), Some(1), Some(100), Some(1)],
            ],
            "parallel apply (concurrency={concurrency}) mis-emitted matched row after chunk-full OnMissMatch"
        );
    }

    // 2. Serial NestedLoopApplyExec, LeftOuterJoin with outer_filter (k > -1), RequiredRows=1:
    //    row 1 (k=0, selected, unmatched) fills req via OnMissMatch;
    //    row 2 (k=-1, unselected) must NOT overfill req past RequiredRows=1;
    //    row 3 (k=1, selected, matched) must execute inner subquery and emit [3, 1, 100, 1].
    let serial_outer_rows = vec![
        vec![Some(1), Some(0)],
        vec![Some(2), Some(-1)],
        vec![Some(3), Some(1)],
    ];
    let (outer_src, _) = MockRowsExec::new(&s, 40, 2, vec![make_chunk(&serial_outer_rows, 2)]);
    let (inner_raw, _) = MockRowsExec::new(&s, 41, 2, vec![make_chunk(&inner_rows, 2)]);
    let inner_sel = wrap_selection(
        &s,
        42,
        2,
        Box::new(inner_raw),
        vec![eq_expr(&s, col_expr(2, 1), cor_expr(&cor_k))],
    );
    let joiner = new_joiner(
        &joiner_ctx_from(&s),
        JoinType::LeftOuterJoin,
        false,
        &[Datum::default(), Datum::default()],
        vec![],
        &[int_ft(), int_ft()],
        &[int_ft(), int_ft()],
        None,
        false,
    )
    .unwrap();
    let mut sapply = new_nested_loop_apply_exec(NestedLoopApplyParts {
        base: make_base(&s, 43, 4, vec![Box::new(outer_src), inner_sel]),
        ctx: apply_ctx_from(&s, 1024 * 1024),
        inner_filter: vec![],
        outer_filter: vec![gt_expr(&s, col_expr(101, 1), const_int(-1))],
        joiner,
        can_use_cache: false,
        outer_schema: vec![Arc::clone(&cor_k)],
        outer: true,
    });
    sapply.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&sapply);
    chk.set_required_rows(1, 1);
    let mut got = Vec::new();
    loop {
        sapply.next(&ctx, &mut chk).await.unwrap();
        assert!(
            chk.num_rows() <= 1,
            "serial apply overfilled RequiredRows=1: got {} rows",
            chk.num_rows()
        );
        if chk.num_rows() == 0 {
            break;
        }
        got.extend(collect_rows(&chk, 4));
    }
    sapply.close().await.unwrap();
    assert_eq!(
        got,
        vec![
            vec![Some(1), Some(0), None, None],
            vec![Some(2), Some(-1), None, None],
            vec![Some(3), Some(1), Some(100), Some(1)],
        ]
    );
}
