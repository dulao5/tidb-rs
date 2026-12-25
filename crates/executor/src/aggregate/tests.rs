//! Tests of the stream aggregation executor (D12.3 part A) and its builder that are not Go
//! unit tests: the error path of `Open` (`closeBaseExecutor`, spec §4.5), the memory
//! accounting that replaces Go's `pendingMemDelta` batching (A1, spec §4.6; Go's
//! `TestStreamAggPendingMemDeltaBatching` counts the `Consume` calls of that batching, which
//! does not exist here), and the builder's `DefaultVal`. Go's `TestStreamAggRequiredRows` is
//! in `executor_required_rows_test.rs`; the row results are pinned by the govec domain
//! `aggexec`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::{TypeDouble, TypeLonglong};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, new_agg_func_desc};
use tidb_expression::ast_funcs as ast;
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Expr, ExprRef, Schema};
use tidb_memory::action::PanicOnExceed;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_types::field_type::new_field_type;

use super::StreamAggExec;
use super::test_util::{KernelGuard, each_kernel};
use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::new_executor_builder;
use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};

/// A child returning one of its chunks per `Next`, then empty chunks; it fails at batch
/// `err_at` and records whether it was opened, closed, and dropped.
struct BatchSource {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    err_at: Option<usize>,
    opened: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    dropped: Option<Arc<AtomicBool>>,
}

impl Drop for BatchSource {
    fn drop(&mut self) {
        if let Some(d) = &self.dropped {
            d.store(true, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl Executor for BatchSource {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.BatchSource"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.ptr = 0;
        self.opened.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.err_at == Some(self.ptr) {
            return Err(Error::plain("mock child error"));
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
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn ctx() -> MockSession {
    let mut ctx = MockSession::new(1);
    let vars = &mut ctx.vars;
    vars.init_chunk_size = 32;
    vars.max_chunk_size = 1024;
    vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, -1));
    vars.track_aggregate_memory_usage = true;
    ctx
}

fn exec_ctx(ctx: &MockSession) -> ExecCtx {
    ExecCtx::new(ctx.vars.stmt_ctx_arc())
}

fn schema_of(types: &[FieldType]) -> Schema {
    new_schema(
        types
            .iter()
            .enumerate()
            .map(|(i, tp)| {
                Arc::new(Column {
                    unique_id: i as i64 + 1,
                    index: i as isize,
                    ret_type: Arc::new(tp.clone()),
                    ..Column::default()
                })
            })
            .collect(),
    )
}

fn col(tp: &FieldType, index: isize) -> ExprRef {
    Expr::Column(Column {
        index,
        ret_type: Arc::new(tp.clone()),
        ..Column::default()
    })
    .into_ref()
}

/// The child's columns: `(g BIGINT, v DOUBLE)`.
fn child_types() -> Vec<FieldType> {
    vec![new_field_type(TypeLonglong), new_field_type(TypeDouble)]
}

/// Chunks of `(g, v)` rows.
fn batches(rows: &[&[(i64, f64)]]) -> Vec<Chunk> {
    rows.iter()
        .map(|b| {
            let mut chk = new_chunk_with_capacity(&child_types(), b.len().max(1));
            for &(g, v) in *b {
                chk.append_int64(0, g);
                chk.append_float64(1, v);
            }
            chk
        })
        .collect()
}

struct Built {
    e: StreamAggExec,
    opened: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
}

fn desc(sctx: &MockSession, name: &str, arg: ExprRef, distinct: bool) -> AggFuncDesc {
    let ectx = sctx.get_expr_ctx();
    new_agg_func_desc(&*ectx, name, vec![arg], distinct).unwrap()
}

/// The executor over a `BatchSource`, with an output column per aggregate function.
fn build(
    sctx: &MockSession,
    input: Vec<Chunk>,
    err_at: Option<usize>,
    group_by: Vec<ExprRef>,
    aggs: &[AggFuncDesc],
) -> Built {
    let opened = Arc::new(AtomicBool::new(false));
    let closed = Arc::new(AtomicBool::new(false));
    let src = BatchSource {
        base: new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema_of(&child_types())),
            1,
            Vec::new(),
        ),
        batches: input,
        ptr: 0,
        err_at,
        opened: Arc::clone(&opened),
        closed: Arc::clone(&closed),
        dropped: None,
    };
    let out: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
    let mut b = new_executor_builder(sctx, None, Arc::new(TelemetryInfo::default()));
    let e = b
        .build_stream_agg_from_child_exec(
            sctx,
            Some(Box::new(src)),
            &schema_of(&out),
            2,
            &group_by,
            aggs,
        )
        .expect("built");
    assert!(b.err.is_none());
    Built { e, opened, closed }
}

/// Runs `e` to the end: the rows of every result chunk as strings, and the first error.
async fn run(ctx: &ExecCtx, e: &mut StreamAggExec) -> (Vec<String>, Option<Error>) {
    let mut out = Vec::new();
    let mut chk = exec::new_first_chunk(e);
    let types: Vec<FieldType> = exec::ret_types(e).iter().map(|t| (**t).clone()).collect();
    loop {
        if let Err(err) = e.next(ctx, &mut chk).await {
            return (out, Some(err));
        }
        if chk.num_rows() == 0 {
            return (out, None);
        }
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            let cells: Vec<String> = types
                .iter()
                .enumerate()
                .map(|(c, tp)| {
                    let d = row.get_datum(c, tp);
                    if d.is_null() {
                        "NULL".to_string()
                    } else {
                        String::from_utf8(d.to_string().unwrap()).unwrap()
                    }
                })
                .collect();
            out.push(cells.join(","));
        }
    }
}

#[tokio::test]
async fn groups_spanning_chunks() {
    let sctx = ctx();
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [
        desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
        desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
    ];
    let input = batches(&[&[(1, 1.0), (1, 2.0)], &[(1, 3.0), (2, 4.0)], &[(3, 5.0)]]);
    let mut b = build(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    b.e.open(&ctx).await.unwrap();
    let (rows, err) = run(&ctx, &mut b.e).await;
    assert!(err.is_none());
    assert_eq!(rows, ["3,6", "1,4", "1,5"]);
    b.e.close().await.unwrap();
    assert!(b.closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn empty_input_default_value() {
    let sctx = ctx();
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let count = desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false);
    let sum = desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false);
    let first = desc(&sctx, ast::AggFuncFirstRow, col(&tps[1], 1), false);

    // No GROUP BY, final (complete) mode: one row of the default values.
    let mut b = build(
        &sctx,
        Vec::new(),
        None,
        Vec::new(),
        &[count.clone(), sum.clone()],
    );
    assert!(b.e.default_val.is_some());
    b.e.open(&ctx).await.unwrap();
    assert_eq!(run(&ctx, &mut b.e).await.0, ["0,NULL"]);
    b.e.close().await.unwrap();

    // With GROUP BY, all FIRST_ROW, or a partial mode: no row.
    let mut partial = count.clone();
    partial.mode = AggFunctionMode::Partial1Mode;
    for (group_by, aggs) in [
        (vec![col(&tps[0], 0)], vec![count.clone()]),
        (Vec::new(), vec![first]),
        (Vec::new(), vec![partial]),
    ] {
        let mut b = build(&sctx, Vec::new(), None, group_by, &aggs);
        assert!(b.e.default_val.is_none());
        b.e.open(&ctx).await.unwrap();
        assert!(run(&ctx, &mut b.e).await.0.is_empty());
        b.e.close().await.unwrap();
    }
}

#[tokio::test]
async fn no_aggregate_function_counts_groups_as_virtual_rows() {
    let sctx = ctx();
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let input = batches(&[&[(1, 1.0), (1, 2.0), (2, 3.0)], &[(2, 4.0), (5, 5.0)]]);
    let mut b = build(&sctx, input, None, vec![col(&tps[0], 0)], &[]);
    b.e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&b.e);
    b.e.next(&ctx, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 3);
    b.e.next(&ctx, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 0);
    b.e.close().await.unwrap();
}

#[tokio::test]
async fn child_error_ends_the_execution() {
    let sctx = ctx();
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
    let input = batches(&[&[(1, 1.0), (2, 2.0)], &[(2, 3.0)]]);
    let mut b = build(&sctx, input, Some(1), vec![col(&tps[0], 0)], &aggs);
    b.e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&b.e);
    let err = b.e.next(&ctx, &mut chk).await.unwrap_err();
    assert_eq!(err.to_string(), "mock child error");
    // `executed` is set: the next call returns nothing.
    b.e.next(&ctx, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 0);
    b.e.close().await.unwrap();
}

/// Go's `closeBaseExecutor`: when `OpenSelf` fails (Go: panics; here a nil aggregate
/// function, Go's nil pointer dereference), the children opened by `BaseExecutor.Open` are
/// closed before the error is returned. A successful `Open` leaves them open.
#[tokio::test]
async fn open_self_error_closes_the_children() {
    let sctx = ctx();
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];

    let mut b = build(&sctx, Vec::new(), None, Vec::new(), &aggs);
    b.e.open(&ctx).await.unwrap();
    assert!(b.opened.load(Ordering::SeqCst));
    assert!(!b.closed.load(Ordering::SeqCst));
    b.e.close().await.unwrap();

    let mut b = build(&sctx, Vec::new(), None, Vec::new(), &aggs);
    b.e.agg_funcs.push(None);
    let err = b.e.open(&ctx).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "runtime error: invalid memory address or nil pointer dereference"
    );
    assert!(b.opened.load(Ordering::SeqCst));
    assert!(b.closed.load(Ordering::SeqCst));
}

/// The partial results' growth is accounted in the executor's tracker, under the statement's
/// when `tidb_track_aggregate_memory_usage` is on, and given back by `Close` (A1: Go's
/// estimated deltas and their 1 KiB batching are not kept).
#[tokio::test]
async fn memory_is_accounted_and_released() {
    for track in [true, false] {
        let mut sctx = ctx();
        sctx.vars.track_aggregate_memory_usage = track;
        let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        let ctx = exec_ctx(&sctx);
        let tps = child_types();
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), true)];
        let rows: Vec<(i64, f64)> = (0..20_000).map(|i| (1, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(1000).flat_map(|c| batches(&[c])).collect();
        let mut b = build(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        b.e.open(&ctx).await.unwrap();
        let (out, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none());
        assert_eq!(out, ["199990000"]);
        let t = Arc::clone(b.e.mem_tracker.as_ref().unwrap());
        assert!(t.max_consumed() > 64 << 10, "{track}: {}", t.max_consumed());
        if track {
            assert!(stmt_tracker.max_consumed() > 64 << 10);
        } else {
            assert_eq!(stmt_tracker.max_consumed(), 0);
        }
        b.e.close().await.unwrap();
        assert_eq!(t.bytes_consumed(), 0, "{track}");
        assert_eq!(stmt_tracker.bytes_consumed(), 0, "{track}");

        // Opened again: the tracker is reset and reused.
        b.e.open(&ctx).await.unwrap();
        b.e.close().await.unwrap();
        assert_eq!(t.bytes_consumed(), 0, "{track}");
    }
}

/// Where Go consumes the pending delta (`consumeGroupRows`), the tracker's checkpoint runs the
/// statement's quota action: `Next` returns its error.
#[tokio::test]
async fn memory_quota_exceeded_in_a_group() {
    let sctx = ctx();
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    stmt_tracker.set_bytes_limit(32 << 10);
    stmt_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), true)];
    let rows: Vec<(i64, f64)> = (0..20_000).map(|i| (1, i as f64)).collect();
    let input: Vec<Chunk> = rows.chunks(1000).flat_map(|c| batches(&[c])).collect();
    let mut b = build(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    b.e.open(&ctx).await.unwrap();
    let (_, err) = run(&ctx, &mut b.e).await;
    let err = err.expect("the quota action's error");
    assert!(err.to_string().starts_with("[executor:8175]"), "{err}");
    b.e.close().await.unwrap();
}

#[tokio::test]
async fn build_stream_agg_approx_count_distinct() {
    let sctx = ctx();
    let tps = child_types();
    // Part B2 (APPROX_COUNT_DISTINCT) is now ported and builds without returning blocked.
    let acd = desc(
        &sctx,
        ast::AggFuncApproxCountDistinct,
        col(&tps[1], 1),
        false,
    );
    let src = BatchSource {
        base: new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema_of(&tps)),
            1,
            Vec::new(),
        ),
        batches: batches(&[&[(1, 1.0), (1, 2.0), (1, 1.0)]]),
        ptr: 0,
        err_at: None,
        opened: Arc::default(),
        closed: Arc::default(),
        dropped: None,
    };
    let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    let out = [(*acd.base.ret_tp).clone()];
    let mut e = b
        .build_stream_agg_from_child_exec(
            &sctx,
            Some(Box::new(src)),
            &schema_of(&out),
            2,
            &[],
            &[acd],
        )
        .expect("APPROX_COUNT_DISTINCT builds after part B2");
    assert!(b.err.is_none());
    let ec = exec_ctx(&sctx);
    e.open(&ec).await.unwrap();
    let (rows, err) = run(&ec, &mut e).await;
    assert!(err.is_none());
    assert_eq!(rows, vec!["2"]);
    e.close().await.unwrap();
}

// ---------------------------------------------------------------- kernels (N6)

// The kernel helpers (`KERNELS`, `KernelGuard`, `each_kernel`) are in `core/test_util.rs`.

// ---------------------------------------------------------------- HashAgg (Part B1)

fn build_hash_agg(
    sctx: &MockSession,
    input: Vec<Chunk>,
    err_at: Option<usize>,
    group_by: Vec<ExprRef>,
    aggs: &[AggFuncDesc],
) -> (super::HashAggExec, Arc<AtomicBool>, Arc<AtomicBool>) {
    let opened = Arc::new(AtomicBool::new(false));
    let closed = Arc::new(AtomicBool::new(false));
    let src = BatchSource {
        base: new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema_of(&child_types())),
            1,
            Vec::new(),
        ),
        batches: input,
        ptr: 0,
        err_at,
        opened: Arc::clone(&opened),
        closed: Arc::clone(&closed),
        dropped: None,
    };
    let e = build_hash_agg_over(sctx, Box::new(src), &group_by, aggs);
    (e, opened, closed)
}

/// A hash aggregation over `child` (columns [`child_types`]).
fn build_hash_agg_over(
    sctx: &MockSession,
    child: Box<dyn Executor>,
    group_by: &[ExprRef],
    aggs: &[AggFuncDesc],
) -> super::HashAggExec {
    let out: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
    let mut b = new_executor_builder(sctx, None, Arc::new(TelemetryInfo::default()));
    let e = b
        .build_hash_agg_from_child_exec(sctx, Some(child), &schema_of(&out), 2, group_by, aggs)
        .expect("built hash agg");
    assert!(b.err.is_none());
    e
}

async fn run_exec(ctx: &ExecCtx, e: &mut dyn Executor) -> (Vec<String>, Option<Error>) {
    let mut out = Vec::new();
    let mut chk = exec::new_first_chunk(e);
    let types: Vec<FieldType> = exec::ret_types(e).iter().map(|t| (**t).clone()).collect();
    loop {
        if let Err(err) = e.next(ctx, &mut chk).await {
            return (out, Some(err));
        }
        if chk.num_rows() == 0 {
            return (out, None);
        }
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            let cells: Vec<String> = types
                .iter()
                .enumerate()
                .map(|(c, tp)| {
                    let d = row.get_datum(c, tp);
                    if d.is_null() {
                        "NULL".to_string()
                    } else {
                        String::from_utf8(d.to_string().unwrap()).unwrap()
                    }
                })
                .collect();
            out.push(cells.join(","));
        }
    }
}

fn unparallel_ctx() -> MockSession {
    let mut sctx = ctx();
    sctx.vars.set_hash_agg_partial_concurrency(1);
    sctx.vars.set_hash_agg_final_concurrency(1);
    sctx
}

#[tokio::test]
async fn hash_agg_unparallel_groups_and_order() {
    each_kernel(hash_agg_unparallel_groups_and_order_once).await;
}

async fn hash_agg_unparallel_groups_and_order_once() {
    let sctx = unparallel_ctx();
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [
        desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
        desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
        desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
    ];
    // Groups arrive interleaved across chunks; unparallel HashAgg emits in first-seen order.
    let input = batches(&[
        &[(2, 10.0), (1, 1.0), (2, 20.0)],
        &[(3, 5.0), (1, 2.0), (1, 3.0)],
    ]);
    let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    assert!(e.is_unparallel_exec);
    e.open(&ctx).await.unwrap();
    let (rows, err) = run_exec(&ctx, &mut e).await;
    assert!(err.is_none());
    assert_eq!(rows, ["2,2,30", "1,3,6", "3,1,5"]);
    e.close().await.unwrap();
    assert!(closed.load(Ordering::SeqCst));
    assert_eq!(e.mem_tracker.bytes_consumed(), 0);
}

#[tokio::test]
async fn hash_agg_unparallel_empty_input_and_distinct() {
    each_kernel(hash_agg_unparallel_empty_input_and_distinct_once).await;
}

async fn hash_agg_unparallel_empty_input_and_distinct_once() {
    let sctx = unparallel_ctx();
    let ectx = exec_ctx(&sctx);
    let tps = child_types();
    let count = desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false);
    let sum_distinct = desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), true);

    // No GROUP BY, empty input: emits empty-key default row.
    let (mut e, _, _) = build_hash_agg(
        &sctx,
        Vec::new(),
        None,
        Vec::new(),
        std::slice::from_ref(&count),
    );
    e.open(&ectx).await.unwrap();
    assert_eq!(run_exec(&ectx, &mut e).await.0, ["0"]);
    e.close().await.unwrap();

    // With GROUP BY, empty input: no rows.
    let (mut e, _, _) = build_hash_agg(&sctx, Vec::new(), None, vec![col(&tps[0], 0)], &[count]);
    e.open(&ectx).await.unwrap();
    assert!(run_exec(&ectx, &mut e).await.0.is_empty());
    e.close().await.unwrap();

    // DISTINCT forces unparallel even when concurrency > 1.
    let mut par_sctx = ctx();
    par_sctx.vars.set_hash_agg_partial_concurrency(4);
    par_sctx.vars.set_hash_agg_final_concurrency(4);
    let par_ctx = exec_ctx(&par_sctx);
    let input = batches(&[&[(1, 2.0), (1, 2.0), (1, 5.0)], &[(2, 3.0), (2, 3.0)]]);
    let (mut e, _, _) = build_hash_agg(
        &par_sctx,
        input,
        None,
        vec![col(&tps[0], 0)],
        &[sum_distinct],
    );
    assert!(e.is_unparallel_exec);
    e.open(&par_ctx).await.unwrap();
    let (rows, err) = run_exec(&par_ctx, &mut e).await;
    assert!(err.is_none());
    assert_eq!(rows, ["7", "3"]);
    e.close().await.unwrap();
    assert_eq!(e.mem_tracker.bytes_consumed(), 0);
}

#[tokio::test]
async fn hash_agg_unparallel_spill_action_and_boundary() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    each_kernel(hash_agg_unparallel_spill_action_and_boundary_once).await;
}

async fn hash_agg_unparallel_spill_action_and_boundary_once() {
    use std::sync::atomic::AtomicUsize;
    use tidb_memory::action::{ActionOnExceed, BaseOOMAction, DefSpillPriority};
    use tidb_memory::tracker::Tracker;

    // 1. Verify AggSpillDiskAction: 20% threshold, maxSpillTimes, fallback, priority.
    struct CountFallback {
        base: BaseOOMAction,
        hits: Arc<AtomicUsize>,
    }
    impl ActionOnExceed for CountFallback {
        fn action(&self, _t: &Arc<Tracker>) -> Result<(), Error> {
            self.hits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn set_fallback(&self, a: Option<tidb_memory::action::ActionRef>) {
            self.base.set_fallback(a)
        }
        fn get_fallback(&self) -> Option<tidb_memory::action::ActionRef> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            0
        }
        fn set_finished(&self) {
            self.base.set_finished()
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    let in_spill = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let agg_t = new_tracker(2, -1);
    let sess_t = new_tracker(1, 1000);
    let action = Arc::new(super::agg_spill::AggSpillDiskAction::new(
        Arc::clone(&in_spill),
        Arc::clone(&agg_t),
    ));
    let fb_hits = Arc::new(AtomicUsize::new(0));
    let fb = Arc::new(CountFallback {
        base: BaseOOMAction::default(),
        hits: Arc::clone(&fb_hits),
    });
    action.set_fallback(Some(fb));
    assert_eq!(action.get_priority(), DefSpillPriority);

    // Below 20% (199 < 200): falls back instead of entering spill mode.
    agg_t.record(199);
    action.action(&sess_t).unwrap();
    assert_eq!(in_spill.load(Ordering::SeqCst), 0);
    assert_eq!(fb_hits.load(Ordering::SeqCst), 1);

    // At >= 20% (200 >= 200): enters spill mode up to maxSpillTimes (10), then falls back.
    agg_t.record(1);
    for _ in 0..super::agg_spill::maxSpillTimes {
        in_spill.store(0, Ordering::SeqCst);
        action.action(&sess_t).unwrap();
        assert_eq!(in_spill.load(Ordering::SeqCst), 1);
    }
    assert_eq!(fb_hits.load(Ordering::SeqCst), 1);
    in_spill.store(0, Ordering::SeqCst);
    action.action(&sess_t).unwrap();
    assert_eq!(in_spill.load(Ordering::SeqCst), 0);
    assert_eq!(fb_hits.load(Ordering::SeqCst), 2);

    // 2. End-to-end unparallel spill: soft limit triggers inSpillMode -> DataInDiskByChunks
    //    spills and restores unprocessed groups across rounds, returning exact aggregates with
    //    non-zero disk peak and all trackers back to 0 on Close.
    let mut sctx = unparallel_ctx();
    let sess_tracker = new_tracker(1, 16 << 10);
    let stmt_tracker = new_tracker(2, -1);
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    let stmt_disk_tracker = new_tracker(3, -1);
    sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk_tracker));
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [
        desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
        desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
    ];
    let rows: Vec<(i64, f64)> = (0..2000).map(|i| (i, i as f64)).collect();
    let input: Vec<Chunk> = rows.chunks(64).flat_map(|c| batches(&[c])).collect();
    let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    e.open(&ctx).await.unwrap();
    let (mut out, err) = run_exec(&ctx, &mut e).await;
    assert!(err.is_none(), "unparallel spill must succeed: {err:?}");
    assert_eq!(out.len(), 2000, "all 2000 groups must be restored");
    out.sort();
    let mut want: Vec<String> = (0..2000).map(|i| format!("{i},{i}")).collect();
    want.sort();
    assert_eq!(out, want);
    assert!(
        e.disk_tracker.as_ref().unwrap().max_consumed() > 0,
        "expected non-zero disk peak during unparallel spill"
    );
    e.close().await.unwrap();
    assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert_eq!(sess_tracker.bytes_consumed(), 0);
    assert_eq!(e.disk_tracker.as_ref().unwrap().bytes_consumed(), 0);
    assert_eq!(stmt_disk_tracker.bytes_consumed(), 0);
}

/// #542 Part 2: `HashAggExec` operator integration test covering `ActionOnExceed` priority chain
/// Integration test verifying realistic Go `ActionOnExceed` priority chains with `HashAggExec`:
/// - `CANCEL` mode: after unparallel soft-limit spill exhausts `maxSpillTimes`, the hard-limit
///   chain `RateLimit (4) > Spill (2) > PanicOnExceed (0)` terminates cleanly with `8175` and
///   never hits `blocked-by:D01.10`.
/// - `LOG` mode: `RateLimit (4) > Spill (2) > LogOnExceed (1)` invokes the log hook and completes
///   without error, detaching cleanly afterward.
#[tokio::test]
async fn hash_agg_action_on_exceed_priority_chains() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    each_kernel(hash_agg_action_on_exceed_priority_chains_once).await;
}

async fn hash_agg_action_on_exceed_priority_chains_once() {
    use std::sync::atomic::Ordering;
    use tidb_memory::action::{
        ActionOnExceed, ActionRef, BaseOOMAction, DefRateLimitPriority, DefSpillPriority,
        LogOnExceed, PanicOnExceed,
    };
    use tidb_memory::tracker::{LabelForSQLText, LabelForSession, Tracker, new_tracker};

    struct RecordedAction {
        priority: i64,
        base: BaseOOMAction,
        log: Arc<parking_lot::Mutex<Vec<i64>>>,
    }
    impl ActionOnExceed for RecordedAction {
        fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
            if !self.is_finished() {
                self.log.lock().push(self.priority);
                self.set_finished();
                return Ok(());
            }
            self.base.trigger_fall_back_action(t)
        }
        fn set_fallback(&self, a: Option<ActionRef>) {
            self.base.set_fallback(a);
        }
        fn get_fallback(&self) -> Option<ActionRef> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            self.priority
        }
        fn set_finished(&self) {
            self.base.set_finished();
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    // 1. CANCEL mode: RateLimit(4) -> Spill(2) -> PanicOnExceed(0)
    {
        let order = Arc::new(parking_lot::Mutex::new(Vec::<i64>::new()));
        let mut sctx = unparallel_ctx();
        let killer = sctx.sql_killer();
        killer.conn_id.store(77, Ordering::SeqCst);

        let sess_root = new_tracker(LabelForSession, 8 << 10);
        sess_root
            .is_root_tracker_of_sess
            .store(true, Ordering::SeqCst);
        sess_root.session_id.store(77, Ordering::SeqCst);
        sess_root.set_killer(Some(Arc::clone(&killer)));

        // Install actions out-of-order to verify re_arrange_fallback sorts strictly 4 > 2 > 0.
        let panic_act = PanicOnExceed::new(Some(Arc::clone(&killer)), 77);
        let order_panic = Arc::clone(&order);
        panic_act.set_log_hook(Some(Arc::new(move |_| {
            order_panic.lock().push(0);
        })));
        sess_root.set_action_on_exceed(Some(panic_act));

        let spill_act: ActionRef = Arc::new(RecordedAction {
            priority: DefSpillPriority,
            base: BaseOOMAction::default(),
            log: Arc::clone(&order),
        });
        let rate_act: ActionRef = Arc::new(RecordedAction {
            priority: DefRateLimitPriority,
            base: BaseOOMAction::default(),
            log: Arc::clone(&order),
        });
        sess_root.fallback_old_and_set_new_action(Some(spill_act));
        sess_root.fallback_old_and_set_new_action(Some(rate_act));

        let stmt_tracker = new_tracker(LabelForSQLText, -1);
        stmt_tracker.attach_to(&sess_root).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));

        let ctx = exec_ctx(&sctx);
        let tps = child_types();
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..4000).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(64).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        assert!(e.session_mem_tracker.is_none());

        e.open(&ctx).await.unwrap();
        assert!(
            e.spill_action.is_some(),
            "SP2 unparallel open must wire session_mem_tracker from ctx"
        );
        let (_, err) = run_exec(&ctx, &mut e).await;
        let err = err.expect("must terminate with 8175 PanicOnExceed after 4 > 2");
        assert_eq!(err.code(), 8175, "expected 8175, got: {err}");
        assert_eq!(blocked_by(&err), None, "must not return blocked-by:D01.10");
        assert_eq!(*order.lock(), vec![4, 2, 0]);

        e.close().await.unwrap();
        stmt_tracker.detach().unwrap();
        assert!(sess_root.get_children_for_test().is_empty());
        assert_eq!(sess_root.bytes_consumed(), 0);
    }

    // 2. LOG mode: RateLimit(4) -> Spill(2) -> LogOnExceed(1) (logs once and finishes cleanly)
    {
        let order = Arc::new(parking_lot::Mutex::new(Vec::<i64>::new()));
        let mut sctx = unparallel_ctx();
        let killer = sctx.sql_killer();
        killer.conn_id.store(78, Ordering::SeqCst);

        let sess_root = new_tracker(LabelForSession, 8 << 10);
        sess_root
            .is_root_tracker_of_sess
            .store(true, Ordering::SeqCst);
        sess_root.session_id.store(78, Ordering::SeqCst);
        sess_root.set_killer(Some(Arc::clone(&killer)));

        let log_act = LogOnExceed::new(78);
        let order_log = Arc::clone(&order);
        log_act.set_log_hook(Some(Arc::new(move |_| {
            order_log.lock().push(1);
        })));
        sess_root.set_action_on_exceed(Some(log_act));

        let rate_act: ActionRef = Arc::new(RecordedAction {
            priority: DefRateLimitPriority,
            base: BaseOOMAction::default(),
            log: Arc::clone(&order),
        });
        let spill_act: ActionRef = Arc::new(RecordedAction {
            priority: DefSpillPriority,
            base: BaseOOMAction::default(),
            log: Arc::clone(&order),
        });
        // Install rate (4) then spill (2) out of order to verify sorting 4 > 2 > 1.
        sess_root.fallback_old_and_set_new_action(Some(rate_act));
        sess_root.fallback_old_and_set_new_action(Some(spill_act));

        let stmt_tracker = new_tracker(LabelForSQLText, -1);
        stmt_tracker.attach_to(&sess_root).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));

        let ctx = exec_ctx(&sctx);
        let tps = child_types();
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..1000).map(|i| (i, 1.0)).collect();
        let input: Vec<Chunk> = rows.chunks(64).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);

        e.open(&ctx).await.unwrap();
        let (out, err) = run_exec(&ctx, &mut e).await;
        assert!(err.is_none(), "LOG mode must not fail: {err:?}");
        assert_eq!(out.len(), 1000);
        assert_eq!(*order.lock(), vec![4, 2, 1]);

        e.close().await.unwrap();
        stmt_tracker.detach().unwrap();
        assert!(sess_root.get_children_for_test().is_empty());
        assert_eq!(sess_root.bytes_consumed(), 0);
    }
}

/// Regression test (D01.10 SP2 follow-up): cancelling/dropping an unparallel `HashAggExec::next`
/// future while a chunk is checked out in a background spill write must not cause a subsequent
/// `next()` on the same executor to panic, and `close()` must leave zero disk bytes behind.
#[tokio::test]
async fn hash_agg_unparallel_next_after_interrupted_spill_errors_not_panics() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    use std::future::Future;
    use std::sync::atomic::Ordering;
    use std::task::{Context, Poll, Waker};

    let sctx = unparallel_ctx();
    let ctx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
    let rows: Vec<(i64, f64)> = (0..16_384).map(|i| (i, i as f64)).collect();
    let input: Vec<Chunk> = rows.chunks(256).flat_map(|c| batches(&[c])).collect();
    let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);

    e.open(&ctx).await.unwrap();
    // Force immediate spill mode so the first full chunk enters `spill_unprocessed_data` and
    // checks out `child_result` into `spawn_spill_blocking`.
    e.in_spill_mode.store(1, Ordering::SeqCst);

    let mut out = new_chunk_with_capacity(&[tps[1].clone()], 32);
    {
        let mut fut = Box::pin(e.next(&ctx, &mut out));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut hit_pending = false;
        for _ in 0..64 {
            if matches!(fut.as_mut().poll(&mut cx), Poll::Pending) {
                hit_pending = true;
                break;
            }
        }
        assert!(
            hit_pending,
            "expected next() to yield Pending while awaiting blocking spill I/O"
        );
        // Drop `fut` mid-spill to simulate task cancellation / query kill.
    }

    // Calling next() again on the same executor must return an Error, never panic.
    let err = e
        .next(&ctx, &mut out)
        .await
        .expect_err("next() after interrupted spill must return an error instead of panicking");
    assert!(
        err.to_string().contains("interrupted"),
        "expected interrupted-spill error, got: {err}"
    );

    // Closing the executor must succeed and release disk tracking even if the cancelled
    // background spill task is still finishing.
    e.close().await.unwrap();
    if let Some(dt) = &e.disk_tracker {
        assert_eq!(dt.bytes_consumed(), 0);
    }
}

// ---------------------------------------------------------------- HashAgg (Part B2)

fn parallel_ctx(partial: i64, final_c: i64) -> MockSession {
    let mut sctx = ctx();
    sctx.vars.set_hash_agg_partial_concurrency(partial);
    sctx.vars.set_hash_agg_final_concurrency(final_c);
    sctx.vars.enable_parallel_hashagg_spill = true;
    sctx
}

/// Port of Go's `TestHashAggRuntimeStat` (`pkg/executor/test/aggregate/aggregate_test.go:38`).
#[test]
fn test_hash_agg_runtime_stat() {
    use tidb_execdetails::execdetails::{RuntimeStats, TpHashAggRuntimeStat};

    use super::{AggWorkerInfo, AggWorkerStat, HashAggRuntimeStats};

    const SEC: i64 = 1_000_000_000;
    const MSEC: i64 = 1_000_000;

    let partial_info = AggWorkerInfo {
        concurrency: 5,
        wall_time: 0,
    };
    let final_info = AggWorkerInfo {
        concurrency: 8,
        wall_time: 0,
    };
    let mut stats = HashAggRuntimeStats {
        partial_concurrency: 5,
        partial_wall_time: std::sync::atomic::AtomicI64::new(20 * SEC),
        final_concurrency: 8,
        final_wall_time: std::sync::atomic::AtomicI64::new(10 * SEC),
        partial_stats: Vec::new(),
        final_stats: Vec::new(),
    };
    for i in 0..partial_info.concurrency as i64 {
        stats
            .partial_stats
            .push(Arc::new(AggWorkerStat::new(5, 2 * SEC, SEC, i * SEC)));
    }
    for i in 0..final_info.concurrency as i64 {
        stats
            .final_stats
            .push(Arc::new(AggWorkerStat::new(5, 2 * MSEC, MSEC, i * MSEC)));
    }
    assert_eq!(stats.tp(), TpHashAggRuntimeStat);
    let expect = "partial_worker:{wall_time:20s, concurrency:5, task_num:25, tot_wait:10s, tot_exec:5s, tot_time:10s, max:4s, p95:4s}, final_worker:{wall_time:10s, concurrency:8, task_num:40, tot_wait:16ms, tot_exec:8ms, tot_time:28ms, max:7ms, p95:7ms}";
    assert_eq!(stats.string(), expect);
    let cloned = stats.clone_stats();
    assert_eq!(cloned.string(), expect);
    stats.merge(cloned.as_ref());
    let expect_merged = "partial_worker:{wall_time:40s, concurrency:5, task_num:50, tot_wait:20s, tot_exec:10s, tot_time:20s, max:4s, p95:4s}, final_worker:{wall_time:20s, concurrency:8, task_num:80, tot_wait:32ms, tot_exec:16ms, tot_time:56ms, max:7ms, p95:7ms}";
    assert_eq!(stats.string(), expect_merged);
}

/// Executor-level port of Go's `TestParallelHashAgg` case-variant keys (`aggregate_test.go:388`).
#[tokio::test]
async fn test_parallel_hash_agg_case_variants() {
    each_kernel(test_parallel_hash_agg_case_variants_once).await;
}

async fn test_parallel_hash_agg_case_variants_once() {
    use tidb_base::mysql::TypeVarchar;

    let mut sctx = parallel_ctx(4, 4);
    sctx.vars.max_chunk_size = 32;
    let ectx = exec_ctx(&sctx);

    let mut str_ft = new_field_type(TypeVarchar);
    str_ft.set_flen(30);
    str_ft.set_charset("utf8mb4");
    str_ft.set_collate("utf8mb4_bin");
    let int_ft = new_field_type(TypeLonglong);
    let src_types = vec![str_ft.clone(), int_ft.clone()];

    let keys = [
        "aa", "AA", "aA", "Aa", "bb", "BB", "bB", "Bb", "cc", "CC", "cC", "Cc", "dd", "DD", "dD",
        "Dd", "ee", "EE", "eE", "Ee",
    ];
    let mut input = Vec::new();
    for _ in 0..20 {
        let mut chk = new_chunk_with_capacity(&src_types, keys.len());
        for k in keys {
            chk.append_string(0, k.as_bytes());
            chk.append_int64(1, 1);
        }
        input.push(chk);
    }

    let src = BatchSource {
        base: new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema_of(&src_types)),
            1,
            Vec::new(),
        ),
        batches: input,
        ptr: 0,
        err_at: None,
        opened: Arc::new(AtomicBool::new(false)),
        closed: Arc::new(AtomicBool::new(false)),
        dropped: None,
    };
    let mut sum_desc = desc(&sctx, ast::AggFuncSum, col(&int_ft, 1), false);
    sum_desc
        .wrap_cast_for_agg_args(&*sctx.get_expr_ctx())
        .unwrap();
    let aggs = [
        desc(&sctx, ast::AggFuncFirstRow, col(&str_ft, 0), false),
        sum_desc,
    ];
    let out: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
    let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    let mut e = b
        .build_hash_agg_from_child_exec(
            &sctx,
            Some(Box::new(src)),
            &schema_of(&out),
            2,
            &[col(&str_ft, 0)],
            &aggs,
        )
        .expect("built parallel hash agg");
    assert!(!e.is_unparallel_exec);
    e.open(&ectx).await.unwrap();
    let (mut rows, err) = run_exec(&ectx, &mut e).await;
    assert!(err.is_none());
    e.close().await.unwrap();
    assert_eq!(e.mem_tracker.bytes_consumed(), 0);

    rows.sort();
    let mut expected: Vec<String> = keys.iter().map(|k| format!("{k},20")).collect();
    expected.sort();
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn hash_agg_parallel_multi_agg_avg_empty_and_stats() {
    each_kernel(hash_agg_parallel_multi_agg_avg_empty_and_stats_once).await;
}

async fn hash_agg_parallel_multi_agg_avg_empty_and_stats_once() {
    use tidb_execdetails::execdetails::RuntimeStatsColl;

    let mut sctx = parallel_ctx(3, 3);
    let coll = RuntimeStatsColl::new(None);
    sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
    let ectx = exec_ctx(&sctx);
    let tps = child_types();
    let aggs = [
        desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
        desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
        desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        desc(&sctx, ast::AggFuncAvg, col(&tps[1], 1), false),
        desc(&sctx, ast::AggFuncMin, col(&tps[1], 1), false),
        desc(&sctx, ast::AggFuncMax, col(&tps[1], 1), false),
    ];

    let input = batches(&[
        &[(1, 10.0), (2, 4.0), (1, 20.0)],
        &[(3, 7.0), (2, 6.0), (1, 30.0)],
    ]);
    let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    assert!(!e.is_unparallel_exec);
    e.open(&ectx).await.unwrap();
    let (mut rows, err) = run_exec(&ectx, &mut e).await;
    assert!(err.is_none());
    e.close().await.unwrap();
    assert!(closed.load(Ordering::SeqCst));
    assert_eq!(e.mem_tracker.bytes_consumed(), 0);

    rows.sort();
    assert_eq!(rows, ["1,3,60,20,10,30", "2,2,10,5,4,6", "3,1,7,7,7,7"]);
    // Runtime stats were registered in Close.
    let stat_str = coll.get_root_stats(2).string();
    assert!(
        stat_str.contains("partial_worker:") && stat_str.contains("final_worker:"),
        "{stat_str}"
    );

    // Empty input without GROUP BY emits DefaultVal.
    let count = desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false);
    let sum = desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false);
    let (mut e, _, _) = build_hash_agg(&sctx, Vec::new(), None, Vec::new(), &[count, sum]);
    e.open(&ectx).await.unwrap();
    let (rows, err) = run_exec(&ectx, &mut e).await;
    assert!(err.is_none());
    assert_eq!(rows, ["0,NULL"]);
    e.close().await.unwrap();
    assert_eq!(e.mem_tracker.bytes_consumed(), 0);
}

/// Child that panics on its `panic_at`-th `Next` call, and optionally fails `Close`.
struct FaultySource {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    panic_at: Option<usize>,
    close_err: bool,
    closed: Arc<AtomicBool>,
}

#[async_trait]
impl Executor for FaultySource {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.FaultySource"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.panic_at == Some(self.ptr) {
            panic!("mock child panic");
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
        self.closed.store(true, Ordering::SeqCst);
        if self.close_err {
            return Err(Error::plain("mock close error"));
        }
        Ok(())
    }
}

/// Drop guards under all 4 outcomes (normal, child error, child panic, memory quota
/// exceeded) plus stats registration on Close error (spec §4.5, §5.3).
#[tokio::test]
async fn hash_agg_parallel_error_panic_quota_and_close_stats() {
    each_kernel(hash_agg_parallel_error_panic_quota_and_close_stats_once).await;
}

async fn hash_agg_parallel_error_panic_quota_and_close_stats_once() {
    use tidb_execdetails::execdetails::RuntimeStatsColl;

    let tps = child_types();

    // 1. Child error mid-stream.
    {
        let sctx = parallel_ctx(3, 3);
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
        let input = batches(&[&[(1, 1.0)], &[(2, 2.0)], &[(3, 3.0)]]);
        let (mut e, _, closed) =
            build_hash_agg(&sctx, input, Some(1), vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        assert_eq!(err.unwrap().to_string(), "mock child error");
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // 2. Child panic mid-stream -> recovered via recoveryHashAgg, workers exit, Close works
    //    and registers stats even if child Close fails.
    {
        let mut sctx = parallel_ctx(2, 2);
        let coll = RuntimeStatsColl::new(None);
        sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let closed = Arc::new(AtomicBool::new(false));
        let src = FaultySource {
            base: new_base_executor_v2(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(schema_of(&tps)),
                1,
                Vec::new(),
            ),
            batches: batches(&[&[(1, 1.0)], &[(2, 2.0)]]),
            ptr: 0,
            panic_at: Some(1),
            close_err: true,
            closed: Arc::clone(&closed),
        };
        let out: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b
            .build_hash_agg_from_child_exec(
                &sctx,
                Some(Box::new(src)),
                &schema_of(&out),
                7,
                &[col(&tps[0], 0)],
                &aggs,
            )
            .unwrap();
        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        assert_eq!(err.unwrap().to_string(), "mock child panic");
        let close_err = e.close().await.unwrap_err();
        assert_eq!(close_err.to_string(), "mock close error");
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        // Stats were registered despite Close returning an error (defer RegisterStats).
        assert!(coll.get_root_stats(7).string().contains("partial_worker:"));
    }

    // 3. Hard memory quota exceeded (PanicOnExceed) in parallel mode -> [executor:8175].
    {
        let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
        let sctx = parallel_ctx(2, 2);
        let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        stmt_tracker.set_bytes_limit(32 << 10);
        stmt_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..5000).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(64).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        let err = err.expect("quota error");
        assert!(err.to_string().starts_with("[executor:8175]"), "{err}");
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
    }
}

/// Lifecycle edge cases (spec §5.3): Close before Next, early Close mid-stream, Drop without
/// Close, and Close future dropped mid-await.
#[tokio::test]
async fn hash_agg_parallel_lifecycle_and_cancellation() {
    each_kernel(hash_agg_parallel_lifecycle_and_cancellation_once).await;
}

async fn hash_agg_parallel_lifecycle_and_cancellation_once() {
    use std::pin::Pin;
    use std::task::{Context, Waker};

    let tps = child_types();

    // 1. Close after Open without calling Next.
    {
        let sctx = parallel_ctx(4, 4);
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
        let (mut e, _, closed) = build_hash_agg(
            &sctx,
            batches(&[&[(1, 1.0)]]),
            None,
            vec![col(&tps[0], 0)],
            &aggs,
        );
        e.open(&ectx).await.unwrap();
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // 2. Early Close after reading only the first chunk.
    {
        let mut sctx = parallel_ctx(3, 3);
        sctx.vars.init_chunk_size = 4;
        sctx.vars.max_chunk_size = 4;
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..500).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(32).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let mut chk = exec::new_first_chunk(&e);
        e.next(&ectx, &mut chk).await.unwrap();
        assert!(chk.num_rows() > 0);
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // 3. Drop without Close after Next started tasks -> ParallelTasks::drop aborts tasks,
    //    drops child executor, and releases all worker Arc references to mem_tracker.
    {
        let mut sctx = parallel_ctx(2, 2);
        sctx.vars.init_chunk_size = 2;
        sctx.vars.max_chunk_size = 2;
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..200).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(16).flat_map(|c| batches(&[c])).collect();
        let dropped = Arc::new(AtomicBool::new(false));
        let opened = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));
        let src = BatchSource {
            base: new_base_executor_v2(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(schema_of(&tps)),
                1,
                Vec::new(),
            ),
            batches: input,
            ptr: 0,
            err_at: None,
            opened,
            closed,
            dropped: Some(Arc::clone(&dropped)),
        };
        let out_schema = schema_of(&[(*aggs[0].base.ret_tp).clone()]);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b
            .build_hash_agg_from_child_exec(
                &sctx,
                Some(Box::new(src)),
                &out_schema,
                2,
                &[col(&tps[0], 0)],
                &aggs,
            )
            .unwrap();
        let tracker = Arc::clone(&e.mem_tracker);
        e.open(&ectx).await.unwrap();
        let mut chk = exec::new_first_chunk(&e);
        e.next(&ectx, &mut chk).await.unwrap();
        assert!(chk.num_rows() > 0);
        // Drop the executor without calling Close; also drop ectx/sctx so stmt_tracker releases
        // its child reference, leaving only our local `tracker` clone once all tasks exit.
        drop(e);
        drop(ectx);
        drop(sctx);
        for _ in 0..100 {
            if dropped.load(Ordering::SeqCst) && Arc::strong_count(&tracker) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "child executor must be dropped when tasks abort"
        );
        assert_eq!(
            Arc::strong_count(&tracker),
            1,
            "all spawned worker/fetcher tasks must exit and drop their tracker handles"
        );
    }

    // 4. Close future dropped mid-await -> remaining tasks aborted on Drop (or completed on
    //    a subsequent Close).
    {
        let mut sctx = parallel_ctx(2, 2);
        sctx.vars.init_chunk_size = 2;
        sctx.vars.max_chunk_size = 2;
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..200).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(16).flat_map(|c| batches(&[c])).collect();
        let dropped = Arc::new(AtomicBool::new(false));
        let opened = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));
        let src = BatchSource {
            base: new_base_executor_v2(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(schema_of(&tps)),
                1,
                Vec::new(),
            ),
            batches: input,
            ptr: 0,
            err_at: None,
            opened,
            closed: Arc::clone(&closed),
            dropped: Some(Arc::clone(&dropped)),
        };
        let out_schema = schema_of(&[(*aggs[0].base.ret_tp).clone()]);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b
            .build_hash_agg_from_child_exec(
                &sctx,
                Some(Box::new(src)),
                &out_schema,
                2,
                &[col(&tps[0], 0)],
                &aggs,
            )
            .unwrap();
        let tracker = Arc::clone(&e.mem_tracker);
        e.open(&ectx).await.unwrap();
        let mut chk = exec::new_first_chunk(&e);
        e.next(&ectx, &mut chk).await.unwrap();
        {
            let mut close_fut = e.close();
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            let _ = Pin::as_mut(&mut close_fut).poll(&mut cx);
        }
        // Complete Close after cancelling the first Close future mid-await: child is closed,
        // tasks are joined, and tracker returns to 0.
        e.close().await.unwrap();
        assert!(
            closed.load(Ordering::SeqCst),
            "child executor must be closed"
        );
        assert_eq!(tracker.bytes_consumed(), 0);
        drop(e);
        drop(ectx);
        drop(sctx);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(Arc::strong_count(&tracker), 1);
    }
}

/// Runs parallel HashAgg on a single-threaded current_thread runtime AND with an instrumented
/// 1-thread `tidb_runtime::Runtime` (`ExecPool`, spec §5.3).
#[tokio::test(flavor = "current_thread")]
async fn hash_agg_parallel_on_single_thread_runtime() {
    each_kernel(hash_agg_parallel_on_single_thread_runtime_once).await;
}

async fn hash_agg_parallel_on_single_thread_runtime_once() {
    use tidb_runtime::{Runtime, RuntimeConfig};

    let tps = child_types();
    let sctx = parallel_ctx(4, 4);
    let aggs = [
        desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
        desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
    ];
    let rows: Vec<(i64, f64)> = (0..1000).map(|i| (i % 50, 1.0)).collect();
    let input: Vec<Chunk> = rows.chunks(32).flat_map(|c| batches(&[c])).collect();

    // A. Direct current_thread tokio runtime (pool = None).
    let ectx = exec_ctx(&sctx);
    let (mut e, _, _) = build_hash_agg(&sctx, input.clone(), None, vec![col(&tps[0], 0)], &aggs);
    e.open(&ectx).await.unwrap();
    let (out, err) = run_exec(&ectx, &mut e).await;
    assert!(err.is_none());
    assert_eq!(out.len(), 50);
    for r in &out {
        assert_eq!(r, "20,20");
    }
    e.close().await.unwrap();
    assert_eq!(e.mem_tracker.bytes_consumed(), 0);

    // B. Instrumented 1-thread ExecPool.
    let rt = Runtime::new(RuntimeConfig {
        worker_threads: 1,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let mut ectx_pool = exec_ctx(&sctx);
    ectx_pool.pool = Some(rt.pool().clone());
    let (mut e2, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    e2.open(&ectx_pool).await.unwrap();
    let (out2, err2) = run_exec(&ectx_pool, &mut e2).await;
    assert!(err2.is_none());
    assert_eq!(out2.len(), 50);
    e2.close().await.unwrap();
    assert_eq!(e2.mem_tracker.bytes_consumed(), 0);
}

/// Converted parallel spill tests (Go `TestGetCorrectResult` & `TestFallBackAction` in
/// `agg_spill_test.go`, spec §5.1 & §5.3, `D01.10` SP7):
/// 1. Tight soft limit triggers `ParallelAggSpillDiskAction` -> `needSpill` ->
///    `HashAggExec.spill` spills to disk and restores all 4,000 exact rows, workers exit,
///    and memory/disk trackers return to 0.
/// 2. Pre-consumed 80% of limit -> agg tracker < 20% -> fallback action fires instead of
///    spilling.
#[tokio::test]
async fn hash_agg_parallel_spill_boundary_and_fallback() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    each_kernel(hash_agg_parallel_spill_boundary_and_fallback_once).await;
}

async fn hash_agg_parallel_spill_boundary_and_fallback_once() {
    use std::sync::atomic::AtomicUsize;
    use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};
    use tidb_memory::tracker::Tracker;

    struct CountFallback {
        base: BaseOOMAction,
        hits: Arc<AtomicUsize>,
    }
    impl ActionOnExceed for CountFallback {
        fn action(&self, _t: &Arc<Tracker>) -> Result<(), Error> {
            self.hits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn set_fallback(&self, a: Option<ActionRef>) {
            self.base.set_fallback(a)
        }
        fn get_fallback(&self) -> Option<ActionRef> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            0
        }
        fn set_finished(&self) {
            self.base.set_finished()
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    let tps = child_types();

    // 1. Trigger parallel spill -> spills to disk, restores exact 4,000 rows, trackers == 0.
    {
        let mut sctx = parallel_ctx(4, 4);
        let sess_tracker = new_tracker(1, 32 << 10);
        let stmt_tracker = new_tracker(2, -1);
        let stmt_disk = new_tracker(3, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncAvg, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncMin, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncMax, col(&tps[1], 1), false),
        ];
        let rows: Vec<(i64, f64)> = (0..4000).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(64).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.session_mem_tracker = Some(Arc::clone(&sess_tracker));
        e.open(&ectx).await.unwrap();
        assert_eq!(
            e.parallel_agg_spill_action.as_ref().unwrap().get_priority(),
            DefSpillPriority
        );
        let (mut out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "parallel spill must succeed: {err:?}");
        assert!(
            e.is_spill_triggered_for_test(),
            "parallel spill must have triggered"
        );
        assert!(
            stmt_disk.max_consumed() > 0,
            "parallel spill must have written to disk"
        );
        assert_eq!(out.len(), 4000, "must emit all 4,000 groups");
        out.sort_by_key(|r| {
            r.split(',')
                .next()
                .unwrap()
                .parse::<i64>()
                .expect("first_row key")
        });
        for (i, row) in out.iter().enumerate() {
            let expected = format!("{i},{i},1,{i},{i},{i}");
            assert_eq!(row, &expected);
        }
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 2. Fallback action when agg tracker holds < 20% of session limit (TestFallBackAction).
    {
        let mut sctx = parallel_ctx(3, 3);
        let limit: i64 = 10 << 20; // 10 MiB
        let sess_tracker = new_tracker(1, limit);
        let fb_hits = Arc::new(AtomicUsize::new(0));
        sess_tracker.set_action_on_exceed(Some(Arc::new(CountFallback {
            base: BaseOOMAction::default(),
            hits: Arc::clone(&fb_hits),
        })));
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        // Pre-consume ~99% of limit on session tracker so agg uses << 20% when limit trips.
        sess_tracker.record(limit - 1024);

        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..1000).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(64).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.session_mem_tracker = Some(Arc::clone(&sess_tracker));
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "expected fallback (not spill): {err:?}");
        assert_eq!(out.len(), 1000);
        assert!(fb_hits.load(Ordering::SeqCst) > 0);
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
    }
}

/// N6 §6.2 B1 / B2 at step 0b (one `TrackedAlloc` account per worker): a 1 MiB quota with
/// parallel spill off ends in `8175`, and with it on triggers parallel spill to disk and
/// restores all 60,000 exact rows at partial / final concurrency 2/2 and 5/5; every memory
/// and disk tracker returns to 0 (`D01.10` SP7).
#[tokio::test]
async fn hash_agg_parallel_1mib_quota_with_worker_accounts() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    each_kernel(hash_agg_parallel_1mib_quota_with_worker_accounts_once).await;
}

async fn hash_agg_parallel_1mib_quota_with_worker_accounts_once() {
    let tps = child_types();
    let rows: Vec<(i64, f64)> = (0..60_000).map(|i| (i, i as f64)).collect();
    for (p, f) in [(2, 2), (5, 5)] {
        // Spill off: the statement's hard limit.
        {
            let mut sctx = parallel_ctx(p, f);
            sctx.vars.enable_parallel_hashagg_spill = false;
            let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
            stmt_tracker.set_bytes_limit(1 << 20);
            stmt_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
            let ectx = exec_ctx(&sctx);
            let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
            let input: Vec<Chunk> = rows.chunks(256).flat_map(|c| batches(&[c])).collect();
            let (mut e, _, closed) =
                build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
            e.open(&ectx).await.unwrap();
            let (_, err) = run_exec(&ectx, &mut e).await;
            let err = err.expect("quota error");
            assert!(
                err.to_string().starts_with("[executor:8175]"),
                "{p}/{f}: {err}"
            );
            e.close().await.unwrap();
            assert!(closed.load(Ordering::SeqCst));
            assert_eq!(e.mem_tracker.bytes_consumed(), 0, "{p}/{f}");
            assert_eq!(stmt_tracker.bytes_consumed(), 0, "{p}/{f}");
        }
        // Spill on: the session's limit triggers parallel spill and restores all 60,000 rows.
        {
            let mut sctx = parallel_ctx(p, f);
            let sess_tracker = new_tracker(1, 1 << 20);
            let stmt_tracker = new_tracker(2, -1);
            let stmt_disk = new_tracker(3, -1);
            stmt_tracker.attach_to(&sess_tracker).unwrap();
            sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
            sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
            let ectx = exec_ctx(&sctx);
            let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
            let input: Vec<Chunk> = rows.chunks(256).flat_map(|c| batches(&[c])).collect();
            let (mut e, _, closed) =
                build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
            e.session_mem_tracker = Some(Arc::clone(&sess_tracker));
            e.open(&ectx).await.unwrap();
            let (out, err) = run_exec(&ectx, &mut e).await;
            assert!(
                err.is_none(),
                "{p}/{f}: parallel spill must succeed: {err:?}"
            );
            assert!(
                e.is_spill_triggered_for_test(),
                "{p}/{f}: spill must trigger"
            );
            assert!(
                stmt_disk.max_consumed() > 0,
                "{p}/{f}: disk bytes must be recorded"
            );
            assert_eq!(out.len(), 60_000, "{p}/{f}: exact group count");
            let total_sum: f64 = out
                .iter()
                .map(|r| r.parse::<f64>().expect("sum float64"))
                .sum();
            let expected_sum: f64 = (0..60_000i64).map(|i| i as f64).sum();
            assert_eq!(total_sum, expected_sum, "{p}/{f}: exact sum parity");
            e.close().await.unwrap();
            assert!(closed.load(Ordering::SeqCst));
            assert_eq!(e.mem_tracker.bytes_consumed(), 0, "{p}/{f}");
            assert_eq!(stmt_tracker.bytes_consumed(), 0, "{p}/{f}");
            assert_eq!(sess_tracker.bytes_consumed(), 0, "{p}/{f}");
            assert_eq!(stmt_disk.bytes_consumed(), 0, "{p}/{f}");
        }
    }
}

/// Tests `GetGroupKey` for ENUM (`EnumSetAsIntFlag`) and DECIMAL (`flen = 0`), both
/// vectorized and non-vectorized (spec §4.9).
#[test]
fn test_get_group_key_enum_and_decimal() {
    use tidb_base::mysql::{TypeEnum, TypeNewDecimal};
    use tidb_expression::eval::RpnState;
    use tidb_expression::expression::EvalState;
    use tidb_types::MyDecimal;
    use tidb_types::enum_type::Enum;

    let sctx = ctx();
    let ectx = sctx.get_expr_ctx();
    let eval_ctx = ectx.get_eval_ctx();
    let sc = sctx.vars.stmt_ctx();
    let loc = sc.time_zone();
    let err_ctx = sc.err_ctx();

    // ENUM column: value 0 ("") and valid value 1 ("") must produce DIFFERENT group keys
    // because EnumSetAsIntFlag encodes the integer value (0 vs 1) instead of the empty name.
    let mut enum_ft = new_field_type(TypeEnum);
    enum_ft.set_elems(Some(vec![b"".to_vec(), b"a".to_vec()]));
    let mut dec_ft = new_field_type(TypeNewDecimal);
    dec_ft.set_flen(10);
    dec_ft.set_decimal(2);
    let types = vec![enum_ft.clone(), dec_ft.clone()];

    let mut chk = new_chunk_with_capacity(&types, 3);
    chk.append_enum(
        0,
        &Enum {
            name: vec![],
            value: 0,
        },
    );
    let mut d1 = MyDecimal::default();
    let _ = d1.from_string(b"12.34");
    chk.append_my_decimal(1, &d1);

    chk.append_enum(
        0,
        &Enum {
            name: vec![],
            value: 1,
        },
    );
    chk.append_my_decimal(1, &d1);

    chk.append_null(0);
    chk.append_null(1);

    let items = vec![col(&enum_ft, 0), col(&dec_ft, 1)];
    let st = EvalState::default();
    let mut rpn = RpnState::default();
    let keys_vec = super::get_group_key(
        &*eval_ctx,
        &err_ctx,
        &loc,
        true,
        &st,
        &mut rpn,
        &chk,
        Vec::new(),
        &items,
    )
    .unwrap();
    let keys_row = super::get_group_key(
        &*eval_ctx,
        &err_ctx,
        &loc,
        false,
        &st,
        &mut rpn,
        &chk,
        Vec::new(),
        &items,
    )
    .unwrap();
    assert_eq!(keys_vec, keys_row);
    assert_eq!(keys_vec.len(), 3);
    assert_ne!(keys_vec[0], keys_vec[1], "enum 0 vs enum 1 must differ");
    assert_ne!(keys_vec[0], keys_vec[2]);
}

/// Repeated mixed failure/early-close/reopen runs (converted from Go's `TestRandomFail` in
/// `agg_spill_test.go`, spec §5.1): verifies no hangs and tracker returns to 0 on every run.
#[tokio::test]
async fn hash_agg_parallel_random_fail_and_reopen_stress() {
    each_kernel(hash_agg_parallel_random_fail_and_reopen_stress_once).await;
}

async fn hash_agg_parallel_random_fail_and_reopen_stress_once() {
    let tps = child_types();
    let rows: Vec<(i64, f64)> = (0..1000).map(|i| (i % 200, i as f64)).collect();
    let input: Vec<Chunk> = rows.chunks(32).flat_map(|c| batches(&[c])).collect();

    for iter in 0..10usize {
        let mut sctx = parallel_ctx(3, 3);
        sctx.vars.init_chunk_size = 16;
        sctx.vars.max_chunk_size = 16;
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let err_at = if iter % 3 == 0 { Some(iter % 5) } else { None };
        let (mut e, _, closed) =
            build_hash_agg(&sctx, input.clone(), err_at, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        if iter % 3 == 1 {
            // Early Close after reading one chunk.
            let mut chk = exec::new_first_chunk(&e);
            let _ = e.next(&ectx, &mut chk).await;
        } else {
            let (_, err) = run_exec(&ectx, &mut e).await;
            assert_eq!(err.is_some(), err_at.is_some());
        }
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // Verify error paths of initForParallelExec (zero concurrency) and newSpillHelper
    // (mismatched agg lengths).
    let sctx = parallel_ctx(0, 0);
    let ectx = exec_ctx(&sctx);
    let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
    let (mut e, _, _) = build_hash_agg(&sctx, Vec::new(), None, Vec::new(), &aggs);
    e.is_unparallel_exec = false;
    e.partial_concurrency = 0;
    let err = e.open(&ectx).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "partialConcurrency or finalConcurrency is 0"
    );

    let t = new_tracker(1, -1);
    let err = super::agg_spill::new_spill_helper(
        t,
        vec![None],
        Vec::new(),
        Box::new(|| new_chunk_with_capacity::<FieldType>(&[], 1)),
        Vec::new(),
    )
    .err()
    .unwrap();
    assert_eq!(
        err.to_string(),
        "len(aggFuncsForRestoring) != len(finalWorkerAggFuncs)"
    );
}

/// Covers re-Open after Close (both unparallel — including early-Close #385 regression — and
/// parallel), asymmetric concurrency (P=1/F=2 and P=2/F=1), builder non-positive concurrency
/// fallback to unparallel, final-worker nil AggFunc error propagation, and final-worker KILL
/// checkpointing.
#[tokio::test]
async fn hash_agg_reopen_asymmetric_concurrency_nil_and_kill() {
    each_kernel(hash_agg_reopen_asymmetric_concurrency_nil_and_kill_once).await;
}

async fn hash_agg_reopen_asymmetric_concurrency_nil_and_kill_once() {
    use tidb_chunk::ColAlloc;
    use tidb_memory::TrackedAlloc;
    use tidb_memory::sqlkiller::QueryInterrupted;
    use tidb_runtime::WaitGroup;
    use tokio::sync::{mpsc, watch};

    let tps = child_types();

    // 1. Unparallel re-Open after early Close (#385): Run 1 has 3 groups {1, 2, 3}, reads only
    //    1 row then Closes; Run 2 feeds a disjoint group {99} and must output ONLY [1] (no
    //    duplicate or phantom zero rows from Run 1).
    {
        struct MultiRunSource {
            base: BaseExecutorV2,
            runs: Vec<Vec<Chunk>>,
            run: usize,
            ptr: usize,
        }
        #[async_trait]
        impl Executor for MultiRunSource {
            // glue: Go reflect.TypeOf(e).String() for Next tracing span name
            fn go_type_name(&self) -> &'static str {
                "*test.MultiRunSource"
            }

            fn base(&self) -> &BaseExecutorV2 {
                &self.base
            }
            fn base_mut(&mut self) -> &mut BaseExecutorV2 {
                &mut self.base
            }
            async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
                self.ptr = 0;
                Ok(())
            }
            async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
                req.reset();
                if self.run >= self.runs.len() || self.ptr >= self.runs[self.run].len() {
                    return Ok(());
                }
                let b = &self.runs[self.run][self.ptr];
                req.append(b, 0, b.num_rows());
                self.ptr += 1;
                Ok(())
            }
            async fn close(&mut self) -> Result<(), Error> {
                self.run += 1;
                Ok(())
            }
        }

        let mut sctx = unparallel_ctx();
        sctx.vars.init_chunk_size = 1;
        sctx.vars.max_chunk_size = 1;
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
        let src = MultiRunSource {
            base: new_base_executor_v2(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(schema_of(&tps)),
                1,
                Vec::new(),
            ),
            runs: vec![
                batches(&[&[(1, 10.0), (2, 10.0), (3, 10.0)]]),
                batches(&[&[(99, 10.0)]]),
            ],
            run: 0,
            ptr: 0,
        };
        let out_schema = schema_of(&[(*aggs[0].base.ret_tp).clone()]);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b
            .build_hash_agg_from_child_exec(
                &sctx,
                Some(Box::new(src)),
                &out_schema,
                2,
                &[col(&tps[0], 0)],
                &aggs,
            )
            .unwrap();
        assert!(e.is_unparallel_exec);

        e.open(&ectx).await.unwrap();
        let mut chk = exec::new_first_chunk(&e);
        e.next(&ectx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);

        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none());
        assert_eq!(out, vec!["1"]);
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // 2. Parallel re-Open on the same HashAggExec after Close.
    {
        let sctx = parallel_ctx(3, 3);
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let input = batches(&[&[(1, 2.0), (2, 3.0)], &[(1, 4.0), (3, 5.0)]]);
        let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        assert!(!e.is_unparallel_exec);

        for _ in 0..2 {
            closed.store(false, Ordering::SeqCst);
            e.open(&ectx).await.unwrap();
            let (mut out, err) = run_exec(&ectx, &mut e).await;
            assert!(err.is_none());
            out.sort();
            assert_eq!(out, vec!["1,3", "1,5", "2,6"]);
            e.close().await.unwrap();
            assert!(closed.load(Ordering::SeqCst));
            assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        }
    }

    // 3. Asymmetric parallel concurrency: P=1, F=2 and P=2, F=1.
    for (p, f) in [(1, 2), (2, 1)] {
        let sctx = parallel_ctx(p, f);
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let rows: Vec<(i64, f64)> = (0..100).map(|i| (i % 10, 1.0)).collect();
        let input: Vec<Chunk> = rows.chunks(16).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        assert!(!e.is_unparallel_exec, "({p}, {f}) should stay parallel");
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none());
        assert_eq!(out.len(), 10);
        for r in out {
            assert_eq!(r, "10");
        }
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // 4. Builder selects unparallel when effective concurrency <= 0 (-1 is ConcurrencyUnset
    //    and falls back to tidb_executor_concurrency, so test 0 and -2).
    for (p, f) in [(0, 4), (4, 0), (0, 0), (-2, 4), (4, -2)] {
        let mut sctx = ctx();
        sctx.vars.set_hash_agg_partial_concurrency(p);
        sctx.vars.set_hash_agg_final_concurrency(f);
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
        let (mut e, _, _) = build_hash_agg(
            &sctx,
            batches(&[&[(1, 1.0), (1, 2.0)]]),
            None,
            vec![col(&tps[0], 0)],
            &aggs,
        );
        assert!(
            e.is_unparallel_exec,
            "builder must pick unparallel for concurrency ({p}, {f})"
        );
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none());
        assert_eq!(out, vec!["2"]);
        e.close().await.unwrap();
    }

    // 5. Final worker with nil AggFunc returns nil-pointer error (NOT swallowed by #384 path).
    {
        let sctx = parallel_ctx(2, 2);
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
        let (mut e, _, _) = build_hash_agg(
            &sctx,
            batches(&[&[(1, 1.0)]]),
            None,
            vec![col(&tps[0], 0)],
            &aggs,
        );
        e.final_agg_funcs = vec![None];
        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        let err = err.expect("nil final AggFunc must return error, not be swallowed");
        assert!(
            err.to_string()
                .contains("runtime error: invalid memory address or nil pointer dereference"),
            "unexpected error: {err}"
        );
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // 6. Final worker CheckpointStride KILL hook returns ErrQueryInterrupted inside the merge
    //    (two inputs: the second is merged) and inside the output (one input: it becomes the
    //    result table without a merge), with the tables of the kernel under test.
    for inputs in [2usize, 1] {
        let sctx = parallel_ctx(2, 2);
        let killer = sctx.sql_killer();
        let tracker = new_tracker(99, -1);
        let alloc = TrackedAlloc::new(Arc::clone(&tracker));
        let kernel = super::core::KernelCtx::current().unwrap();
        let (_finish_tx, finish_rx) = watch::channel(false);
        let (input_tx, input_rx) = mpsc::channel(2);
        let (output_tx, mut output_rx) = mpsc::channel(2);
        let (holder_tx, holder_rx) = mpsc::channel(1);
        holder_tx
            .try_send(new_chunk_with_capacity::<FieldType>(&[], 8))
            .unwrap();
        let spill_helper = Arc::new(
            super::agg_spill::new_spill_helper(
                Arc::clone(&tracker),
                Vec::new(),
                Vec::new(),
                Box::new(|| new_chunk_with_capacity::<FieldType>(&[], 8)),
                Vec::new(),
            )
            .unwrap(),
        );
        // More groups per input than one checkpoint stride.
        for i in 0..inputs {
            let keys: Vec<[u8; 4]> = (0..150u32)
                .map(|k| (k + 1000 * i as u32).to_be_bytes())
                .collect();
            let keys: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
            let mut t = super::core::KernelTable::new_in(ColAlloc::Tracked(alloc.clone()), &kernel);
            super::test_util::insert_keys(&mut t, &kernel, &keys);
            input_tx.send(t).await.unwrap();
        }
        drop(input_tx);

        killer.send_kill_signal(QueryInterrupted);

        let worker = super::agg_hash_final_worker::HashAggFinalWorker {
            base: super::agg_hash_base_worker::new_base_hash_agg_worker(
                finish_rx,
                Vec::new(),
                8,
                Arc::clone(&tracker),
                alloc.clone(),
            ),
            core: super::core::HashAggFinalCore::new_in(ColAlloc::Global, &kernel),
            input_rx,
            output_tx,
            final_result_holder_rx: holder_rx,
            final_result_holder_tx: holder_tx,
            spill_helper,
            exec_alloc: alloc.clone(),
            eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
            exec_ctx: ExecCtx::with_killer(
                sctx.vars.stmt_ctx_arc(),
                Arc::clone(&killer),
                tidb_runtime::cancel::KillCancel::new(killer.signal_handle()),
            ),
            final_detach: None,
        };
        let pwg = Arc::new(WaitGroup::new());
        let fwg = Arc::new(WaitGroup::new());
        fwg.add(1);
        worker.run(fwg, pwg, None).await;

        // The first message is the error: no row was output.
        let msg = output_rx
            .recv()
            .await
            .expect("final worker must report KILL error");
        assert!(
            msg.chk.is_none(),
            "{inputs} inputs: rows before the KILL error"
        );
        let err = msg.err.expect("expected KILL error");
        assert_eq!(
            err.to_string(),
            "[executor:1317]Query execution was interrupted",
            "{:?}, {inputs} inputs",
            kernel.kind()
        );
        assert!(output_rx.recv().await.is_none());
        alloc.flush();
        assert_eq!(tracker.bytes_consumed(), 0, "{inputs} inputs");
    }
}

/// Ruling R21 (#384, owner 2026-11-25): parallel `HashAggExec` propagates
/// `AppendFinalResult2Chunk` errors (e.g., high-precision `DECIMAL` `AVG` / `SUM` overflow or
/// truncation) instead of Go v8.5.8's log-and-continue, which misaligns chunk columns or panics.
#[tokio::test]
async fn hash_agg_parallel_propagates_decimal_append_final_error() {
    each_kernel(hash_agg_parallel_propagates_decimal_append_final_error_once).await;
}

async fn hash_agg_parallel_propagates_decimal_append_final_error_once() {
    use tidb_base::mysql::TypeNewDecimal;
    use tidb_types::MyDecimal;

    let mut dec65_30 = new_field_type(TypeNewDecimal);
    dec65_30.set_flen(65);
    dec65_30.set_decimal(30);
    let mut dec10_0 = new_field_type(TypeNewDecimal);
    dec10_0.set_flen(10);
    dec10_0.set_decimal(0);
    let int_ft = new_field_type(TypeLonglong);
    let src_types = vec![int_ft.clone(), dec65_30.clone(), dec10_0.clone()];

    // Build a 65-digit integer decimal: rounding it to frac=30 (65 + 30 > 65) or dividing in
    // AVG overflows/truncates in AppendFinalResult2Chunk.
    let mut huge = MyDecimal::default();
    huge.from_string(b"99999999999999999999999999999999999999999999999999999999999999999")
        .unwrap();
    let mut one = MyDecimal::default();
    one.from_string(b"1").unwrap();

    for agg_name in [ast::AggFuncAvg, ast::AggFuncSum] {
        let sctx = parallel_ctx(2, 2);
        let ectx = exec_ctx(&sctx);

        let mut c = new_chunk_with_capacity(&src_types, 3);
        // Group 1: huge decimal triggers AppendFinalResult2Chunk error.
        c.append_int64(0, 1);
        c.append_my_decimal(1, &huge);
        c.append_my_decimal(2, &one);
        // Group 2: ordinary decimal (in Go v8.5.8 this causes cross-group column misalignment).
        c.append_int64(0, 2);
        c.append_my_decimal(1, &one);
        c.append_my_decimal(2, &one);

        let src = BatchSource {
            base: new_base_executor_v2(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(schema_of(&src_types)),
                1,
                Vec::new(),
            ),
            batches: vec![c],
            ptr: 0,
            err_at: None,
            opened: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
            dropped: None,
        };
        let aggs = [
            desc(&sctx, agg_name, col(&dec65_30, 1), false),
            desc(&sctx, ast::AggFuncCount, col(&dec10_0, 2), false),
        ];
        let out_types: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b
            .build_hash_agg_from_child_exec(
                &sctx,
                Some(Box::new(src)),
                &schema_of(&out_types),
                2,
                &[col(&int_ft, 0)],
                &aggs,
            )
            .unwrap();
        assert!(!e.is_unparallel_exec);

        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        let err = err.unwrap_or_else(|| {
            panic!("parallel HashAgg {agg_name}(DECIMAL) overflow must return error (R21 / #384)")
        });
        assert!(
            err.to_string().contains("Data truncated") || err.to_string().contains("out of range"),
            "unexpected error for {agg_name}: {err}"
        );
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }
}

/// Concurrent error sources in parallel `HashAggExec`: a partial worker hits a data error
/// (`SUM(DECIMAL)` overflow) while the fetcher hits a child `Next` error (`err_at`). Either
/// error may win the race to `finalOutputCh`; verify that one of the two is returned, all
/// workers terminate cleanly on `Close`, and the memory tracker drops back to zero with no
/// leaked `Arc<Tracker>` / `TrackedAlloc` handles.
#[tokio::test]
async fn hash_agg_parallel_concurrent_data_and_child_error() {
    each_kernel(hash_agg_parallel_concurrent_data_and_child_error_once).await;
}

async fn hash_agg_parallel_concurrent_data_and_child_error_once() {
    use tidb_base::mysql::TypeNewDecimal;
    use tidb_types::MyDecimal;

    let mut dec65_0 = new_field_type(TypeNewDecimal);
    dec65_0.set_flen(65);
    dec65_0.set_decimal(0);
    let int_ft = new_field_type(TypeLonglong);
    let src_types = vec![int_ft.clone(), dec65_0.clone()];

    // 81 nines (max MyDecimal word buffer); adding two of them overflows DecimalAdd in the
    // partial worker's UpdatePartialResult with ErrOverflow ("DECIMAL value is out of range").
    let mut huge = MyDecimal::default();
    huge.from_string(&[b'9'; 81]).unwrap();
    let mut one = MyDecimal::default();
    one.from_string(b"1").unwrap();

    // First confirm batch 0 alone reliably produces the data overflow error (with err_at = None).
    {
        let sctx = parallel_ctx(2, 2);
        let ectx = exec_ctx(&sctx);
        let mut c = new_chunk_with_capacity(&src_types, 2);
        c.append_int64(0, 1);
        c.append_my_decimal(1, &huge);
        c.append_int64(0, 1);
        c.append_my_decimal(1, &huge);
        let src = BatchSource {
            base: new_base_executor_v2(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(schema_of(&src_types)),
                1,
                Vec::new(),
            ),
            batches: vec![c],
            ptr: 0,
            err_at: None,
            opened: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
            dropped: None,
        };
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&dec65_0, 1), false)];
        let out_types: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b
            .build_hash_agg_from_child_exec(
                &sctx,
                Some(Box::new(src)),
                &schema_of(&out_types),
                2,
                &[col(&int_ft, 0)],
                &aggs,
            )
            .unwrap();
        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        let err = err.expect("huge + huge DECIMAL sum must overflow");
        assert!(
            err.to_string().contains("out of range"),
            "expected DECIMAL overflow, got: {err}"
        );
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
    }

    // Now race the data overflow in batch 0 against mock child errors in subsequent batches.
    for round in 0..8 {
        let sctx = parallel_ctx(4, 4);
        let ectx = exec_ctx(&sctx);

        let mut input = Vec::with_capacity(16);
        for b in 0..16 {
            let mut c = new_chunk_with_capacity(&src_types, 2);
            if b == 0 {
                c.append_int64(0, 1);
                c.append_my_decimal(1, &huge);
                c.append_int64(0, 1);
                c.append_my_decimal(1, &huge);
            } else {
                c.append_int64(0, (b % 4) as i64);
                c.append_my_decimal(1, &one);
            }
            input.push(c);
        }

        let closed = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let src = BatchSource {
            base: new_base_executor_v2(
                sctx.get_session_vars(),
                &sctx.sql_killer(),
                Some(schema_of(&src_types)),
                1,
                Vec::new(),
            ),
            batches: input,
            ptr: 0,
            err_at: Some(1 + (round % 4)),
            opened: Arc::new(AtomicBool::new(false)),
            closed: Arc::clone(&closed),
            dropped: Some(Arc::clone(&dropped)),
        };
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&dec65_0, 1), false)];
        let out_types: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b
            .build_hash_agg_from_child_exec(
                &sctx,
                Some(Box::new(src)),
                &schema_of(&out_types),
                2,
                &[col(&int_ft, 0)],
                &aggs,
            )
            .unwrap();
        assert!(!e.is_unparallel_exec);
        let tracker = Arc::clone(&e.mem_tracker);

        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        let err = err.expect("concurrent data + child errors must fail execution");
        let msg = err.to_string();
        assert!(
            msg.contains("out of range") || msg.contains("mock child error"),
            "round {round}: expected DECIMAL overflow or child error, got: {msg}"
        );
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst), "child must be closed");
        assert_eq!(tracker.bytes_consumed(), 0);
        drop(e);
        drop(ectx);
        drop(sctx);
        assert!(dropped.load(Ordering::SeqCst), "child must be dropped");
        // Strong count == 1 proves every worker exited and released all TrackedAlloc / Tracker refs.
        assert_eq!(Arc::strong_count(&tracker), 1);
    }
}

/// Regression test: consuming an unallocated `MemAwareMap<..., ColAlloc>` via `into_iter()`
/// (fixed in hashbrown 0.17.2) and merging an empty `AggPartialResultMapper<ColAlloc>` into a
/// non-empty final worker both drop `TrackedAlloc` / `Arc<Tracker>` with no leaked handles.
#[tokio::test]
async fn hash_agg_final_worker_empty_map_merge_drops_tracked_alloc() {
    each_kernel(hash_agg_final_worker_empty_map_merge_drops_tracked_alloc_once).await;
}

async fn hash_agg_final_worker_empty_map_merge_drops_tracked_alloc_once() {
    use tidb_chunk::ColAlloc;
    use tidb_memory::TrackedAlloc;

    // Directly pin hashbrown >= 0.17.2: into_iter() on a zero-capacity map must drop ColAlloc.
    {
        let tr = new_tracker(1, -1);
        let alloc = TrackedAlloc::new(Arc::clone(&tr));
        let empty =
            crate::aggfuncs::new_agg_partial_result_mapper_in(ColAlloc::Tracked(alloc.clone()), 0);
        for _ in empty.m {}
        drop(alloc);
        assert_eq!(Arc::strong_count(&tr), 1);
    }

    let tps = child_types();
    let sctx = parallel_ctx(4, 4);
    let ectx = exec_ctx(&sctx);
    let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
    // Two distinct keys in separate batches across 4 partial/final workers ensure at least one
    // final worker receives a non-empty map followed by an empty map from another partial worker.
    let input = vec![
        batches(&[&[(1, 1.0)]]).pop().unwrap(),
        batches(&[&[(3, 2.0)]]).pop().unwrap(),
    ];
    let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    assert!(!e.is_unparallel_exec);
    let tracker = Arc::clone(&e.mem_tracker);

    e.open(&ectx).await.unwrap();
    let (mut out, err) = run_exec(&ectx, &mut e).await;
    assert!(err.is_none(), "unexpected error: {err:?}");
    out.sort();
    assert_eq!(out, vec!["1", "1"]);
    e.close().await.unwrap();
    assert!(closed.load(Ordering::SeqCst));
    assert_eq!(tracker.bytes_consumed(), 0);
    drop(e);
    drop(ectx);
    drop(sctx);
    assert_eq!(Arc::strong_count(&tracker), 1);
}

/// N6 microbenchmark (spec `specs/exceptions/N6-hashagg/spec.md` §6.3 P1). The data shape
/// of Go's `BenchmarkAggGroupByNDV` (`pkg/executor/benchmark_test.go`): 10⁶ rows of `(g, v
/// DOUBLE)` with `g` cycling through NDV values, `SUM(v)` + `FIRST_ROW(v)` grouped by `g`,
/// concurrency 1 (unparallel) and 5 (5 partial, 5 final workers), for each kernel (`faithful`,
/// `flat`) and key type (`int`: BIGINT; `str`: a 16-byte VARCHAR under `utf8mb4_bin`). Prints
/// per case the median and spread of `HASHAGG_BENCH_RUNS` runs (default 7) of the wall time
/// and of the process CPU time (`getrusage`), and the median peak of the operator's memory
/// tracker (the group tables, the partial results and a few chunks); it asserts nothing.
///
/// `cargo test -p tidb-executor --release --lib hashagg_bench -- --ignored --nocapture`
/// (`HASHAGG_BENCH_NDV=1000,100000`, `HASHAGG_BENCH_KERNELS=faithful,flat`, `HASHAGG_BENCH_KEYS=int,str`,
/// `HASHAGG_BENCH_CONC=1,5` to select cases).
// glue: N6 step 1 (P1 microbenchmark; a test because the mock session is crate-private)
#[test]
#[ignore = "benchmark: run with --release --ignored --nocapture"]
fn hashagg_bench() {
    use tidb_base::mysql::TypeVarchar;

    const ROWS: usize = 1_000_000;
    const CHUNK: usize = 1024;
    fn list<T: std::str::FromStr>(var: &str, default: &str) -> Vec<T>
    where
        T::Err: std::fmt::Debug,
    {
        std::env::var(var)
            .unwrap_or_else(|_| default.to_string())
            .split(',')
            .map(|v| v.trim().parse().unwrap())
            .collect()
    }
    fn med(v: &mut [f64]) -> (f64, f64, f64) {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        (v[v.len() / 2], v[0], v[v.len() - 1])
    }
    let runs: usize = list("HASHAGG_BENCH_RUNS", "7")[0];
    let ndvs: Vec<usize> = list("HASHAGG_BENCH_NDV", "10,1000,100000,1000000");
    let kernels: Vec<String> = list("HASHAGG_BENCH_KERNELS", "faithful,flat");
    let keys: Vec<String> = list("HASHAGG_BENCH_KEYS", "int,str");
    let concs: Vec<i64> = list("HASHAGG_BENCH_CONC", "1,5");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let mut str_ft = new_field_type(TypeVarchar);
    str_ft.set_flen(16);
    str_ft.set_charset("utf8mb4");
    str_ft.set_collate("utf8mb4_bin");
    for key in &keys {
        let tps = match key.as_str() {
            "int" => child_types(),
            "str" => vec![str_ft.clone(), new_field_type(TypeDouble)],
            other => panic!("unknown key type {other}"),
        };
        for &ndv in &ndvs {
            let mut input = Vec::with_capacity(ROWS / CHUNK + 1);
            let mut r = 0;
            while r < ROWS {
                let n = CHUNK.min(ROWS - r);
                let mut chk = new_chunk_with_capacity(&tps, n);
                for i in r..r + n {
                    if key == "int" {
                        chk.append_int64(0, (i % ndv) as i64);
                    } else {
                        chk.append_string(0, format!("key-{:012}", i % ndv).as_bytes());
                    }
                    chk.append_float64(1, i as f64);
                }
                input.push(chk);
                r += n;
            }
            for &conc in &concs {
                for kernel in &kernels {
                    let _g = KernelGuard::set(kernel.parse().unwrap());
                    let (mut wall, mut cpu, mut peak) = (Vec::new(), Vec::new(), Vec::new());
                    for _ in 0..runs {
                        let mut sctx = parallel_ctx(conc, conc);
                        sctx.vars.enable_parallel_hashagg_spill = false;
                        let aggs = [
                            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
                            desc(&sctx, ast::AggFuncFirstRow, col(&tps[1], 1), false),
                        ];
                        let src = BatchSource {
                            base: new_base_executor_v2(
                                sctx.get_session_vars(),
                                &sctx.sql_killer(),
                                Some(schema_of(&tps)),
                                1,
                                Vec::new(),
                            ),
                            batches: input.clone(),
                            ptr: 0,
                            err_at: None,
                            opened: Arc::new(AtomicBool::new(false)),
                            closed: Arc::new(AtomicBool::new(false)),
                            dropped: None,
                        };
                        let out: Vec<FieldType> =
                            aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
                        let mut b =
                            new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
                        let mut e = b
                            .build_hash_agg_from_child_exec(
                                &sctx,
                                Some(Box::new(src)),
                                &schema_of(&out),
                                2,
                                &[col(&tps[0], 0)],
                                &aggs,
                            )
                            .expect("built hash agg");
                        let ectx = exec_ctx(&sctx);
                        let (w, c, p) = rt.block_on(async {
                            let cpu0 = tidb_metrics::process::cpu_seconds().unwrap_or(0.0);
                            let start = std::time::Instant::now();
                            exec::open(&ectx, &mut e).await.unwrap();
                            let mut chk = exec::new_first_chunk(&e);
                            let mut groups = 0usize;
                            loop {
                                e.next(&ectx, &mut chk).await.unwrap();
                                if chk.num_rows() == 0 {
                                    break;
                                }
                                groups += chk.num_rows();
                            }
                            let w = start.elapsed().as_secs_f64() * 1e3;
                            let c =
                                (tidb_metrics::process::cpu_seconds().unwrap_or(0.0) - cpu0) * 1e3;
                            let p = e.mem_tracker.max_consumed();
                            e.close().await.unwrap();
                            assert_eq!(groups, ndv);
                            (w, c, p as f64)
                        });
                        wall.push(w);
                        cpu.push(c);
                        peak.push(p);
                    }
                    let (w, wmin, wmax) = med(&mut wall);
                    let (c, cmin, cmax) = med(&mut cpu);
                    let (p, _, _) = med(&mut peak);
                    eprintln!(
                        "hashagg_bench key={key} ndv={ndv:>7} conc={conc} kernel={kernel} \
                         cpu={c:>8.2}ms [{cmin:.2},{cmax:.2}] wall={w:>8.2}ms [{wmin:.2},{wmax:.2}] \
                         peak={:>9.0}KiB runs={runs}",
                        p / 1024.0
                    );
                }
            }
        }
    }
}

// ---------------------------------------------------------------- kernel follow-ups (N6)

/// The compare mode with a disagreement injected for the key of `g = 7` (the flat table
/// reports its new group as an existing one): one `error` record `hash aggregation kernels
/// disagree` with the check, the key in hex, the row, the batch and the seed (the whole log
/// line, timestamp and caller line number aside), after the `info` record of the open; `compare-strict` fails with its exact error text,
/// `compare` keeps the faithful kernel's rows. Single-threaded and parallel (one partial
/// worker, so the row and batch numbers are deterministic).
#[tokio::test]
async fn compare_mode_reports_an_injected_disagreement() {
    use super::core::HashAggKernel;
    use super::core::kernel::{set_test_hide_new_group, set_test_seed};
    use super::test_util::LogCapture;

    let logs = LogCapture::start().await;
    let tps = child_types();
    // `HashGroupKey` of BIGINT 7: varintFlag (8), then the zigzag varint of 7 (14).
    let key = vec![0x08u8, 0x0e];
    for (strict, partial, final_c, seed) in [
        (true, 1, 1, 0xC0_FFEE_0001u64),
        (false, 1, 1, 0xC0_FFEE_0002),
        (true, 1, 2, 0xC0_FFEE_0003),
        (false, 1, 2, 0xC0_FFEE_0004),
    ] {
        let kernel = if strict {
            HashAggKernel::CompareStrict
        } else {
            HashAggKernel::Compare
        };
        let _g = KernelGuard::set(kernel);
        set_test_seed(Some(seed));
        set_test_hide_new_group(Some(key.clone()));
        let sctx = if partial == 1 && final_c == 1 {
            unparallel_ctx()
        } else {
            parallel_ctx(partial, final_c)
        };
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        // `g = 7` first appears in row 1 of batch 2.
        let input = batches(&[&[(1, 1.0), (2, 2.0)], &[(3, 3.0), (7, 7.0), (7, 8.0)]]);
        let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        assert_eq!(e.is_unparallel_exec, partial == 1 && final_c == 1);
        e.open(&ectx).await.unwrap();
        assert_eq!(e.kernel.kind(), kernel);
        let (mut rows, err) = run_exec(&ectx, &mut e).await;
        if strict {
            assert_eq!(
                err.map(|e| e.to_string()).as_deref(),
                Some("internal error: the hash aggregation kernels disagree (compare-strict)"),
                "{partial}/{final_c}"
            );
        } else {
            assert!(err.is_none(), "{err:?}");
            rows.sort();
            assert_eq!(rows, ["1,1", "1,2", "1,3", "2,15"], "{partial}/{final_c}");
        }
        let mismatches = e
            .kernel
            .compare_ctx()
            .unwrap()
            .mismatches
            .load(Ordering::SeqCst);
        assert_eq!(mismatches, 1);
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);

        assert_eq!(
            logs.lines_with_seed(seed),
            [
                format!(
                    "[<TS>] [INFO] [kernel.rs:<LINE>] [\"hash aggregation runs in compare mode\"] [seed={seed}] [strict={strict}]"
                ),
                format!(
                    "[<TS>] [ERROR] [compare.rs:<LINE>] [\"hash aggregation kernels disagree\"] [check=\"new group\"] [key=080e] [row=1] [batch=2] [seed={seed}] [strict={strict}]"
                ),
            ],
            "strict {strict}, {partial}/{final_c}"
        );
    }
}

/// Reopening the same executor (as the inner side of an apply does) draws a new hash seed:
/// the flat kernel hashes differently, and the compare mode logs the first open at `info` and
/// the reopen at `debug`, each with its own seed.
#[tokio::test]
async fn reopen_draws_a_new_seed() {
    use super::core::kernel::set_test_seed;
    use super::core::{HashAggKernel, KernelCtx};
    use super::test_util::LogCapture;

    let logs = LogCapture::start().await;
    let tps = child_types();
    for kernel in [HashAggKernel::Flat, HashAggKernel::CompareStrict] {
        for (partial, final_c) in [(1, 1), (2, 2)] {
            let _g = KernelGuard::set(kernel);
            // Random seeds, as in production.
            set_test_seed(None);
            let sctx = if partial == 1 {
                unparallel_ctx()
            } else {
                parallel_ctx(partial, final_c)
            };
            let ectx = exec_ctx(&sctx);
            let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
            let input = batches(&[&[(1, 1.0), (2, 2.0), (1, 3.0)]]);
            let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
            let mut seeds = Vec::new();
            for _ in 0..2 {
                e.open(&ectx).await.unwrap();
                let (mut rows, err) = run_exec(&ectx, &mut e).await;
                assert!(err.is_none(), "{err:?}");
                rows.sort();
                assert_eq!(rows, ["1", "2"]);
                seeds.push(match &e.kernel {
                    // The flat hasher keeps no seed: compare the hashes of one key.
                    KernelCtx::Flat(h) => h.hash(b"probe"),
                    KernelCtx::Compare(c) => c.seed,
                    KernelCtx::Faithful => unreachable!(),
                });
                e.close().await.unwrap();
                assert_eq!(e.mem_tracker.bytes_consumed(), 0);
            }
            assert_ne!(seeds[0], seeds[1], "{kernel:?} {partial}/{final_c}");
            if kernel == HashAggKernel::CompareStrict {
                for (seed, level, msg) in [
                    (seeds[0], "INFO", "hash aggregation runs in compare mode"),
                    (
                        seeds[1],
                        "DEBUG",
                        "hash aggregation reopened in compare mode",
                    ),
                ] {
                    assert_eq!(
                        logs.lines_with_seed(seed),
                        [format!(
                            "[<TS>] [{level}] [kernel.rs:<LINE>] [\"{msg}\"] [seed={seed}] [strict=true]"
                        )],
                        "{partial}/{final_c}"
                    );
                }
            }
        }
    }
}

/// A child that sets the executor's spill flag when it returns batch `spill_at` (what the
/// spill action does when the memory quota is exceeded), so the single-threaded path enters
/// spill mode at a fixed row.
struct SpillAtSource {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    spill_at: usize,
    in_spill_mode: Arc<std::sync::OnceLock<Arc<std::sync::atomic::AtomicU32>>>,
}

#[async_trait]
impl Executor for SpillAtSource {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.SpillAtSource"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.ptr = 0;
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.ptr == self.spill_at {
            self.in_spill_mode
                .get()
                .expect("the flag is set before Open")
                .store(1, Ordering::SeqCst);
        }
        if let Some(b) = self.batches.get(self.ptr) {
            req.append(b, 0, b.num_rows());
            self.ptr += 1;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

/// The single-threaded path in spill mode under every kernel (the flat table looks the rows
/// up without inserting): when only existing groups follow, the rows equal the faithful
/// kernel's, in order; when a new group follows, every kernel spills the unprocessed group to
/// disk (`DataInDiskByChunks`) and restores it in the next round, producing identical rows.
#[tokio::test]
async fn unparallel_spill_mode_rows_match_faithful() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    use super::core::HashAggKernel;
    use super::test_util::KERNELS;

    let tps = child_types();
    let before = [
        &[(2, 10.0), (1, 1.0), (2, 20.0)][..],
        &[(3, 5.0), (1, 2.0)][..],
    ];
    for (after, want, expect_disk) in [
        (
            [&[(1, 3.0), (3, 4.0), (2, 1.0)][..], &[(2, 2.0)][..]],
            vec!["2,4,33", "1,3,6", "3,2,9"],
            false,
        ),
        (
            [&[(1, 3.0), (9, 4.0), (2, 1.0)][..], &[(2, 2.0)][..]],
            vec!["2,4,33", "1,3,6", "3,1,5", "9,1,4"],
            true,
        ),
    ] {
        let mut outcomes = Vec::new();
        for k in KERNELS {
            let _g = KernelGuard::set(k);
            let sctx = unparallel_ctx();
            let ectx = exec_ctx(&sctx);
            let aggs = [
                desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
                desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
                desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
            ];
            let flag = Arc::new(std::sync::OnceLock::new());
            let src = SpillAtSource {
                base: new_base_executor_v2(
                    sctx.get_session_vars(),
                    &sctx.sql_killer(),
                    Some(schema_of(&child_types())),
                    1,
                    Vec::new(),
                ),
                batches: batches(&[before[0], before[1], after[0], after[1]]),
                ptr: 0,
                spill_at: 2,
                in_spill_mode: Arc::clone(&flag),
            };
            let mut e = build_hash_agg_over(&sctx, Box::new(src), &[col(&tps[0], 0)], &aggs);
            assert!(e.is_unparallel_exec);
            flag.set(Arc::clone(&e.in_spill_mode)).unwrap();
            e.open(&ectx).await.unwrap();
            let (rows, err) = run_exec(&ectx, &mut e).await;
            assert!(err.is_none(), "{k:?}: {err:?}");
            assert_eq!(rows, want, "{k:?}");
            let disk_peak = e.disk_tracker.as_ref().map_or(0, |dt| dt.max_consumed());
            if expect_disk {
                assert!(disk_peak > 0, "{k:?}: expected disk spill");
            } else {
                assert_eq!(disk_peak, 0, "{k:?}: expected no disk spill");
            }
            e.close().await.unwrap();
            assert_eq!(e.mem_tracker.bytes_consumed(), 0, "{k:?}");
            assert_eq!(
                e.disk_tracker.as_ref().map_or(0, |dt| dt.bytes_consumed()),
                0,
                "{k:?}"
            );
            outcomes.push((rows, err.map(|e| e.to_string())));
        }
        assert_eq!(KERNELS[0], HashAggKernel::Faithful);
        for (k, o) in KERNELS.iter().zip(&outcomes) {
            assert_eq!(o, &outcomes[0], "{k:?} against faithful");
        }
    }
}

/// D01.10 SP2: unparallel `HashAggExec` (`concurrency=1` and `DISTINCT`) spills and restores
/// through `BlockingPool` (`BlockingKind::Spill`) under both `Topology::Steal` and
/// `Topology::NoSteal`, cleans up on early `Drop` without `Close`, and keeps parallel `HashAgg`
/// unwired from `ctx.session_mem_tracker()` until Part 7.
#[test]
fn d0110_sp2_unparallel_hash_agg_spill_steal_and_nosteal() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire_blocking();
    use tidb_memory::action::ActionOnExceed;
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};

    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            ..Default::default()
        })
        .expect("build Runtime");
        let pool = rt.pool().clone();

        rt.block_on(async move {
            let tps = child_types();
            // 1500 rows across 500 groups (3 rows per group, including duplicates for DISTINCT).
            let rows: Vec<(i64, f64)> = (0..1500)
                .map(|i| (i % 500, ((i % 500) + (i / 500)) as f64))
                .collect();
            let make_input =
                || -> Vec<Chunk> { rows.chunks(64).flat_map(|c| batches(&[c])).collect() };

            // (a) Unparallel via concurrency=1 (SUM + COUNT) under small session quota.
            {
                let mut sctx = unparallel_ctx();
                let sess_tracker = new_tracker(1, 16 << 10);
                let stmt_tracker = new_tracker(2, -1);
                stmt_tracker.attach_to(&sess_tracker).unwrap();
                let stmt_disk = new_tracker(3, -1);
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
                let mut ectx = exec_ctx(&sctx);
                ectx.pool = Some(pool.clone());

                let aggs = [
                    desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
                    desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
                    desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
                ];
                let (mut e, _, _) =
                    build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);
                assert!(e.is_unparallel_exec);
                assert!(e.session_mem_tracker.is_none());

                e.open(&ectx).await.unwrap();
                let (mut got, err) = run_exec(&ectx, &mut e).await;
                assert!(err.is_none(), "topology={topology:?}: {err:?}");
                assert_eq!(got.len(), 500);
                got.sort();
                let mut want: Vec<String> =
                    (0..500).map(|g| format!("{g},3,{}", 3 * g + 3)).collect();
                want.sort();
                assert_eq!(got, want, "topology={topology:?} concurrency=1 parity");
                assert!(
                    stmt_disk.max_consumed() > 0,
                    "topology={topology:?}: expected disk spill"
                );
                e.close().await.unwrap();
                assert_eq!(stmt_disk.bytes_consumed(), 0);
                assert_eq!(sess_tracker.bytes_consumed(), 0);
            }

            // (b) Unparallel forced by DISTINCT even with parallel concurrency 4/4.
            {
                let mut sctx = parallel_ctx(4, 4);
                let sess_tracker = new_tracker(1, 16 << 10);
                let stmt_tracker = new_tracker(2, -1);
                stmt_tracker.attach_to(&sess_tracker).unwrap();
                let stmt_disk = new_tracker(3, -1);
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
                let mut ectx = exec_ctx(&sctx);
                ectx.pool = Some(pool.clone());

                let aggs = [
                    desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
                    desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), true),
                ];
                let (mut e, _, _) =
                    build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);
                assert!(e.is_unparallel_exec, "DISTINCT must run unparallel");
                e.open(&ectx).await.unwrap();
                let (mut got, err) = run_exec(&ectx, &mut e).await;
                assert!(err.is_none(), "topology={topology:?} DISTINCT: {err:?}");
                assert_eq!(got.len(), 500);
                got.sort();
                let mut want: Vec<String> = (0..500).map(|g| format!("{g},3")).collect();
                want.sort();
                assert_eq!(got, want, "topology={topology:?} DISTINCT parity");
                assert!(
                    stmt_disk.max_consumed() > 0,
                    "topology={topology:?} DISTINCT: expected disk spill"
                );
                e.close().await.unwrap();
                assert_eq!(stmt_disk.bytes_consumed(), 0);
                assert_eq!(sess_tracker.bytes_consumed(), 0);
            }

            // (c) Early Drop mid-spill without Close marks spill_action finished and releases disk.
            {
                let mut sctx = unparallel_ctx();
                let sess_tracker = new_tracker(1, 16 << 10);
                let stmt_tracker = new_tracker(2, -1);
                stmt_tracker.attach_to(&sess_tracker).unwrap();
                let stmt_disk = new_tracker(3, -1);
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
                let mut ectx = exec_ctx(&sctx);
                ectx.pool = Some(pool.clone());

                let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
                let (mut e, _, _) =
                    build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);
                e.open(&ectx).await.unwrap();
                let action = Arc::clone(e.spill_action.as_ref().expect("spill_action registered"));
                let mut req = exec::new_first_chunk(&e);
                e.next(&ectx, &mut req).await.unwrap();
                assert!(stmt_disk.max_consumed() > 0, "first Next must have spilled");
                assert!(!action.is_finished());
                // Drop without calling close().
                drop(e);
                assert!(action.is_finished(), "Drop must mark spill_action finished");
                assert_eq!(
                    stmt_disk.bytes_consumed(),
                    0,
                    "Drop must release all spilled disk bytes"
                );
            }

            // (d) Parallel HashAgg resolves ctx.session_mem_tracker() and registers its spill action (D01.10 SP7).
            {
                let mut sctx = parallel_ctx(2, 2);
                let sess_tracker = new_tracker(1, 16 << 10);
                let stmt_tracker = new_tracker(2, -1);
                stmt_tracker.attach_to(&sess_tracker).unwrap();
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                let mut ectx = exec_ctx(&sctx);
                ectx.pool = Some(pool.clone());

                let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
                let (mut e, _, _) =
                    build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);
                assert!(!e.is_unparallel_exec);
                e.open(&ectx).await.unwrap();
                assert!(
                    e.parallel_agg_spill_action.is_some(),
                    "parallel HashAgg must wire spill action via ctx.session_mem_tracker in SP7"
                );
                e.close().await.unwrap();
            }
        });
    }
}

/// D01.10 SP7 acceptance test (spec §3.4 & §5.3):
/// Parallel `HashAggExec` spills through `BlockingPool` under BOTH `Topology::Steal` and
/// `Topology::NoSteal` with a non-cancelling root action (matching Go `agg_spill_test.go:274-282`
/// `initCtx` using `testutil.MockActionOnExceed`) + `ParallelAggSpillDiskAction` soft limit wired
/// via `ctx.session_mem_tracker()`:
/// - Soft-limit spill triggers multi-round disk spill and keeps peak memory well below the
///   unspilled peak (transient ~3–8% overshoot over a 1 MiB hard limit while `inflight_chunk_sync`
///   drains up to `2 * partial_concurrency` already-dispatched chunks + per-worker 64 KiB
///   `TrackedAlloc` batching is inherent to Go's design too; see `agg_spill_test.go:274-282,330-361`),
/// - Multi-round spill across 256 partitions matches an unspilled run row-for-row across
///   `FIRST_ROW`, `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `GROUP_CONCAT`, `JSON_ARRAYAGG(NULL)`,
///   and `JSON_OBJECTAGG(k, NULL)`,
/// - Memory and disk trackers return to 0 on `close()`.
#[test]
fn d0110_sp7_parallel_hash_agg_spill_steal_and_nosteal_backpressure() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire_blocking();
    use std::sync::atomic::AtomicUsize;
    use tidb_base::mysql::{TypeJSON, TypeVarchar};
    use tidb_expression::Constant;
    use tidb_expression::aggregation::new_agg_func_desc;
    use tidb_memory::action::{ActionOnExceed, BaseOOMAction, DefLogPriority};
    use tidb_memory::tracker::Tracker;
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
    use tidb_types::datum::new_string_datum;

    // Non-cancelling counting root action mirroring Go `testutil.MockActionOnExceed`
    // (`pkg/executor/aggregate/agg_spill_test.go:274-282`).
    struct CountingRootAction {
        base: BaseOOMAction,
        hits: AtomicUsize,
    }
    impl ActionOnExceed for CountingRootAction {
        fn action(&self, _t: &Arc<Tracker>) -> Result<(), tidb_base::Error> {
            self.hits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn set_fallback(&self, a: Option<tidb_memory::action::ActionRef>) {
            self.base.set_fallback(a);
        }
        fn get_fallback(&self) -> Option<tidb_memory::action::ActionRef> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            DefLogPriority
        }
        fn set_finished(&self) {
            self.base.set_finished();
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            ..Default::default()
        })
        .expect("build Runtime");
        let pool = rt.pool().clone();

        rt.block_on(async move {
            let tps = vec![
                new_field_type(TypeLonglong), // col 0: group key
                new_field_type(TypeDouble),   // col 1: numeric val (some NULL)
                new_field_type(TypeVarchar),  // col 2: string key/val (some NULL)
            ];

            // 6,000 rows across 2,000 groups (3 rows per group, including NULLs for #1249).
            let make_input = || -> Vec<Chunk> {
                let mut chunks = Vec::new();
                for batch in 0..100 {
                    let mut chk = new_chunk_with_capacity(&tps, 60);
                    for j in 0..60 {
                        let row_idx = batch * 60 + j;
                        let g = (row_idx % 2000) as i64;
                        let round = row_idx / 2000;
                        chk.append_int64(0, g);
                        if round == 1 {
                            chk.append_null(1);
                        } else {
                            chk.append_float64(1, (g + round as i64) as f64);
                        }
                        let s = format!("k{round}_{g:04}");
                        chk.append_string(2, s.as_bytes());
                    }
                    chunks.push(chk);
                }
                chunks
            };

            let make_aggs = |sctx: &MockSession| -> Vec<AggFuncDesc> {
                let ectx = sctx.get_expr_ctx();
                let sep = Expr::Constant(Constant::new(
                    new_string_datum(b"|"),
                    new_field_type(TypeVarchar),
                ))
                .into_ref();
                let mut gc = new_agg_func_desc(
                    &*ectx,
                    ast::AggFuncGroupConcat,
                    vec![col(&tps[2], 2), sep],
                    false,
                )
                .unwrap();
                gc.base.ret_tp = Arc::new(new_field_type(TypeVarchar));

                let mut jarr = new_agg_func_desc(
                    &*ectx,
                    ast::AggFuncJsonArrayagg,
                    vec![col(&tps[1], 1)],
                    false,
                )
                .unwrap();
                jarr.base.ret_tp = Arc::new(new_field_type(TypeJSON));

                let mut jobj = new_agg_func_desc(
                    &*ectx,
                    ast::AggFuncJsonObjectAgg,
                    vec![col(&tps[2], 2), col(&tps[1], 1)],
                    false,
                )
                .unwrap();
                jobj.base.ret_tp = Arc::new(new_field_type(TypeJSON));

                vec![
                    desc(sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
                    desc(sctx, ast::AggFuncSum, col(&tps[1], 1), false),
                    desc(sctx, ast::AggFuncCount, col(&tps[1], 1), false),
                    desc(sctx, ast::AggFuncAvg, col(&tps[1], 1), false),
                    desc(sctx, ast::AggFuncMin, col(&tps[1], 1), false),
                    desc(sctx, ast::AggFuncMax, col(&tps[1], 1), false),
                    gc,
                    jarr,
                    jobj,
                ]
            };

            let build_custom = |sctx: &MockSession, input: Vec<Chunk>, aggs: &[AggFuncDesc]| {
                let src = BatchSource {
                    base: new_base_executor_v2(
                        sctx.get_session_vars(),
                        &sctx.sql_killer(),
                        Some(schema_of(&tps)),
                        1,
                        Vec::new(),
                    ),
                    batches: input,
                    ptr: 0,
                    err_at: None,
                    opened: Arc::new(AtomicBool::new(false)),
                    closed: Arc::new(AtomicBool::new(false)),
                    dropped: None,
                };
                build_hash_agg_over(sctx, Box::new(src), &[col(&tps[0], 0)], aggs)
            };

            // Normalize JSON_ARRAYAGG & GROUP_CONCAT order since parallel partial workers
            // visit batches concurrently; compare deterministic fields + canonicalized sets.
            let canonicalize = |rows: Vec<String>| -> Vec<String> {
                let mut norm: Vec<String> = rows
                    .into_iter()
                    .map(|line| {
                        // Columns: 0=key, 1=sum, 2=cnt, 3=avg, 4=min, 5=max, 6=gc, 7=jarr, 8=jobj
                        let parts: Vec<&str> = line.splitn(7, ',').collect();
                        let head = parts[..6].join(",");
                        let rest = parts[6];
                        let (gc_part, json_tail) = rest.split_once(',').unwrap();
                        let mut gc_items: Vec<&str> = gc_part.split('|').collect();
                        gc_items.sort_unstable();
                        // Split json_arrayagg ([...]) and json_objectagg ({...})
                        let arr_end = json_tail.find("],").unwrap();
                        let arr_inner = &json_tail[1..arr_end];
                        let mut arr_items: Vec<&str> =
                            arr_inner.split(',').map(str::trim).collect();
                        arr_items.sort_unstable();
                        let obj_part = &json_tail[arr_end + 2..];
                        format!(
                            "{head}|gc={}|arr=[{}]|obj={obj_part}",
                            gc_items.join("|"),
                            arr_items.join(",")
                        )
                    })
                    .collect();
                norm.sort();
                norm
            };

            // 1. Unspilled reference run (track peak memory to verify spill reduces peak).
            let (ref_rows, unspilled_peak) = {
                let mut sctx = parallel_ctx(4, 4);
                let ref_sess = new_tracker(1, -1);
                let ref_stmt = new_tracker(2, -1);
                ref_stmt.attach_to(&ref_sess).unwrap();
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&ref_stmt));
                let mut ectx = exec_ctx(&sctx);
                ectx.pool = Some(pool.clone());
                let aggs = make_aggs(&sctx);
                let mut e = build_custom(&sctx, make_input(), &aggs);
                assert!(!e.is_unparallel_exec);
                e.open(&ectx).await.unwrap();
                let (rows, err) = run_exec(&ectx, &mut e).await;
                assert!(err.is_none(), "reference run failed: {err:?}");
                assert!(!e.is_spill_triggered_for_test());
                let peak = ref_sess.max_consumed();
                e.close().await.unwrap();
                assert_eq!(ref_sess.bytes_consumed(), 0);
                (canonicalize(rows), peak)
            };
            assert_eq!(ref_rows.len(), 2000);

            // 2. Spilled run with non-cancelling root action (matching Go `agg_spill_test.go`
            //    `initCtx`) + soft-limit `ParallelAggSpillDiskAction`.
            {
                let hard_limit: i64 = 1 << 20; // 1 MiB hard limit -> 80% soft limit (~819 KiB)
                assert!(
                    unspilled_peak > hard_limit,
                    "topology={topology:?}: unspilled peak ({unspilled_peak}) must exceed hard_limit ({hard_limit}) so spill actually reduces memory"
                );
                let mut sctx = parallel_ctx(4, 4);
                let sess_tracker = new_tracker(1, hard_limit);
                let root_action = Arc::new(CountingRootAction {
                    base: BaseOOMAction::default(),
                    hits: AtomicUsize::new(0),
                });
                sess_tracker.set_action_on_exceed(Some(root_action));
                let stmt_tracker = new_tracker(2, -1);
                stmt_tracker.attach_to(&sess_tracker).unwrap();
                let stmt_disk = new_tracker(3, -1);
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
                let mut ectx = exec_ctx(&sctx);
                ectx.pool = Some(pool.clone());

                let aggs = make_aggs(&sctx);
                let mut e = build_custom(&sctx, make_input(), &aggs);
                assert!(!e.is_unparallel_exec);
                assert!(
                    e.session_mem_tracker.is_none(),
                    "must resolve session tracker from ctx.session_mem_tracker()"
                );
                e.open(&ectx).await.unwrap();
                let (rows, err) = run_exec(&ectx, &mut e).await;
                assert!(
                    err.is_none(),
                    "topology={topology:?}: parallel spill hit error (peak={} / hard={hard_limit}): {err:?}",
                    sess_tracker.max_consumed()
                );
                assert!(
                    e.is_spill_triggered_for_test(),
                    "topology={topology:?}: parallel spill must trigger"
                );
                assert!(
                    stmt_disk.max_consumed() > 0,
                    "topology={topology:?}: disk bytes must be recorded"
                );
                assert!(
                    sess_tracker.max_consumed() < unspilled_peak,
                    "topology={topology:?}: spilled peak {} must stay below unspilled peak {unspilled_peak}",
                    sess_tracker.max_consumed()
                );
                assert_eq!(
                    canonicalize(rows),
                    ref_rows,
                    "topology={topology:?}: spilled vs unspilled parity mismatch"
                );
                e.close().await.unwrap();
                assert_eq!(e.mem_tracker.bytes_consumed(), 0);
                assert_eq!(stmt_tracker.bytes_consumed(), 0);
                assert_eq!(sess_tracker.bytes_consumed(), 0);
                assert_eq!(stmt_disk.bytes_consumed(), 0);
            }
        });
    }
}

/// D01.10 SP7 end-to-end parallel spill parity for `#1248` (`VAR_POP`/`VAR_SAMP`/
/// `STDDEV_POP`/`STDDEV_SAMP`, `APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE` x5 types,
/// `FIRST_ROW`/`MIN`/`MAX` on `VectorFloat32`) and `#1249` (`JSON_ARRAYAGG(NULL)` /
/// `JSON_OBJECTAGG(k, NULL)`).
#[tokio::test]
async fn d0110_sp7_parallel_hash_agg_spill_issue_1248_1249_parity() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    each_kernel(d0110_sp7_parallel_hash_agg_spill_issue_1248_1249_parity_once).await;
}

async fn d0110_sp7_parallel_hash_agg_spill_issue_1248_1249_parity_once() {
    use tidb_base::mysql::{
        TypeDatetime, TypeDuration, TypeJSON, TypeLong, TypeNewDecimal, TypeTiDBVectorFloat32,
        TypeVarchar,
    };
    use tidb_expression::Constant;
    use tidb_expression::aggregation::new_agg_func_desc;
    use tidb_types::datum::new_int_datum;
    use tidb_types::mydecimal::MyDecimal;
    use tidb_types::time::{Duration, from_date, new_time};
    use tidb_types::vector::must_create_vector_float32;

    let mut ft_dec = new_field_type(TypeNewDecimal);
    ft_dec.set_flen(20);
    ft_dec.set_decimal(2);
    let tps = vec![
        new_field_type(TypeLonglong),          // 0: group key
        new_field_type(TypeDouble),            // 1: float64 (for var/stddev/percentile/json)
        new_field_type(TypeLonglong),          // 2: int64 (for approx_count_distinct/percentile)
        ft_dec.clone(),                        // 3: decimal (for percentile)
        new_field_type(TypeDatetime),          // 4: datetime (for percentile)
        new_field_type(TypeDuration),          // 5: duration (for percentile)
        new_field_type(TypeTiDBVectorFloat32), // 6: vector (for first_row/min/max)
        new_field_type(TypeVarchar),           // 7: string key for json_objectagg
    ];

    let make_input = || -> Vec<Chunk> {
        let mut chunks = Vec::new();
        for batch in 0..40 {
            let mut chk = new_chunk_with_capacity(&tps, 50);
            for j in 0..50 {
                let idx = batch * 50 + j;
                let g = (idx % 500) as i64;
                let r = (idx / 500) as i64;
                chk.append_int64(0, g);
                if r == 1 {
                    chk.append_null(1);
                } else {
                    chk.append_float64(1, (g + r * 3 + 1) as f64);
                }
                chk.append_int64(2, g * 10 + r);
                let mut d = MyDecimal::default();
                d.from_string(format!("{}.25", g + r).as_bytes()).unwrap();
                chk.append_my_decimal(3, &d);
                chk.append_time(
                    4,
                    new_time(
                        from_date(2026, 1, ((g % 28) + 1) as isize, (r % 24) as isize, 0, 0, 0),
                        TypeDatetime,
                        0,
                    ),
                );
                chk.append_duration(
                    5,
                    Duration {
                        duration: (g + r + 1) * 1_000_000_000,
                        fsp: 0,
                    },
                );
                let v = must_create_vector_float32(&[(g + r) as f32, (r + 1) as f32]);
                chk.append_vector_float32(6, &v);
                chk.append_string(7, format!("k{r}").as_bytes());
            }
            chunks.push(chk);
        }
        chunks
    };

    let make_aggs = |sctx: &MockSession| -> Vec<AggFuncDesc> {
        let ectx = sctx.get_expr_ctx();
        let pct =
            Expr::Constant(Constant::new(new_int_datum(50), new_field_type(TypeLong))).into_ref();
        let mut jarr = new_agg_func_desc(
            &*ectx,
            ast::AggFuncJsonArrayagg,
            vec![col(&tps[1], 1)],
            false,
        )
        .unwrap();
        jarr.base.ret_tp = Arc::new(new_field_type(TypeJSON));
        let mut jobj = new_agg_func_desc(
            &*ectx,
            ast::AggFuncJsonObjectAgg,
            vec![col(&tps[7], 7), col(&tps[1], 1)],
            false,
        )
        .unwrap();
        jobj.base.ret_tp = Arc::new(new_field_type(TypeJSON));

        vec![
            // Put BasePercentile (VARCHAR input) at col 0 to guarantee Chunk::num_rows() advances!
            new_agg_func_desc(
                &*ectx,
                ast::AggFuncApproxPercentile,
                vec![col(&tps[7], 7), Arc::clone(&pct)],
                false,
            )
            .unwrap(),
            desc(sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(sctx, ast::AggFuncVarPop, col(&tps[1], 1), false),
            desc(sctx, ast::AggFuncVarSamp, col(&tps[1], 1), false),
            desc(sctx, ast::AggFuncStddevPop, col(&tps[1], 1), false),
            desc(sctx, ast::AggFuncStddevSamp, col(&tps[1], 1), false),
            desc(
                sctx,
                ast::AggFuncApproxCountDistinct,
                col(&tps[2], 2),
                false,
            ),
            new_agg_func_desc(
                &*ectx,
                ast::AggFuncApproxPercentile,
                vec![col(&tps[2], 2), Arc::clone(&pct)],
                false,
            )
            .unwrap(),
            new_agg_func_desc(
                &*ectx,
                ast::AggFuncApproxPercentile,
                vec![col(&tps[1], 1), Arc::clone(&pct)],
                false,
            )
            .unwrap(),
            new_agg_func_desc(
                &*ectx,
                ast::AggFuncApproxPercentile,
                vec![col(&tps[3], 3), Arc::clone(&pct)],
                false,
            )
            .unwrap(),
            new_agg_func_desc(
                &*ectx,
                ast::AggFuncApproxPercentile,
                vec![col(&tps[4], 4), Arc::clone(&pct)],
                false,
            )
            .unwrap(),
            new_agg_func_desc(
                &*ectx,
                ast::AggFuncApproxPercentile,
                vec![col(&tps[5], 5), Arc::clone(&pct)],
                false,
            )
            .unwrap(),
            desc(sctx, ast::AggFuncMin, col(&tps[6], 6), false),
            desc(sctx, ast::AggFuncMax, col(&tps[6], 6), false),
            jarr,
            jobj,
        ]
    };

    let run_once = |quota: Option<i64>| {
        let tps = tps.clone();
        let input = make_input();
        async move {
            let mut sctx = parallel_ctx(3, 3);
            let stmt_disk = new_tracker(3, -1);
            let _sess_tracker = quota.map(|limit| {
                let sess_tracker = new_tracker(1, limit);
                let stmt_tracker = new_tracker(2, -1);
                stmt_tracker.attach_to(&sess_tracker).unwrap();
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
                sess_tracker
            });
            let ectx = exec_ctx(&sctx);
            let aggs = make_aggs(&sctx);
            let src = BatchSource {
                base: new_base_executor_v2(
                    sctx.get_session_vars(),
                    &sctx.sql_killer(),
                    Some(schema_of(&tps)),
                    1,
                    Vec::new(),
                ),
                batches: input,
                ptr: 0,
                err_at: None,
                opened: Arc::new(AtomicBool::new(false)),
                closed: Arc::new(AtomicBool::new(false)),
                dropped: None,
            };
            let mut e = build_hash_agg_over(&sctx, Box::new(src), &[col(&tps[0], 0)], &aggs);
            e.open(&ectx).await.unwrap();
            let (rows, err) = run_exec(&ectx, &mut e).await;
            assert!(err.is_none(), "quota={quota:?}: {err:?}");
            let spilled = e.is_spill_triggered_for_test();
            e.close().await.unwrap();
            assert_eq!(e.mem_tracker.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
            (rows, spilled, stmt_disk.max_consumed())
        }
    };

    // Normalize JSON_ARRAYAGG array order while verifying every numeric/vector/object column exactly.
    let normalize = |rows: Vec<String>| -> Vec<String> {
        let mut out: Vec<String> = rows
            .into_iter()
            .map(|line| {
                // Find the JSON_ARRAYAGG `[...]` (last `[` before `{`, skipping vector `[a,b]`).
                let obj_pos = line.rfind(",{").expect("json_objectagg at end");
                let arr_start = line[..obj_pos].rfind(",[").expect("json_arrayagg");
                let prefix = &line[..arr_start];
                let arr_str = &line[arr_start + 2..obj_pos - 1];
                let mut arr_elems: Vec<&str> = arr_str.split(',').map(str::trim).collect();
                arr_elems.sort_unstable();
                let obj_str = &line[obj_pos + 1..];
                format!("{prefix}|arr=[{}]|obj={obj_str}", arr_elems.join(","))
            })
            .collect();
        out.sort();
        out
    };

    let (ref_rows, ref_spilled, _) = run_once(None).await;
    assert!(!ref_spilled);
    let (spilled_rows, spilled, disk_peak) = run_once(Some(64 << 10)).await;
    assert!(spilled, "must trigger parallel spill");
    assert!(disk_peak > 0, "must write spill files to disk");
    assert_eq!(ref_rows.len(), 500);
    assert_eq!(normalize(spilled_rows), normalize(ref_rows));
}

/// D01.10 SP7 edge cases for parallel `HashAggExec` spill:
/// (a) `KILL QUERY` (1317) mid-spill/execution exits cleanly and zeroes trackers;
/// (b) Disk quota exceeded returns out-of-quota error and zeroes trackers;
/// (c) `Apply` reopen (`open -> spill -> close -> open -> spill -> close`) succeeds twice;
/// (d) Early `Drop` without `close()` retires `parallel_agg_spill_action` and releases disk;
/// (e) 0-agg-func `GROUP BY` spills and restores exact group count;
/// (f) Empty input with `default_val` emits default row without spilling.
#[tokio::test]
async fn d0110_sp7_parallel_hash_agg_spill_edge_cases() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    use tidb_memory::action::ActionOnExceed;

    let tps = child_types();
    let rows: Vec<(i64, f64)> = (0..3000).map(|i| (i, i as f64)).collect();
    let make_input = || -> Vec<Chunk> { rows.chunks(64).flat_map(|c| batches(&[c])).collect() };

    // (a) KILL QUERY (1317) during parallel spill/execution.
    {
        let mut sctx = parallel_ctx(3, 3);
        let sess_tracker = new_tracker(1, 32 << 10);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(3, -1);
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let (mut e, _, _) = build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        sctx.sql_killer().send_kill_signal(1);
        let (_, err) = run_exec(&ectx, &mut e).await;
        let err = err.expect("killed parallel HashAgg must return error");
        assert!(
            err.to_string().contains("1317") || err.to_string().contains("interrupted"),
            "unexpected kill error: {err}"
        );
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // (b) Disk quota exceeded during parallel spill.
    {
        let mut sctx = parallel_ctx(3, 3);
        let sess_tracker = new_tracker(1, 32 << 10);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(3, 1024); // 1 KiB disk quota -> guaranteed overflow
        stmt_disk.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let (mut e, _, _) = build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let (_, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_some(), "tight disk quota must fail parallel spill");
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // (c) Apply reopen: open -> spill -> close -> open -> spill -> close.
    {
        let mut sctx = parallel_ctx(3, 3);
        let sess_tracker = new_tracker(1, 32 << 10);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(3, -1);
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let (mut e, _, _) = build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);

        for pass in 0..2 {
            e.open(&ectx).await.unwrap();
            let (mut out, err) = run_exec(&ectx, &mut e).await;
            assert!(err.is_none(), "reopen pass {pass}: {err:?}");
            assert!(
                e.is_spill_triggered_for_test(),
                "reopen pass {pass}: must spill"
            );
            assert_eq!(out.len(), 3000, "reopen pass {pass}: exact group count");
            out.sort();
            assert_eq!(out[0], "0,0");
            e.close().await.unwrap();
            assert_eq!(e.mem_tracker.bytes_consumed(), 0, "pass {pass}");
            assert_eq!(stmt_tracker.bytes_consumed(), 0, "pass {pass}");
            assert_eq!(stmt_disk.bytes_consumed(), 0, "pass {pass}");
            assert!(
                stmt_disk
                    .closed_child_max_consumed(e.base.base.meta.id())
                    .unwrap_or(0)
                    > 0,
                "pass {pass}: EXPLAIN ANALYZE disk peak must be preserved after close()"
            );
        }
    }

    // (d) Early Drop mid-spill without Close marks parallel_agg_spill_action finished and releases mem + disk.
    {
        let mut sctx = parallel_ctx(3, 3);
        let sess_tracker = new_tracker(1, 32 << 10);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(3, -1);
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
        let (mut e, _, _) = build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &aggs);
        let gone = e.on_final_detach_for_test();
        e.open(&ectx).await.unwrap();
        let action = Arc::clone(
            e.parallel_agg_spill_action
                .as_ref()
                .expect("parallel_agg_spill_action registered"),
        );
        let mut req = exec::new_first_chunk(&e);
        e.next(&ectx, &mut req).await.unwrap();
        assert!(
            stmt_disk.max_consumed() > 0,
            "parallel spill must have written to disk"
        );
        drop(e);
        crate::final_detach::testutil::wait_last_owner_gone(gone).await;
        assert!(
            action.is_finished(),
            "Drop must mark parallel_agg_spill_action finished"
        );
        assert_eq!(
            stmt_disk.bytes_consumed(),
            0,
            "Drop must release all spilled disk bytes"
        );
        assert_eq!(
            stmt_tracker.bytes_consumed(),
            0,
            "Drop must zero and detach mem_tracker via FinalDetach"
        );
        assert_eq!(
            sess_tracker.bytes_consumed(),
            0,
            "Drop must return session mem_tracker to 0"
        );
    }

    // (e) 0-agg-func GROUP BY spills and restores exact group count.
    {
        let mut sctx = parallel_ctx(3, 3);
        let sess_tracker = new_tracker(1, 16 << 10);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(3, -1);
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let (mut e, _, _) = build_hash_agg(&sctx, make_input(), None, vec![col(&tps[0], 0)], &[]);
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "0-agg parallel spill failed: {err:?}");
        assert!(e.is_spill_triggered_for_test());
        assert_eq!(out.len(), 3000);
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // (f) Empty input with default_val emits 1 default row without spilling.
    {
        let mut sctx = parallel_ctx(3, 3);
        let sess_tracker = new_tracker(1, 32 << 10);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(3, -1);
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let (mut e, _, _) = build_hash_agg(&sctx, Vec::new(), None, Vec::new(), &aggs);
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "empty default_val failed: {err:?}");
        assert!(!e.is_spill_triggered_for_test());
        assert_eq!(out, vec!["0,NULL"]);
        e.close().await.unwrap();
        assert_eq!(e.mem_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}

/// End-to-end parallel HashAgg spill parity tests for the exact #1248 / #1249 queries
/// (R101 / R102, Lucky #1271 review follow-up):
/// 1. `VAR_POP(v)` alone in col 0 (in Go v8.5.8, `Chunk.NumRows()` comes from col 0 and silently
///    drops all spilled groups to 0 rows).
/// 2. `FIRST_ROW(k)` in col 0 alongside `FIRST_ROW(vec)` (the lowered form of vector `ANY_VALUE`)
///    in col 1 (in Go v8.5.8, col 1 stays empty and panics with index out of range [0] with length 0).
/// 3. `JSON_ARRAYAGG(NULL)` and `JSON_OBJECTAGG(k, NULL)` (in Go v8.5.8, panics with
///    `Agg spill encounters an unexpected interface type!`).
#[tokio::test]
async fn d0110_sp7_parallel_hash_agg_spill_issue_1248_1249_e2e_parity() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    use tidb_base::mysql::{TypeJSON, TypeTiDBVectorFloat32, TypeVarchar};
    use tidb_types::vector::must_create_vector_float32;

    let tps = vec![
        new_field_type(TypeLonglong),          // 0: group key k
        new_field_type(TypeDouble),            // 1: float64 v (with NULLs)
        new_field_type(TypeTiDBVectorFloat32), // 2: vector vec (with NULLs)
        new_field_type(TypeVarchar),           // 3: string key for JSON_OBJECTAGG
    ];

    let make_input = || -> Vec<Chunk> {
        let mut chunks = Vec::new();
        for batch in 0..40 {
            let mut chk = new_chunk_with_capacity(&tps, 50);
            for j in 0..50 {
                let idx = batch * 50 + j;
                let g = (idx % 500) as i64;
                let r = (idx / 500) as i64;
                chk.append_int64(0, g);
                if r == 1 {
                    chk.append_null(1);
                } else {
                    chk.append_float64(1, (g + r * 5 + 1) as f64);
                }
                if r == 2 {
                    chk.append_null(2);
                } else {
                    let v = must_create_vector_float32(&[(g + r) as f32, (r + 1) as f32]);
                    chk.append_vector_float32(2, &v);
                }
                chk.append_string(3, format!("k{r}").as_bytes());
            }
            chunks.push(chk);
        }
        chunks
    };

    let run_case = |aggs_fn: fn(&MockSession, &[FieldType]) -> Vec<AggFuncDesc>,
                    quota: Option<i64>| {
        let tps = tps.clone();
        let input = make_input();
        async move {
            let mut sctx = parallel_ctx(3, 3);
            let stmt_disk = new_tracker(3, -1);
            let _sess_tracker = quota.map(|limit| {
                let sess_tracker = new_tracker(1, limit);
                let stmt_tracker = new_tracker(2, -1);
                stmt_tracker.attach_to(&sess_tracker).unwrap();
                sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
                sess_tracker
            });
            let ectx = exec_ctx(&sctx);
            let aggs = aggs_fn(&sctx, &tps);
            let src = BatchSource {
                base: new_base_executor_v2(
                    sctx.get_session_vars(),
                    &sctx.sql_killer(),
                    Some(schema_of(&tps)),
                    1,
                    Vec::new(),
                ),
                batches: input,
                ptr: 0,
                err_at: None,
                opened: Arc::new(AtomicBool::new(false)),
                closed: Arc::new(AtomicBool::new(false)),
                dropped: None,
            };
            let mut e = build_hash_agg_over(&sctx, Box::new(src), &[col(&tps[0], 0)], &aggs);
            e.open(&ectx).await.unwrap();
            let (mut rows, err) = run_exec(&ectx, &mut e).await;
            assert!(err.is_none(), "quota={quota:?}: {err:?}");
            let spilled = e.is_spill_triggered_for_test();
            e.close().await.unwrap();
            assert_eq!(e.mem_tracker.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
            rows.sort();
            (rows, spilled, stmt_disk.max_consumed())
        }
    };

    // Case 1 (#1248): VAR_POP alone in col 0.
    fn var_pop_only(sctx: &MockSession, tps: &[FieldType]) -> Vec<AggFuncDesc> {
        vec![desc(sctx, ast::AggFuncVarPop, col(&tps[1], 1), false)]
    }
    let (ref1, ref1_sp, _) = run_case(var_pop_only, None).await;
    assert!(!ref1_sp);
    let (sp1, sp1_sp, sp1_disk) = run_case(var_pop_only, Some(32 << 10)).await;
    assert!(sp1_sp && sp1_disk > 0, "VAR_POP-only must spill to disk");
    assert_eq!(ref1.len(), 500);
    assert_eq!(sp1.len(), ref1.len());
    for (got, want) in sp1.iter().zip(ref1.iter()) {
        let g: f64 = got.parse().expect("spilled var_pop float");
        let w: f64 = want.parse().expect("in-memory var_pop float");
        assert!(
            (g - w).abs() < 1e-12,
            "VAR_POP mismatch beyond FP merge ULP: got={got}, want={want}"
        );
    }

    // Case 2 (#1248): FIRST_ROW(k) in col 0 next to vector ANY_VALUE (lowered to FIRST_ROW) in col 1.
    // Input has 1 unique non-null vector per group? Use 1 row per group? No, multiple rows per group
    // with identical vector per group so parallel first_row order is deterministic!
    {
        let mut vec_input = Vec::new();
        for batch in 0..40 {
            let mut chk = new_chunk_with_capacity(&tps, 50);
            for j in 0..50 {
                let idx = batch * 50 + j;
                let g = (idx % 500) as i64;
                let r = (idx / 500) as i64;
                chk.append_int64(0, g);
                chk.append_float64(1, g as f64);
                let v = must_create_vector_float32(&[g as f32, (g * 2) as f32]);
                chk.append_vector_float32(2, &v);
                chk.append_string(3, format!("k{r}").as_bytes());
            }
            vec_input.push(chk);
        }
        let run_vec = |quota: Option<i64>| {
            let tps = tps.clone();
            let input = vec_input.clone();
            async move {
                let mut sctx = parallel_ctx(3, 3);
                let stmt_disk = new_tracker(3, -1);
                let _sess_tracker = quota.map(|limit| {
                    let sess_tracker = new_tracker(1, limit);
                    let stmt_tracker = new_tracker(2, -1);
                    stmt_tracker.attach_to(&sess_tracker).unwrap();
                    sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
                    sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
                    sess_tracker
                });
                let ectx = exec_ctx(&sctx);
                let aggs = vec![
                    desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
                    desc(&sctx, ast::AggFuncFirstRow, col(&tps[2], 2), false),
                ];
                let src = BatchSource {
                    base: new_base_executor_v2(
                        sctx.get_session_vars(),
                        &sctx.sql_killer(),
                        Some(schema_of(&tps)),
                        1,
                        Vec::new(),
                    ),
                    batches: input,
                    ptr: 0,
                    err_at: None,
                    opened: Arc::new(AtomicBool::new(false)),
                    closed: Arc::new(AtomicBool::new(false)),
                    dropped: None,
                };
                let mut e = build_hash_agg_over(&sctx, Box::new(src), &[col(&tps[0], 0)], &aggs);
                e.open(&ectx).await.unwrap();
                let (mut rows, err) = run_exec(&ectx, &mut e).await;
                assert!(err.is_none(), "quota={quota:?}: {err:?}");
                let spilled = e.is_spill_triggered_for_test();
                e.close().await.unwrap();
                assert_eq!(e.mem_tracker.bytes_consumed(), 0);
                assert_eq!(stmt_disk.bytes_consumed(), 0);
                rows.sort();
                (rows, spilled, stmt_disk.max_consumed())
            }
        };
        let (ref2, ref2_sp, _) = run_vec(None).await;
        assert!(!ref2_sp);
        let (sp2, sp2_sp, sp2_disk) = run_vec(Some(32 << 10)).await;
        assert!(
            sp2_sp && sp2_disk > 0,
            "FIRST_ROW(k) + vector ANY_VALUE must spill to disk"
        );
        assert_eq!(ref2.len(), 500);
        assert_eq!(sp2, ref2);
    }

    // Case 3 (#1249): JSON_ARRAYAGG with NULLs + JSON_OBJECTAGG with NULL values.
    fn json_nulls(sctx: &MockSession, tps: &[FieldType]) -> Vec<AggFuncDesc> {
        let ectx = sctx.get_expr_ctx();
        let mut jarr = new_agg_func_desc(
            &*ectx,
            ast::AggFuncJsonArrayagg,
            vec![col(&tps[1], 1)],
            false,
        )
        .unwrap();
        jarr.base.ret_tp = Arc::new(new_field_type(TypeJSON));
        let mut jobj = new_agg_func_desc(
            &*ectx,
            ast::AggFuncJsonObjectAgg,
            vec![col(&tps[3], 3), col(&tps[1], 1)],
            false,
        )
        .unwrap();
        jobj.base.ret_tp = Arc::new(new_field_type(TypeJSON));
        vec![
            desc(sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            jarr,
            jobj,
        ]
    }
    let normalize_json = |rows: Vec<String>| -> Vec<String> {
        let mut out: Vec<String> = rows
            .into_iter()
            .map(|line| {
                let obj_pos = line.rfind(",{").expect("json_objectagg");
                let arr_start = line[..obj_pos].rfind(",[").expect("json_arrayagg");
                let prefix = &line[..arr_start];
                let arr_str = &line[arr_start + 2..obj_pos - 1];
                let mut elems: Vec<&str> = arr_str.split(',').map(str::trim).collect();
                elems.sort_unstable();
                format!(
                    "{prefix}|arr=[{}]|obj={}",
                    elems.join(","),
                    &line[obj_pos + 1..]
                )
            })
            .collect();
        out.sort();
        out
    };
    let (ref3, ref3_sp, _) = run_case(json_nulls, None).await;
    assert!(!ref3_sp);
    let (sp3, sp3_sp, sp3_disk) = run_case(json_nulls, Some(32 << 10)).await;
    assert!(
        sp3_sp && sp3_disk > 0,
        "JSON_ARRAYAGG/OBJECTAGG NULL must spill"
    );
    assert_eq!(ref3.len(), 500);
    assert_eq!(normalize_json(sp3), normalize_json(ref3));
}

/// Rule 17 regression test for `#1287`: dropping a parallel `HashAggExec` while a blocking
/// spill thread holds `PartialSpillHandle.state.lock()` must NOT block the current single
/// `Topology::NoSteal` worker, so a sibling query on the same worker stays within a tight
/// latency bound, and the offloaded `spawn_blocking` teardown still closes and cleans up
/// the spilled disk container once the spill thread releases the lock.
#[test]
fn d0110_sp7_drop_mid_spill_does_not_block_nosteal_worker() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire_blocking();
    use std::time::{Duration, Instant};
    use tidb_chunk::chunk_in_disk::new_data_in_disk_by_chunks;
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};

    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::NoSteal,
        worker_threads: 1,
        ..Default::default()
    })
    .expect("build 1-worker NoSteal Runtime");
    let pool = rt.pool().clone();

    rt.block_on(async move {
        let tps = child_types();
        let mut sctx = parallel_ctx(2, 2);
        let stmt_disk = new_tracker(42, -1);
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let mut ectx = exec_ctx(&sctx);
        ectx.pool = Some(pool.clone());

        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let input = batches(&[&[(1, 10.0), (2, 20.0)]]);
        let (mut e, _, _) =
            build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        assert!(!e.is_unparallel_exec);

        e.open(&ectx).await.unwrap();
        e.init_for_parallel_exec_for_test(&ectx).unwrap();
        assert!(
            !e.partial_spill_handles.is_empty(),
            "parallel HashAgg must register partial_spill_handles"
        );

        // Attach a real spilled DataInDiskByChunks so we also verify offloaded cleanup.
        let spilled_io = Arc::new(new_data_in_disk_by_chunks(
            &tps,
            "hash_agg_drop_nonblocking_test".to_owned(),
        ));
        spilled_io.get_disk_tracker().attach_to(&stmt_disk).unwrap();
        let sample_chk = batches(&[&[(1, 10.0), (2, 20.0)]]).pop().unwrap();
        spilled_io.add(&sample_chk).unwrap();
        assert!(
            stmt_disk.bytes_consumed() > 0,
            "spilled disk container must consume disk tracker bytes before drop"
        );

        let state_arc = Arc::clone(&e.partial_spill_handles[0].state);
        {
            let mut st = state_arc.lock();
            st.spilled_chunks_io.push(Arc::clone(&spilled_io));
        }

        // Simulate an active BlockingPool spill holding `state.lock()` for 300ms.
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let spill_hold = Duration::from_millis(300);
        let hold_state = Arc::clone(&state_arc);
        let spill_thread = tokio::task::spawn_blocking(move || {
            let _guard = hold_state.lock();
            let _ = locked_tx.send(());
            #[expect(
                clippy::disallowed_methods,
                reason = "test: runs on tokio spawn_blocking thread to simulate slow spill"
            )]
            std::thread::sleep(spill_hold);
        });
        locked_rx.await.unwrap();

        // Run both the executor drop and a sibling bypass task on the SAME 1-worker NoSteal pool.
        let (drop_started_tx, drop_started_rx) = tokio::sync::oneshot::channel();
        let drop_task = pool.spawn("drop_hash_agg", async move {
            let _ = drop_started_tx.send(());
            tokio::task::yield_now().await;
            let t0 = Instant::now();
            drop(e);
            t0.elapsed()
        });
        let bypass_task = pool.spawn("bypass_sibling_query", async move {
            let _ = drop_started_rx.await;
            let t0 = Instant::now();
            tokio::time::sleep(Duration::from_millis(15)).await;
            t0.elapsed()
        });

        let drop_elapsed = drop_task.await.unwrap();
        let bypass_elapsed = bypass_task.await.unwrap();

        assert!(
            drop_elapsed < Duration::from_millis(100),
            "HashAggExec::drop blocked the NoSteal worker for {drop_elapsed:?} while spill held state.lock()"
        );
        assert!(
            bypass_elapsed < Duration::from_millis(120),
            "sibling task on 1-worker NoSteal pool stalled for {bypass_elapsed:?} behind HashAggExec::drop"
        );

        // Once the active spill thread finishes, the offloaded spawn_blocking cleanup must close
        // the spilled file and return the disk tracker to 0.
        spill_thread.await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while stmt_disk.bytes_consumed() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            stmt_disk.bytes_consumed(),
            0,
            "offloaded Drop cleanup must zero and detach spilled disk tracker"
        );
        assert_eq!(
            spilled_io.get_disk_tracker().bytes_consumed(),
            0,
            "offloaded Drop cleanup must close spilled DataInDiskByChunks"
        );
    });
}

/// Rule 17 regression test for `#1422`: dropping a parallel `HashAggExec` while a
/// `BlockingPool` thread is inside `restore_one_partition` must keep `FinalDetach` alive
/// (and both `mem_tracker` and `disk_tracker` attached) until the blocking restore finishes
/// and drops its `FaithfulGroupTable` + `TrackedAlloc` handles, so late deallocations cannot
/// race `Tracker::zero_and_detach_keeping_max` and leave `stmt_tracker` / `sess_tracker`
/// negative.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_1422_drop_mid_restore_waits_for_blocking_restore_before_final_detach() {
    use crate::final_detach::testutil::{Gate, OpenOnDrop, is_attached, wait_last_owner_gone};
    use std::time::Duration;

    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let tps = child_types();
    let mut sctx = parallel_ctx(3, 3);
    let sess_tracker = new_tracker(1, 32 << 10);
    let stmt_tracker = new_tracker(2, -1);
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    let stmt_disk = new_tracker(3, -1);
    sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
    let ectx = exec_ctx(&sctx);

    let mut rows = Vec::with_capacity(3000);
    for g in 0..3000i64 {
        rows.push((g, g as f64));
    }
    let input = batches(&[&rows[0..1000], &rows[1000..2000], &rows[2000..3000]]);
    let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
    let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    let mut gone_rx = e.on_final_detach_for_test();
    e.open(&ectx).await.unwrap();
    e.init_for_parallel_exec_for_test(&ectx).unwrap();

    let mem_tracker = Arc::clone(&e.mem_tracker);
    let disk_tracker = Arc::clone(e.disk_tracker.as_ref().expect("disk_tracker"));
    let gate = Arc::new(Gate::default());
    let _open_guard = OpenOnDrop(Arc::clone(&gate));
    *e.spill_helper
        .as_ref()
        .expect("spill_helper")
        .restore_gate
        .lock() = Some(Arc::clone(&gate));

    let mut req = exec::new_first_chunk(&e);
    tokio::select! {
        res = e.next(&ectx, &mut req) => {
            panic!("expected restore_gate to pause before next() returned: {res:?}");
        }
        _ = gate.wait_entered() => {}
    }

    // Cancel and drop the executor while BlockingPool still holds restored_data + TrackedAlloc.
    drop(e);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        gone_rx.try_recv().is_err(),
        "FinalDetach ran while blocking restore_one_partition was still active"
    );
    assert!(
        is_attached(&stmt_tracker, &mem_tracker),
        "mem_tracker detached while blocking restore_one_partition was still active"
    );
    assert!(
        is_attached(&stmt_disk, &disk_tracker),
        "disk_tracker detached while blocking restore_one_partition was still active"
    );

    gate.open();
    wait_last_owner_gone(gone_rx).await;

    assert!(!is_attached(&stmt_tracker, &mem_tracker));
    assert!(!is_attached(&stmt_disk, &disk_tracker));
    assert_eq!(mem_tracker.bytes_consumed(), 0);
    assert_eq!(disk_tracker.bytes_consumed(), 0);
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert_eq!(sess_tracker.bytes_consumed(), 0);
    assert_eq!(stmt_disk.bytes_consumed(), 0);
}

/// Rule 17 regression test for `#1422`: dropping a parallel `HashAggExec` while a
/// `BlockingPool` thread is inside `PartialSpillHandle::spill_data_to_disk` must keep
/// `FinalDetach` alive until the blocking spill thread finishes and releases its state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_1422_drop_mid_spill_waits_for_blocking_spill_before_final_detach() {
    use crate::final_detach::testutil::{Gate, OpenOnDrop, is_attached, wait_last_owner_gone};
    use std::time::Duration;

    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let tps = child_types();
    let mut sctx = parallel_ctx(3, 3);
    let sess_tracker = new_tracker(1, 32 << 10);
    let stmt_tracker = new_tracker(2, -1);
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    let stmt_disk = new_tracker(3, -1);
    sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
    let ectx = exec_ctx(&sctx);

    let mut rows = Vec::with_capacity(3000);
    for g in 0..3000i64 {
        rows.push((g, g as f64));
    }
    let input = batches(&[&rows[0..1000], &rows[1000..2000], &rows[2000..3000]]);
    let aggs = [desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false)];
    let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
    let mut gone_rx = e.on_final_detach_for_test();
    e.open(&ectx).await.unwrap();
    e.init_for_parallel_exec_for_test(&ectx).unwrap();

    let mem_tracker = Arc::clone(&e.mem_tracker);
    let disk_tracker = Arc::clone(e.disk_tracker.as_ref().expect("disk_tracker"));
    let gate = Arc::new(Gate::default());
    let _open_guard = OpenOnDrop(Arc::clone(&gate));
    *e.spill_helper
        .as_ref()
        .expect("spill_helper")
        .spill_gate
        .lock() = Some(Arc::clone(&gate));

    let mut req = exec::new_first_chunk(&e);
    tokio::select! {
        res = e.next(&ectx, &mut req) => {
            panic!("expected spill_gate to pause before next() returned: {res:?}");
        }
        _ = gate.wait_entered() => {}
    }

    drop(e);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        gone_rx.try_recv().is_err(),
        "FinalDetach ran while blocking spill_data_to_disk was still active"
    );
    assert!(
        is_attached(&stmt_tracker, &mem_tracker),
        "mem_tracker detached while blocking spill_data_to_disk was still active"
    );
    assert!(
        is_attached(&stmt_disk, &disk_tracker),
        "disk_tracker detached while blocking spill_data_to_disk was still active"
    );

    gate.open();
    wait_last_owner_gone(gone_rx).await;

    assert!(!is_attached(&stmt_tracker, &mem_tracker));
    assert!(!is_attached(&stmt_disk, &disk_tracker));
    assert_eq!(mem_tracker.bytes_consumed(), 0);
    assert_eq!(disk_tracker.bytes_consumed(), 0);
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert_eq!(sess_tracker.bytes_consumed(), 0);
    assert_eq!(stmt_disk.bytes_consumed(), 0);
}

/// Boundary acceptance test for `#658` #1 (`HashAggExec` <= 1 chunk inline fast path +
/// 0-spill `close()` `spawn_blocking` skip + `EXPLAIN ANALYZE` `HashAggRuntimeStats` parity):
/// verifies 0-chunk empty (with & without `GROUP BY`), exact 1-chunk (including `AVG`
/// `Partial1 -> Final` emit and multi-`next()` output cursor resume), crossing chunk boundary
/// (`32 + 1` rows across 2 chunks and 3 chunks -> parallel promotion + 0-spill close), and
/// triggering parallel spill under a tight quota.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_agg_inline_fast_path_boundaries_1_chunk_cross_chunk_spill_and_stats() {
    use tidb_execdetails::execdetails::RuntimeStatsColl;

    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let tps = child_types();

    // 1. 0 chunks (empty input): with GROUP BY -> empty; without GROUP BY -> default_val [0].
    for with_group_by in [true, false] {
        let mut sctx = parallel_ctx(4, 4);
        let coll = RuntimeStatsColl::new(None);
        let sess_tracker = new_tracker(1, 1 << 30);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false)];
        let gb = if with_group_by {
            vec![col(&tps[0], 0)]
        } else {
            vec![]
        };
        let (mut e, _, closed) = build_hash_agg(&sctx, Vec::new(), None, gb, &aggs);
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "empty input err: {err:?}");
        assert!(e.used_inline_fast_path_for_test());
        assert_eq!(out.len(), if with_group_by { 0 } else { 1 });
        if !with_group_by {
            assert_eq!(out[0], "0");
        }
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        let stats_str = coll.get_root_stats(e.base().meta.id() as i64).string();
        assert!(
            stats_str.contains("partial_worker:{") && stats_str.contains("concurrency:4"),
            "EXPLAIN ANALYZE stats missing on empty inline fast path: {stats_str}"
        );
        assert!(
            stmt_tracker.max_consumed() > 0,
            "the probe chunk of an empty input must count in the statement's peak memory"
        );
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
    }

    // 2. Exact 1 chunk (32 rows == chunk size) with AVG/SUM/COUNT/MIN/MAX/FIRST_ROW:
    //    takes inline fast path, emits final AVG (not partial count/sum), registers EXPLAIN
    //    ANALYZE HashAggRuntimeStats, and leaves trackers at 0.
    {
        let mut sctx = parallel_ctx(4, 4);
        let coll = RuntimeStatsColl::new(None);
        let sess_tracker = new_tracker(1, 1 << 30);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncAvg, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncMin, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncMax, col(&tps[1], 1), false),
        ];
        // 32 rows across 8 groups (4 rows per group g: values g*10 + {1,2,3,4}, avg = g*10 + 2.5).
        let rows: Vec<(i64, f64)> = (0..32i64)
            .map(|i| {
                let g = i % 8;
                let offset = (i / 8) as f64 + 1.0;
                (g, (g * 10) as f64 + offset)
            })
            .collect();
        let input = batches(&[&rows]);
        let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let (mut out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "1-chunk inline err: {err:?}");
        assert!(
            e.used_inline_fast_path_for_test(),
            "exact 1 chunk under 1 GiB quota must take inline fast path"
        );
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(out.len(), 8);
        out.sort_by_key(|r| r.split(',').next().unwrap().parse::<i64>().unwrap());
        for (g, row_str) in out.iter().enumerate() {
            let g = g as i64;
            let base = (g * 10) as f64;
            let expected = format!(
                "{g},4,{},{},{},{}",
                base * 4.0 + 10.0,
                base + 2.5,
                base + 1.0,
                base + 4.0
            );
            assert_eq!(
                row_str, &expected,
                "1-chunk inline agg mismatch for group {g}"
            );
        }
        let stats_str = coll.get_root_stats(e.base().meta.id() as i64).string();
        assert!(
            stats_str.contains("partial_worker:{")
                && stats_str.contains("concurrency:4")
                && stats_str.contains("task_num:1")
                && stats_str.contains("final_worker:{"),
            "EXPLAIN ANALYZE stats must record partial & final workers on inline fast path: {stats_str}"
        );
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
    }

    // 3. Exact 1 chunk of 64 distinct groups drained with small req capacity (16 rows/call)
    //    to verify multi-call inline emit cursor resume.
    {
        let mut sctx = parallel_ctx(4, 4);
        sctx.vars.init_chunk_size = 16;
        sctx.vars.max_chunk_size = 16;
        let sess_tracker = new_tracker(1, 1 << 30);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let rows: Vec<(i64, f64)> = (0..64i64).map(|g| (g, (g * 2) as f64)).collect();
        let input = batches(&[&rows]);
        let (mut e, _, _) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let mut got = Vec::new();
        let mut next_calls = 0usize;
        let mut req = exec::new_first_chunk(&e);
        loop {
            e.next(&ectx, &mut req).await.unwrap();
            next_calls += 1;
            if req.num_rows() == 0 {
                break;
            }
            assert!(req.num_rows() <= 16);
            for i in 0..req.num_rows() {
                let r = req.get_row(i);
                got.push((r.get_int64(0), r.get_float64(1)));
            }
        }
        assert!(e.used_inline_fast_path_for_test());
        assert!(
            next_calls >= 5,
            "64 groups with max_chunk_size=16 must span >=4 non-empty + 1 EOF next() calls (got {next_calls})"
        );
        got.sort_by_key(|x| x.0);
        assert_eq!(got, rows.iter().map(|&(g, v)| (g, v)).collect::<Vec<_>>());
        e.close().await.unwrap();
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
    }

    // 4. Crossing chunk boundary (32 + 1 = 33 rows across 2 chunks, and 96 rows across 3 chunks):
    //    promotes to parallel pipeline with prefetched chunks intact, zero-spill close, exact AVG.
    for (chunks_spec, total_rows) in [
        (vec![(0..32i64), (32..33i64)], 33usize),
        (vec![(0..32i64), (32..64i64), (64..96i64)], 96usize),
    ] {
        let mut sctx = parallel_ctx(4, 4);
        let coll = RuntimeStatsColl::new(None);
        let sess_tracker = new_tracker(1, 1 << 30);
        let stmt_tracker = new_tracker(2, -1);
        let stmt_disk = new_tracker(3, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncCount, col(&tps[1], 1), false),
            desc(&sctx, ast::AggFuncAvg, col(&tps[1], 1), false),
        ];
        let mut input = Vec::new();
        for range in chunks_spec {
            let chunk_rows: Vec<(i64, f64)> = range.map(|i| (i, (i * 3) as f64)).collect();
            input.extend(batches(&[&chunk_rows]));
        }
        let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let (mut out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "cross-chunk err: {err:?}");
        assert!(
            !e.used_inline_fast_path_for_test(),
            "multi-chunk input ({total_rows} rows) must promote to parallel HashAgg"
        );
        assert!(!e.is_spill_triggered_for_test());
        assert_eq!(stmt_disk.max_consumed(), 0);
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(out.len(), total_rows);
        out.sort_by_key(|r| r.split(',').next().unwrap().parse::<i64>().unwrap());
        for (i, row_str) in out.iter().enumerate() {
            assert_eq!(row_str, &format!("{i},1,{}", (i * 3) as f64));
        }
        let stats_str = coll.get_root_stats(e.base().meta.id() as i64).string();
        assert!(stats_str.contains("partial_worker:{") && stats_str.contains("final_worker:{"));
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 5. Triggering spill under tight 32 KiB quota -> parallel spill writes to disk, restores
    //    exact groups, and zeroes both trackers on close.
    {
        let mut sctx = parallel_ctx(3, 3);
        let sess_tracker = new_tracker(1, 32 << 10);
        let stmt_tracker = new_tracker(2, -1);
        let stmt_disk = new_tracker(3, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let rows: Vec<(i64, f64)> = (0..2000i64).map(|i| (i, i as f64)).collect();
        let input: Vec<Chunk> = rows.chunks(64).flat_map(|c| batches(&[c])).collect();
        let (mut e, _, closed) = build_hash_agg(&sctx, input, None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "spill err: {err:?}");
        assert!(!e.used_inline_fast_path_for_test());
        assert!(e.is_spill_triggered_for_test());
        assert!(stmt_disk.max_consumed() > 0);
        assert_eq!(out.len(), 2000);
        e.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}

/// Regression test for #1586 review item 2 (Option 4 partitioned inline fast path):
/// verifies that group counts `1 / 3 / 100` and row counts `1023 / 1024 / 1025` (plus empty
/// input with and without GROUP BY) produce identical `loops`, `partial_worker` (`concurrency`,
/// `task_num`), and `final_worker` (`concurrency`, `task_num`) to parallel `HashAggExec` even
/// when callers start with `init_chunk_size = 32` (`max_chunk_size = 1024`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_agg_inline_partitioned_parity_loops_and_runtime_stats() {
    let tps = child_types();

    // Helper: run parallel-configured HashAggExec with partial=4, final=5, init=32, max=1024.
    let run_case = |input: Vec<Chunk>, with_group_by: bool, force_parallel: bool| {
        let tps = tps.clone();
        async move {
            let mut sctx = parallel_ctx(4, 5);
            sctx.vars.init_chunk_size = 32;
            sctx.vars.max_chunk_size = 1024;
            let coll = tidb_execdetails::execdetails::RuntimeStatsColl::new(None);
            let sess_tracker = new_tracker(1, 1 << 30);
            let stmt_tracker = new_tracker(2, -1);
            let stmt_disk = new_tracker(3, -1);
            stmt_tracker.attach_to(&sess_tracker).unwrap();
            sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
            sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
            sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
            let ectx = exec_ctx(&sctx);
            let aggs = if with_group_by {
                vec![
                    desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
                    desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
                ]
            } else {
                vec![
                    desc(&sctx, ast::AggFuncCount, col(&tps[0], 0), false),
                    desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
                ]
            };
            let gby = if with_group_by {
                vec![col(&tps[0], 0)]
            } else {
                vec![]
            };
            let (mut e, _, _) = build_hash_agg(&sctx, input, None, gby, &aggs);
            e.open(&ectx).await.unwrap();
            if force_parallel {
                e.init_for_parallel_exec_for_test(&ectx).unwrap();
            }
            let mut rows = Vec::new();
            let mut loops = 0usize;
            let mut req = exec::new_first_chunk(&e);
            loop {
                exec::next(&ectx, &mut e, &mut req).await.unwrap();
                loops += 1;
                if req.num_rows() == 0 {
                    break;
                }
                for i in 0..req.num_rows() {
                    let r = req.get_row(i);
                    let c0 = if r.is_null(0) {
                        None
                    } else {
                        Some(r.get_int64(0))
                    };
                    let c1 = if r.is_null(1) {
                        None
                    } else {
                        Some(r.get_float64(1))
                    };
                    rows.push((c0, c1));
                }
            }
            let used_inline = e.used_inline_fast_path_for_test();
            let id = e.base().meta.id() as i64;
            e.close().await.unwrap();
            assert_eq!(stmt_tracker.bytes_consumed(), 0);
            assert_eq!(sess_tracker.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
            rows.sort_by_key(|a| a.0);
            let stats_str = coll.get_root_stats(id).string();
            (used_inline, loops, rows, stats_str)
        }
    };

    // 1. Empty input (with GROUP BY -> loops=1, without GROUP BY + default_val -> loops=2).
    {
        let (inl_u, inl_loops, inl_rows, inl_stats) = run_case(vec![], true, false).await;
        let (par_u, par_loops, par_rows, par_stats) = run_case(vec![], true, true).await;
        assert!(inl_u && !par_u);
        assert_eq!(inl_rows, par_rows);
        assert_eq!(inl_loops, par_loops);
        assert_eq!(inl_loops, 1);
        assert!(
            inl_stats.contains("partial_worker:{")
                && inl_stats.contains("concurrency:4, task_num:0")
        );
        assert!(
            inl_stats.contains("final_worker:{") && inl_stats.contains("concurrency:5, task_num:5")
        );
        assert!(par_stats.contains("concurrency:4, task_num:0"));
        assert!(par_stats.contains("concurrency:5, task_num:5"));
    }
    {
        let (inl_u, inl_loops, inl_rows, inl_stats) = run_case(vec![], false, false).await;
        let (par_u, par_loops, par_rows, _) = run_case(vec![], false, true).await;
        assert!(inl_u && !par_u);
        assert_eq!(inl_rows, par_rows);
        assert_eq!(inl_loops, par_loops);
        assert_eq!(inl_loops, 2);
        assert!(inl_stats.contains("concurrency:4, task_num:0"));
        assert!(inl_stats.contains("concurrency:5, task_num:5"));
    }

    // 2. Group counts 1, 3, 100 in 1 chunk; row counts 1023, 1024 (1 chunk inline) and 1025
    //    (2 chunks promoted to parallel). Pin test hash seed so partition occupancy for 3 groups
    //    is deterministic across inline and parallel runs.
    let _seed_guard = {
        super::core::kernel::set_test_seed(Some(0x1234_5678_9abc_def0));
        struct ResetSeed;
        impl Drop for ResetSeed {
            fn drop(&mut self) {
                super::core::kernel::set_test_seed(None);
            }
        }
        ResetSeed
    };

    for (label, chunks_spec, expect_inline, expect_loops) in [
        ("1-group", &[(0i64, 1i64)][..], true, Some(2usize)),
        ("3-groups", &[(0i64, 3i64)][..], true, None),
        ("100-groups", &[(0i64, 100i64)][..], true, Some(6usize)),
        ("1023-rows", &[(0i64, 1023i64)][..], true, Some(6usize)),
        ("1024-rows", &[(0i64, 1024i64)][..], true, Some(6usize)),
        (
            "1025-rows",
            &[(0i64, 1024i64), (1024i64, 1025i64)][..],
            false,
            Some(6usize),
        ),
    ] {
        let make_input = || {
            let mut input = Vec::new();
            for &(start, end) in chunks_spec {
                let rows: Vec<(i64, f64)> = (start..end).map(|i| (i, i as f64)).collect();
                input.extend(batches(&[&rows]));
            }
            input
        };
        let (inl_u, inl_loops, inl_rows, inl_stats) = run_case(make_input(), true, false).await;
        let (par_u, par_loops, par_rows, par_stats) = run_case(make_input(), true, true).await;
        assert_eq!(inl_u, expect_inline, "{label}: inline fast path mismatch");
        assert!(!par_u, "{label}: forced parallel baseline must be parallel");
        assert_eq!(inl_rows, par_rows, "{label}: row mismatch");
        assert_eq!(
            inl_loops, par_loops,
            "{label}: loops mismatch (inline={inl_loops} vs parallel={par_loops}; inl_stats={inl_stats}, par_stats={par_stats})"
        );
        if let Some(exp) = expect_loops {
            assert_eq!(
                inl_loops, exp,
                "{label}: expected loops={exp}, got {inl_loops}"
            );
        }
        if expect_inline {
            assert!(
                inl_stats.contains("concurrency:4, task_num:1"),
                "{label}: expected partial task_num:1, got {inl_stats}"
            );
            assert!(
                inl_stats.contains("concurrency:5, task_num:5"),
                "{label}: expected final task_num:5, got {inl_stats}"
            );
            assert!(
                par_stats.contains("concurrency:4, task_num:1"),
                "{label}: parallel baseline partial stats: {par_stats}"
            );
            assert!(
                par_stats.contains("concurrency:5, task_num:5"),
                "{label}: parallel baseline final stats: {par_stats}"
            );
        } else {
            assert!(
                inl_stats.contains("concurrency:4, task_num:2"),
                "{label}: expected promoted partial task_num:2, got {inl_stats}"
            );
        }
    }
}

/// Regression test for #1586 review Nit: panics inside `AggFunc::update_partial_result` or
/// `AggFunc::append_final_result2_chunk` on the inline fast path are caught via `catch_unwind`
/// and returned as `Error` (matching parallel workers' `recovery_hash_agg`), leaving memory
/// trackers zeroed on `close()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hash_agg_inline_panic_recovered_as_error() {
    use crate::aggfuncs::{AggFunc, PartialResult};

    struct PanicAggFunc {
        panic_on_update: bool,
        panic_on_emit: bool,
    }

    impl AggFunc for PanicAggFunc {
        fn alloc_partial_result(&self) -> PartialResult {
            Box::new(0i64)
        }
        fn reset_partial_result(&self, _pr: &mut PartialResult) {}
        fn update_partial_result(
            &self,
            _sctx: &dyn tidb_expression::context::EvalContext,
            _eval_state: &tidb_expression::expression::EvalState,
            _rows_in_group: &[tidb_chunk::Row<'_>],
            _pr: &mut PartialResult,
        ) -> Result<(), Error> {
            if self.panic_on_update {
                panic!("injected inline update panic");
            }
            Ok(())
        }
        fn merge_partial_result(
            &self,
            _sctx: &dyn tidb_expression::context::EvalContext,
            _src: &mut PartialResult,
            _dst: &mut PartialResult,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn append_final_result2_chunk(
            &self,
            _sctx: &dyn tidb_expression::context::EvalContext,
            _pr: &mut PartialResult,
            chk: &mut Chunk,
        ) -> Result<(), Error> {
            if self.panic_on_emit {
                panic!("injected inline emit panic");
            }
            chk.append_int64(0, 1);
            Ok(())
        }
    }

    let tps = child_types();
    for (panic_on_update, panic_on_emit, expected_msg) in [
        (true, false, "injected inline update panic"),
        (false, true, "injected inline emit panic"),
    ] {
        let mut sctx = parallel_ctx(2, 2);
        let sess_tracker = new_tracker(1, 1 << 30);
        let stmt_tracker = new_tracker(2, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        let ectx = exec_ctx(&sctx);
        let aggs = [desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false)];
        let (mut e, _, _) = build_hash_agg(
            &sctx,
            batches(&[&[(1, 1.0), (2, 2.0)]]),
            None,
            vec![col(&tps[0], 0)],
            &aggs,
        );
        e.partial_agg_funcs = vec![Some(Arc::new(PanicAggFunc {
            panic_on_update,
            panic_on_emit: false,
        }))];
        e.final_agg_funcs = vec![Some(Arc::new(PanicAggFunc {
            panic_on_update: false,
            panic_on_emit,
        }))];
        e.open(&ectx).await.unwrap();
        let mut req = exec::new_first_chunk(&e);
        let err = exec::next(&ectx, &mut e, &mut req)
            .await
            .expect_err("injected panic must be recovered as Error");
        assert!(
            err.to_string().contains(expected_msg),
            "expected {expected_msg:?} in error, got: {err}"
        );
        e.close().await.unwrap();
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
    }
}

/// Regression test for #1586 review item 1 (`HashAggSpillSlot` open-time registration without
/// 4 MiB / `near_spill` heuristics): verifies that `open_self()` registers the soft-limit spill
/// slot even under a large quota, and that hitting the soft limit mid-chunk on a 1-chunk input
/// promotes cleanly to the parallel spill path with `chk1` intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_agg_open_registers_soft_limit_slot_and_promotes_mid_chunk_spill() {
    use tidb_memory::action::ActionOnExceed;

    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let tps = child_types();

    // 1. Large quota (1 GiB): soft-limit action is registered immediately at `open()`.
    {
        let mut sctx = parallel_ctx(2, 2);
        let sess_tracker = new_tracker(1, 1 << 30);
        let stmt_tracker = new_tracker(2, -1);
        let stmt_disk = new_tracker(3, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let (mut e, _, _) = build_hash_agg(
            &sctx,
            batches(&[&[(1, 1.0)]]),
            None,
            vec![col(&tps[0], 0)],
            &aggs,
        );
        e.open(&ectx).await.unwrap();
        assert!(
            e.parallel_agg_spill_action.is_some(),
            "HashAggSpillSlot must be registered at Open even under 1 GiB quota"
        );
        // Close without Next must retire the slot cleanly.
        let slot = Arc::clone(e.parallel_agg_spill_action.as_ref().unwrap());
        e.close().await.unwrap();
        assert!(
            slot.is_finished(),
            "Close without Next must finish HashAggSpillSlot"
        );
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
    }

    // 2. Tight quota on a 1-chunk input (512 distinct groups in 1 chunk, 16 KiB quota):
    //    inline partial aggregation hits the soft-limit slot mid-chunk, drops inline tables,
    //    promotes to parallel spill with `chk1` intact, and returns all 512 groups.
    {
        let mut sctx = parallel_ctx(2, 2);
        sctx.vars.init_chunk_size = 512;
        sctx.vars.max_chunk_size = 512;
        let sess_tracker = new_tracker(1, 16 << 10);
        let stmt_tracker = new_tracker(2, -1);
        let stmt_disk = new_tracker(3, -1);
        stmt_tracker.attach_to(&sess_tracker).unwrap();
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ectx = exec_ctx(&sctx);
        let aggs = [
            desc(&sctx, ast::AggFuncFirstRow, col(&tps[0], 0), false),
            desc(&sctx, ast::AggFuncSum, col(&tps[1], 1), false),
        ];
        let rows: Vec<(i64, f64)> = (0..512i64).map(|i| (i, i as f64)).collect();
        let (mut e, _, _) =
            build_hash_agg(&sctx, batches(&[&rows]), None, vec![col(&tps[0], 0)], &aggs);
        e.open(&ectx).await.unwrap();
        let (out, err) = run_exec(&ectx, &mut e).await;
        assert!(err.is_none(), "mid-chunk soft-limit promotion err: {err:?}");
        assert!(
            !e.used_inline_fast_path_for_test(),
            "1-chunk input exceeding soft limit must promote to parallel spill"
        );
        assert!(
            e.is_spill_triggered_for_test(),
            "promoted parallel HashAgg must trigger spill"
        );
        assert_eq!(out.len(), 512);
        e.close().await.unwrap();
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}
