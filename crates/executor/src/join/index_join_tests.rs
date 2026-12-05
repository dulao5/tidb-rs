//! Tests of the index join executors (spec `specs/D12.7-index-join-exec/spec.md` §6): the
//! index hash join's core (`index_lookup_hash_join_core.rs`) driven directly in both orders,
//! resumed at full result chunks; and both shells (`IndexLookUpJoin`,
//! `IndexNestedLoopHashJoin`) as executors over a mock outer child and a mock inner
//! builder (the inner side's lookup by key): every joiner type, NULL and duplicate keys,
//! an outer filter, several tasks and workers, the incremental fetch, small result chunks,
//! an error or a panic on either side, `Close` in the middle and a re-open, a drop in the
//! middle, and KILL.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeTiny};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_chunk::list::new_list;
use tidb_expression::expression::EvalState;
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Constant, Expr, ExprRef, Schema};
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_planner::core::index_join_path::ColWithCmpFuncManager;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_sessionctx::ranger::Range;
use tidb_types::collate::get_collator;
use tidb_types::datum::{Datum, new_int_datum};
use tidb_types::field_type::new_field_type;

use super::index_lookup_hash_join::{IndexNestedLoopHashJoin, new_index_nested_loop_hash_join};
use super::index_lookup_hash_join_core::{
    JoinStep, JoinTaskRefs, new_index_hash_join_inner_core, new_index_hash_join_task,
};
use super::index_lookup_join::{
    IndexJoinExecutorBuilder, IndexLookUpJoin, IndexLookUpJoinParts, new_index_look_up_join,
};
use super::index_lookup_join_core::{
    IndexJoinLookUpContent, InnerCtx, LookUpJoinTask, OuterCtx, OuterFilterCtx,
};
use super::joiner::{Joiner, JoinerCtx, new_joiner};
use crate::adapter::tests::MockSession;
use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};

type Rows = Vec<(Option<i64>, i64)>;

#[derive(Clone, Default)]
struct Flags {
    opened: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

/// A child returning one of its chunks per `Next`, then empty chunks; it fails at batch
/// `err_at`.
struct Source {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    err_at: Option<usize>,
    flags: Flags,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.flags.dropped.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Executor for Source {
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.ptr = 0;
        self.flags.opened.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.err_at == Some(self.ptr) {
            return Err(Error::plain("mock outer error"));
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
        self.flags.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// The inner side: the rows of the inner table whose key is one of the lookup keys, in table
/// order, `chunk_rows` per chunk (an index lookup by `k`). It fails or panics at the
/// `fault_at`-th build, and records the inner executors it built.
struct MockInner {
    base: parking_lot::Mutex<BaseExecutorV2>,
    rows: Rows,
    chunk_rows: usize,
    calls: AtomicUsize,
    err_at: Option<usize>,
    panic_at: Option<usize>,
    built: parking_lot::Mutex<Vec<Flags>>,
}

impl IndexJoinExecutorBuilder for MockInner {
    fn build_executor_for_index_join<'a>(
        &'a self,
        _ctx: &'a ExecCtx,
        lookup_contents: &'a [IndexJoinLookUpContent<'a>],
        _index_ranges: &'a mut [Range],
        _key_off2_idx_off: &'a [isize],
        _cwc: Option<&'a mut ColWithCmpFuncManager>,
        _st: &'a EvalState,
        _can_reorder_handles: bool,
        _mem_tracker: Option<&'a Arc<Tracker>>,
        _interrupt_signal: &'a Arc<AtomicBool>,
    ) -> BoxFuture<'a, Result<Box<dyn Executor>, Error>> {
        Box::pin(async move {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if self.err_at == Some(n) {
                return Err(Error::plain("mock inner error"));
            }
            if self.panic_at == Some(n) {
                panic!("mock inner panic");
            }
            let keys: HashSet<i64> = lookup_contents
                .iter()
                .map(|c| {
                    assert!(!c.keys[0].is_null(), "a NULL key is never looked up");
                    c.keys[0].get_int64()
                })
                .collect();
            let matched: Rows = self
                .rows
                .iter()
                .filter(|(k, _)| k.is_some_and(|k| keys.contains(&k)))
                .copied()
                .collect();
            let batches = matched
                .chunks(self.chunk_rows)
                .flat_map(|c| chunks(&[c]))
                .collect();
            let flags = Flags::default();
            self.built.lock().push(flags.clone());
            Ok(Box::new(Source {
                base: self.base.lock().clone_without_children(),
                batches,
                ptr: 0,
                err_at: None,
                flags,
            }) as Box<dyn Executor>)
        })
    }
}

fn session_with(init: i64, max: i64) -> MockSession {
    let mut ctx = MockSession::new(1);
    let vars = &mut ctx.vars;
    vars.init_chunk_size = init;
    vars.max_chunk_size = max;
    vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, -1));
    ctx
}

fn session() -> MockSession {
    session_with(32, 1024)
}

fn exec_ctx(sctx: &MockSession) -> ExecCtx {
    ExecCtx::new(sctx.vars.stmt_ctx_arc())
}

/// The columns of both sides: `(k BIGINT, v BIGINT)`.
fn side_types() -> Vec<FieldType> {
    vec![new_field_type(TypeLonglong), new_field_type(TypeLonglong)]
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

/// `col(index) > v`.
fn gt(sctx: &MockSession, index: isize, v: i64) -> ExprRef {
    new_function(
        &*sctx.get_expr_ctx(),
        ast::GT,
        new_field_type(TypeLonglong),
        vec![
            Expr::Column(Column {
                index,
                ret_type: Arc::new(new_field_type(TypeLonglong)),
                ..Column::default()
            })
            .into_ref(),
            Expr::Constant(Constant::new(new_int_datum(v), new_field_type(TypeTiny))).into_ref(),
        ],
    )
    .unwrap()
}

/// One chunk per slice of `(k, v)` rows; `None` is a NULL key.
fn chunks(batches: &[&[(Option<i64>, i64)]]) -> Vec<Chunk> {
    batches
        .iter()
        .map(|b| {
            let mut chk = new_chunk_with_capacity(&side_types(), b.len().max(1));
            for &(k, v) in *b {
                match k {
                    Some(k) => chk.append_int64(0, k),
                    None => chk.append_null(0),
                }
                chk.append_int64(1, v);
            }
            chk
        })
        .collect()
}

fn row_strings(chk: &Chunk, types: &[FieldType], out: &mut Vec<String>) {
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

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

fn key_str(k: Option<i64>) -> String {
    k.map_or("NULL".to_string(), |k| k.to_string())
}

/// The outer rows (the left child): duplicate keys, NULL keys, keys without inner rows.
fn outer_rows() -> Rows {
    vec![
        (Some(1), 10),
        (Some(2), 20),
        (None, 30),
        (Some(1), 40),
        (Some(4), 50),
        (Some(3), 60),
        (None, 70),
        (Some(2), 80),
        (Some(5), 90),
    ]
}

/// The inner rows (the right child): duplicate keys and a NULL key.
fn inner_rows() -> Rows {
    vec![
        (Some(1), 100),
        (Some(2), 200),
        (Some(1), 101),
        (None, 400),
        (Some(3), 300),
        (Some(2), 201),
        (Some(1), 102),
    ]
}

/// An index join of the outer (left) child with the inner (right) side on `l.k = r.k`.
#[derive(Clone)]
struct Case {
    join_type: JoinType,
    outer: Rows,
    inner: Rows,
    /// Rows per outer chunk.
    outer_chunk_rows: usize,
    /// Rows per inner chunk.
    inner_chunk_rows: usize,
    /// The outer filter `l.v > outer_filter_gt`.
    outer_filter_gt: Option<i64>,
    concurrency: usize,
    max_batch_size: usize,
    keep_outer_order: bool,
    outer_err_at: Option<usize>,
    inner_err_at: Option<usize>,
    inner_panic_at: Option<usize>,
}

impl Case {
    fn new(join_type: JoinType) -> Case {
        Case {
            join_type,
            outer: outer_rows(),
            inner: inner_rows(),
            outer_chunk_rows: 4,
            inner_chunk_rows: 2,
            outer_filter_gt: None,
            concurrency: 1,
            max_batch_size: 25000,
            keep_outer_order: false,
            outer_err_at: None,
            inner_err_at: None,
            inner_panic_at: None,
        }
    }

    fn out_types(&self) -> Vec<FieldType> {
        match self.join_type {
            JoinType::SemiJoin | JoinType::AntiSemiJoin => side_types(),
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
                [side_types(), vec![new_field_type(TypeLonglong)]].concat()
            }
            _ => [side_types(), side_types()].concat(),
        }
    }

    /// The result by nested loops, in outer order.
    fn expected(&self) -> Vec<String> {
        let mut out = Vec::new();
        for &(ok, ov) in &self.outer {
            let passes = self.outer_filter_gt.is_none_or(|x| ov > x);
            let matches: Vec<(Option<i64>, i64)> = self
                .inner
                .iter()
                .filter(|(ik, _)| passes && ok.is_some() && *ik == ok)
                .copied()
                .collect();
            let o = format!("{},{}", key_str(ok), ov);
            match self.join_type {
                JoinType::InnerJoin => {
                    for (ik, iv) in &matches {
                        out.push(format!("{o},{},{iv}", key_str(*ik)));
                    }
                }
                JoinType::LeftOuterJoin => {
                    if matches.is_empty() {
                        out.push(format!("{o},NULL,NULL"));
                    }
                    for (ik, iv) in &matches {
                        out.push(format!("{o},{},{iv}", key_str(*ik)));
                    }
                }
                JoinType::SemiJoin => {
                    if !matches.is_empty() {
                        out.push(o);
                    }
                }
                JoinType::AntiSemiJoin => {
                    if matches.is_empty() {
                        out.push(o);
                    }
                }
                JoinType::LeftOuterSemiJoin => {
                    out.push(format!("{o},{}", i32::from(!matches.is_empty())));
                }
                JoinType::AntiLeftOuterSemiJoin => {
                    out.push(format!("{o},{}", i32::from(matches.is_empty())));
                }
                _ => unreachable!(),
            }
        }
        out
    }

    fn joiner(&self, sctx: &MockSession) -> Box<dyn Joiner> {
        new_joiner(
            &joiner_ctx(sctx),
            self.join_type,
            false,
            &[Datum::default(), Datum::default()],
            Vec::new(),
            &side_types(),
            &side_types(),
            None,
            false,
        )
        .unwrap()
    }

    fn outer_ctx(&self, sctx: &MockSession) -> OuterCtx {
        OuterCtx {
            row_types: side_types(),
            key_cols: vec![0],
            hash_types: vec![new_field_type(TypeLonglong)],
            hash_cols: vec![0],
            filter: self
                .outer_filter_gt
                .map(|x| gt(sctx, 1, x))
                .into_iter()
                .collect(),
        }
    }
}

fn inner_ctx() -> InnerCtx {
    InnerCtx {
        row_types: side_types(),
        key_cols: Arc::from(vec![0usize]),
        key_col_ids: Arc::from(vec![3i64]),
        key_collators: vec![get_collator("binary")],
        hash_types: vec![new_field_type(TypeLonglong)],
        hash_cols: vec![0],
        hash_collators: vec![get_collator("binary")],
        col_lens: vec![UnspecifiedLength],
        has_prefix_col: false,
    }
}

fn joiner_ctx(sctx: &MockSession) -> JoinerCtx {
    JoinerCtx {
        eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: true,
        init_chunk_size: sctx.vars.init_chunk_size as usize,
        max_chunk_size: sctx.vars.max_chunk_size as usize,
    }
}

struct Built<E> {
    e: E,
    outer: Flags,
    inner: Arc<MockInner>,
}

fn source(sctx: &MockSession, batches: Vec<Chunk>, err_at: Option<usize>, id: isize) -> Source {
    Source {
        base: new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema_of(&side_types())),
            id,
            Vec::new(),
        ),
        batches,
        ptr: 0,
        err_at,
        flags: Flags::default(),
    }
}

fn build_lookup_join(sctx: &MockSession, case: &Case) -> Built<IndexLookUpJoin> {
    let outer_batches = case
        .outer
        .chunks(case.outer_chunk_rows)
        .flat_map(|c| chunks(&[c]))
        .collect();
    let outer = source(sctx, outer_batches, case.outer_err_at, 1);
    let outer_flags = outer.flags.clone();
    let inner = Arc::new(MockInner {
        base: parking_lot::Mutex::new(
            source(sctx, Vec::new(), None, 2)
                .base
                .clone_without_children(),
        ),
        rows: case.inner.clone(),
        chunk_rows: case.inner_chunk_rows,
        calls: AtomicUsize::new(0),
        err_at: case.inner_err_at,
        panic_at: case.inner_panic_at,
        built: parking_lot::Mutex::new(Vec::new()),
    });
    let base = new_base_executor(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(schema_of(&case.out_types())),
        3,
        vec![Box::new(outer)],
    );
    let e = new_index_look_up_join(IndexLookUpJoinParts {
        base,
        outer_ctx: case.outer_ctx(sctx),
        inner_ctx: inner_ctx(),
        reader_builder: Arc::clone(&inner) as Arc<dyn IndexJoinExecutorBuilder>,
        joiner: case.joiner(sctx),
        is_outer_join: case.join_type.is_outer_join(),
        index_ranges: Vec::new(),
        key_off2_idx_off: vec![0],
        last_col_helper: None,
        concurrency: case.concurrency,
        max_batch_size: case.max_batch_size,
        init_chunk_size: sctx.vars.init_chunk_size as usize,
        max_chunk_size: sctx.vars.max_chunk_size as usize,
        outer_filter_ctx: OuterFilterCtx {
            eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
            enable_vectorized_expression: true,
        },
    });
    Built {
        e,
        outer: outer_flags,
        inner,
    }
}

fn build_hash_join(sctx: &MockSession, case: &Case) -> Built<IndexNestedLoopHashJoin> {
    let b = build_lookup_join(sctx, case);
    let joiners = (0..case.concurrency)
        .map(|_| b.e.core.joiner.clone_joiner())
        .collect();
    Built {
        e: new_index_nested_loop_hash_join(b.e, joiners, case.keep_outer_order),
        outer: b.outer,
        inner: b.inner,
    }
}

/// Runs `e` to the end: the rows of every result chunk, and the first error.
async fn run(ctx: &ExecCtx, e: &mut dyn Executor) -> (Vec<String>, Option<Error>) {
    let mut out = Vec::new();
    let mut chk = exec::new_first_chunk(e);
    let types: Vec<FieldType> = exec::ret_types(e).iter().map(|t| (**t).clone()).collect();
    loop {
        if let Err(err) = exec::next(ctx, e, &mut chk).await {
            return (out, Some(err));
        }
        if chk.num_rows() == 0 {
            return (out, None);
        }
        row_strings(&chk, &types, &mut out);
    }
}

/// The outer part (`k,v` of the outer row) of each result row.
fn outer_parts(rows: &[String]) -> Vec<String> {
    rows.iter()
        .map(|r| r.split(',').take(2).collect::<Vec<_>>().join(","))
        .collect()
}

/// The result equals `expected` as a multiset, and with `in_order` the outer rows come in
/// the outer child's order.
fn assert_result(rows: &[String], expected: &[String], in_order: bool, what: &str) {
    assert_eq!(
        sorted(rows.to_vec()),
        sorted(expected.to_vec()),
        "{what}: rows"
    );
    if in_order {
        assert_eq!(
            outer_parts(rows),
            outer_parts(expected),
            "{what}: outer order"
        );
    }
}

/// The joiners that are ported (the left outer semi joiners are a boundary stub of hash
/// join, D12.6, VS-Subquery).
const ALL_TYPES: [JoinType; 4] = [
    JoinType::InnerJoin,
    JoinType::LeftOuterJoin,
    JoinType::SemiJoin,
    JoinType::AntiSemiJoin,
];

// ---------------------------------------------------------------------------------------
// The index hash join's core.
// ---------------------------------------------------------------------------------------

/// A task of the core over `case`: the outer rows in chunks, the inner rows the mock would
/// return for them, the hash table built.
fn core_task(
    case: &Case,
    keep_outer_order: bool,
) -> super::index_lookup_hash_join_core::IndexHashJoinTask {
    let mut outer_result = new_list(side_types(), 4, 1024);
    for chk in case
        .outer
        .chunks(case.outer_chunk_rows)
        .flat_map(|c| chunks(&[c]))
    {
        outer_result.add(chk).unwrap();
    }
    let mut inner_result = new_list(side_types(), 4, 1024);
    let keys: HashSet<i64> = case.outer.iter().filter_map(|(k, _)| *k).collect();
    let matched: Rows = case
        .inner
        .iter()
        .filter(|(k, _)| k.is_some_and(|k| keys.contains(&k)))
        .copied()
        .collect();
    for chk in matched
        .chunks(case.inner_chunk_rows)
        .flat_map(|c| chunks(&[c]))
    {
        inner_result.add(chk).unwrap();
    }
    let lookup = Box::new(LookUpJoinTask {
        outer_result,
        outer_match: None,
        inner_result: Some(inner_result),
        encoded_lookup_keys: Vec::new(),
        lookup_map: tidb_base::mvmap::new_mv_map(),
        matched_inners: Vec::new(),
        inner_exec: None,
        cursor: Default::default(),
        has_match: false,
        has_null: false,
        mem_tracker: new_tracker(-1, -1),
    });
    new_index_hash_join_task(lookup, keep_outer_order)
}

/// Runs the core over one task with result chunks of `out_cap` rows, resuming after each
/// full chunk; returns the rows in output order and the number of full chunks.
fn core_join(
    sctx: &MockSession,
    case: &Case,
    keep_outer_order: bool,
    out_cap: usize,
) -> (Vec<String>, usize) {
    let ctx = exec_ctx(sctx);
    let mut task = core_task(case, keep_outer_order);
    let mut core = new_index_hash_join_inner_core(
        case.joiner(sctx),
        Arc::new(case.outer_ctx(sctx)),
        Arc::new(inner_ctx()),
        Arc::clone(&ctx.stmt),
        None,
        Arc::new(AtomicBool::new(false)),
        out_cap,
    );
    core.build_hash_table_for_outer_result(&task.lookup.outer_result, None, &mut task.lookup_map)
        .unwrap();
    let out_types = case.out_types();
    let mut res = new_chunk_with_capacity(&out_types, out_cap);
    res.set_required_rows(out_cap as isize, out_cap);
    let mut out = Vec::new();
    let mut full = 0;
    let mut refs = JoinTaskRefs {
        outer_result: &task.lookup.outer_result,
        inner_result: task.lookup.inner_result.as_ref().unwrap(),
        inner_exec_done: true,
        lookup_map: task.lookup_map.as_ref().unwrap(),
        outer_row_status: &mut task.outer_row_status,
        matched_inner_row_ptrs: &mut task.matched_inner_row_ptrs,
    };
    core.reset_cursors();
    loop {
        let step = if keep_outer_order {
            core.do_join_in_order_step(&mut refs, &mut res).unwrap()
        } else {
            core.do_join_unordered_step(&mut refs, &mut res).unwrap().0
        };
        if step == JoinStep::Done {
            break;
        }
        full += 1;
        assert!(res.is_full());
        row_strings(&res, &out_types, &mut out);
        res.reset();
    }
    row_strings(&res, &out_types, &mut out);
    (out, full)
}

#[test]
fn hash_join_core_in_order_resumes_at_full_chunks() {
    let sctx = session();
    for jt in ALL_TYPES {
        let case = Case::new(jt);
        let expected = case.expected();
        let (big, full) = core_join(&sctx, &case, true, 1024);
        assert_eq!(full, 0);
        assert_result(&big, &expected, true, &format!("{jt:?} one chunk"));
        for cap in [1, 2, 3] {
            let (small, _) = core_join(&sctx, &case, true, cap);
            assert_result(&small, &expected, true, &format!("{jt:?} chunks of {cap}"));
        }
    }
}

#[test]
fn hash_join_core_unordered_resumes_at_full_chunks() {
    let sctx = session();
    for jt in ALL_TYPES {
        let case = Case::new(jt);
        let expected = case.expected();
        let (big, _) = core_join(&sctx, &case, false, 1024);
        assert_result(&big, &expected, false, &format!("{jt:?} one chunk"));
        for cap in [1, 2, 3] {
            let (small, full) = core_join(&sctx, &case, false, cap);
            assert_result(&small, &expected, false, &format!("{jt:?} chunks of {cap}"));
            if expected.len() > cap {
                assert!(full > 0, "{jt:?}: chunks of {cap} filled");
            }
        }
    }
}

/// An unordered semi join outputs an outer row once although several inner rows match it
/// (getMatchedOuterRows skips matched outer rows of a semi join).
#[test]
fn hash_join_core_semi_join_outputs_each_outer_row_once() {
    let sctx = session();
    let mut case = Case::new(JoinType::SemiJoin);
    case.outer = vec![(Some(1), 1)];
    case.inner = vec![(Some(1), 10), (Some(1), 11), (Some(1), 12)];
    let (rows, _) = core_join(&sctx, &case, false, 1024);
    assert_eq!(rows, vec!["1,1".to_string()]);
}

// ---------------------------------------------------------------------------------------
// The shells.
// ---------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookup_join_every_joiner_keeps_the_outer_order() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    for jt in ALL_TYPES {
        for (concurrency, batch) in [(1, 25000), (3, 2), (4, 1)] {
            let mut case = Case::new(jt);
            case.concurrency = concurrency;
            case.max_batch_size = batch;
            let expected = case.expected();
            let mut b = build_lookup_join(&sctx, &case);
            b.e.open(&ctx).await.unwrap();
            let (rows, err) = run(&ctx, &mut b.e).await;
            let what = format!("{jt:?} concurrency {concurrency} batch {batch}");
            assert!(err.is_none(), "{what}: {err:?}");
            assert_result(&rows, &expected, true, &what);
            // Every task's memory is released once the main thread has passed it.
            assert_eq!(
                b.e.mem_tracker_for_test().map(|t| t.bytes_consumed()),
                Some(0),
                "{what}"
            );
            b.e.close().await.unwrap();
            assert!(b.outer.closed.load(Ordering::SeqCst), "{what}");
            assert_eq!(b.e.pending_tasks_for_test(), 0, "{what}");
            // Each inner executor is closed once read to its end.
            for f in b.inner.built.lock().iter() {
                assert!(f.closed.load(Ordering::SeqCst), "{what}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_join_every_joiner_in_both_orders() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    for keep_outer_order in [false, true] {
        for jt in ALL_TYPES {
            for (concurrency, batch) in [(1, 25000), (3, 2), (4, 1)] {
                let mut case = Case::new(jt);
                case.concurrency = concurrency;
                case.max_batch_size = batch;
                case.keep_outer_order = keep_outer_order;
                let expected = case.expected();
                let mut b = build_hash_join(&sctx, &case);
                b.e.open(&ctx).await.unwrap();
                let (rows, err) = run(&ctx, &mut b.e).await;
                let what = format!(
                    "{jt:?} keep order {keep_outer_order} concurrency {concurrency} batch {batch}"
                );
                assert!(err.is_none(), "{what}: {err:?}");
                assert_result(&rows, &expected, keep_outer_order, &what);
                b.e.close().await.unwrap();
                assert!(b.outer.closed.load(Ordering::SeqCst), "{what}");
                assert_eq!(b.e.pending_tasks_for_test(), 0, "{what}");
                assert_eq!(
                    b.e.joiners.len(),
                    concurrency,
                    "{what}: the joiners came back"
                );
            }
        }
    }
}

/// Result chunks of 2 rows: the workers send full chunks in the middle of their loops and
/// resume (both shells, every order).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_result_chunks() {
    let sctx = session_with(2, 2);
    let ctx = exec_ctx(&sctx);
    for jt in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::AntiSemiJoin,
    ] {
        let mut case = Case::new(jt);
        case.concurrency = 2;
        let expected = case.expected();
        let mut b = build_lookup_join(&sctx, &case);
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{jt:?}: {err:?}");
        assert_result(&rows, &expected, true, &format!("lookup {jt:?}"));
        b.e.close().await.unwrap();
        for keep_outer_order in [false, true] {
            case.keep_outer_order = keep_outer_order;
            let mut b = build_hash_join(&sctx, &case);
            b.e.open(&ctx).await.unwrap();
            let (rows, err) = run(&ctx, &mut b.e).await;
            assert!(err.is_none(), "{jt:?}: {err:?}");
            assert_result(
                &rows,
                &expected,
                keep_outer_order,
                &format!("hash {jt:?} keep order {keep_outer_order}"),
            );
            b.e.close().await.unwrap();
        }
    }
}

/// The outer filter: the outer rows it rejects are not looked up; an outer join outputs
/// them unmatched.
#[tokio::test]
async fn outer_filter_rows_are_unmatched() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    for jt in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::AntiSemiJoin,
    ] {
        let mut case = Case::new(jt);
        case.outer_filter_gt = Some(35);
        let expected = case.expected();
        let mut b = build_lookup_join(&sctx, &case);
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{err:?}");
        assert_result(&rows, &expected, true, &format!("lookup {jt:?}"));
        b.e.close().await.unwrap();
        for keep_outer_order in [false, true] {
            case.keep_outer_order = keep_outer_order;
            let mut b = build_hash_join(&sctx, &case);
            b.e.open(&ctx).await.unwrap();
            let (rows, err) = run(&ctx, &mut b.e).await;
            assert!(err.is_none(), "{err:?}");
            assert_result(&rows, &expected, keep_outer_order, &format!("hash {jt:?}"));
            b.e.close().await.unwrap();
        }
    }
}

/// More than `maxRowsPerFetch` (4096) inner rows for one task: without `KeepOuterOrder`
/// the inner, outer and anti semi joins read the inner executor in parts and join each part
/// (supportIncrementalLookUp); the other joins and the ordered join read it whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_join_incremental_fetch() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mk = |jt| {
        let mut case = Case::new(jt);
        // 1500 outer rows with keys 0..999 (some twice) and 6000 inner rows, 6 per key
        // 0..999: one task of 1024 outer rows looks up about 6000 inner rows.
        case.outer = (0..1500).map(|i| (Some(i % 1000), i)).collect();
        case.inner = (0..6000).map(|i| (Some(i % 1000), -i)).collect();
        case.outer_chunk_rows = 256;
        case.inner_chunk_rows = 1000;
        case.concurrency = 2;
        case
    };
    for jt in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::AntiSemiJoin,
        JoinType::SemiJoin,
    ] {
        for keep_outer_order in [false, true] {
            let mut case = mk(jt);
            case.keep_outer_order = keep_outer_order;
            let expected = case.expected();
            let mut b = build_hash_join(&sctx, &case);
            b.e.open(&ctx).await.unwrap();
            let (rows, err) = run(&ctx, &mut b.e).await;
            let what = format!("{jt:?} keep order {keep_outer_order}");
            assert!(err.is_none(), "{what}: {err:?}");
            assert_result(&rows, &expected, keep_outer_order, &what);
            b.e.close().await.unwrap();
            for f in b.inner.built.lock().iter() {
                assert!(
                    f.closed.load(Ordering::SeqCst),
                    "{what}: inner executor closed"
                );
            }
        }
    }
}

/// A fault injected into a test case.
type Fault = fn(&mut Case);

/// An error of the inner side (building its executor), of the outer child, or a panic of
/// the inner side: `Next` returns it, `Close` ends every task and closes the outer child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_and_panics_reach_next() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let faults: Vec<(&str, Fault)> = vec![
        ("mock inner error", |c| c.inner_err_at = Some(1)),
        ("mock outer error", |c| c.outer_err_at = Some(1)),
        ("mock inner panic", |c| c.inner_panic_at = Some(0)),
    ];
    for (msg, fault) in faults {
        let mut case = Case::new(JoinType::InnerJoin);
        case.max_batch_size = 2;
        case.concurrency = 2;
        fault(&mut case);
        let mut b = build_lookup_join(&sctx, &case);
        b.e.open(&ctx).await.unwrap();
        let (_, err) = run(&ctx, &mut b.e).await;
        assert_eq!(err.expect(msg).to_string(), msg, "lookup");
        b.e.close().await.unwrap();
        assert!(b.outer.closed.load(Ordering::SeqCst));
        assert_eq!(b.e.pending_tasks_for_test(), 0);
        for keep_outer_order in [false, true] {
            case.keep_outer_order = keep_outer_order;
            let mut b = build_hash_join(&sctx, &case);
            b.e.open(&ctx).await.unwrap();
            let (_, err) = run(&ctx, &mut b.e).await;
            assert_eq!(
                err.expect(msg).to_string(),
                msg,
                "hash keep order {keep_outer_order}"
            );
            b.e.close().await.unwrap();
            assert!(b.outer.closed.load(Ordering::SeqCst));
            assert_eq!(b.e.pending_tasks_for_test(), 0);
        }
    }
}

/// `Close` while the workers run, then a re-open: the outer child and the joiners are back
/// and the executor runs again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_in_the_middle_then_reopen() {
    let sctx = session_with(2, 2);
    let ctx = exec_ctx(&sctx);
    let mut case = Case::new(JoinType::LeftOuterJoin);
    case.concurrency = 3;
    case.max_batch_size = 2;
    let expected = case.expected();
    {
        let mut b = build_lookup_join(&sctx, &case);
        b.e.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&b.e);
        b.e.next(&ctx, &mut chk).await.unwrap();
        assert!(chk.num_rows() > 0);
        b.e.close().await.unwrap();
        assert_eq!(b.e.pending_tasks_for_test(), 0);
        assert!(b.outer.closed.load(Ordering::SeqCst));
        assert!(!b.outer.dropped.load(Ordering::SeqCst));
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{err:?}");
        assert_result(&rows, &expected, true, "lookup reopened");
        b.e.close().await.unwrap();
    }
    for keep_outer_order in [false, true] {
        case.keep_outer_order = keep_outer_order;
        let mut b = build_hash_join(&sctx, &case);
        b.e.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&b.e);
        b.e.next(&ctx, &mut chk).await.unwrap();
        assert!(chk.num_rows() > 0);
        b.e.close().await.unwrap();
        assert_eq!(b.e.pending_tasks_for_test(), 0);
        assert!(!b.outer.dropped.load(Ordering::SeqCst));
        assert_eq!(b.e.joiners.len(), 3);
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{err:?}");
        assert_result(&rows, &expected, keep_outer_order, "hash reopened");
        b.e.close().await.unwrap();
    }
}

/// A drop in the middle (the statement's future cancelled): the tasks are aborted, they drop
/// the outer child, and the statement's tracker gets back to zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_in_the_middle_aborts_the_tasks() {
    async fn wait_dropped(f: &Flags, stmt_tracker: &Arc<Tracker>) {
        for _ in 0..1000 {
            if f.dropped.load(Ordering::SeqCst) && stmt_tracker.bytes_consumed() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(f.dropped.load(Ordering::SeqCst));
        assert!(!f.closed.load(Ordering::SeqCst));
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
    }
    let mk = || {
        let mut case = Case::new(JoinType::InnerJoin);
        case.outer = (0..3000).map(|i| (Some(i % 100), i)).collect();
        case.inner = (0..300).map(|i| (Some(i % 100), -i)).collect();
        case.concurrency = 3;
        case.max_batch_size = 64;
        case
    };
    let sctx = session_with(32, 32);
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    let ctx = exec_ctx(&sctx);
    {
        let b = build_lookup_join(&sctx, &mk());
        let mut e = b.e;
        e.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&e);
        e.next(&ctx, &mut chk).await.unwrap();
        assert!(e.pending_tasks_for_test() > 0);
        drop(e);
        wait_dropped(&b.outer, &stmt_tracker).await;
    }
    for keep_outer_order in [false, true] {
        let mut case = mk();
        case.keep_outer_order = keep_outer_order;
        let b = build_hash_join(&sctx, &case);
        let mut e = b.e;
        e.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&e);
        e.next(&ctx, &mut chk).await.unwrap();
        assert!(e.pending_tasks_for_test() > 0);
        drop(e);
        wait_dropped(&b.outer, &stmt_tracker).await;
    }
}

/// KILL: the outer worker's read of the outer child returns the kill error, which reaches
/// `Next`; `Close` ends every task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_statement_returns_the_kill_error() {
    for which in 0..3 {
        let sctx = session();
        let ctx = exec_ctx(&sctx);
        let mut case = Case::new(JoinType::InnerJoin);
        case.concurrency = 2;
        case.keep_outer_order = which == 2;
        sctx.sql_killer()
            .send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
        let err = if which == 0 {
            let mut b = build_lookup_join(&sctx, &case);
            b.e.open(&ctx).await.unwrap();
            let mut chk = exec::new_first_chunk(&b.e);
            let err = b.e.next(&ctx, &mut chk).await.unwrap_err();
            b.e.close().await.unwrap();
            assert_eq!(b.e.pending_tasks_for_test(), 0);
            err
        } else {
            let mut b = build_hash_join(&sctx, &case);
            b.e.open(&ctx).await.unwrap();
            let mut chk = exec::new_first_chunk(&b.e);
            let err = b.e.next(&ctx, &mut chk).await.unwrap_err();
            b.e.close().await.unwrap();
            assert_eq!(b.e.pending_tasks_for_test(), 0);
            err
        };
        assert!(
            tidb_base::dbterror::exeerrors::ErrQueryInterrupted.equal(&err),
            "{which}: {err}"
        );
    }
}
