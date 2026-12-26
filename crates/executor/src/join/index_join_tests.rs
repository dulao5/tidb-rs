//! Tests of the index join executors (spec `specs/D12.7-index-join-exec/spec.md` §6): the
//! index hash join's core (`index_lookup_hash_join_core.rs`) driven directly in both orders,
//! resumed at full result chunks; and both shells (`IndexLookUpJoin`,
//! `IndexNestedLoopHashJoin`) as executors over a mock outer child and a mock inner
//! builder (the inner side's lookup by key): every joiner type, NULL and duplicate keys,
//! an outer filter, several tasks and workers, the incremental fetch, small result chunks,
//! an error or a panic on either side, `Close` in the middle and a re-open, a drop in the
//! middle, and KILL.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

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
use tidb_runtime::{Runtime, RuntimeConfig, SliceConfig};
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
use super::tests::poll_until_suspension;
use crate::adapter::tests::MockSession;
use crate::exec::ExecCtx;
use crate::final_detach::testutil::{
    DropWatch, Gate, OpenOnDrop, is_attached, wait_last_owner_gone,
};
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};
use crate::sortexec::sort_util::new_finish_ch;

type Rows = Vec<(Option<i64>, i64)>;

#[derive(Clone, Default)]
struct Flags {
    opened: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    /// The number of `Close` calls.
    close_calls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
    /// What the executor sees of the join's tracker when it is dropped.
    drop_watch: Arc<DropWatch>,
    /// Whether a `Next` ran in a task of the pool, rather than in the test's own.
    on_pool: Arc<AtomicBool>,
}

/// A child returning one of its chunks per `Next`, then empty chunks; it fails at batch
/// `err_at`.
struct Source {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    err_at: Option<usize>,
    flags: Flags,
    /// The `Next` call (counted from 1) that blocks at the gate.
    gate: Option<(usize, Arc<Gate>)>,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.flags.drop_watch.record();
        self.flags.dropped.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Executor for Source {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Source"
    }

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
        // A test's own future is not a task.
        if tokio::task::try_id().is_some() {
            self.flags.on_pool.store(true, Ordering::SeqCst);
        }
        if let Some((at, gate)) = &self.gate
            && *at == self.ptr + 1
        {
            gate.pass();
            // One suspension: an aborted caller is dropped here, with the source inside it.
            tokio::task::yield_now().await;
        }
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
        self.flags.close_calls.fetch_add(1, Ordering::SeqCst);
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
    /// A gate at the first `Next` of the first inner executor built.
    gate: parking_lot::Mutex<Option<Arc<Gate>>>,
    /// The flags of the inner executor that got the gate.
    gated: parking_lot::Mutex<Option<Flags>>,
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
            // Without a join key the lookup keys are empty: every inner row is read (the
            // ranges come from the inner side's own conditions).
            let no_keys =
                !lookup_contents.is_empty() && lookup_contents.iter().all(|c| c.keys.is_empty());
            let keys: HashSet<i64> = lookup_contents
                .iter()
                .filter(|c| !c.keys.is_empty())
                .map(|c| {
                    assert!(!c.keys[0].is_null(), "a NULL key is never looked up");
                    c.keys[0].get_int64()
                })
                .collect();
            let matched: Rows = self
                .rows
                .iter()
                .filter(|(k, _)| no_keys || k.is_some_and(|k| keys.contains(&k)))
                .copied()
                .collect();
            let batches = matched
                .chunks(self.chunk_rows)
                .flat_map(|c| chunks(&[c]))
                .collect();
            let flags = Flags::default();
            self.built.lock().push(flags.clone());
            let gate = self.gate.lock().take();
            if gate.is_some() {
                *self.gated.lock() = Some(flags.clone());
            }
            Ok(Box::new(Source {
                base: self.base.lock().clone_without_children(),
                batches,
                ptr: 0,
                err_at: None,
                flags,
                gate: gate.map(|g| (1, g)),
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
    /// No join key (a join on the inner side's own conditions only).
    no_join_keys: bool,
    /// A gate at a `Next` (counted from 1) of the outer child.
    outer_gate: Option<(usize, Arc<Gate>)>,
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
            no_join_keys: false,
            outer_gate: None,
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

    /// The result by nested loops, in outer order. Without join keys every inner row matches
    /// an outer row the outer filter accepts.
    fn expected(&self) -> Vec<String> {
        let mut out = Vec::new();
        for &(ok, ov) in &self.outer {
            let passes = self.outer_filter_gt.is_none_or(|x| ov > x);
            let matches: Vec<(Option<i64>, i64)> = self
                .inner
                .iter()
                .filter(|(ik, _)| passes && (self.no_join_keys || (ok.is_some() && *ik == ok)))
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
        let keys = usize::from(!self.no_join_keys);
        OuterCtx {
            row_types: side_types().into_iter().map(Arc::new).collect(),
            key_cols: vec![0; keys],
            hash_types: vec![new_field_type(TypeLonglong); keys],
            hash_cols: vec![0; keys],
            filter: self
                .outer_filter_gt
                .map(|x| gt(sctx, 1, x))
                .into_iter()
                .collect(),
        }
    }
}

fn inner_ctx() -> InnerCtx {
    inner_ctx_of(&Case::new(JoinType::InnerJoin))
}

fn inner_ctx_of(case: &Case) -> InnerCtx {
    if case.no_join_keys {
        return InnerCtx {
            row_types: side_types(),
            key_cols: Arc::from(Vec::<usize>::new()),
            key_col_ids: Arc::from(Vec::<i64>::new()),
            ..Default::default()
        };
    }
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
        gate: None,
    }
}

fn build_lookup_join(sctx: &MockSession, case: &Case) -> Built<IndexLookUpJoin> {
    let outer_batches = case
        .outer
        .chunks(case.outer_chunk_rows)
        .flat_map(|c| chunks(&[c]))
        .collect();
    let mut outer = source(sctx, outer_batches, case.outer_err_at, 1);
    outer.gate = case.outer_gate.clone();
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
        gate: parking_lot::Mutex::new(None),
        gated: parking_lot::Mutex::new(None),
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
        inner_ctx: inner_ctx_of(case),
        reader_builder: Arc::clone(&inner) as Arc<dyn IndexJoinExecutorBuilder>,
        joiner: case.joiner(sctx),
        is_outer_join: case.join_type.is_outer_join(),
        index_ranges: Vec::new(),
        key_off2_idx_off: if case.no_join_keys {
            Vec::new()
        } else {
            vec![0]
        },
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
                // Only the workers that were started hand their joiner back.
                assert!(
                    (1..=concurrency).contains(&b.e.joiners.len()),
                    "{what}: {} joiners came back",
                    b.e.joiners.len()
                );
                // A new run, as under an Apply: with these joiners and new ones.
                b.e.open(&ctx).await.unwrap();
                let (rows, err) = run(&ctx, &mut b.e).await;
                assert!(err.is_none(), "{what}, again: {err:?}");
                assert_result(
                    &rows,
                    &expected,
                    keep_outer_order,
                    &format!("{what}, again"),
                );
                b.e.close().await.unwrap();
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
        // One inner worker: Go's finishJoinWorkers (index_lookup_hash_join.go L202-L220)
        // cancels the workers' context before it sends the panic, so a second inner worker
        // can see the cancel in fetchInnerResults and send `context canceled` first. Go has
        // the same race; with one worker the panic is the only error.
        ("mock inner panic", |c| {
            c.inner_panic_at = Some(0);
            c.concurrency = 1;
        }),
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

/// The memory quota exceeded while the second inner worker is made (Go's `newInnerWorker`
/// panics in `Consume`): the outer worker has not started, `Next` returns the error and `Close`
/// closes the outer child, once.
#[tokio::test]
async fn inner_worker_creation_failure_still_closes_the_outer_child() {
    let range = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(1)],
        collators: tidb_types::collate::get_binary_collator_slice(1),
        low_exclude: false,
        high_exclude: false,
    };
    // Each inner worker consumes twice the copied ranges' size from the statement's
    // tracker: the first one fits, the second one does not.
    let per_worker = 2 * tidb_types::datum::estimated_mem_usage(&range.low_val, 1);
    let mk_session = || {
        let sctx = session();
        let stmt_tracker = new_tracker(-1, per_worker + 1);
        stmt_tracker.set_action_on_exceed(Some(tidb_memory::action::PanicOnExceed::new(
            Some(sctx.sql_killer()),
            0,
        ) as tidb_memory::ActionRef));
        let mut sctx = sctx;
        sctx.vars.stmt_ctx_mut().mem_tracker = Some(stmt_tracker);
        sctx
    };
    let mut case = Case::new(JoinType::InnerJoin);
    case.concurrency = 3;
    for which in 0..3 {
        let sctx = mk_session();
        let ctx = exec_ctx(&sctx);
        let (outer, err, pending) = if which == 0 {
            let mut b = build_lookup_join(&sctx, &case);
            b.e.index_ranges = vec![range.clone()];
            b.e.open(&ctx).await.unwrap();
            let mut chk = exec::new_first_chunk(&b.e);
            let err = b.e.next(&ctx, &mut chk).await.unwrap_err();
            assert_eq!(b.outer.close_calls.load(Ordering::SeqCst), 0);
            b.e.close().await.unwrap();
            (b.outer, err, b.e.pending_tasks_for_test())
        } else {
            case.keep_outer_order = which == 2;
            let mut b = build_hash_join(&sctx, &case);
            b.e.lookup.index_ranges = vec![range.clone()];
            b.e.open(&ctx).await.unwrap();
            let mut chk = exec::new_first_chunk(&b.e);
            let err = b.e.next(&ctx, &mut chk).await.unwrap_err();
            assert_eq!(b.outer.close_calls.load(Ordering::SeqCst), 0);
            b.e.close().await.unwrap();
            (b.outer, err, b.e.pending_tasks_for_test())
        };
        assert!(
            tidb_base::dbterror::exeerrors::ErrMemoryExceedForQuery.equal(&err),
            "{which}: {err}"
        );
        assert_eq!(outer.close_calls.load(Ordering::SeqCst), 1, "{which}");
        assert_eq!(pending, 0, "{which}");
    }
}

/// A panic of the inner side after the lookup contents were built (they are charged to the
/// inner worker's tracker): the inner worker's tracker is back at zero (Go's deferred
/// `iw.memTracker.Consume(-iw.memTracker.BytesConsumed())` runs during the panic too).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inner_panic_releases_the_inner_worker_memory() {
    fn inner_worker_bytes(exec_tracker: &Arc<Tracker>) -> Vec<i64> {
        exec_tracker
            .get_children_for_test()
            .iter()
            .filter(|t| t.label() == tidb_memory::tracker::LabelForIndexJoinInnerWorker)
            .map(|t| t.bytes_consumed())
            .collect()
    }
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mut case = Case::new(JoinType::InnerJoin);
    case.inner_panic_at = Some(0);
    {
        let mut b = build_lookup_join(&sctx, &case);
        b.e.open(&ctx).await.unwrap();
        let (_, err) = run(&ctx, &mut b.e).await;
        assert_eq!(err.unwrap().to_string(), "mock inner panic");
        let exec_tracker = Arc::clone(b.e.mem_tracker_for_test().unwrap());
        b.e.close().await.unwrap();
        assert_eq!(inner_worker_bytes(&exec_tracker), vec![0], "lookup");
    }
    for keep_outer_order in [false, true] {
        case.keep_outer_order = keep_outer_order;
        let mut b = build_hash_join(&sctx, &case);
        b.e.open(&ctx).await.unwrap();
        let (_, err) = run(&ctx, &mut b.e).await;
        assert_eq!(err.unwrap().to_string(), "mock inner panic");
        let exec_tracker = Arc::clone(b.e.lookup.mem_tracker_for_test().unwrap());
        b.e.close().await.unwrap();
        assert_eq!(
            inner_worker_bytes(&exec_tracker),
            vec![0],
            "hash keep order {keep_outer_order}"
        );
    }
}

// ---------------------------------------------------------------------------------------
// The inner worker's lookup keys (constructDatumLookupKey, constructLookupContent,
// sortAndDedupLookUpContents, compareRow, buildLookUpMap) and the hash join's re-check.
// ---------------------------------------------------------------------------------------

mod lookup_keys {
    use tidb_base::mvmap::new_mv_map;
    use tidb_base::mysql::{TypeDouble, TypeEnum, TypeSet, TypeTiny, TypeVarchar, TypeYear};
    use tidb_chunk::list::{List, RowPtr};
    use tidb_types::collate::{Collator, GeneralCICollator};
    use tidb_types::datum::{new_float64_datum, new_string_datum};

    use super::super::index_lookup_hash_join_core::{
        JoinStep, JoinTaskRefs, new_index_hash_join_inner_core,
    };
    use super::super::index_lookup_join_core::{
        IndexJoinLookUpContent, InnerCtx, InnerWorkerCore, OuterCtx, compare_row,
    };
    use super::*;

    const BINARY: &str = "binary";

    fn ft(tp: u8) -> FieldType {
        new_field_type(tp)
    }

    fn varchar(collate: &str) -> FieldType {
        let mut t = ft(TypeVarchar);
        t.set_charset(if collate == BINARY {
            "binary"
        } else {
            "utf8mb4"
        });
        t.set_collate(collate);
        t
    }

    fn with_elems(tp: u8, elems: &[&str]) -> FieldType {
        let mut t = ft(tp);
        t.set_charset("utf8mb4");
        t.set_collate("utf8mb4_bin");
        t.set_elems(Some(elems.iter().map(|e| e.as_bytes().to_vec()).collect()));
        t
    }

    /// The outer rows (one chunk) of columns `types`.
    fn outer_list(types: &[FieldType], rows: &[Vec<Datum>]) -> List {
        let mut chk = new_chunk_with_capacity(types, rows.len().max(1));
        for r in rows {
            for (i, d) in r.iter().enumerate() {
                chk.append_datum(i, d);
            }
        }
        let mut list = new_list(types.to_vec(), 4, 1024);
        list.add(chk).unwrap();
        list
    }

    /// An inner worker joining outer columns `0..n` (types `outer`) with inner columns
    /// `0..n` (types `inner`); the first `key_len` are the index's columns (the lookup key),
    /// all are hashed. `col_lens` are the index columns' prefix lengths.
    fn worker(
        sctx: &MockSession,
        outer: &[FieldType],
        inner: &[FieldType],
        key_len: usize,
        collators: &[&'static dyn Collator],
        col_lens: &[isize],
    ) -> InnerWorkerCore {
        let n = outer.len();
        let has_prefix_col = col_lens.iter().any(|&l| l != UnspecifiedLength);
        InnerWorkerCore {
            inner_ctx: Arc::new(InnerCtx {
                row_types: inner.to_vec(),
                key_cols: Arc::from((0..key_len).collect::<Vec<_>>()),
                key_col_ids: Arc::from((0..key_len as i64).collect::<Vec<_>>()),
                key_collators: collators[..key_len].to_vec(),
                hash_types: inner.to_vec(),
                hash_cols: (0..n).collect(),
                hash_collators: collators.to_vec(),
                col_lens: col_lens.to_vec(),
                has_prefix_col,
            }),
            outer_ctx: Arc::new(OuterCtx {
                row_types: outer.iter().cloned().map(Arc::new).collect(),
                key_cols: (0..key_len).collect(),
                hash_types: outer.to_vec(),
                hash_cols: (0..n).collect(),
                filter: Vec::new(),
            }),
            index_ranges: Vec::new(),
            next_col_compare_filters: None,
            key_off2_idx_off: Arc::from((0..key_len as isize).collect::<Vec<_>>()),
            max_fetch_size: 0,
            stats: None,
            mem_tracker: new_tracker(-1, -1),
            stmt: sctx.vars.stmt_ctx_arc(),
            eval_state: EvalState::new(),
        }
    }

    fn bin() -> &'static dyn Collator {
        get_collator(BINARY)
    }

    /// The lookup key of each outer row of `list` (`None`: the row is not looked up).
    fn lookup_keys(w: &InnerWorkerCore, list: &List) -> Vec<Option<Vec<Datum>>> {
        (0..list.get_chunk(0).num_rows())
            .map(|r| {
                w.construct_datum_lookup_key(list, None, 0, r)
                    .unwrap()
                    .map(|(k, _)| k)
            })
            .collect()
    }

    /// A converted value that differs from the outer value is not looked up; an equal one
    /// is looked up with the inner column's value.
    #[test]
    fn a_value_changed_by_the_conversion_is_not_looked_up() {
        let sctx = session();
        let w = worker(
            &sctx,
            &[ft(TypeDouble)],
            &[ft(TypeLonglong)],
            1,
            &[bin()],
            &[UnspecifiedLength],
        );
        let list = outer_list(
            &[ft(TypeDouble)],
            &[vec![new_float64_datum(1.5)], vec![new_float64_datum(2.0)]],
        );
        let keys = lookup_keys(&w, &list);
        assert!(keys[0].is_none(), "{keys:?}");
        let k = keys[1].as_ref().expect("2.0 is looked up");
        assert_eq!(k.len(), 1);
        assert_eq!(k[0].get_int64(), 2);
    }

    /// A value out of the inner column's range (overflow) is not looked up, without an
    /// error; a NULL, or a row the outer filter rejects, neither.
    #[test]
    fn an_overflowing_value_or_null_is_not_looked_up() {
        let sctx = session();
        let w = worker(
            &sctx,
            &[ft(TypeLonglong)],
            &[ft(TypeTiny)],
            1,
            &[bin()],
            &[UnspecifiedLength],
        );
        let list = outer_list(
            &[ft(TypeLonglong)],
            &[
                vec![new_int_datum(300)],
                vec![new_int_datum(-129)],
                vec![Datum::default()],
                vec![new_int_datum(7)],
            ],
        );
        let keys = lookup_keys(&w, &list);
        assert!(
            keys[0].is_none() && keys[1].is_none() && keys[2].is_none(),
            "{keys:?}"
        );
        assert_eq!(keys[3].as_ref().unwrap()[0].get_int64(), 7);
        // The outer filter rejected the last row.
        let outer_match = vec![vec![true, true, true, false]];
        assert!(
            w.construct_datum_lookup_key(&list, Some(&outer_match), 0, 3)
                .unwrap()
                .is_none()
        );
    }

    /// A value out of the YEAR range (`AdjustYear` returns ErrWarnDataOutOfRange) is not
    /// looked up either, without an error.
    #[test]
    fn a_value_out_of_the_year_range_is_not_looked_up() {
        let sctx = session();
        let w = worker(
            &sctx,
            &[ft(TypeLonglong)],
            &[ft(TypeYear)],
            1,
            &[bin()],
            &[UnspecifiedLength],
        );
        let list = outer_list(
            &[ft(TypeLonglong)],
            &[vec![new_int_datum(3000)], vec![new_int_datum(2001)]],
        );
        let r = w.construct_datum_lookup_key(&list, None, 0, 0);
        assert!(matches!(r, Ok(None)), "{r:?}");
        assert!(lookup_keys(&w, &list)[1].is_some());
    }

    /// A string that is not an element of the inner ENUM / SET is truncated by the
    /// conversion: the error is ignored for ENUM and SET (the row is not looked up because
    /// the value changed), and returned for other types.
    #[test]
    fn set_and_enum_truncation_is_not_an_error() {
        let sctx = session();
        for inner in [
            with_elems(TypeEnum, &["a", "b"]),
            with_elems(TypeSet, &["a", "b"]),
        ] {
            let outer = varchar("utf8mb4_bin");
            let w = worker(
                &sctx,
                std::slice::from_ref(&outer),
                std::slice::from_ref(&inner),
                1,
                &[bin()],
                &[UnspecifiedLength],
            );
            let list = outer_list(
                &[outer],
                &[vec![new_string_datum("x")], vec![new_string_datum("b")]],
            );
            let r = w.construct_datum_lookup_key(&list, None, 0, 0);
            assert!(matches!(r, Ok(None)), "type {}: {r:?}", inner.get_type());
            let k = w
                .construct_datum_lookup_key(&list, None, 0, 1)
                .unwrap()
                .expect("an element is looked up");
            assert_eq!(k.0[0].to_string().unwrap(), b"b");
        }
        // The same truncation into a non ENUM / SET type is an error.
        let outer = varchar("utf8mb4_bin");
        let w = worker(
            &sctx,
            std::slice::from_ref(&outer),
            &[ft(TypeLonglong)],
            1,
            &[bin()],
            &[UnspecifiedLength],
        );
        let list = outer_list(&[outer], &[vec![new_string_datum("1x")]]);
        assert!(w.construct_datum_lookup_key(&list, None, 0, 0).is_err());
    }

    /// The lookup key has the index's columns only; the hash key has every join key.
    #[test]
    fn the_lookup_key_has_the_index_columns_and_the_hash_key_all() {
        let sctx = session();
        let types = [ft(TypeLonglong), ft(TypeLonglong)];
        let w = worker(
            &sctx,
            &types,
            &types,
            1,
            &[bin(), bin()],
            &[UnspecifiedLength, UnspecifiedLength],
        );
        let list = outer_list(&types, &[vec![new_int_datum(1), new_int_datum(2)]]);
        let (lookup, hash) = w
            .construct_datum_lookup_key(&list, None, 0, 0)
            .unwrap()
            .unwrap();
        assert_eq!(
            lookup.iter().map(|d| d.get_int64()).collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(
            hash.iter().map(|d| d.get_int64()).collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    fn content<'a>(list: &'a List, row: usize, keys: Vec<Datum>) -> IndexJoinLookUpContent<'a> {
        IndexJoinLookUpContent {
            keys,
            row: list.get_chunk(0).get_row(row),
            key_cols: Arc::from(vec![0usize]),
            key_col_ids: Arc::from(vec![0i64]),
        }
    }

    /// The lookup contents are sorted by key and equal keys (by the key's collation) are
    /// kept once.
    #[test]
    fn equal_lookup_keys_are_deduplicated() {
        let sctx = session();
        let types = [ft(TypeLonglong)];
        let w = worker(&sctx, &types, &types, 1, &[bin()], &[UnspecifiedLength]);
        let rows: Vec<Vec<Datum>> = [3, 1, 3, 2, 1]
            .iter()
            .map(|&v| vec![new_int_datum(v)])
            .collect();
        let list = outer_list(&types, &rows);
        let contents = (0..5).map(|r| content(&list, r, rows[r].clone())).collect();
        let out = w.sort_and_dedup_lookup_contents(contents);
        assert_eq!(
            out.iter()
                .map(|c| c.keys[0].get_int64())
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        // A case-insensitive collation: "a" and "A" are one key.
        let ci: &'static dyn Collator = &GeneralCICollator;
        let types = [varchar("utf8mb4_general_ci")];
        let w = worker(&sctx, &types, &types, 1, &[ci], &[UnspecifiedLength]);
        let rows: Vec<Vec<Datum>> = ["b", "A", "a", "B"]
            .iter()
            .map(|&v| vec![new_string_datum(v)])
            .collect();
        let list = outer_list(&types, &rows);
        let contents = (0..4).map(|r| content(&list, r, rows[r].clone())).collect();
        let out = w.sort_and_dedup_lookup_contents(contents);
        assert_eq!(
            out.iter()
                .map(
                    |c| String::from_utf8(c.keys[0].to_string().unwrap().to_ascii_lowercase())
                        .unwrap()
                )
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
    }

    /// `compareRow` compares column by column and returns -1 / 0 / 1.
    #[test]
    fn compare_row_orders_column_by_column() {
        let sctx = session();
        let sc = sctx.vars.stmt_ctx_arc();
        let d = |v: &[i64]| v.iter().map(|&x| new_int_datum(x)).collect::<Vec<_>>();
        let c = [bin(), bin()];
        assert_eq!(compare_row(&sc, &d(&[1, 2]), &d(&[1, 3]), &c), -1);
        assert_eq!(compare_row(&sc, &d(&[2, 0]), &d(&[1, 9]), &c), 1);
        assert_eq!(compare_row(&sc, &d(&[1, 2]), &d(&[1, 2]), &c), 0);
    }

    /// A prefix index column: the lookup key is cut to the prefix length (the inner rows are
    /// read by the prefix and re-checked by the hash key), the encoded key is the full value.
    #[test]
    fn the_lookup_key_of_a_prefix_column_is_cut() {
        let sctx = session();
        let mut t = varchar("utf8mb4_bin");
        t.set_flen(10);
        let types = [t];
        let w = worker(
            &sctx,
            &types,
            &types,
            1,
            &[get_collator("utf8mb4_bin")],
            &[2],
        );
        let list = outer_list(&types, &[vec![new_string_datum("abcd")]]);
        let blob = [new_field_type(tidb_base::mysql::TypeBlob)];
        let mut encoded = vec![new_chunk_with_capacity(&blob, 1)];
        let contents = w
            .construct_lookup_content(&list, None, &mut encoded, &new_tracker(-1, -1))
            .unwrap();
        assert_eq!(contents.len(), 1);
        assert_eq!(contents[0].keys[0].to_string().unwrap(), b"ab");
        // Not cut without a prefix length.
        let w = worker(
            &sctx,
            &types,
            &types,
            1,
            &[get_collator("utf8mb4_bin")],
            &[UnspecifiedLength],
        );
        let mut encoded = vec![new_chunk_with_capacity(&blob, 1)];
        let contents = w
            .construct_lookup_content(&list, None, &mut encoded, &new_tracker(-1, -1))
            .unwrap();
        assert_eq!(contents[0].keys[0].to_string().unwrap(), b"abcd");
    }

    /// The lookup map has the inner rows without a NULL join key.
    #[test]
    fn the_lookup_map_skips_null_join_keys() {
        let sctx = session();
        let types = side_types();
        let w = worker(
            &sctx,
            &types[..1],
            &types,
            1,
            &[bin()],
            &[UnspecifiedLength],
        );
        let mut inner = new_list(side_types(), 4, 1024);
        for chk in chunks(&[&[(Some(1), 10), (None, 11), (Some(2), 12)]]) {
            inner.add(chk).unwrap();
        }
        let mut map = new_mv_map();
        w.build_lookup_map(&inner, &mut map).unwrap();
        assert_eq!(map.len(), 2);
    }

    /// The index hash join finds the outer rows of an inner row by the hash of the join
    /// keys, then compares the keys: an outer row in the same hash bucket with another key
    /// (a collision) does not join.
    #[test]
    fn a_hash_collision_does_not_join() {
        let sctx = session();
        let ctx = exec_ctx(&sctx);
        let mut case = Case::new(JoinType::InnerJoin);
        case.outer = vec![(Some(1), 100)];
        case.inner = vec![(Some(2), 200)];
        let mut task = core_task(&case, false);
        // core_task gives the inner rows matching the outer keys: put the inner row in.
        let mut inner_result = new_list(side_types(), 4, 1024);
        for chk in chunks(&[&[(Some(2), 200)]]) {
            inner_result.add(chk).unwrap();
        }
        task.lookup.inner_result = Some(inner_result);
        let mut core = new_index_hash_join_inner_core(
            case.joiner(&sctx),
            Arc::new(case.outer_ctx(&sctx)),
            Arc::new(inner_ctx()),
            Arc::clone(&ctx.stmt),
            None,
            Arc::new(AtomicBool::new(false)),
            1024,
        );
        core.build_hash_table_for_outer_result(
            &task.lookup.outer_result,
            None,
            &mut task.lookup_map,
        )
        .unwrap();
        // The outer row (key 1) also goes in the bucket of the inner row's key 2.
        let inner_row = task
            .lookup
            .inner_result
            .as_ref()
            .unwrap()
            .get_chunk(0)
            .get_row(0);
        let mut h = tidb_base::gostd::fnv::new64();
        let mut buf = [0u8; 1];
        tidb_codec::codec::hash_chunk_row(
            &sctx.vars.stmt_ctx().type_ctx(),
            &mut h,
            inner_row,
            &inner_ctx().hash_types,
            &inner_ctx().hash_cols,
            &mut buf,
        )
        .unwrap();
        use super::super::hash_table_v1::BaseHashTable as _;
        task.lookup_map.as_mut().unwrap().put(
            h.sum64(),
            RowPtr {
                chk_idx: 0,
                row_idx: 0,
            },
        );
        let out_types = case.out_types();
        let mut res = new_chunk_with_capacity(&out_types, 1024);
        let mut refs = JoinTaskRefs {
            outer_result: &task.lookup.outer_result,
            inner_result: task.lookup.inner_result.as_ref().unwrap(),
            inner_exec_done: true,
            lookup_map: task.lookup_map.as_ref().unwrap(),
            outer_row_status: &mut task.outer_row_status,
            matched_inner_row_ptrs: &mut task.matched_inner_row_ptrs,
        };
        core.reset_cursors();
        let (step, _) = core.do_join_unordered_step(&mut refs, &mut res).unwrap();
        assert_eq!(step, JoinStep::Done);
        assert_eq!(res.num_rows(), 0);
    }
}

/// An outer row the outer filter rejects is unmatched in both executors: NULL-padded by a
/// left outer join, kept by an anti semi join, dropped by the inner and semi joins.
///
/// Without a join key the planner can still build an index join: `indexJoinPathBuild`
/// accepts zero matched join keys when the next index column has a compare filter on outer
/// columns (`index_join_path.go:268-286`), e.g. `tj1 LEFT JOIN ti1 ON ti1.a = 1 AND
/// ti1.b > tj1.b AND tj1.c > 5` with an index `ti1(a, b)`; `tj1.c > 5` is the outer filter.
/// A rejected row's encoded lookup key is a NULL, whose bytes are empty, and so is every
/// inner row's key without join keys: Go v8.5.8's `IndexLookUpJoin` joins the rejected row
/// with every inner row (#770). tidb-rs treats it as unmatched, as `IndexNestedLoopHashJoin`
/// does (ruling R53, constitution art. 9.3: a reproduced wrong-rows bug where another Go
/// path is correct). With a join key, a rejected row whose key matches an inner row is
/// unmatched too (unchanged from Go). The left outer semi joins are a boundary stub of the
/// joiners (hash join, D12.6, VS-Subquery) and are not covered here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outer_row_rejected_by_the_outer_filter_is_unmatched_with_and_without_join_keys() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    for no_join_keys in [true, false] {
        for jt in ALL_TYPES {
            for (concurrency, batch) in [(1, 25000), (2, 1)] {
                let mut case = Case::new(jt);
                case.no_join_keys = no_join_keys;
                // The outer filter `v > 5` rejects (1,1) and (3,2); the key of (1,1) has an
                // inner row.
                case.outer = vec![(Some(1), 1), (Some(2), 10), (Some(3), 2), (Some(4), 20)];
                case.inner = vec![(Some(1), 70), (Some(2), 80), (Some(5), 50)];
                case.outer_filter_gt = Some(5);
                case.outer_chunk_rows = 2;
                case.concurrency = concurrency;
                case.max_batch_size = batch;
                let expected = case.expected();
                if jt == JoinType::LeftOuterJoin {
                    let want = if no_join_keys {
                        s(&[
                            "1,1,NULL,NULL",
                            "2,10,1,70",
                            "2,10,2,80",
                            "2,10,5,50",
                            "3,2,NULL,NULL",
                            "4,20,1,70",
                            "4,20,2,80",
                            "4,20,5,50",
                        ])
                    } else {
                        s(&[
                            "1,1,NULL,NULL",
                            "2,10,2,80",
                            "3,2,NULL,NULL",
                            "4,20,NULL,NULL",
                        ])
                    };
                    assert_eq!(expected, want, "the nested loop result");
                }
                let what = format!(
                    "{jt:?} no join keys {no_join_keys} concurrency {concurrency} batch {batch}"
                );
                let mut b = build_lookup_join(&sctx, &case);
                b.e.open(&ctx).await.unwrap();
                let (rows, err) = run(&ctx, &mut b.e).await;
                assert!(err.is_none(), "lookup {what}: {err:?}");
                assert_result(&rows, &expected, true, &format!("lookup {what}"));
                b.e.close().await.unwrap();
                for keep_outer_order in [false, true] {
                    case.keep_outer_order = keep_outer_order;
                    let mut b = build_hash_join(&sctx, &case);
                    b.e.open(&ctx).await.unwrap();
                    let (rows, err) = run(&ctx, &mut b.e).await;
                    let what = format!("hash {what} keep order {keep_outer_order}");
                    assert!(err.is_none(), "{what}: {err:?}");
                    assert_result(&rows, &expected, keep_outer_order, &what);
                    b.e.close().await.unwrap();
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// The final zero-and-detach of the tracker (the executor and its tasks hold shares).
// ---------------------------------------------------------------------------------------

/// One of the shells: the index lookup join, or the index hash join without or with
/// `KeepOuterOrder`.
#[derive(Clone, Copy, Debug)]
enum Shell {
    Lookup,
    Hash { keep_outer_order: bool },
}

const SHELLS: [Shell; 3] = [
    Shell::Lookup,
    Shell::Hash {
        keep_outer_order: false,
    },
    Shell::Hash {
        keep_outer_order: true,
    },
];

/// Either shell as an executor, with its test accessors.
enum Join {
    Lookup(IndexLookUpJoin),
    Hash(IndexNestedLoopHashJoin),
}

impl Join {
    fn exec(&mut self) -> &mut dyn Executor {
        match self {
            Join::Lookup(e) => e,
            Join::Hash(e) => e,
        }
    }

    fn last_owner_gone(&self) -> tokio::sync::oneshot::Receiver<()> {
        match self {
            Join::Lookup(e) => e.last_owner_gone(),
            Join::Hash(e) => e.last_owner_gone(),
        }
    }

    /// The executor's tracker (made by `Open`).
    fn mem_tracker(&self) -> Arc<Tracker> {
        let t = match self {
            Join::Lookup(e) => e.mem_tracker_for_test(),
            Join::Hash(e) => e.lookup.mem_tracker_for_test(),
        };
        Arc::clone(t.expect("an opened join"))
    }

    fn shares(&self) -> usize {
        match self {
            Join::Lookup(e) => e.final_detach_shares_for_test(),
            Join::Hash(e) => e.final_detach_shares_for_test(),
        }
    }

    fn pending_tasks(&self) -> usize {
        match self {
            Join::Lookup(e) => e.pending_tasks_for_test(),
            Join::Hash(e) => e.pending_tasks_for_test(),
        }
    }

    /// Starts the workers on the pool, as when there is work for several of them: a test that
    /// blocks a worker's thread must not block the caller's.
    fn start_workers_away(&mut self, ctx: &ExecCtx) {
        match self {
            Join::Lookup(e) => e.start_workers_away_for_test(ctx, 1024),
            Join::Hash(e) => e.start_workers_away_for_test(ctx, 1024),
        }
    }
}

fn build_shell(sctx: &MockSession, case: &Case, shell: Shell) -> Built<Join> {
    match shell {
        Shell::Lookup => {
            let b = build_lookup_join(sctx, case);
            Built {
                e: Join::Lookup(b.e),
                outer: b.outer,
                inner: b.inner,
            }
        }
        Shell::Hash { keep_outer_order } => {
            let mut case = case.clone();
            case.keep_outer_order = keep_outer_order;
            let b = build_hash_join(sctx, &case);
            Built {
                e: Join::Hash(b.e),
                outer: b.outer,
                inner: b.inner,
            }
        }
    }
}

/// Several outer tasks, each looked up by several inner workers.
fn many_tasks_case() -> Case {
    let mut case = Case::new(JoinType::InnerJoin);
    case.outer = (0..600).map(|i| (Some(i % 100), i)).collect();
    case.inner = (0..300).map(|i| (Some(i % 100), -i)).collect();
    case.outer_chunk_rows = 32;
    case.inner_chunk_rows = 16;
    case.concurrency = 3;
    case.max_batch_size = 64;
    case
}

/// The statement's tracker.
fn stmt_tracker(sctx: &MockSession) -> Arc<Tracker> {
    sctx.vars.stmt_ctx().mem_tracker.clone().unwrap()
}

/// The final zero-and-detach has run: nothing is left on the statement's tracker or the
/// join's, and the join's tracker is no longer a child of the statement's.
fn assert_zeroed_and_detached(sctx: &MockSession, mem: &Arc<Tracker>, what: &str) {
    let stmt = stmt_tracker(sctx);
    assert_eq!(
        stmt.bytes_consumed(),
        0,
        "{what}: bytes left on the statement tracker"
    );
    assert_eq!(
        mem.bytes_consumed(),
        0,
        "{what}: bytes left on the join tracker"
    );
    assert!(
        !is_attached(&stmt, mem),
        "{what}: the join tracker is still attached"
    );
}

/// The bytes on the inner workers' trackers (children of the join's).
fn inner_worker_bytes(mem: &Arc<Tracker>) -> i64 {
    mem.get_children_for_test()
        .iter()
        .filter(|t| t.label() == tidb_memory::tracker::LabelForIndexJoinInnerWorker)
        .map(|t| t.bytes_consumed())
        .sum()
}

/// Starts the join's tasks: polls its first `Next` until it first waits (or returns), then
/// drops that call. The tasks run on; the executor is free again.
async fn start_tasks(ctx: &ExecCtx, e: &mut Join) {
    let e = e.exec();
    let mut chk = exec::new_first_chunk(e);
    let _ = poll_until_suspension(Box::pin(exec::next(ctx, e, &mut chk)), 1).await;
}

/// Drop-at-every-`.await` safety net for both shells: dropping the join at any suspension
/// point aborts its tasks, drops the outer child, zeroes and detaches the tracker once the
/// last of the executor and its tasks is gone, and preserves an in-flight `SqlKiller`
/// signal. A statement that runs to its end closes the join: the lookup join's `Close`
/// leaves its tracker attached (Go's `e.memTracker = nil`), the hash join's drop detaches
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_at_every_await_zeroes_memory_and_preserves_killer() {
    for shell in SHELLS {
        let mut completed = false;
        for max_polls in 1..=4096 {
            let sctx = session_with(32, 32);
            let ctx = exec_ctx(&sctx);
            let killer = sctx.sql_killer();
            let mut case = many_tasks_case();
            case.outer = (0..3000).map(|i| (Some(i % 100), i)).collect();
            let b = build_shell(&sctx, &case, shell);
            let outer = b.outer.clone();
            let mut e = b.e;
            let gone = e.last_owner_gone();
            let tracker = Arc::new(parking_lot::Mutex::new(None));
            let tracker_ref = Arc::clone(&tracker);
            let killer_ref = Arc::clone(&killer);
            let fut = Box::pin(async move {
                exec::open(&ctx, e.exec()).await?;
                *tracker_ref.lock() = Some(e.mem_tracker());
                let mut chk = exec::new_first_chunk(e.exec());
                let mut rows = 0usize;
                loop {
                    // Half way through (9000 rows in all), the statement is killed.
                    if rows >= 4500 {
                        killer_ref.send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
                    }
                    exec::next(&ctx, e.exec(), &mut chk).await?;
                    if chk.num_rows() == 0 {
                        break;
                    }
                    rows += chk.num_rows();
                }
                exec::close(e.exec()).await
            });

            let finished = poll_until_suspension(fut, max_polls).await;
            // The executor is gone; wait until the last of its tasks is too (its future
            // dropped) and the final zero-and-detach has run.
            wait_last_owner_gone(gone).await;
            let what = format!("{shell:?} max_polls={max_polls}");
            assert!(
                outer.dropped.load(Ordering::SeqCst),
                "{what}: the outer child leaked"
            );
            let stmt = stmt_tracker(&sctx);
            assert_eq!(stmt.bytes_consumed(), 0, "{what}: join memory leaked");
            let closed = matches!(finished, Some(Ok(())));
            if let Some(mem) = tracker.lock().take() {
                if closed && matches!(shell, Shell::Lookup) {
                    assert_eq!(mem.bytes_consumed(), 0, "{what}");
                    assert!(
                        is_attached(&stmt, &mem),
                        "{what}: Close detached the tracker"
                    );
                } else {
                    assert_zeroed_and_detached(&sctx, &mem, &what);
                }
            }
            if killer.get_kill_signal() != 0 {
                assert_eq!(
                    killer.get_kill_signal(),
                    tidb_memory::sqlkiller::QueryInterrupted,
                    "{what}"
                );
            }
            if let Some(res) = finished {
                assert!(
                    res.is_ok()
                        || tidb_base::dbterror::exeerrors::ErrQueryInterrupted
                            .equal(res.as_ref().unwrap_err()),
                    "{what}: {res:?}"
                );
                completed = true;
                break;
            }
        }
        assert!(
            completed,
            "{shell:?}: expected the join future to finish within 4096 suspensions"
        );
    }
}

/// Which task a test blocks inside a poll: the outer worker (in the outer child's first
/// `Next`), or an inner worker (in its inner executor's first `Next`, after the task's
/// lookup contents were charged to the worker's tracker).
#[derive(Clone, Copy, Debug)]
enum Blocked {
    OuterWorker,
    InnerWorker,
}

/// A cancelled statement while one task is in the middle of a poll on another thread (it is
/// inside a child's `Next`, which `abort()` cannot stop): the tracker stays attached until
/// that task's future is dropped. The child dropped with that future still sees the tracker
/// attached: the task's share goes after its future. A blocked inner worker zeroes its
/// tracker when its future is dropped (the deferred reset of `handleTask`); that record
/// reaches the statement's tracker before the guard runs, so nothing is left anywhere.
async fn dropped_while_a_task_is_inside_a_poll(shell: Shell, blocked: Blocked) {
    let what = format!("{shell:?} {blocked:?}");
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let stmt = stmt_tracker(&sctx);
    let gate = Arc::new(Gate::default());
    let mut case = Case::new(JoinType::InnerJoin);
    case.concurrency = 2;
    if let Blocked::OuterWorker = blocked {
        case.outer_gate = Some((1, Arc::clone(&gate)));
    }
    let b = build_shell(&sctx, &case, shell);
    if let Blocked::InnerWorker = blocked {
        *b.inner.gate.lock() = Some(Arc::clone(&gate));
    }
    let (outer, inner) = (b.outer.clone(), Arc::clone(&b.inner));
    let mut e = b.e;
    let gone = e.last_owner_gone();
    exec::open(&ctx, e.exec()).await.unwrap();
    let mem = e.mem_tracker();
    outer.drop_watch.watch(&stmt, &mem);
    let _open_gate = OpenOnDrop(Arc::clone(&gate));
    e.start_workers_away(&ctx);
    // `Next` waits for a result; the blocked task stops at the gate.
    // The statement is cancelled there: its future, with the executor, is dropped.
    let stmt_task = tokio::spawn(async move {
        let mut chk = exec::new_first_chunk(e.exec());
        let _ = exec::next(&ctx, e.exec(), &mut chk).await;
        e
    });
    gate.wait_entered().await;
    let watched = match blocked {
        Blocked::OuterWorker => outer.clone(),
        Blocked::InnerWorker => {
            let f = inner
                .gated
                .lock()
                .clone()
                .expect("the gated inner executor");
            f.drop_watch.watch(&stmt, &mem);
            assert!(
                inner_worker_bytes(&mem) > 0,
                "{what}: the lookup contents are not charged"
            );
            f
        }
    };
    stmt_task.abort();
    let Err(err) = stmt_task.await else {
        panic!("{what}: the statement ended by itself");
    };
    assert!(err.is_cancelled());
    assert!(
        is_attached(&stmt, &mem),
        "{what}: detached while a task is inside a poll"
    );
    // Let the runtime drop the other aborted tasks (idle at an `.await`) first, so that the
    // blocked task most likely holds the last share: this only sharpens the check of its
    // drop order below; every assertion holds whatever the order.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    gate.open();
    wait_last_owner_gone(gone).await;
    assert!(outer.dropped.load(Ordering::SeqCst), "{what}");
    assert!(!outer.closed.load(Ordering::SeqCst), "{what}");
    assert!(watched.dropped.load(Ordering::SeqCst), "{what}");
    assert_eq!(
        watched.drop_watch.attached_at_drop(),
        Some(true),
        "{what}: the blocked task's share went before its future"
    );
    assert_zeroed_and_detached(&sctx, &mem, &what);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_while_the_outer_worker_is_inside_a_poll_detaches_after_it() {
    for shell in SHELLS {
        dropped_while_a_task_is_inside_a_poll(shell, Blocked::OuterWorker).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_while_an_inner_worker_is_inside_a_poll_detaches_after_it() {
    for shell in SHELLS {
        dropped_while_a_task_is_inside_a_poll(shell, Blocked::InnerWorker).await;
    }
}

/// Every task holds a share of the guard of the final zero-and-detach while it lives (and,
/// once it has ended, in its value until `Close` takes it back). With every task parked, the
/// shares are counted exactly: a task kind that did not take its share is caught. The outer
/// worker blocks in the outer child, first before it has sent a task, when no inner worker has
/// started, then after one task of two chunks, which one inner worker took.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_task_holds_a_share_of_the_final_detach() {
    for shell in SHELLS {
        for (gate_at, inner_workers) in [(1, 0), (3, 1)] {
            let what = format!("{shell:?} gate_at={gate_at}");
            let sctx = session();
            let ctx = exec_ctx(&sctx);
            let gate = Arc::new(Gate::default());
            let mut case = many_tasks_case();
            case.outer_gate = Some((gate_at, Arc::clone(&gate)));
            let mut e = build_shell(&sctx, &case, shell).e;
            let gone = e.last_owner_gone();
            exec::open(&ctx, e.exec()).await.unwrap();
            let mem = e.mem_tracker();
            assert_eq!(e.shares(), 1, "{what}: shares before `Next`");
            let _open_gate = OpenOnDrop(Arc::clone(&gate));
            e.start_workers_away(&ctx);
            gate.wait_entered().await;
            let outer_worker = 1;
            assert_eq!(
                e.pending_tasks(),
                outer_worker + inner_workers,
                "{what}: tasks started"
            );
            let executor = 1;
            // For the inner workers that the outer worker may start.
            let starter = 1;
            assert_eq!(
                e.shares(),
                executor + outer_worker + starter + inner_workers,
                "{what}: a task kind does not hold its share"
            );
            gate.open();
            drop(e);
            wait_last_owner_gone(gone).await;
            assert_zeroed_and_detached(&sctx, &mem, &what);
        }
    }
}

/// A join with a few outer rows runs in the caller's own task; with work for several inner
/// workers, or one large task, they run on the pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_join_stays_in_the_callers_task() {
    let one_task = |rows: i64| {
        let mut case = Case::new(JoinType::InnerJoin);
        case.outer = (0..rows).map(|i| (Some(i % 100), i)).collect();
        case
    };
    for shell in SHELLS {
        // The outer worker moves to the pool when it suspends. If the inner workers were fast it
        // might never do so; here the child suspends once, after the second task was sent.
        let mut many_tasks = many_tasks_case();
        let open_gate = Arc::new(Gate::default());
        open_gate.open();
        many_tasks.outer_gate = Some((10, open_gate));
        for (name, case, pool) in [
            ("a few rows", Case::new(JoinType::InnerJoin), false),
            ("the largest small task", one_task(128), false),
            ("a large task", one_task(129), true),
            ("many tasks", many_tasks, true),
        ] {
            let what = format!("{shell:?}, {name}");
            let sctx = session();
            let ctx = exec_ctx(&sctx);
            let expected = case.expected();
            let mut b = build_shell(&sctx, &case, shell);
            exec::open(&ctx, b.e.exec()).await.unwrap();
            let (rows, err) = run(&ctx, b.e.exec()).await;
            assert!(err.is_none(), "{what}: {err:?}");
            exec::close(b.e.exec()).await.unwrap();
            assert_result(&rows, &expected, false, &what);
            assert_eq!(b.e.pending_tasks(), 0, "{what}");
            assert!(b.outer.closed.load(Ordering::SeqCst), "{what}");
            let inner_on_pool = b
                .inner
                .built
                .lock()
                .iter()
                .any(|f| f.on_pool.load(Ordering::SeqCst));
            assert_eq!(inner_on_pool, pool, "{what}: inner side");
            // The outer child of one large task is read to its end in one poll, still at home.
            if name != "a large task" {
                assert_eq!(
                    b.outer.on_pool.load(Ordering::SeqCst),
                    pool,
                    "{what}: outer side"
                );
            }
        }
    }
}

/// Dropped after `Open`, before any task starts: the outer child goes with the executor's
/// other fields (for the hash join, with the embedded lookup join), before the executor's
/// share (its last field), so it still sees the tracker attached; then the guard zeroes and
/// detaches the tracker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_before_its_tasks_start_detaches_after_its_fields() {
    for shell in SHELLS {
        let what = format!("{shell:?}");
        let sctx = session();
        let ctx = exec_ctx(&sctx);
        let b = build_shell(&sctx, &many_tasks_case(), shell);
        let outer = b.outer.clone();
        let mut e = b.e;
        let gone = e.last_owner_gone();
        exec::open(&ctx, e.exec()).await.unwrap();
        let mem = e.mem_tracker();
        mem.consume(100).unwrap();
        outer.drop_watch.watch(&stmt_tracker(&sctx), &mem);
        drop(e);
        wait_last_owner_gone(gone).await;
        assert!(outer.dropped.load(Ordering::SeqCst), "{what}");
        assert_eq!(
            outer.drop_watch.attached_at_drop(),
            Some(true),
            "{what}: the executor's share went before its outer child"
        );
        assert_zeroed_and_detached(&sctx, &mem, &what);
    }
}

/// A statement that returns early, without `Close`, while the tasks run: after an error of
/// the outer child or of the inner side (returned with `?`), and after the first chunk. The
/// guard runs once the last task is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_on_an_error_or_early_return_detaches_after_its_last_task() {
    for shell in SHELLS {
        for (outer_err, inner_err) in [(Some(2), None), (None, Some(1)), (None, None)] {
            let what = format!("{shell:?} outer_err={outer_err:?} inner_err={inner_err:?}");
            let sctx = session_with(32, 32);
            let ctx = exec_ctx(&sctx);
            let mut case = many_tasks_case();
            case.outer_err_at = outer_err;
            case.inner_err_at = inner_err;
            let b = build_shell(&sctx, &case, shell);
            let outer = b.outer.clone();
            let mut e = b.e;
            let gone = e.last_owner_gone();
            exec::open(&ctx, e.exec()).await.unwrap();
            let mem = e.mem_tracker();
            // The statement's future: it returns on the first error or after the first
            // chunk, dropping the executor without `Close`.
            let early = outer_err.is_none() && inner_err.is_none();
            let res: Result<usize, Error> = async move {
                let mut chk = exec::new_first_chunk(e.exec());
                loop {
                    exec::next(&ctx, e.exec(), &mut chk).await?;
                    if early || chk.num_rows() == 0 {
                        return Ok(chk.num_rows());
                    }
                }
            }
            .await;
            match (outer_err, inner_err) {
                (None, None) => assert!(res.unwrap() > 0, "{what}"),
                (Some(_), _) => assert_eq!(res.unwrap_err().to_string(), "mock outer error"),
                (_, Some(_)) => assert_eq!(res.unwrap_err().to_string(), "mock inner error"),
            }
            wait_last_owner_gone(gone).await;
            assert!(outer.dropped.load(Ordering::SeqCst), "{what}");
            assert!(!outer.closed.load(Ordering::SeqCst), "{what}");
            assert_zeroed_and_detached(&sctx, &mem, &what);
        }
    }
}

/// `Close` joins the tasks. The lookup join's `Close` drops its tracker and leaves it
/// attached (Go's `e.memTracker = nil`): its guard is let go without running, and the drop
/// does not detach the tracker either; a re-`Open` makes a new tracker and guard, which the
/// drop runs. The hash join's `Close` does not detach its tracker (as in Go); its drop
/// runs the zero-and-detach.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_then_drop() {
    for shell in SHELLS {
        for inner_err in [None, Some(1)] {
            let what = format!("{shell:?} inner_err={inner_err:?}");
            let sctx = session_with(32, 32);
            let ctx = exec_ctx(&sctx);
            let stmt = stmt_tracker(&sctx);
            let mut case = many_tasks_case();
            case.inner_err_at = inner_err;
            let b = build_shell(&sctx, &case, shell);
            let outer = b.outer.clone();
            let mut e = b.e;
            let gone = e.last_owner_gone();
            exec::open(&ctx, e.exec()).await.unwrap();
            let mem = e.mem_tracker();
            let (_, err) = run(&ctx, e.exec()).await;
            assert_eq!(err.is_some(), inner_err.is_some(), "{what}: {err:?}");
            exec::close(e.exec()).await.unwrap();
            assert_eq!(e.pending_tasks(), 0, "{what}");
            assert!(outer.closed.load(Ordering::SeqCst), "{what}");
            assert!(
                is_attached(&stmt, &mem),
                "{what}: Close detached the tracker"
            );
            match shell {
                Shell::Lookup => {
                    // The guard went with `Close`.
                    wait_last_owner_gone(gone).await;
                    assert_eq!(e.shares(), 0, "{what}");
                    assert!(is_attached(&stmt, &mem), "{what}: the guard ran at Close");
                    // A new run: a new tracker and guard, released by the drop.
                    let gone = e.last_owner_gone();
                    exec::open(&ctx, e.exec()).await.unwrap();
                    let mem2 = e.mem_tracker();
                    assert!(!Arc::ptr_eq(&mem, &mem2), "{what}");
                    start_tasks(&ctx, &mut e).await;
                    drop(e);
                    wait_last_owner_gone(gone).await;
                    assert_eq!(mem2.bytes_consumed(), 0, "{what}");
                    assert!(
                        !is_attached(&stmt, &mem2),
                        "{what}: the new tracker is attached"
                    );
                    // The old tracker keeps what Close left on it (an error leaves tasks
                    // that were never joined), as in Go.
                    assert!(
                        is_attached(&stmt, &mem),
                        "{what}: the drop detached the old tracker"
                    );
                    assert_eq!(stmt.bytes_consumed(), mem.bytes_consumed(), "{what}");
                }
                Shell::Hash { .. } => {
                    drop(e);
                    wait_last_owner_gone(gone).await;
                    assert_zeroed_and_detached(&sctx, &mem, &what);
                }
            }
        }
    }
}

/// A re-`Open` after `Close` (an `Apply` re-opens its inner side once per outer row) keeps
/// the tracker attached to the statement's: the hash join reuses its tracker and its guard
/// (a new guard would drop the old one, which no task holds any more, and detach the
/// tracker `Open` has just attached again); the lookup join makes a new tracker and guard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reopen_after_close_keeps_the_tracker_attached() {
    for shell in SHELLS {
        let what = format!("{shell:?}");
        let sctx = session_with(32, 32);
        let ctx = exec_ctx(&sctx);
        let stmt = stmt_tracker(&sctx);
        let case = many_tasks_case();
        let b = build_shell(&sctx, &case, shell);
        let mut e = b.e;
        exec::open(&ctx, e.exec()).await.unwrap();
        let _ = run(&ctx, e.exec()).await;
        exec::close(e.exec()).await.unwrap();
        exec::open(&ctx, e.exec()).await.unwrap();
        let mem = e.mem_tracker();
        assert!(
            is_attached(&stmt, &mem),
            "{what}: re-Open left the tracker detached"
        );
        let (_, err) = run(&ctx, e.exec()).await;
        assert!(err.is_none(), "{what}");
        exec::close(e.exec()).await.unwrap();
        assert!(is_attached(&stmt, &mem), "{what}: second run detached");
    }
}

// ---------------------------------------------------------------------------------------
// The yield points between the phases of an inner task (#792, spec §4.2).
// ---------------------------------------------------------------------------------------

/// A runtime of one worker thread whose time slice is `quantum`: with `Duration::ZERO` every
/// checkpoint yields, with a long one none does.
fn runtime_with_quantum(quantum: Duration) -> Runtime {
    Runtime::new(RuntimeConfig {
        worker_threads: 1,
        slice: SliceConfig {
            quantum,
            ..SliceConfig::default()
        },
        ..RuntimeConfig::default()
    })
    .unwrap()
}

/// Counts the polls of a future (in `polls`).
struct CountPolls<F> {
    fut: Pin<Box<F>>,
    polls: Arc<AtomicUsize>,
}

impl<F: Future> Future for CountPolls<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        self.fut.as_mut().poll(cx)
    }
}

/// The polls of an inner task (counted from 1) at which something happened.
#[derive(Default)]
struct PhasePolls {
    /// The poll that is running (the counter of [`CountPolls`]).
    now: Arc<AtomicUsize>,
    /// The poll in which the inner reader was built.
    built: AtomicUsize,
    /// The poll in which the inner reader was closed (the last step of reading it).
    closed: Arc<AtomicUsize>,
}

/// The mock inner side, recording in which poll of the inner task it builds the reader and
/// the reader is closed.
struct PollProbe {
    inner: Arc<MockInner>,
    polls: Arc<PhasePolls>,
}

impl IndexJoinExecutorBuilder for PollProbe {
    fn build_executor_for_index_join<'a>(
        &'a self,
        ctx: &'a ExecCtx,
        lookup_contents: &'a [IndexJoinLookUpContent<'a>],
        index_ranges: &'a mut [Range],
        key_off2_idx_off: &'a [isize],
        cwc: Option<&'a mut ColWithCmpFuncManager>,
        st: &'a EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&'a Arc<Tracker>>,
        interrupt_signal: &'a Arc<AtomicBool>,
    ) -> BoxFuture<'a, Result<Box<dyn Executor>, Error>> {
        Box::pin(async move {
            let polls = &self.polls;
            polls
                .built
                .store(polls.now.load(Ordering::SeqCst), Ordering::SeqCst);
            let e = self
                .inner
                .build_executor_for_index_join(
                    ctx,
                    lookup_contents,
                    index_ranges,
                    key_off2_idx_off,
                    cwc,
                    st,
                    can_reorder_handles,
                    mem_tracker,
                    interrupt_signal,
                )
                .await?;
            Ok(Box::new(CloseProbe {
                inner: e,
                now: Arc::clone(&polls.now),
                closed: Arc::clone(&polls.closed),
            }) as Box<dyn Executor>)
        })
    }
}

/// An inner reader that records in which poll it is closed.
struct CloseProbe {
    inner: Box<dyn Executor>,
    now: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl Executor for CloseProbe {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.CloseProbe"
    }

    fn base(&self) -> &BaseExecutorV2 {
        self.inner.base()
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        self.inner.base_mut()
    }
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.inner.open(ctx).await
    }
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        self.inner.next(ctx, req).await
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.closed
            .store(self.now.load(Ordering::SeqCst), Ordering::SeqCst);
        self.inner.close().await
    }
}

/// Handles one task of the lookup join (all the outer rows) with an inner worker in a task
/// of a runtime with time slice `quantum`; returns the polls of `handleTask` at which the
/// inner reader was built and closed, and the number of polls in all.
fn inner_task_polls(quantum: Duration) -> (usize, usize, usize) {
    let rt = runtime_with_quantum(quantum);
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let case = Case::new(JoinType::InnerJoin);
    let mut b = build_lookup_join(&sctx, &case);
    let inner = Arc::clone(&b.inner);
    let expected_inner_rows = case
        .inner
        .iter()
        .filter(|(k, _)| k.is_some_and(|k| case.outer.iter().any(|(o, _)| *o == Some(k))))
        .count();
    rt.block_on(async move {
        b.e.open(&ctx).await.unwrap();
        let mut ow = b.e.new_outer_worker(1024).unwrap();
        let mut task = ow.build_task(&ctx).await.unwrap().expect("outer rows");
        let mut iw = b.e.new_inner_worker(&ctx).unwrap();
        let polls = Arc::new(PhasePolls::default());
        iw.reader_builder = Arc::new(PollProbe {
            inner,
            polls: Arc::clone(&polls),
        });
        let (_cancel_tx, cancel) = new_finish_ch();
        CountPolls {
            fut: Box::pin(iw.handle_task(&ctx, &cancel, &mut task)),
            polls: Arc::clone(&polls.now),
        }
        .await
        .unwrap();
        assert_eq!(
            task.inner_result.as_ref().map(|r| r.len()),
            Some(expected_inner_rows),
            "the inner rows of the task were read"
        );
        assert!(!task.lookup_map.is_empty(), "the lookup map was built");
        drop(ow);
        (
            polls.built.load(Ordering::SeqCst),
            polls.closed.load(Ordering::SeqCst),
            polls.now.load(Ordering::SeqCst),
        )
    })
}

/// The inner worker of the lookup join yields before each synchronous phase of a task once
/// its time slice is used up (#792): the lookup contents are built in the second poll (the
/// first yields: the previous task's lookup map ran in it), the inner reader in the third,
/// and the lookup map in a poll after the one that read the inner reader to its end and
/// closed it. With a time slice that is never used up the whole task runs in one poll: the
/// yield points cost nothing then.
#[test]
fn inner_worker_yields_before_each_phase_of_a_task() {
    let (built, closed, total) = inner_task_polls(Duration::ZERO);
    assert_eq!(
        built, 3,
        "a yield before the lookup contents and before the reader"
    );
    assert!(closed > built, "the reader was read after it was built");
    assert_eq!(total, closed + 1, "a yield before the lookup map");

    let (built, closed, total) = inner_task_polls(Duration::from_secs(3600));
    assert_eq!(
        (built, closed, total),
        (1, 1, 1),
        "no yield inside the time slice"
    );
}

/// Both shells, every joiner, several tasks and inner workers, on an `ExecPool` whose every
/// checkpoint yields (the outer and inner workers run in its instrumented tasks, so every
/// yield point between the phases suspends): the results, the outer order and the memory are
/// as without the yields.
#[test]
fn both_shells_are_correct_when_every_yield_point_suspends() {
    let rt = runtime_with_quantum(Duration::ZERO);
    let pool = rt.pool().clone();
    let sctx = session_with(32, 32);
    let mut ctx = exec_ctx(&sctx);
    ctx.pool = Some(pool);
    let mut runs = Vec::new();
    for shell in SHELLS {
        for jt in ALL_TYPES {
            let mut case = many_tasks_case();
            case.join_type = jt;
            let expected = case.expected();
            let in_order = !matches!(
                shell,
                Shell::Hash {
                    keep_outer_order: false
                }
            );
            runs.push((
                format!("{shell:?} {jt:?}"),
                build_shell(&sctx, &case, shell),
                expected,
                in_order,
            ));
        }
    }
    rt.block_on(async move {
        for (what, b, expected, in_order) in runs {
            let mut e = b.e;
            exec::open(&ctx, e.exec()).await.unwrap();
            let mem = e.mem_tracker();
            let (rows, err) = run(&ctx, e.exec()).await;
            assert!(err.is_none(), "{what}: {err:?}");
            assert_result(&rows, &expected, in_order, &what);
            exec::close(e.exec()).await.unwrap();
            assert_eq!(e.pending_tasks(), 0, "{what}");
            assert!(b.outer.closed.load(Ordering::SeqCst), "{what}");
            assert_eq!(inner_worker_bytes(&mem), 0, "{what}");
        }
    });
}

// ---------------------------------------------------------------------------------------
// IndexLookUpMergeJoin (D12.7 close-out)
// ---------------------------------------------------------------------------------------

fn build_merge_join(
    sctx: &MockSession,
    case: &Case,
    desc: bool,
    need_outer_sort: bool,
) -> Built<super::index_lookup_merge_join::IndexLookUpMergeJoin> {
    use tidb_expression::builtin_compare::CompareFunc;
    use tidb_expression::column::Column;
    use tidb_expression::expression::Expr;

    use super::index_lookup_merge_join::{
        IndexLookUpMergeJoinParts, InnerMergeCtx, OuterMergeCtx, new_index_look_up_merge_join,
    };

    let outer_batches = case
        .outer
        .chunks(case.outer_chunk_rows)
        .flat_map(|c| chunks(&[c]))
        .collect();
    let mut outer = source(sctx, outer_batches, case.outer_err_at, 1);
    outer.gate = case.outer_gate.clone();
    let outer_flags = outer.flags.clone();

    let mut inner_rows = case.inner.clone();
    inner_rows.sort_by(|a, b| {
        let ord = a.0.cmp(&b.0);
        if desc { ord.reverse() } else { ord }
    });
    let inner = Arc::new(MockInner {
        base: parking_lot::Mutex::new(
            source(sctx, Vec::new(), None, 2)
                .base
                .clone_without_children(),
        ),
        rows: inner_rows,
        chunk_rows: case.inner_chunk_rows,
        calls: AtomicUsize::new(0),
        err_at: case.inner_err_at,
        panic_at: case.inner_panic_at,
        built: parking_lot::Mutex::new(Vec::new()),
        gate: parking_lot::Mutex::new(None),
        gated: parking_lot::Mutex::new(None),
    });

    let base = new_base_executor(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(schema_of(&case.out_types())),
        3,
        vec![Box::new(outer)],
    );
    let key_col = Arc::new(Column {
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        unique_id: 1,
        id: 1,
        index: 0,
        ..Default::default()
    });
    let key_expr = Expr::Column((*key_col).clone()).into_ref();
    let outer_ctx = case.outer_ctx(sctx);
    let concurrency = case.concurrency.max(1);
    let joiners = (0..concurrency).map(|_| case.joiner(sctx)).collect();

    let e = new_index_look_up_merge_join(IndexLookUpMergeJoinParts {
        base,
        outer_merge_ctx: OuterMergeCtx {
            row_types: side_types(),
            join_keys: vec![Arc::clone(&key_col)],
            join_key_exprs: vec![Arc::clone(&key_expr)],
            key_cols: vec![0],
            filter: outer_ctx.filter,
            need_outer_sort,
            compare_funcs: vec![CompareFunc::Int],
        },
        inner_merge_ctx: InnerMergeCtx {
            reader_builder: Arc::clone(&inner) as Arc<dyn IndexJoinExecutorBuilder>,
            row_types: side_types(),
            join_keys: vec![key_col],
            join_key_exprs: vec![key_expr],
            key_cols: Arc::from(vec![0usize]),
            key_col_ids: Arc::from(vec![3i64]),
            key_collators: vec![get_collator("binary")],
            compare_funcs: vec![CompareFunc::Int],
            col_lens: vec![UnspecifiedLength],
            desc,
            key_off2_key_off_order_by_idx: vec![0],
        },
        joiners,
        is_outer_join: case.join_type.is_outer_join(),
        index_ranges: Vec::new(),
        key_off2_idx_off: vec![0],
        last_col_helper: None,
        concurrency,
        max_batch_size: case.max_batch_size,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_join_all_joiners_asc_and_desc_sorted_and_unsorted_outer() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    for jt in ALL_TYPES {
        for desc in [false, true] {
            for need_outer_sort in [false, true] {
                for (concurrency, batch) in [(1, 25000), (3, 2)] {
                    let mut case = Case::new(jt);
                    if !need_outer_sort {
                        case.outer.sort_by(|a, b| {
                            let ord = a.0.cmp(&b.0);
                            if desc { ord.reverse() } else { ord }
                        });
                    }
                    case.concurrency = concurrency;
                    case.max_batch_size = batch;
                    let expected = case.expected();
                    let mut b = build_merge_join(&sctx, &case, desc, need_outer_sort);
                    b.e.open(&ctx).await.unwrap();
                    let (rows, err) = run(&ctx, &mut b.e).await;
                    let what = format!(
                        "{jt:?} desc={desc} sort={need_outer_sort} conc={concurrency} batch={batch}"
                    );
                    assert!(err.is_none(), "{what}: {err:?}");
                    // When `need_outer_sort` sorts within a task, output matches multiset; when
                    // outer is already ordered, exact order is preserved.
                    assert_result(&rows, &expected, !need_outer_sort, &what);
                    b.e.close().await.unwrap();
                    assert!(b.outer.closed.load(Ordering::SeqCst), "{what}");
                    for f in b.inner.built.lock().iter() {
                        assert!(f.closed.load(Ordering::SeqCst), "{what}");
                    }
                    assert_eq!(b.e.joiners.len(), concurrency, "{what}: joiners returned");
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_join_small_chunks_and_multi_chunk_same_key_group() {
    let sctx = session_with(2, 2);
    let ctx = exec_ctx(&sctx);
    for jt in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::SemiJoin,
        JoinType::AntiSemiJoin,
    ] {
        for desc in [false, true] {
            let mut case = Case::new(jt);
            // Duplicate outer keys + 15 inner rows for key 2 spanning 5 inner chunks of 3 rows.
            case.outer = vec![
                (Some(1), 10),
                (Some(2), 20),
                (Some(2), 21),
                (None, 22),
                (Some(3), 30),
                (Some(4), 40),
            ];
            case.inner = (0..15)
                .map(|i| (Some(2), 100 + i))
                .chain(std::iter::once((Some(4), 400)))
                .collect();
            case.outer_chunk_rows = 2;
            case.inner_chunk_rows = 3;
            case.concurrency = 2;
            let expected = case.expected();
            let mut b = build_merge_join(&sctx, &case, desc, true);
            b.e.open(&ctx).await.unwrap();
            let (rows, err) = run(&ctx, &mut b.e).await;
            let what = format!("multi-chunk {jt:?} desc={desc}");
            assert!(err.is_none(), "{what}: {err:?}");
            assert_result(&rows, &expected, false, &what);
            b.e.close().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_join_outer_filter_and_other_conditions() {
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
        let mut b = build_merge_join(&sctx, &case, false, true);
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{jt:?}: {err:?}");
        assert_result(&rows, &expected, false, &format!("filter+other {jt:?}"));
        b.e.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_join_errors_panics_close_and_reopen() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);

    // 1. Outer child error propagates to Next and Close still closes outer child.
    {
        let mut case = Case::new(JoinType::InnerJoin);
        case.outer_err_at = Some(0);
        let mut b = build_merge_join(&sctx, &case, false, true);
        b.e.open(&ctx).await.unwrap();
        let (_, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_some(), "outer error must reach Next");
        b.e.close().await.unwrap();
        assert!(b.outer.closed.load(Ordering::SeqCst));
    }

    // 2. Inner build error propagates to Next.
    {
        let mut case = Case::new(JoinType::InnerJoin);
        case.inner_err_at = Some(0);
        let mut b = build_merge_join(&sctx, &case, false, true);
        b.e.open(&ctx).await.unwrap();
        let (_, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_some(), "inner build error must reach Next");
        b.e.close().await.unwrap();
        assert!(b.outer.closed.load(Ordering::SeqCst));
    }

    // 3. Inner panic is recovered and returned as an Error instead of crashing.
    {
        let mut case = Case::new(JoinType::InnerJoin);
        case.inner_panic_at = Some(0);
        let mut b = build_merge_join(&sctx, &case, false, true);
        b.e.open(&ctx).await.unwrap();
        let (_, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_some(), "inner panic must reach Next as Error");
        b.e.close().await.unwrap();
        assert!(b.outer.closed.load(Ordering::SeqCst));
    }

    // 4. Clean Close + reopen executes a second time identically.
    {
        let case = Case::new(JoinType::LeftOuterJoin);
        let expected = case.expected();
        let mut b = build_merge_join(&sctx, &case, false, true);
        for round in 0..2 {
            b.e.open(&ctx).await.unwrap();
            let (rows, err) = run(&ctx, &mut b.e).await;
            assert!(err.is_none(), "round {round}: {err:?}");
            assert_result(&rows, &expected, false, &format!("reopen round {round}"));
            b.e.close().await.unwrap();
        }
    }
}
