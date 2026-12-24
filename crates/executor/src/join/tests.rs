//! Tests of hash join v1 (spec `specs/D12.6-hash-join/spec.md` §5): the synchronous core
//! (`hash_join_v1_core.rs`) driven directly — the five join types, empty sides, NULL and
//! null-safe keys, duplicate keys, `UseOuterToBuild`, other conditions, a full result chunk
//! in the middle of a probe row — and the worker shell (`hash_join_v1.rs`) as an executor:
//! several probe workers, a child error on either side, `Close` before / in the middle of
//! the execution, a drop without `Close`, a re-open, and the memory quota (spill to disk when
//! `EnableTmpStorageOnOOM` is ON; 8175 when OFF).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeTiny};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_expression::evaluator::new_evaluator_suite;
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Constant, Expr, ExprRef, Schema};
use tidb_memory::action::PanicOnExceed;
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_types::datum::{Datum, new_int_datum};
use tidb_types::field_type::new_field_type;

use super::hash_join_v1::{HashJoinV1Exec, new_hash_join_v1_exec};
use super::hash_join_v1_core::{
    BuildSide, BuildSideSlot, BuildWorkerV1, HashJoinCtxV1, ProbeStep, ProbeWorkerV1,
};
use super::hash_table_v1::{HashContext, new_hash_row_container};
use super::joiner::{JoinerCtx, new_joiner};
use crate::adapter::tests::MockSession;
use crate::exec::ExecCtx;
use crate::final_detach::testutil::{
    DropWatch, Gate, OpenOnDrop, is_attached, wait_last_owner_gone,
};
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};
use crate::projection::{ProjectionExec, new_projection_executor_context};

/// A child returning one of its chunks per `Next`, then empty chunks; it fails at batch
/// `err_at` and records whether it was opened, closed, and dropped.
struct BatchSource {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    err_at: Option<usize>,
    flags: Flags,
    /// The `Next` call (counted from 1) that blocks at the gate.
    gate: Option<(usize, Arc<Gate>)>,
}

#[derive(Clone, Default)]
struct Flags {
    opened: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
    /// What the source sees of the join's tracker when it is dropped.
    drop_watch: Arc<DropWatch>,
}

impl Drop for BatchSource {
    fn drop(&mut self) {
        self.flags.drop_watch.record();
        self.flags.dropped.store(true, Ordering::SeqCst);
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
        self.flags.opened.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if let Some((at, gate)) = &self.gate
            && *at == self.ptr + 1
        {
            gate.pass();
            // One suspension: an aborted caller is dropped here, with the source inside it.
            tokio::task::yield_now().await;
        }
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
        self.flags.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn session() -> MockSession {
    let mut ctx = MockSession::new(1);
    let vars = &mut ctx.vars;
    vars.init_chunk_size = 32;
    vars.max_chunk_size = 1024;
    vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, -1));
    ctx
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

fn col(index: isize) -> ExprRef {
    Expr::Column(Column {
        index,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
    .into_ref()
}

/// `col(index) > v`.
fn gt(sctx: &MockSession, index: isize, v: i64) -> ExprRef {
    new_function(
        &*sctx.get_expr_ctx(),
        ast::GT,
        new_field_type(TypeLonglong),
        vec![
            col(index),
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

/// `t1 (k, v)`: the left child.
fn left() -> Vec<Chunk> {
    chunks(&[
        &[(Some(1), 10), (Some(2), 20)],
        &[(None, 30), (Some(4), 40)],
    ])
}

/// `t2 (k, v)`: the right child, with a duplicate key and a NULL key.
fn right() -> Vec<Chunk> {
    chunks(&[
        &[(Some(1), 100), (Some(1), 101)],
        &[(Some(3), 300), (None, 400)],
    ])
}

/// A join of `left` and `right` on `left.k = right.k` (or `<=>`).
struct Case {
    join_type: JoinType,
    /// The child the hash table is built from.
    build_side_child: usize,
    use_outer_to_build: bool,
    null_eq: bool,
    /// Over the joined row `(l.k, l.v, r.k, r.v)`.
    other: Vec<ExprRef>,
    /// Over the build side's row (`UseOuterToBuild`).
    outer_filter: Vec<ExprRef>,
    left: Vec<Chunk>,
    right: Vec<Chunk>,
    concurrency: usize,
}

impl Case {
    fn new(join_type: JoinType, build_side_child: usize) -> Case {
        Case {
            join_type,
            build_side_child,
            use_outer_to_build: false,
            null_eq: false,
            other: Vec::new(),
            outer_filter: Vec::new(),
            left: left(),
            right: right(),
            concurrency: 1,
        }
    }

    /// The inner child (Go: `v.InnerChildIdx`): the build side, or the probe side with
    /// `UseOuterToBuild`.
    fn inner_child(&self) -> usize {
        if self.use_outer_to_build {
            1 - self.build_side_child
        } else {
            self.build_side_child
        }
    }

    fn out_types(&self) -> Vec<FieldType> {
        match self.join_type {
            JoinType::SemiJoin | JoinType::AntiSemiJoin => side_types(),
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
                let mut t = side_types();
                t.push(new_field_type(TypeTiny));
                t
            }
            _ => [side_types(), side_types()].concat(),
        }
    }

    fn ctx_v1(&self, sctx: &MockSession) -> HashJoinCtxV1 {
        HashJoinCtxV1 {
            sess_ctx: joiner_ctx(sctx),
            concurrency: self.concurrency,
            is_null_eq: vec![self.null_eq],
            join_type: self.join_type,
            is_null_aware: false,
            use_outer_to_build: self.use_outer_to_build,
            is_outer_join: matches!(
                self.join_type,
                JoinType::LeftOuterJoin | JoinType::RightOuterJoin
            ),
            probe_types: side_types(),
            build_types: side_types(),
            outer_filter: self.outer_filter.clone(),
        }
    }

    fn probe_worker(&self, sctx: &MockSession, worker_id: usize) -> ProbeWorkerV1 {
        let joiner = new_joiner(
            &joiner_ctx(sctx),
            self.join_type,
            self.inner_child() == 0,
            &[Datum::default(), Datum::default()],
            self.other.clone(),
            &side_types(),
            &side_types(),
            None,
            false,
        )
        .unwrap();
        ProbeWorkerV1::new(worker_id, vec![0], vec![], joiner)
    }
}

fn joiner_ctx(sctx: &MockSession) -> JoinerCtx {
    JoinerCtx {
        eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: true,
        init_chunk_size: 32,
        max_chunk_size: 1024,
    }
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

/// Runs the core of one probe worker over the case: the build, the probe of every probe
/// chunk with result chunks of `out_cap` rows, and (`UseOuterToBuild`) the unmatched build
/// rows. Returns the result rows in output order.
fn core_join(sctx: &MockSession, case: &Case, out_cap: usize) -> Vec<String> {
    let ctx = exec_ctx(sctx);
    let ctx_v1 = case.ctx_v1(sctx);
    let (build, probe) = if case.build_side_child == 0 {
        (&case.left, &case.right)
    } else {
        (&case.right, &case.left)
    };

    // The build (BuildHashTableForList).
    let mut bw = BuildWorkerV1::new(vec![0], vec![]);
    let h_ctx = HashContext {
        all_types: side_types(),
        key_col_idx: vec![0],
        ..HashContext::default()
    };
    let mut rc = new_hash_row_container(ctx.stmt.type_ctx(), 1024, h_ctx, side_types());
    let mem = new_tracker(-1, -1);
    let disk = new_tracker(-1, -1);
    bw.prepare_row_container(&rc, &mem, &disk, None).unwrap();
    let mut status = Vec::new();
    for chk in build {
        bw.build_hash_table_for_chunk(&ctx_v1, &mut rc, &mut status, &mem, chk.clone())
            .unwrap();
    }
    let slot: BuildSideSlot = Arc::new(OnceLock::new());
    assert!(
        slot.set(BuildSide {
            row_container: rc,
            outer_matched_status: status,
        })
        .is_ok()
    );

    // The probe (join2Chunk / join2ChunkForOuterHashJoin), resumed after each full chunk.
    let out_types = case.out_types();
    let mut out = Vec::new();
    let mut pw = case.probe_worker(sctx, 0);
    pw.begin(&ctx_v1, Arc::clone(&slot));
    let type_ctx = ctx.stmt.type_ctx();
    let mut res = new_chunk_with_capacity(&out_types, out_cap);
    for chk in probe {
        let mut probe_chk = chk.clone();
        loop {
            let step = if case.use_outer_to_build {
                pw.join2_chunk_for_outer_hash_join(&type_ctx, &ctx.killer, &probe_chk, &mut res)
            } else {
                pw.join2_chunk(&ctx_v1, &type_ctx, &ctx.killer, &mut probe_chk, &mut res)
            }
            .unwrap();
            if let ProbeStep::Full = step {
                assert!(res.num_rows() <= out_cap);
                row_strings(&res, &out_types, &mut out);
                res.reset();
                continue;
            }
            break;
        }
    }
    if case.use_outer_to_build {
        while let ProbeStep::Full = pw
            .handle_unmatched_rows_from_hash_table(1, &mut res)
            .unwrap()
        {
            row_strings(&res, &out_types, &mut out);
            res.reset();
        }
    }
    row_strings(&res, &out_types, &mut out);
    out
}

// ---------------------------------------------------------------------------------------
// The core.
// ---------------------------------------------------------------------------------------

#[test]
fn core_inner_join_duplicate_keys_in_reverse_insertion_order() {
    let sctx = session();
    // The chain of a key is walked from its last inserted row (hashTable.Put inserts at the
    // head); the NULL keys never match.
    let rows = core_join(&sctx, &Case::new(JoinType::InnerJoin, 1), 1024);
    assert_eq!(rows, ["1,10,1,101", "1,10,1,100"]);
}

#[test]
fn core_null_safe_key_matches_null() {
    let sctx = session();
    let mut case = Case::new(JoinType::InnerJoin, 1);
    case.null_eq = true;
    let rows = core_join(&sctx, &case, 1024);
    assert_eq!(rows, ["1,10,1,101", "1,10,1,100", "NULL,30,NULL,400"]);
}

#[test]
fn core_left_outer_join() {
    let sctx = session();
    let rows = core_join(&sctx, &Case::new(JoinType::LeftOuterJoin, 1), 1024);
    assert_eq!(
        rows,
        [
            "1,10,1,101",
            "1,10,1,100",
            "2,20,NULL,NULL",
            "NULL,30,NULL,NULL",
            "4,40,NULL,NULL"
        ]
    );
}

#[test]
fn core_right_outer_join() {
    let sctx = session();
    let rows = core_join(&sctx, &Case::new(JoinType::RightOuterJoin, 0), 1024);
    assert_eq!(
        rows,
        [
            "1,10,1,100",
            "1,10,1,101",
            "NULL,NULL,3,300",
            "NULL,NULL,NULL,400"
        ]
    );
}

#[test]
fn core_semi_and_anti_semi_join() {
    let sctx = session();
    let rows = core_join(&sctx, &Case::new(JoinType::SemiJoin, 1), 1024);
    assert_eq!(rows, ["1,10"]);
    // A probe row with a NULL key is a miss (OnMissMatch) for the anti semi join.
    let rows = core_join(&sctx, &Case::new(JoinType::AntiSemiJoin, 1), 1024);
    assert_eq!(rows, ["2,20", "NULL,30", "4,40"]);
}

#[test]
fn core_other_conditions() {
    let sctx = session();
    // r.v > 100: one of the two key matches passes.
    let mut case = Case::new(JoinType::InnerJoin, 1);
    case.other = vec![gt(&sctx, 3, 100)];
    assert_eq!(core_join(&sctx, &case, 1024), ["1,10,1,101"]);

    let mut case = Case::new(JoinType::LeftOuterJoin, 1);
    case.other = vec![gt(&sctx, 3, 100)];
    assert_eq!(
        core_join(&sctx, &case, 1024),
        [
            "1,10,1,101",
            "2,20,NULL,NULL",
            "NULL,30,NULL,NULL",
            "4,40,NULL,NULL"
        ]
    );

    // r.v > 101: the key matches but no other condition passes, so the row is a miss.
    let mut case = Case::new(JoinType::AntiSemiJoin, 1);
    case.other = vec![gt(&sctx, 3, 101)];
    assert_eq!(
        core_join(&sctx, &case, 1024),
        ["1,10", "2,20", "NULL,30", "4,40"]
    );
    let mut case = Case::new(JoinType::SemiJoin, 1);
    case.other = vec![gt(&sctx, 3, 101)];
    assert!(core_join(&sctx, &case, 1024).is_empty());
}

#[test]
fn core_empty_build_and_probe() {
    let sctx = session();
    let mut case = Case::new(JoinType::LeftOuterJoin, 1);
    case.right = Vec::new();
    assert_eq!(
        core_join(&sctx, &case, 1024),
        [
            "1,10,NULL,NULL",
            "2,20,NULL,NULL",
            "NULL,30,NULL,NULL",
            "4,40,NULL,NULL"
        ]
    );
    let mut case = Case::new(JoinType::InnerJoin, 1);
    case.right = Vec::new();
    assert!(core_join(&sctx, &case, 1024).is_empty());
    let mut case = Case::new(JoinType::InnerJoin, 1);
    case.left = Vec::new();
    assert!(core_join(&sctx, &case, 1024).is_empty());
    // An empty chunk on the probe side.
    let mut case = Case::new(JoinType::LeftOuterJoin, 1);
    case.left = chunks(&[&[]]);
    assert!(core_join(&sctx, &case, 1024).is_empty());
}

#[test]
fn core_resumes_when_the_result_chunk_is_full() {
    let sctx = session();
    for jt in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::SemiJoin,
        JoinType::AntiSemiJoin,
    ] {
        let case = Case::new(jt, 1);
        assert_eq!(
            core_join(&sctx, &case, 1),
            core_join(&sctx, &case, 1024),
            "{jt:?}"
        );
    }
    let case = Case::new(JoinType::RightOuterJoin, 0);
    assert_eq!(core_join(&sctx, &case, 1), core_join(&sctx, &case, 1024));
    let mut case = Case::new(JoinType::LeftOuterJoin, 0);
    case.use_outer_to_build = true;
    assert_eq!(core_join(&sctx, &case, 1), core_join(&sctx, &case, 1024));
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

#[test]
fn core_use_outer_to_build() {
    let sctx = session();
    // Left join built on the left (outer) side: the matched rows while probing, then the
    // build rows never matched (handleUnmatchedRowsFromHashTable).
    let mut case = Case::new(JoinType::LeftOuterJoin, 0);
    case.use_outer_to_build = true;
    let rows = core_join(&sctx, &case, 1024);
    assert_eq!(sorted(rows[..2].to_vec()), ["1,10,1,100", "1,10,1,101"]);
    assert_eq!(
        rows[2..],
        ["2,20,NULL,NULL", "NULL,30,NULL,NULL", "4,40,NULL,NULL"]
    );

    // The outer filter keeps l.v = 10 out of the hash table: every left row is unmatched.
    let mut case = Case::new(JoinType::LeftOuterJoin, 0);
    case.use_outer_to_build = true;
    case.outer_filter = vec![gt(&sctx, 1, 15)];
    assert_eq!(
        core_join(&sctx, &case, 1024),
        [
            "1,10,NULL,NULL",
            "2,20,NULL,NULL",
            "NULL,30,NULL,NULL",
            "4,40,NULL,NULL"
        ]
    );

    // Right join built on the right (outer) side.
    let mut case = Case::new(JoinType::RightOuterJoin, 1);
    case.use_outer_to_build = true;
    let rows = core_join(&sctx, &case, 1024);
    assert_eq!(sorted(rows[..2].to_vec()), ["1,10,1,100", "1,10,1,101"]);
    assert_eq!(rows[2..], ["NULL,NULL,3,300", "NULL,NULL,NULL,400"]);

    // With another condition: a key match failing it stays unmatched.
    let mut case = Case::new(JoinType::LeftOuterJoin, 0);
    case.use_outer_to_build = true;
    case.other = vec![gt(&sctx, 3, 100)];
    assert_eq!(
        core_join(&sctx, &case, 1024),
        [
            "1,10,1,101",
            "2,20,NULL,NULL",
            "NULL,30,NULL,NULL",
            "4,40,NULL,NULL"
        ]
    );
}

// ---------------------------------------------------------------------------------------
// The shell.
// ---------------------------------------------------------------------------------------

struct Built {
    e: HashJoinV1Exec,
    left: Flags,
    right: Flags,
    _spill: Option<crate::testutil::SpillGlobalsFixture>,
}

fn source(
    sctx: &MockSession,
    batches: Vec<Chunk>,
    err_at: Option<usize>,
    id: isize,
) -> BatchSource {
    BatchSource {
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

async fn build_exec(
    sctx: &MockSession,
    case: Case,
    left_err: Option<usize>,
    right_err: Option<usize>,
) -> Built {
    build_exec_gated(sctx, case, left_err, right_err, None).await
}

/// Variant of [`build_exec`] for tests that already hold a [`crate::testutil::SpillGlobalsAccess`]
/// guard (such as [`crate::testutil::TmpStorageOomOffGuard`]).
fn build_exec_with_access(
    _access: &impl crate::testutil::SpillGlobalsAccess,
    sctx: &MockSession,
    case: Case,
    left_err: Option<usize>,
    right_err: Option<usize>,
) -> Built {
    build_exec_gated_inner(sctx, case, left_err, right_err, None, None)
}

/// [`build_exec`] with a gate at the `n`-th `Next` (counted from 1) of child `idx`, holding a
/// shared [`crate::testutil::SpillGlobalsFixture`] read guard for the lifetime of [`Built`].
async fn build_exec_gated(
    sctx: &MockSession,
    case: Case,
    left_err: Option<usize>,
    right_err: Option<usize>,
    gate: Option<(usize, usize, Arc<Gate>)>,
) -> Built {
    let spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    build_exec_gated_inner(sctx, case, left_err, right_err, gate, Some(spill))
}

fn build_exec_gated_inner(
    sctx: &MockSession,
    case: Case,
    left_err: Option<usize>,
    right_err: Option<usize>,
    gate: Option<(usize, usize, Arc<Gate>)>,
    spill: Option<crate::testutil::SpillGlobalsFixture>,
) -> Built {
    let mut l = source(sctx, case.left.clone(), left_err, 1);
    let mut r = source(sctx, case.right.clone(), right_err, 2);
    if let Some((idx, at, gate)) = gate {
        if idx == 0 {
            l.gate = Some((at, gate));
        } else {
            r.gate = Some((at, gate));
        }
    }
    let (lf, rf) = (l.flags.clone(), r.flags.clone());
    let base = new_base_executor(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(schema_of(&case.out_types())),
        3,
        vec![Box::new(l), Box::new(r)],
    );
    let workers = (0..case.concurrency)
        .map(|i| case.probe_worker(sctx, i))
        .collect();
    let e = new_hash_join_v1_exec(
        base,
        case.ctx_v1(sctx),
        case.build_side_child,
        BuildWorkerV1::new(vec![0], vec![]),
        workers,
    );
    Built {
        e,
        left: lf,
        right: rf,
        _spill: spill,
    }
}

/// Runs `e` to the end: the rows of every result chunk, and the first error.
async fn run(ctx: &ExecCtx, e: &mut HashJoinV1Exec) -> (Vec<String>, Option<Error>) {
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
        row_strings(&chk, &types, &mut out);
    }
}

/// Many probe chunks of keys `0..n` (each key twice), and build rows of the even keys.
fn big_case(join_type: JoinType, concurrency: usize) -> Case {
    let probe: Vec<(Option<i64>, i64)> = (0..4000).map(|i| (Some(i % 2000), i)).collect();
    let build: Vec<(Option<i64>, i64)> = (0..1000).map(|i| (Some(i * 2), -i)).collect();
    let mut case = Case::new(join_type, 1);
    case.left = probe.chunks(100).flat_map(|c| chunks(&[c])).collect();
    case.right = build.chunks(100).flat_map(|c| chunks(&[c])).collect();
    case.concurrency = concurrency;
    case
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_several_probe_workers_give_the_core_result() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    for jt in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::SemiJoin,
        JoinType::AntiSemiJoin,
    ] {
        let expected = sorted(core_join(&sctx, &big_case(jt, 1), 1024));
        let mut b = build_exec(&sctx, big_case(jt, 5), None, None).await;
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{jt:?}: {err:?}");
        assert_eq!(sorted(rows), expected, "{jt:?}");
        b.e.close().await.unwrap();
        assert!(b.left.closed.load(Ordering::SeqCst));
        assert!(b.right.closed.load(Ordering::SeqCst));
        assert_eq!(b.e.pending_tasks_for_test(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_use_outer_to_build_with_several_workers() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mut case = big_case(JoinType::LeftOuterJoin, 1);
    // Build on the left (outer) side, probe the right side.
    std::mem::swap(&mut case.left, &mut case.right);
    case.build_side_child = 0;
    case.use_outer_to_build = true;
    let expected = sorted(core_join(&sctx, &case, 1024));
    case.concurrency = 3;
    let mut b = build_exec(&sctx, case, None, None).await;
    b.e.open(&ctx).await.unwrap();
    let (rows, err) = run(&ctx, &mut b.e).await;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(sorted(rows), expected);
    b.e.close().await.unwrap();
}

/// `UseOuterToBuild` with several probe workers and build rows that nothing matches, spread
/// over more chunks than workers: the scan for unmatched outer rows (`handleUnmatchedRowsFromHashTable`,
/// one stride of chunks per worker) must output each of them exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_use_outer_to_build_unmatched_rows_with_several_workers() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mk = || {
        // Build (outer, left): keys 0, 2, .., 5998 in 30 chunks; the probe side only has keys
        // 0..1999 (each twice), so the 2000 build rows with key >= 2000 match nothing.
        let probe: Vec<(Option<i64>, i64)> = (0..4000).map(|i| (Some(i % 2000), i)).collect();
        let build: Vec<(Option<i64>, i64)> = (0..3000).map(|i| (Some(i * 2), -i)).collect();
        let mut case = Case::new(JoinType::LeftOuterJoin, 0);
        case.left = build.chunks(100).flat_map(|c| chunks(&[c])).collect();
        case.right = probe.chunks(100).flat_map(|c| chunks(&[c])).collect();
        case.use_outer_to_build = true;
        case
    };
    let expected = sorted(core_join(&sctx, &mk(), 1024));
    // 1000 matched build rows x 2 probe rows each, plus 2000 unmatched build rows.
    assert_eq!(expected.len(), 4000);
    for concurrency in [3, 5] {
        let mut case = mk();
        case.concurrency = concurrency;
        let mut b = build_exec(&sctx, case, None, None).await;
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{concurrency}: {err:?}");
        assert_eq!(sorted(rows), expected, "{concurrency}");
        b.e.close().await.unwrap();
    }
}

#[tokio::test]
async fn shell_small_cases_match_the_core() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let cases = || {
        let mut empty_build = Case::new(JoinType::LeftOuterJoin, 1);
        empty_build.right = Vec::new();
        let mut empty_build_inner = Case::new(JoinType::InnerJoin, 1);
        empty_build_inner.right = Vec::new();
        let mut empty_probe = Case::new(JoinType::RightOuterJoin, 0);
        empty_probe.right = Vec::new();
        vec![
            Case::new(JoinType::InnerJoin, 1),
            Case::new(JoinType::LeftOuterJoin, 1),
            Case::new(JoinType::RightOuterJoin, 0),
            Case::new(JoinType::SemiJoin, 1),
            Case::new(JoinType::AntiSemiJoin, 1),
            empty_build,
            empty_build_inner,
            empty_probe,
        ]
    };
    for (case, again) in cases().into_iter().zip(cases()) {
        let jt = case.join_type;
        let expected = core_join(&sctx, &case, 1024);
        let mut b = build_exec(&sctx, again, None, None).await;
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e).await;
        assert!(err.is_none(), "{jt:?}: {err:?}");
        assert_eq!(rows, expected, "{jt:?}");
        b.e.close().await.unwrap();
    }
}

#[tokio::test]
async fn shell_build_side_error_then_close() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mut b = build_exec(&sctx, big_case(JoinType::InnerJoin, 2), None, Some(3)).await;
    b.e.open(&ctx).await.unwrap();
    let (_, err) = run(&ctx, &mut b.e).await;
    assert_eq!(
        err.expect("the build error").to_string(),
        "mock child error"
    );
    b.e.close().await.unwrap();
    assert!(b.left.closed.load(Ordering::SeqCst));
    assert!(b.right.closed.load(Ordering::SeqCst));
    assert_eq!(b.e.pending_tasks_for_test(), 0);
}

#[tokio::test]
async fn shell_probe_side_error_then_close() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mut b = build_exec(&sctx, big_case(JoinType::LeftOuterJoin, 3), Some(5), None).await;
    b.e.open(&ctx).await.unwrap();
    let (_, err) = run(&ctx, &mut b.e).await;
    assert_eq!(
        err.expect("the probe error").to_string(),
        "mock child error"
    );
    b.e.close().await.unwrap();
    assert!(b.left.closed.load(Ordering::SeqCst));
    assert!(b.right.closed.load(Ordering::SeqCst));
    assert_eq!(b.e.pending_tasks_for_test(), 0);
}

#[tokio::test]
async fn shell_close_before_next() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mut b = build_exec(&sctx, Case::new(JoinType::InnerJoin, 1), None, None).await;
    b.e.open(&ctx).await.unwrap();
    assert!(b.left.opened.load(Ordering::SeqCst));
    b.e.close().await.unwrap();
    assert!(b.left.closed.load(Ordering::SeqCst));
    assert!(b.right.closed.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_close_in_the_middle_then_reopen() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let expected = sorted(core_join(&sctx, &big_case(JoinType::InnerJoin, 1), 1024));
    let mut b = build_exec(&sctx, big_case(JoinType::InnerJoin, 4), None, None).await;
    b.e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&b.e);
    b.e.next(&ctx, &mut chk).await.unwrap();
    assert!(chk.num_rows() > 0);
    // The tasks are still running (or blocked on the result channel) when Close starts.
    b.e.close().await.unwrap();
    assert_eq!(b.e.pending_tasks_for_test(), 0);
    assert!(b.left.closed.load(Ordering::SeqCst));
    assert!(b.right.closed.load(Ordering::SeqCst));
    assert!(!b.left.dropped.load(Ordering::SeqCst));
    assert_eq!(b.e.mem_tracker_for_test().unwrap().bytes_consumed(), 0);

    // The children and the workers are back: the executor runs again.
    b.e.open(&ctx).await.unwrap();
    let (rows, err) = run(&ctx, &mut b.e).await;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(sorted(rows), expected);
    b.e.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_drop_without_close_aborts_the_tasks() {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let mut b = build_exec(&sctx, big_case(JoinType::InnerJoin, 4), None, None).await;
    b.e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&b.e);
    b.e.next(&ctx, &mut chk).await.unwrap();
    let (left, right) = (b.left.clone(), b.right.clone());
    drop(b.e);
    // The aborted tasks drop the children they own.
    for _ in 0..1000 {
        if left.dropped.load(Ordering::SeqCst) && right.dropped.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(left.dropped.load(Ordering::SeqCst));
    assert!(right.dropped.load(Ordering::SeqCst));
    assert!(!left.closed.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------------------
// The final zero-and-detach of the trackers (the executor and its tasks hold shares).
// ---------------------------------------------------------------------------------------

/// A session whose statement has a disk tracker too.
fn session_with_disk_tracker() -> MockSession {
    let mut sctx = session();
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(new_tracker(-1, -1));
    sctx
}

/// The join's memory and disk trackers (made by `Open`).
fn join_trackers(e: &HashJoinV1Exec) -> (Arc<Tracker>, Arc<Tracker>) {
    (
        Arc::clone(e.mem_tracker_for_test().expect("an opened join")),
        Arc::clone(e.disk_tracker_for_test().expect("an opened join")),
    )
}

/// The final zero-and-detach has run: nothing is left on the statement's trackers or the
/// join's, and the join's trackers are no longer children of the statement's.
fn assert_zeroed_and_detached(sctx: &MockSession, mem: &Arc<Tracker>, disk: &Arc<Tracker>) {
    let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    let stmt_disk = sctx.vars.stmt_ctx().disk_tracker.clone().unwrap();
    assert_eq!(
        stmt_mem.bytes_consumed(),
        0,
        "bytes left on the statement tracker"
    );
    assert_eq!(
        stmt_disk.bytes_consumed(),
        0,
        "bytes left on the statement disk tracker"
    );
    assert_eq!(mem.bytes_consumed(), 0, "bytes left on the join tracker");
    assert_eq!(
        disk.bytes_consumed(),
        0,
        "bytes left on the join disk tracker"
    );
    assert!(
        !is_attached(&stmt_mem, mem),
        "the join tracker is still attached"
    );
    assert!(
        !is_attached(&stmt_disk, disk),
        "the join disk tracker is still attached"
    );
}

/// Polls `fut` until either it completes (`Some(out)`) or it has suspended `max_polls` times,
/// dropping it in place at that exact `.await` boundary.
pub(super) async fn poll_until_suspension<F: std::future::Future + Unpin>(
    mut fut: F,
    max_polls: usize,
) -> Option<F::Output> {
    let mut suspensions = 0usize;
    std::future::poll_fn(|cx| match std::pin::Pin::new(&mut fut).poll(cx) {
        std::task::Poll::Ready(out) => std::task::Poll::Ready(Some(out)),
        std::task::Poll::Pending => {
            suspensions += 1;
            if suspensions >= max_polls {
                std::task::Poll::Ready(None)
            } else {
                std::task::Poll::Pending
            }
        }
    })
    .await
}

/// Drop-at-every-`.await` safety net for `HashJoinV1Exec`: dropping the join at any
/// suspension point aborts its tasks, drops the children they own, zeroes and detaches the
/// trackers once the last of the executor and its tasks is gone, and preserves an in-flight
/// `SqlKiller` signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_drop_at_every_await_zeroes_memory_and_preserves_killer() {
    let mut completed = false;
    for max_polls in 1..=1024 {
        let sctx = session_with_disk_tracker();
        let ctx = exec_ctx(&sctx);
        let killer = sctx.sql_killer();
        let b = build_exec(&sctx, big_case(JoinType::InnerJoin, 4), None, None).await;
        let (left, right) = (b.left.clone(), b.right.clone());
        let mut e = b.e;
        let gone = e.last_owner_gone();
        let trackers = Arc::new(parking_lot::Mutex::new(None));
        let trackers_ref = Arc::clone(&trackers);
        let killer_ref = Arc::clone(&killer);
        let fut = Box::pin(async move {
            e.open(&ctx).await?;
            *trackers_ref.lock() = Some(join_trackers(&e));
            let mut chk = exec::new_first_chunk(&e);
            let mut rows = 0usize;
            loop {
                if rows > 0 {
                    killer_ref.send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
                }
                e.next(&ctx, &mut chk).await?;
                if chk.num_rows() == 0 {
                    break;
                }
                rows += chk.num_rows();
            }
            e.close().await
        });

        let finished = poll_until_suspension(fut, max_polls).await;
        // The executor is gone; wait until the last of its tasks is too (its future dropped)
        // and the final zero-and-detach has run.
        wait_last_owner_gone(gone).await;
        assert!(
            left.dropped.load(Ordering::SeqCst) && right.dropped.load(Ordering::SeqCst),
            "a child leaked at max_polls={max_polls}"
        );
        let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        assert_eq!(
            stmt_mem.bytes_consumed(),
            0,
            "join memory leaked at max_polls={max_polls}"
        );
        if let Some((mem, disk)) = trackers.lock().take() {
            assert_zeroed_and_detached(&sctx, &mem, &disk);
        }
        if killer.get_kill_signal() != 0 {
            assert_eq!(
                killer.get_kill_signal(),
                tidb_memory::sqlkiller::QueryInterrupted
            );
        }
        if let Some(res) = finished {
            assert!(
                res.is_ok()
                    || tidb_base::dbterror::exeerrors::ErrQueryInterrupted
                        .equal(res.as_ref().unwrap_err()),
                "{res:?}"
            );
            completed = true;
            break;
        }
    }
    assert!(
        completed,
        "expected the hash join future to finish within 1024 suspensions"
    );
}

/// A cancelled statement while the build side fetcher is in the middle of a poll on another
/// thread (it is inside the build child's `Next`, which `abort()` cannot stop): the trackers
/// stay attached until that task's future is dropped. The build child, dropped with that
/// task's future, still sees the tracker attached: the task's share goes after its future.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_dropped_while_a_task_is_inside_a_poll_detaches_after_it() {
    let sctx = session_with_disk_tracker();
    let ctx = exec_ctx(&sctx);
    let gate = Arc::new(Gate::default());
    let case = big_case(JoinType::InnerJoin, 4);
    let build_child = case.build_side_child;
    let b = build_exec_gated(
        &sctx,
        case,
        None,
        None,
        Some((build_child, 1, Arc::clone(&gate))),
    )
    .await;
    let (left, right) = (b.left.clone(), b.right.clone());
    let build_flags = if build_child == 0 {
        left.clone()
    } else {
        right.clone()
    };
    let mut e = b.e;
    let gone = e.last_owner_gone();
    e.open(&ctx).await.unwrap();
    let (mem, disk) = join_trackers(&e);
    let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    build_flags.drop_watch.watch(&stmt_mem, &mem);
    let _open_gate = OpenOnDrop(Arc::clone(&gate));
    // `Next` starts the tasks and waits for a result; the build side fetcher blocks in the
    // build child's first `Next`. The statement is cancelled there: its future, with the
    // executor, is dropped.
    let stmt = tokio::spawn(async move {
        let mut chk = exec::new_first_chunk(&e);
        let _ = e.next(&ctx, &mut chk).await;
        e
    });
    gate.wait_entered().await;
    stmt.abort();
    let Err(err) = stmt.await else {
        panic!("the statement ended by itself");
    };
    assert!(err.is_cancelled());
    assert!(
        is_attached(&stmt_mem, &mem),
        "detached while the build side fetcher is inside a poll"
    );
    // Let the runtime drop the other aborted tasks (idle at an `.await`) first, so that the
    // build side fetcher most likely holds the last share: this only sharpens the check of
    // its drop order below; every assertion holds whatever the order.
    let probe_flags = if build_child == 0 { &right } else { &left };
    for _ in 0..1000 {
        if probe_flags.dropped.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    gate.open();
    wait_last_owner_gone(gone).await;
    assert!(left.dropped.load(Ordering::SeqCst));
    assert!(right.dropped.load(Ordering::SeqCst));
    assert!(!left.closed.load(Ordering::SeqCst));
    assert_eq!(
        build_flags.drop_watch.attached_at_drop(),
        Some(true),
        "the build side fetcher's share went before its future"
    );
    assert_zeroed_and_detached(&sctx, &mem, &disk);
}

/// Dropped after `Open`, before any task starts: the children go with the executor's other
/// fields, before the executor's share (its last field), so they still see the tracker
/// attached; then the guard zeroes and detaches the trackers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_dropped_before_its_tasks_start_detaches_after_its_fields() {
    let sctx = session_with_disk_tracker();
    let ctx = exec_ctx(&sctx);
    let b = build_exec(&sctx, big_case(JoinType::InnerJoin, 4), None, None).await;
    let left = b.left.clone();
    let mut e = b.e;
    let gone = e.last_owner_gone();
    e.open(&ctx).await.unwrap();
    let (mem, disk) = join_trackers(&e);
    mem.consume(100).unwrap();
    disk.consume(200).unwrap();
    let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    left.drop_watch.watch(&stmt_mem, &mem);
    drop(e);
    wait_last_owner_gone(gone).await;
    assert!(left.dropped.load(Ordering::SeqCst));
    assert_eq!(
        left.drop_watch.attached_at_drop(),
        Some(true),
        "the executor's share went before its children"
    );
    assert_zeroed_and_detached(&sctx, &mem, &disk);
}

/// A statement that returns early, without `Close`, while the tasks run: after an error of
/// either child (returned with `?`), and after the first chunk. The guard runs once the last
/// task is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_dropped_on_an_error_or_early_return_detaches_after_its_last_task() {
    for (left_err, right_err) in [(None, Some(3)), (Some(3), None), (None, None)] {
        let sctx = session_with_disk_tracker();
        let ctx = exec_ctx(&sctx);
        let b = build_exec(&sctx, big_case(JoinType::InnerJoin, 4), left_err, right_err).await;
        let (left, right) = (b.left.clone(), b.right.clone());
        let mut e = b.e;
        let gone = e.last_owner_gone();
        e.open(&ctx).await.unwrap();
        let (mem, disk) = join_trackers(&e);
        // The statement's future: it returns on the first error or after the first chunk,
        // dropping the executor without `Close`.
        let res: Result<usize, Error> = async move {
            let mut chk = exec::new_first_chunk(&e);
            loop {
                e.next(&ctx, &mut chk).await?;
                if chk.num_rows() > 0 || left_err.is_none() && right_err.is_none() {
                    return Ok(chk.num_rows());
                }
            }
        }
        .await;
        match (left_err, right_err) {
            (None, None) => assert!(res.unwrap() > 0),
            _ => assert_eq!(res.unwrap_err().to_string(), "mock child error"),
        }
        wait_last_owner_gone(gone).await;
        assert!(left.dropped.load(Ordering::SeqCst));
        assert!(right.dropped.load(Ordering::SeqCst));
        assert_zeroed_and_detached(&sctx, &mem, &disk);
    }
}

/// `Close` joins the tasks and releases the row container, but does not detach the trackers
/// (as in Go); the executor is then the last owner, and its drop runs the zero-and-detach.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_close_then_drop_runs_the_final_detach() {
    for right_err in [None, Some(3)] {
        let sctx = session_with_disk_tracker();
        let ctx = exec_ctx(&sctx);
        let mut b = build_exec(&sctx, big_case(JoinType::InnerJoin, 4), None, right_err).await;
        let gone = b.e.last_owner_gone();
        b.e.open(&ctx).await.unwrap();
        let (mem, disk) = join_trackers(&b.e);
        let (_, err) = run(&ctx, &mut b.e).await;
        assert_eq!(err.is_some(), right_err.is_some());
        b.e.close().await.unwrap();
        assert_eq!(b.e.pending_tasks_for_test(), 0);
        let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        assert_eq!(stmt_mem.bytes_consumed(), 0);
        assert!(is_attached(&stmt_mem, &mem), "Close detached the tracker");
        drop(b.e);
        wait_last_owner_gone(gone).await;
        assert_zeroed_and_detached(&sctx, &mem, &disk);
    }
}

/// A parallel projection as the build child. Its output columns are allocated through its
/// allocator, `swap_columns` hands them to the build side, and the row container keeps them.
/// The probe side fetcher holds the build side from its start and blocks in the middle of a
/// poll (in the probe child's first `Next`) while the build runs and is published. The
/// statement is then dropped without `Close`: the join, the projection and every other task
/// go first; the row container goes later, with the probe side fetcher's future, and frees
/// the projection's columns then. The projection's tracker must stay attached until the last
/// of them is freed (its allocator's account holds a share of its final detach): detached
/// earlier, those frees would land on the detached tracker and leave it below zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_frees_a_projection_childs_columns_before_its_final_detach() {
    let metrics = tokio::runtime::Handle::current().metrics();
    let tasks_before = metrics.num_alive_tasks();
    let sctx = session_with_disk_tracker();
    let ctx = exec_ctx(&sctx);
    let gate = Arc::new(Gate::default());
    let case = big_case(JoinType::InnerJoin, 4);
    assert_eq!(
        case.build_side_child, 1,
        "the right child is the build side"
    );
    let mut probe = source(&sctx, case.left.clone(), None, 1);
    probe.gate = Some((1, Arc::clone(&gate)));
    let probe_flags = probe.flags.clone();
    let build = source(&sctx, case.right.clone(), None, 2);
    let build_flags = build.flags.clone();
    let mut proj = ProjectionExec::new(
        new_projection_executor_context(&sctx),
        new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema_of(&side_types())),
            4,
            vec![Box::new(build)],
        ),
        2,
        new_evaluator_suite(&[col(0), col(1)], true),
        false,
    );
    let proj_tracker = new_tracker(4, -1);
    proj.mem_tracker = Some(Arc::clone(&proj_tracker));
    let proj_gone = proj.last_owner_gone();
    let base = new_base_executor(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(schema_of(&case.out_types())),
        3,
        vec![Box::new(probe), Box::new(proj)],
    );
    let workers = (0..case.concurrency)
        .map(|i| case.probe_worker(&sctx, i))
        .collect();
    let mut e = new_hash_join_v1_exec(
        base,
        case.ctx_v1(&sctx),
        case.build_side_child,
        BuildWorkerV1::new(vec![0], vec![]),
        workers,
    );
    let gone = e.last_owner_gone();
    e.open(&ctx).await.unwrap();
    let (mem, disk) = join_trackers(&e);
    let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    let _open_gate = OpenOnDrop(Arc::clone(&gate));
    start_tasks(&ctx, &mut e).await;
    gate.wait_entered().await;
    wait_until(
        "build side published",
        || usize::from(e.build_side_published_for_test()),
        1,
    )
    .await;
    assert!(is_attached(&stmt_mem, &proj_tracker));
    drop(e);
    // Everything but the probe side fetcher goes: the join, the projection (in the build
    // task's value), the projection's tasks and the join's other tasks.
    wait_until(
        "alive tasks",
        || metrics.num_alive_tasks(),
        tasks_before + 1,
    )
    .await;
    assert!(
        build_flags.dropped.load(Ordering::SeqCst),
        "the projection is gone"
    );
    assert!(!probe_flags.dropped.load(Ordering::SeqCst));
    assert!(
        is_attached(&stmt_mem, &proj_tracker),
        "the projection's tracker was detached while the build side holds its columns"
    );
    assert!(
        proj_tracker.bytes_consumed() > 0,
        "the build side holds the projection's columns"
    );
    gate.open();
    wait_last_owner_gone(proj_gone).await;
    wait_last_owner_gone(gone).await;
    assert!(probe_flags.dropped.load(Ordering::SeqCst));
    assert_eq!(
        proj_tracker.bytes_consumed(),
        0,
        "bytes left on the projection tracker"
    );
    assert!(
        !is_attached(&stmt_mem, &proj_tracker),
        "the projection tracker is still attached"
    );
    assert_zeroed_and_detached(&sctx, &mem, &disk);
}

/// Starts the join's tasks: polls its first `Next` until it first waits (or returns), then
/// drops that call. The tasks run on; the executor is free again.
async fn start_tasks(ctx: &ExecCtx, e: &mut HashJoinV1Exec) {
    let mut chk = exec::new_first_chunk(e);
    let _ = poll_until_suspension(Box::pin(e.next(ctx, &mut chk)), 1).await;
}

/// Waits until `value()` equals `expected`, polling it; panics with `what` and the last
/// value otherwise.
async fn wait_until(what: &str, mut value: impl FnMut() -> usize, expected: usize) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let got = value();
        if got == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what}: {got}, expected {expected}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// Every task holds a share of the guard of the final zero-and-detach while it lives (and,
/// once it has ended, in its value until an owner takes it back); the build task and the
/// waiter, which spawn tasks of their own, hold one more for those. With every task parked
/// (the build side fetcher blocks in the build child's first `Next`, so nothing can end),
/// the shares are counted exactly: a task kind that did not take its share is caught.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_every_task_holds_a_share_of_the_final_detach() {
    const WORKERS: usize = 4;
    let sctx = session_with_disk_tracker();
    let ctx = exec_ctx(&sctx);
    let gate = Arc::new(Gate::default());
    let case = big_case(JoinType::InnerJoin, WORKERS);
    let build_child = case.build_side_child;
    let b = build_exec_gated(
        &sctx,
        case,
        None,
        None,
        Some((build_child, 1, Arc::clone(&gate))),
    )
    .await;
    let mut e = b.e;
    let gone = e.last_owner_gone();
    e.open(&ctx).await.unwrap();
    let (mem, disk) = join_trackers(&e);
    assert_eq!(e.final_detach_shares_for_test(), 1, "shares before `Next`");
    let _open_gate = OpenOnDrop(Arc::clone(&gate));
    start_tasks(&ctx, &mut e).await;
    gate.wait_entered().await;
    let executor = 1;
    let build = 2; // the build task, and its share for the build side fetcher
    let build_side_fetcher = 1;
    let probe_side_fetcher = 1;
    let probe_workers = WORKERS;
    let waiter = 2; // the waiter, and its share for the scans of the unmatched rows
    assert_eq!(
        e.final_detach_shares_for_test(),
        executor + build + build_side_fetcher + probe_side_fetcher + probe_workers + waiter,
        "a task kind does not hold its share"
    );
    gate.open();
    drop(e);
    wait_last_owner_gone(gone).await;
    assert_zeroed_and_detached(&sctx, &mem, &disk);
}

/// The scans of the unmatched build rows (`UseOuterToBuild`) hold a share each. The probe
/// side is empty, so every build row is unmatched and each scan has more rows than its one
/// join chunk holds: the scans park, waiting for their chunk to come back from `Next`, which
/// the test no longer calls. The probe workers have been taken back by the waiter, and the
/// build task and the probe side fetcher have ended (their values, not taken back before
/// `Close`, keep one share each).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shell_every_unmatched_rows_scan_holds_a_share_of_the_final_detach() {
    const WORKERS: usize = 3;
    let sctx = session_with_disk_tracker();
    let ctx = exec_ctx(&sctx);
    let build: Vec<(Option<i64>, i64)> = (0..12_000).map(|i| (Some(i), i)).collect();
    let mut case = Case::new(JoinType::LeftOuterJoin, 0);
    case.left = build.chunks(1000).flat_map(|c| chunks(&[c])).collect();
    case.right = Vec::new();
    case.use_outer_to_build = true;
    case.concurrency = WORKERS;
    let b = build_exec(&sctx, case, None, None).await;
    let mut e = b.e;
    let gone = e.last_owner_gone();
    e.open(&ctx).await.unwrap();
    let (mem, disk) = join_trackers(&e);
    start_tasks(&ctx, &mut e).await;
    // The build, its fetcher, the probe side fetcher, the probe workers, the waiter and the
    // scans have all been started.
    wait_until(
        "tasks started",
        || e.pending_tasks_for_test(),
        4 + 2 * WORKERS,
    )
    .await;
    let executor = 1;
    let build = 1;
    let probe_side_fetcher = 1;
    let waiter = 2; // the waiter, and its share for the scans
    let scans = WORKERS;
    wait_until(
        "shares with the scans parked (a scan does not hold its share)",
        || e.final_detach_shares_for_test(),
        executor + build + probe_side_fetcher + waiter + scans,
    )
    .await;
    drop(e);
    wait_last_owner_gone(gone).await;
    assert_zeroed_and_detached(&sctx, &mem, &disk);
}

/// Over the session quota with `EnableTmpStorageOnOOM = OFF`, no spill action is registered and
/// the build fails with the quota action's error (8175).
#[tokio::test]
async fn shell_memory_quota_exceeded_without_spill() {
    let off = crate::testutil::TmpStorageOomOffGuard::acquire().await;
    let mut sctx = session();
    let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, 32 << 10);
    sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(new_tracker(-1, -1));
    let ctx = exec_ctx(&sctx);
    let mut case = Case::new(JoinType::InnerJoin, 1);
    let build: Vec<(Option<i64>, i64)> = (0..20_000).map(|i| (Some(i), i)).collect();
    case.right = build.chunks(1000).flat_map(|c| chunks(&[c])).collect();
    let mut b = build_exec_with_access(&off, &sctx, case, None, None);
    b.e.open(&ctx).await.unwrap();
    let (_, err) = run(&ctx, &mut b.e).await;
    let err = err.expect("the quota action's error");
    assert!(err.to_string().starts_with("[executor:8175]"), "{err}");
    assert!(stmt_tracker.max_consumed() > 32 << 10);
    b.e.close().await.unwrap();
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert_eq!(sess_tracker.bytes_consumed(), 0);
}

type NaajRow = (Option<i64>, Option<i64>, i64);

fn naaj_chunks(batches: &[&[NaajRow]]) -> Vec<Chunk> {
    let types = vec![
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
    ];
    batches
        .iter()
        .map(|rows| {
            let mut chk = new_chunk_with_capacity(&types, rows.len().max(1));
            for &(a, b, c) in *rows {
                match a {
                    Some(v) => chk.append_int64(0, v),
                    None => chk.append_null(0),
                }
                match b {
                    Some(v) => chk.append_int64(1, v),
                    None => chk.append_null(1),
                }
                chk.append_int64(2, c);
            }
            chk
        })
        .collect()
}

async fn run_naaj(
    join_type: JoinType,
    na_key_cols: Vec<usize>,
    left: &[&[NaajRow]],
    right: &[&[NaajRow]],
    other: Vec<ExprRef>,
    concurrency: usize,
) -> Vec<String> {
    let sctx = session();
    let ctx = exec_ctx(&sctx);
    let side_tp = vec![
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
    ];
    let key_tp: Vec<FieldType> = na_key_cols.iter().map(|&i| side_tp[i].clone()).collect();
    let out_tp = match join_type {
        JoinType::AntiSemiJoin => side_tp.clone(),
        JoinType::AntiLeftOuterSemiJoin => {
            let mut t = side_tp.clone();
            t.push(new_field_type(TypeTiny));
            t
        }
        other => panic!("unexpected NAAJ join type {other:?}"),
    };
    let make_src = |batches: Vec<Chunk>, id: isize| {
        Box::new(BatchSource {
            base: new_base_executor_v2(
                &sctx.vars,
                &sctx.sql_killer(),
                Some(schema_of(&side_tp)),
                id,
                vec![],
            ),
            batches,
            ptr: 0,
            err_at: None,
            flags: Flags::default(),
            gate: None,
        })
    };
    let left_exec = make_src(naaj_chunks(left), 10);
    let right_exec = make_src(naaj_chunks(right), 11);
    let jctx = joiner_ctx(&sctx);
    let defaults = vec![Datum::default(); 3];
    let mut workers = Vec::with_capacity(concurrency);
    for id in 0..concurrency {
        let joiner = new_joiner(
            &jctx,
            join_type,
            false,
            &defaults,
            other.clone(),
            &side_tp,
            &side_tp,
            None,
            true,
        )
        .unwrap();
        workers.push(ProbeWorkerV1::new(id, vec![], na_key_cols.clone(), joiner));
    }
    let ctx_v1 = HashJoinCtxV1 {
        sess_ctx: jctx,
        concurrency,
        is_null_eq: vec![],
        join_type,
        is_null_aware: true,
        use_outer_to_build: false,
        is_outer_join: false,
        probe_types: key_tp.clone(),
        build_types: key_tp,
        outer_filter: vec![],
    };
    let out_schema = schema_of(&out_tp);
    let base = new_base_executor(
        &sctx.vars,
        &sctx.sql_killer(),
        Some(out_schema),
        1,
        vec![left_exec, right_exec],
    );
    let mut exec = new_hash_join_v1_exec(
        base,
        ctx_v1,
        1,
        BuildWorkerV1::new(vec![], na_key_cols),
        workers,
    );
    exec.open(&ctx).await.unwrap();
    let (mut rows, err) = run(&ctx, &mut exec).await;
    assert!(err.is_none(), "unexpected NAAJ error: {err:?}");
    exec.close().await.unwrap();
    rows.sort();
    rows
}

#[tokio::test]
async fn shell_naaj_single_and_multi_col_anti_semi_and_left_outer_semi() {
    // 1. Single-column NAAJ (col 0): empty build side -> all rows (including NULL) accepted / 1.
    let left_single = &[&[(Some(1), Some(0), 10), (None, Some(0), 20)][..]];
    assert_eq!(
        run_naaj(JoinType::AntiSemiJoin, vec![0], left_single, &[], vec![], 2).await,
        vec!["1,0,10", "NULL,0,20"]
    );
    assert_eq!(
        run_naaj(
            JoinType::AntiLeftOuterSemiJoin,
            vec![0],
            left_single,
            &[],
            vec![],
            2
        )
        .await,
        vec!["1,0,10,1", "NULL,0,20,1"]
    );

    // 2. Build has both same-key (1) and NULL:
    //    - AntiLeftOuterSemiJoin MUST return <1, 0> (same-key takes priority over NULL bucket),
    //      <2, NULL> (hits NULL bucket), and <NULL, NULL> (hits build).
    //    - AntiSemiJoin rejects all three.
    let left_mix = &[&[
        (Some(1), Some(0), 1),
        (Some(2), Some(0), 2),
        (None, Some(0), 3),
    ][..]];
    let right_same_and_null = &[&[(Some(1), Some(0), 1), (None, Some(0), 2)][..]];
    assert!(
        run_naaj(
            JoinType::AntiSemiJoin,
            vec![0],
            left_mix,
            right_same_and_null,
            vec![],
            2
        )
        .await
        .is_empty()
    );
    assert_eq!(
        run_naaj(
            JoinType::AntiLeftOuterSemiJoin,
            vec![0],
            left_mix,
            right_same_and_null,
            vec![],
            2
        )
        .await,
        vec!["1,0,1,0", "2,0,2,NULL", "NULL,0,3,NULL"]
    );

    // 3. Build has ONLY NULL rows (hash table len == 0, only hash_na_null_bucket populated):
    //    verifies shallow_copy preserves hash_na_null_bucket across probe workers.
    let right_only_null = &[&[(None, Some(0), 1)][..]];
    assert!(
        run_naaj(
            JoinType::AntiSemiJoin,
            vec![0],
            left_mix,
            right_only_null,
            vec![],
            2
        )
        .await
        .is_empty()
    );
    assert_eq!(
        run_naaj(
            JoinType::AntiLeftOuterSemiJoin,
            vec![0],
            left_mix,
            right_only_null,
            vec![],
            2
        )
        .await,
        vec!["1,0,1,NULL", "2,0,2,NULL", "NULL,0,3,NULL"]
    );

    // 4. Multi-column (a, b) NAAJ: non-null column mismatch filters out null-bucket and hash-table rows.
    let left_multi = &[&[
        (Some(1), Some(1), 1),
        (Some(1), None, 2),
        (Some(3), Some(3), 3),
    ][..]];
    let right_multi = &[&[(Some(2), None, 2), (Some(2), Some(2), 2)][..]];
    // (1,1) vs (2,NULL)/(2,2) -> no match -> 1
    // (1,NULL) vs (2,NULL)/(2,2) -> col0 1 != 2 -> no match -> 1
    // (3,3) vs (2,NULL)/(2,2) -> no match -> 1
    assert_eq!(
        run_naaj(
            JoinType::AntiLeftOuterSemiJoin,
            vec![0, 1],
            left_multi,
            right_multi,
            vec![],
            2
        )
        .await,
        vec!["1,1,1,1", "1,NULL,2,1", "3,3,3,1"]
    );
    // Add (1, NULL): now (1,1) and (1,NULL) hit null bucket -> NULL; (3,3) still 1.
    let right_multi2 = &[&[
        (Some(2), None, 2),
        (Some(1), None, 2),
        (Some(2), Some(2), 2),
    ][..]];
    assert_eq!(
        run_naaj(
            JoinType::AntiLeftOuterSemiJoin,
            vec![0, 1],
            left_multi,
            right_multi2,
            vec![],
            2
        )
        .await,
        vec!["1,1,1,NULL", "1,NULL,2,NULL", "3,3,3,1"]
    );
    assert_eq!(
        run_naaj(
            JoinType::AntiSemiJoin,
            vec![0, 1],
            left_multi,
            right_multi2,
            vec![],
            2
        )
        .await,
        vec!["3,3,3"]
    );

    // 5. Other condition (left.c > right.c): build rows failing other_conditions are ignored.
    let sctx = session();
    let ectx = sctx.get_expr_ctx();
    let other_gt = new_function(
        ectx.as_ref(),
        ast::GT,
        new_field_type(TypeLonglong),
        vec![col(2), col(5)],
    )
    .unwrap();
    // left.c = 1, right.c = 2 -> 1 > 2 is false, so right rows (1, NULL, 2) and (1, 1, 2) do not match.
    let left_other = &[&[(Some(1), Some(1), 1), (Some(1), None, 1)][..]];
    let right_other = &[&[(Some(1), Some(1), 2), (Some(1), None, 2)][..]];
    assert_eq!(
        run_naaj(
            JoinType::AntiLeftOuterSemiJoin,
            vec![0, 1],
            left_other,
            right_other,
            vec![Arc::clone(&other_gt)],
            2
        )
        .await,
        vec!["1,1,1,1", "1,NULL,1,1"]
    );
    assert_eq!(
        run_naaj(
            JoinType::AntiSemiJoin,
            vec![0, 1],
            left_other,
            right_other,
            vec![other_gt],
            2
        )
        .await,
        vec!["1,1,1", "1,NULL,1"]
    );
}

// ---------------------------------------------------------------------------------------
// The v1 / v2 choice of `executorBuilder.buildHashJoin`
// ---------------------------------------------------------------------------------------

/// The key of one side of [`hash_join_plan`]: column 0 of that child, unique ID `id`.
fn side_col(id: i64) -> Arc<Column> {
    Arc::new(Column {
        unique_id: id,
        index: 0,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
}

/// A `PhysicalHashJoin` of a left child returning `0..5` and a right child returning `0..3`,
/// joined on `left = right` (`eq`), on `left <=> right` (`null_eq`), with that key null-aware
/// (`na`), or with no key at all (a cross join).
fn hash_join_plan(
    sctx: &MockSession,
    join_type: JoinType,
    key: Option<(&str, bool)>,
) -> crate::glue::Plan {
    use tidb_planner::PhysicalPlan as _;
    use tidb_planner::core::physical_plans::PhysicalHashJoin;
    use tidb_planner::property::StatsInfo;
    let (l, r) = (side_col(1), side_col(2));
    let (left, _) = crate::testutil::mock_plan_with_column(5, Arc::clone(&l));
    let (right, _) = crate::testutil::mock_plan_with_column(3, Arc::clone(&r));
    let mut p = PhysicalHashJoin {
        concurrency: 2,
        ..PhysicalHashJoin::default()
    };
    p.join_type = join_type;
    p.inner_child_idx = if join_type == JoinType::RightOuterJoin {
        0
    } else {
        1
    };
    if let Some((func, na)) = key {
        let cond = new_function(
            &*sctx.get_expr_ctx(),
            func,
            new_field_type(TypeTiny),
            vec![
                Expr::Column((*l).clone()).into_ref(),
                Expr::Column(Column {
                    index: 1,
                    ..(*r).clone()
                })
                .into_ref(),
            ],
        )
        .unwrap();
        if na {
            p.left_na_join_keys = vec![Arc::clone(&l)];
            p.right_na_join_keys = vec![Arc::clone(&r)];
            p.na_equal_conditions = vec![cond];
        } else {
            p.left_join_keys = vec![Arc::clone(&l)];
            p.right_join_keys = vec![Arc::clone(&r)];
            p.is_null_eq = vec![func == ast::NullEQ];
            p.equal_conditions = vec![cond];
        }
    }
    let mut out = vec![Arc::clone(&l)];
    match join_type {
        JoinType::SemiJoin | JoinType::AntiSemiJoin => {}
        // the match flag of the outer semi joins
        JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
            out.push(Arc::new(Column {
                unique_id: 3,
                index: 1,
                ret_type: Arc::new(new_field_type(TypeTiny)),
                ..Column::default()
            }))
        }
        _ => out.push(Arc::new(Column {
            index: 1,
            ..(*r).clone()
        })),
    }
    p.set_schema(new_schema(out));
    p.base_join.sp.base.children = vec![left, right];
    p.base_join.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 5.0,
        ..StatsInfo::default()
    })));
    Arc::new(p)
}

/// Builds `plan` and runs it: the rows sorted, or the build error.
async fn build_and_run(
    sctx: &mut MockSession,
    plan: &crate::glue::Plan,
) -> Result<Vec<String>, Error> {
    let mut b = crate::builder::new_executor_builder(
        &*sctx,
        None,
        Arc::new(crate::adapter::TelemetryInfo::default()),
    );
    let Some(mut e) = b.build(sctx, Some(plan)).await else {
        return Err(b.err.expect("no executor without an error"));
    };
    let ctx = exec_ctx(sctx);
    e.open(&ctx).await?;
    let types: Vec<FieldType> = exec::ret_types(e.as_ref())
        .iter()
        .map(|t| (**t).clone())
        .collect();
    let mut chk = exec::new_first_chunk(e.as_ref());
    let mut out = Vec::new();
    loop {
        e.next(&ctx, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        row_strings(&chk, &types, &mut out);
    }
    e.close().await?;
    Ok(sorted(out))
}

/// With `tidb_hash_join_version = optimized` Go v8.5.8 builds hash join v2 only when
/// `IsHashJoinV2Supported() && CanUseHashJoinV2()`: an inner / left outer / right outer join
/// with an equal key, no null-aware key and no `<=>`. Those stop at the not-yet-ported v2
/// executor (`blocked`, before any child is built); the semi joins, the anti semi joins, the
/// null-aware anti semi join (`NOT IN`), a `<=>` join and a cross join run on v1 and give the
/// same rows as with `legacy`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn optimized_hash_join_version_runs_go_v1_joins_on_v1() {
    let eq = Some((ast::EQ, false));
    let null_eq = Some((ast::NullEQ, false));
    let na = Some((ast::EQ, true));
    let v1_cases: &[(JoinType, Option<(&str, bool)>)] = &[
        (JoinType::SemiJoin, eq),
        (JoinType::AntiSemiJoin, eq),
        (JoinType::LeftOuterSemiJoin, eq),
        (JoinType::AntiLeftOuterSemiJoin, eq),
        (JoinType::AntiSemiJoin, na),
        (JoinType::AntiLeftOuterSemiJoin, na),
        (JoinType::InnerJoin, null_eq),
        (JoinType::LeftOuterJoin, null_eq),
        (JoinType::InnerJoin, None),
        (JoinType::LeftOuterJoin, None),
        (JoinType::RightOuterJoin, None),
    ];
    for &(tp, key) in v1_cases {
        let mut legacy = session();
        let plan = hash_join_plan(&legacy, tp, key);
        let want = build_and_run(&mut legacy, &plan).await.unwrap();
        assert!(!want.is_empty(), "{tp:?} {key:?}");
        let mut optimized = session();
        optimized
            .vars
            .set_system_var("tidb_hash_join_version", "optimized")
            .unwrap();
        assert!(optimized.vars.use_hash_join_v2);
        let got = build_and_run(&mut optimized, &plan).await.unwrap();
        assert_eq!(got, want, "{tp:?} {key:?}");
    }
    // The semi join keeps the left rows 0..3 that have a match on the right.
    let mut sctx = session();
    sctx.vars
        .set_system_var("tidb_hash_join_version", "optimized")
        .unwrap();
    let plan = hash_join_plan(&sctx, JoinType::SemiJoin, eq);
    assert_eq!(
        build_and_run(&mut sctx, &plan).await.unwrap(),
        vec!["0", "1", "2"]
    );
    let plan = hash_join_plan(&sctx, JoinType::AntiSemiJoin, eq);
    assert_eq!(
        build_and_run(&mut sctx, &plan).await.unwrap(),
        vec!["3", "4"]
    );
    let plan = hash_join_plan(&sctx, JoinType::InnerJoin, None);
    assert_eq!(build_and_run(&mut sctx, &plan).await.unwrap().len(), 15);

    // Go runs these on v2: during S3-S4 (v2-spec §9.1), EnableTmpStorageOnOOM=ON with P>1
    // falls back to v1, while EnableTmpStorageOnOOM=OFF runs on v2; both match legacy rows.
    for tp in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::RightOuterJoin,
    ] {
        let plan = hash_join_plan(&sctx, tp, eq);
        let mut legacy = session();
        assert!(!legacy.vars.use_hash_join_v2);
        let want = build_and_run(&mut legacy, &plan).await.unwrap();
        assert!(!want.is_empty(), "{tp:?}");
        {
            let _read = crate::testutil::SpillGlobalsFixture::acquire().await;
            let got = build_and_run(&mut sctx, &plan).await.unwrap();
            assert_eq!(got, want, "{tp:?} (S3/S4 spill-gated fallback)");
        }
        {
            let _off = crate::testutil::TmpStorageOomOffGuard::acquire().await;
            let mut b = crate::builder::new_executor_builder(
                &sctx,
                None,
                Arc::new(crate::adapter::TelemetryInfo::default()),
            );
            let exec = b.build(&mut sctx, Some(&plan)).await.unwrap();
            assert_eq!(exec.go_type_name(), "*join.HashJoinV2Exec", "{tp:?}");
            let got = build_and_run(&mut sctx, &plan).await.unwrap();
            assert_eq!(got, want, "{tp:?} (HashJoinV2Exec)");
        }
    }
}

/// D01.10 SP8: HashJoinV1 write-phase spill across all join types (Inner, LeftOuter, RightOuter,
/// Semi, AntiSemi, LeftOuterSemi, AntiLeftOuterSemi, UseOuterToBuild, and NAAJ), plus early drop
/// without `Close`, asserting exact row parity, non-zero disk usage, and zero memory/disk leaks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d0110_sp8_hash_join_v1_write_phase_spill_all_join_types() {
    use tidb_base::mysql::TypeVarchar;

    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;

    // Use a 3-column `(k BIGINT, v BIGINT, pad VARCHAR(256))` schema so the build RowContainer
    // (~350 KiB for 1500 rows with 200-byte payload) dominates the non-spillable hash table
    // (~40 KiB), matching real SQL tables where spilling RowContainer frees enough memory to stay
    // below a 128 KiB quota.
    let wide_types = || {
        vec![
            new_field_type(TypeLonglong),
            new_field_type(TypeLonglong),
            new_field_type(TypeVarchar),
        ]
    };
    let make_wide_chunks = |rows: &[(Option<i64>, Option<i64>)], pad_byte: u8| -> Vec<Chunk> {
        let tps = wide_types();
        let pad = vec![pad_byte; 200];
        rows.chunks(100)
            .map(|batch| {
                let mut chk = new_chunk_with_capacity(&tps, batch.len().max(1));
                for &(a, b) in batch {
                    match a {
                        Some(v) => chk.append_int64(0, v),
                        None => chk.append_null(0),
                    }
                    match b {
                        Some(v) => chk.append_int64(1, v),
                        None => chk.append_null(1),
                    }
                    chk.append_bytes(2, &pad);
                }
                chk
            })
            .collect()
    };
    let make_wide_exec = |sctx: &MockSession,
                          jt: JoinType,
                          build_side: usize,
                          use_outer_to_build: bool,
                          is_null_aware: bool,
                          left_chks: Vec<Chunk>,
                          right_chks: Vec<Chunk>,
                          concurrency: usize|
     -> HashJoinV1Exec {
        let side_tp = wide_types();
        let key_tp = if is_null_aware {
            vec![new_field_type(TypeLonglong), new_field_type(TypeLonglong)]
        } else {
            vec![new_field_type(TypeLonglong)]
        };
        let out_tp = match jt {
            JoinType::SemiJoin | JoinType::AntiSemiJoin => side_tp.clone(),
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
                let mut t = side_tp.clone();
                t.push(new_field_type(TypeTiny));
                t
            }
            _ => [side_tp.clone(), side_tp.clone()].concat(),
        };
        let mk_src = |batches: Vec<Chunk>, id: isize| {
            Box::new(BatchSource {
                base: new_base_executor_v2(
                    &sctx.vars,
                    &sctx.sql_killer(),
                    Some(schema_of(&side_tp)),
                    id,
                    vec![],
                ),
                batches,
                ptr: 0,
                err_at: None,
                flags: Flags::default(),
                gate: None,
            })
        };
        let left_exec = mk_src(left_chks, 10);
        let right_exec = mk_src(right_chks, 11);
        let jctx = joiner_ctx(sctx);
        let inner_child = if use_outer_to_build {
            1 - build_side
        } else {
            build_side
        };
        let defaults = vec![Datum::default(); 3];
        let (key_idxs, na_key_idxs) = if is_null_aware {
            (vec![], vec![0, 1])
        } else {
            (vec![0], vec![])
        };
        let workers: Vec<_> = (0..concurrency)
            .map(|id| {
                let joiner = new_joiner(
                    &jctx,
                    jt,
                    inner_child == 0,
                    &defaults,
                    vec![],
                    &side_tp,
                    &side_tp,
                    None,
                    is_null_aware,
                )
                .unwrap();
                ProbeWorkerV1::new(id, key_idxs.clone(), na_key_idxs.clone(), joiner)
            })
            .collect();
        let hj_ctx = HashJoinCtxV1 {
            sess_ctx: jctx,
            concurrency,
            is_null_eq: if is_null_aware { vec![] } else { vec![false] },
            join_type: jt,
            is_null_aware,
            use_outer_to_build,
            is_outer_join: matches!(jt, JoinType::LeftOuterJoin | JoinType::RightOuterJoin),
            probe_types: key_tp.clone(),
            build_types: key_tp,
            outer_filter: vec![],
        };
        let base = new_base_executor(
            &sctx.vars,
            &sctx.sql_killer(),
            Some(schema_of(&out_tp)),
            1,
            vec![left_exec, right_exec],
        );
        new_hash_join_v1_exec(
            base,
            hj_ctx,
            build_side,
            BuildWorkerV1::new(key_idxs, na_key_idxs),
            workers,
        )
    };
    let setup_quota = |quota: i64| {
        let mut sctx = session();
        let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, quota);
        sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
        let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        stmt_mem.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(-1, -1);
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        (sctx, sess_tracker, stmt_mem, stmt_disk)
    };

    // 1. Standard join types (Inner, LeftOuter, RightOuter, Semi, AntiSemi, LeftOuterSemi,
    //    AntiLeftOuterSemi, UseOuterToBuild) + NAAJ (AntiSemiJoin, AntiLeftOuterSemiJoin).
    let build_rows: Vec<(Option<i64>, Option<i64>)> = (0..1500)
        .map(|i| {
            let k = if i % 15 == 0 {
                None
            } else {
                Some((i % 200) * 2)
            };
            (k, Some(-i))
        })
        .collect();
    let probe_rows: Vec<(Option<i64>, Option<i64>)> = (0..1000)
        .map(|i| (if i % 17 == 0 { None } else { Some(i % 500) }, Some(i)))
        .collect();
    let naaj_build: Vec<(Option<i64>, Option<i64>)> = (0..1500)
        .map(|i| {
            let a = if i % 20 == 0 { None } else { Some(i % 200) };
            let b = if i % 30 == 0 { None } else { Some(i % 100) };
            (a, b)
        })
        .collect();
    let naaj_probe: Vec<(Option<i64>, Option<i64>)> = (0..400)
        .map(|i| {
            let a = if i % 13 == 0 { None } else { Some(i % 250) };
            let b = if i % 19 == 0 { None } else { Some(i % 120) };
            (a, b)
        })
        .collect();

    let cases = [
        (JoinType::InnerJoin, 1, false, false),
        (JoinType::LeftOuterJoin, 1, false, false),
        (JoinType::RightOuterJoin, 0, false, false),
        (JoinType::SemiJoin, 1, false, false),
        (JoinType::AntiSemiJoin, 1, false, false),
        (JoinType::LeftOuterSemiJoin, 1, false, false),
        (JoinType::AntiLeftOuterSemiJoin, 1, false, false),
        (JoinType::LeftOuterJoin, 0, true, false),
        (JoinType::AntiSemiJoin, 1, false, true),
        (JoinType::AntiLeftOuterSemiJoin, 1, false, true),
    ];

    for (jt, build_side, use_outer_to_build, is_null_aware) in cases {
        let (p_rows, b_rows) = if is_null_aware {
            (&naaj_probe, &naaj_build)
        } else {
            (&probe_rows, &build_rows)
        };
        let mk_sides = || {
            if build_side == 1 {
                (
                    make_wide_chunks(p_rows, b'p'),
                    make_wide_chunks(b_rows, b'b'),
                )
            } else {
                (
                    make_wide_chunks(b_rows, b'b'),
                    make_wide_chunks(p_rows, b'p'),
                )
            }
        };

        // Unspilled baseline (no quota limit).
        let (l_ref, r_ref) = mk_sides();
        let ref_sctx = session();
        let ref_ctx = exec_ctx(&ref_sctx);
        let mut ref_e = make_wide_exec(
            &ref_sctx,
            jt,
            build_side,
            use_outer_to_build,
            is_null_aware,
            l_ref,
            r_ref,
            1,
        );
        ref_e.open(&ref_ctx).await.unwrap();
        let (expected_raw, ref_err) = run(&ref_ctx, &mut ref_e).await;
        assert!(ref_err.is_none(), "baseline {jt:?}: {ref_err:?}");
        ref_e.close().await.unwrap();
        let expected = sorted(expected_raw);

        // Spilled run under 128 KiB quota.
        let (l_sp, r_sp) = mk_sides();
        let (sctx, sess_tracker, stmt_mem, stmt_disk) = setup_quota(128 << 10);
        let ctx = exec_ctx(&sctx);
        let mut e = make_wide_exec(
            &sctx,
            jt,
            build_side,
            use_outer_to_build,
            is_null_aware,
            l_sp,
            r_sp,
            2,
        );
        e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut e).await;
        assert!(
            err.is_none(),
            "jt={jt:?} outer_build={use_outer_to_build} naaj={is_null_aware}: {err:?}"
        );
        assert_eq!(
            sorted(rows),
            expected,
            "jt={jt:?} outer_build={use_outer_to_build} naaj={is_null_aware}"
        );
        assert!(
            stmt_disk.max_consumed() > 0,
            "jt={jt:?} outer_build={use_outer_to_build} naaj={is_null_aware}: expected disk > 0"
        );
        e.close().await.unwrap();
        assert_eq!(stmt_disk.bytes_consumed(), 0, "jt={jt:?}");
        drop(e);
        assert_eq!(stmt_mem.bytes_consumed(), 0, "jt={jt:?}");
        assert_eq!(sess_tracker.bytes_consumed(), 0, "jt={jt:?}");
    }

    // 2. Early Drop without Close while spilled zeroes both memory and disk trackers cleanly.
    let (sctx, sess_tracker, stmt_mem, stmt_disk) = setup_quota(128 << 10);
    let ctx = exec_ctx(&sctx);
    let mut e = make_wide_exec(
        &sctx,
        JoinType::InnerJoin,
        1,
        false,
        false,
        make_wide_chunks(&probe_rows, b'p'),
        make_wide_chunks(&build_rows, b'b'),
        2,
    );
    let gone = e.last_owner_gone();
    e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&e);
    e.next(&ctx, &mut chk).await.unwrap();
    assert!(stmt_disk.max_consumed() > 0, "expected spill before drop");
    drop(e);
    wait_last_owner_gone(gone).await;
    assert_eq!(stmt_mem.bytes_consumed(), 0);
    assert_eq!(sess_tracker.bytes_consumed(), 0);
    assert_eq!(stmt_disk.bytes_consumed(), 0);
}

/// D01.10 SP8: HashJoinV1 ReadOnly-phase non-blocking background spill under BOTH
/// `Topology::Steal` and `Topology::NoSteal`. The build side stays below `tidb_mem_quota_query`
/// during build (zero write-phase spill), then an external tracker pushes session memory over
/// quota during probe while the build side is in `ReadOnly` phase: `SpillDiskAction` offloads
/// via `BlockingPool::try_spawn_blocking` with zero 8175, zero poll-stall, exact row parity,
/// non-zero disk peak, and zero leaked bytes after `close()`.
#[test]
fn d0110_sp8_hash_join_v1_readonly_background_spill_steal_and_nosteal() {
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};

    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let pool = rt.pool().clone();

        rt.block_on(async move {
            let spill = crate::testutil::SpillGlobalsFixture::acquire().await;
            let build_rows: Vec<(Option<i64>, i64)> =
                (0..3000).map(|i| (Some((i % 500) * 2), -i)).collect();
            let probe_rows: Vec<(Option<i64>, i64)> =
                (0..6000).map(|i| (Some(i % 1200), i)).collect();

            let mk_case = |concurrency: usize| {
                let mut case = Case::new(JoinType::InnerJoin, 1);
                case.left = probe_rows.chunks(200).flat_map(|c| chunks(&[c])).collect();
                case.right = build_rows.chunks(200).flat_map(|c| chunks(&[c])).collect();
                case.concurrency = concurrency;
                case
            };

            let ref_sctx = session();
            let expected = sorted(core_join(&ref_sctx, &mk_case(1), 1024));

            // 512 KiB quota: 3000 build rows fit well under quota during build (~160 KiB total:
            // ~80 KiB RowContainer + ~80 KiB hash table), so zero write-phase spill occurs.
            let quota: i64 = 512 << 10;
            let mut sctx = session();
            let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, quota);
            sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
            let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
            stmt_mem.attach_to(&sess_tracker).unwrap();
            let stmt_disk = new_tracker(-1, -1);
            sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
            let mut ctx = exec_ctx(&sctx);
            ctx.pool = Some(pool);

            let mut b = build_exec_with_access(&spill, &sctx, mk_case(2), None, None);
            b.e.open(&ctx).await.unwrap();

            let types: Vec<FieldType> =
                b.e.base()
                    .meta
                    .ret_field_types()
                    .iter()
                    .map(|t| (**t).clone())
                    .collect();
            let mut chk = exec::new_first_chunk(&b.e);
            let mut out = Vec::new();
            // First Next triggers build + marks RowContainer ReadOnly, producing first probe batch.
            b.e.next(&ctx, &mut chk).await.unwrap();
            assert!(
                chk.num_rows() > 0,
                "topology={topology:?}: expected first batch"
            );
            assert_eq!(
                stmt_disk.max_consumed(),
                0,
                "topology={topology:?}: build side must fit under quota before probe pressure"
            );
            row_strings(&chk, &types, &mut out);

            // Simulate a parent operator (e.g. SortExec) allocating past the session quota while
            // HashJoinV1 build side is in ReadOnly phase: consumes enough to cross 512 KiB now,
            // while leaving headroom for the hash table + probe chunks once RowContainer spills.
            let parent_pressure = new_tracker(999, -1);
            parent_pressure.attach_to(&sess_tracker).unwrap();
            let cur = sess_tracker.bytes_consumed();
            let push = (quota - cur + (16 << 10)).max(quota / 2);
            parent_pressure.consume(push).unwrap();
            // Deterministically wait for the spawned ReadOnly background spill to finish so
            // subsequent probe reads exercise the spilled disk path with zero timing flakes.
            if let Some(action) = b.e.spill_action_for_test() {
                action.wait_for_in_flight_async().await;
            }

            loop {
                b.e.next(&ctx, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                row_strings(&chk, &types, &mut out);
            }

            assert_eq!(sorted(out), expected, "topology={topology:?}");
            assert!(
                stmt_disk.max_consumed() > 0,
                "topology={topology:?}: expected ReadOnly background spill disk > 0"
            );
            b.e.close().await.unwrap();
            let _ = parent_pressure.replace_bytes_used(0);
            let _ = parent_pressure.detach();
            assert_eq!(stmt_mem.bytes_consumed(), 0, "topology={topology:?}");
            assert_eq!(sess_tracker.bytes_consumed(), 0, "topology={topology:?}");
            assert_eq!(stmt_disk.bytes_consumed(), 0, "topology={topology:?}");
        });
    }
}

/// D01.10 SP8 (Lucky #1272 review advice): mid-probe forced ReadOnly spill vs in-memory parity
/// across every HashJoinV1 joiner variant (Inner, LeftOuter, RightOuter, Semi, AntiSemi,
/// LeftOuterSemi, AntiLeftOuterSemi, UseOuterToBuild, and NAAJ AntiSemi / AntiLeftOuterSemi).
/// Build completes fully in memory (0 disk bytes), the first probe batch runs in memory, then
/// external memory pressure forces `RowContainer` into ReadOnly background spill mid-probe and
/// remaining probe batches read from disk, verifying exact row parity and zero tracker leaks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d0110_sp8_hash_join_v1_mid_probe_forced_spill_all_joiners_parity() {
    use tidb_base::mysql::TypeVarchar;
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let side_tp = vec![
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
        new_field_type(TypeVarchar),
    ];
    let make_wide_chunks = |rows: &[(Option<i64>, Option<i64>)], tag: u8| -> Vec<Chunk> {
        let pad = vec![tag; 128];
        rows.chunks(64)
            .map(|batch| {
                let mut chk = new_chunk_with_capacity(&side_tp, batch.len().max(1));
                for &(a, b) in batch {
                    match a {
                        Some(v) => chk.append_int64(0, v),
                        None => chk.append_null(0),
                    }
                    match b {
                        Some(v) => chk.append_int64(1, v),
                        None => chk.append_null(1),
                    }
                    chk.append_bytes(2, &pad);
                }
                chk
            })
            .collect()
    };
    let make_wide_exec = |sctx: &MockSession,
                          join_type: JoinType,
                          build_side: usize,
                          use_outer_to_build: bool,
                          is_null_aware: bool,
                          left: Vec<Chunk>,
                          right: Vec<Chunk>,
                          concurrency: usize| {
        let mk_src = |batches: Vec<Chunk>, id: isize| {
            Box::new(BatchSource {
                base: new_base_executor_v2(
                    &sctx.vars,
                    &sctx.sql_killer(),
                    Some(schema_of(&side_tp)),
                    id,
                    vec![],
                ),
                batches,
                ptr: 0,
                err_at: None,
                flags: Flags::default(),
                gate: None,
            })
        };
        let is_outer = matches!(
            join_type,
            JoinType::LeftOuterJoin | JoinType::RightOuterJoin
        );
        let out_tp = match join_type {
            JoinType::SemiJoin | JoinType::AntiSemiJoin => side_tp.clone(),
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
                let mut t = side_tp.clone();
                t.push(new_field_type(TypeTiny));
                t
            }
            _ => {
                let mut t = side_tp.clone();
                t.extend(side_tp.clone());
                t
            }
        };
        let (key_idxs, na_key_idxs, key_tp) = if is_null_aware {
            (
                vec![],
                vec![0, 1],
                vec![side_tp[0].clone(), side_tp[1].clone()],
            )
        } else {
            (vec![0], vec![], vec![side_tp[0].clone()])
        };
        let jctx = joiner_ctx(sctx);
        let defaults = vec![Datum::default(); side_tp.len()];
        let mut workers = Vec::with_capacity(concurrency);
        for id in 0..concurrency {
            let joiner = new_joiner(
                &jctx,
                join_type,
                build_side == 0,
                &defaults,
                vec![],
                &side_tp,
                &side_tp,
                None,
                use_outer_to_build,
            )
            .unwrap();
            workers.push(ProbeWorkerV1::new(
                id,
                key_idxs.clone(),
                na_key_idxs.clone(),
                joiner,
            ));
        }
        let hj_ctx = HashJoinCtxV1 {
            sess_ctx: jctx,
            concurrency,
            is_null_eq: if is_null_aware { vec![] } else { vec![false] },
            join_type,
            is_null_aware,
            use_outer_to_build,
            is_outer_join: is_outer,
            probe_types: key_tp.clone(),
            build_types: key_tp,
            outer_filter: vec![],
        };
        let base = new_base_executor(
            &sctx.vars,
            &sctx.sql_killer(),
            Some(schema_of(&out_tp)),
            1,
            vec![mk_src(left, 10), mk_src(right, 11)],
        );
        new_hash_join_v1_exec(
            base,
            hj_ctx,
            build_side,
            BuildWorkerV1::new(key_idxs, na_key_idxs),
            workers,
        )
    };

    let build_rows: Vec<(Option<i64>, Option<i64>)> = (0..1200)
        .map(|i| {
            let k = if i % 15 == 0 {
                None
            } else {
                Some((i % 200) * 2)
            };
            (k, Some(-i))
        })
        .collect();
    let probe_rows: Vec<(Option<i64>, Option<i64>)> = (0..1600)
        .map(|i| (if i % 17 == 0 { None } else { Some(i % 500) }, Some(i)))
        .collect();
    // Partial-NULL keys `(NULL, b)` and `(a, NULL)` without an all-NULL `(NULL, NULL)` build row,
    // so NAAJ AntiSemiJoin emits multiple batches and exercises both matched and partial-NULL paths.
    let naaj_build: Vec<(Option<i64>, Option<i64>)> = (0..1200)
        .map(|i| {
            let a = if i % 20 == 1 { None } else { Some(i % 200) };
            let b = if i % 30 == 2 { None } else { Some(i % 100) };
            (a, b)
        })
        .collect();
    let naaj_probe: Vec<(Option<i64>, Option<i64>)> = (0..1600)
        .map(|i| {
            let a = if i % 13 == 0 { None } else { Some(i % 250) };
            let b = if i % 19 == 0 { None } else { Some(i % 120) };
            (a, b)
        })
        .collect();

    let cases = [
        (JoinType::InnerJoin, 1, false, false),
        (JoinType::LeftOuterJoin, 1, false, false),
        (JoinType::RightOuterJoin, 0, false, false),
        (JoinType::SemiJoin, 1, false, false),
        (JoinType::AntiSemiJoin, 1, false, false),
        (JoinType::LeftOuterSemiJoin, 1, false, false),
        (JoinType::AntiLeftOuterSemiJoin, 1, false, false),
        (JoinType::LeftOuterJoin, 0, true, false),
        (JoinType::AntiSemiJoin, 1, false, true),
        (JoinType::AntiLeftOuterSemiJoin, 1, false, true),
    ];

    // Generous quota (4 MiB) so build stays 100% in memory; then external pressure crosses it mid-probe.
    let quota: i64 = 4 << 20;
    for (jt, build_side, use_outer_to_build, is_null_aware) in cases {
        let (p_rows, b_rows) = if is_null_aware {
            (&naaj_probe, &naaj_build)
        } else {
            (&probe_rows, &build_rows)
        };
        let mk_sides = || {
            if build_side == 1 {
                (
                    make_wide_chunks(p_rows, b'p'),
                    make_wide_chunks(b_rows, b'b'),
                )
            } else {
                (
                    make_wide_chunks(b_rows, b'b'),
                    make_wide_chunks(p_rows, b'p'),
                )
            }
        };

        // In-memory baseline.
        let (l_ref, r_ref) = mk_sides();
        let ref_sctx = session();
        let ref_ctx = exec_ctx(&ref_sctx);
        let mut ref_e = make_wide_exec(
            &ref_sctx,
            jt,
            build_side,
            use_outer_to_build,
            is_null_aware,
            l_ref,
            r_ref,
            1,
        );
        ref_e.open(&ref_ctx).await.unwrap();
        let (expected_raw, ref_err) = run(&ref_ctx, &mut ref_e).await;
        assert!(ref_err.is_none(), "baseline {jt:?}: {ref_err:?}");
        ref_e.close().await.unwrap();
        let expected = sorted(expected_raw);

        // Mid-probe forced ReadOnly spill run.
        let (l_sp, r_sp) = mk_sides();
        let mut sctx = session();
        sctx.vars.init_chunk_size = 64;
        sctx.vars.max_chunk_size = 64;
        let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, quota);
        sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
        let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        stmt_mem.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(-1, -1);
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ctx = exec_ctx(&sctx);
        let mut e = make_wide_exec(
            &sctx,
            jt,
            build_side,
            use_outer_to_build,
            is_null_aware,
            l_sp,
            r_sp,
            2,
        );
        e.open(&ctx).await.unwrap();

        let types: Vec<FieldType> = e
            .base()
            .meta
            .ret_field_types()
            .iter()
            .map(|t| (**t).clone())
            .collect();
        let mut chk = exec::new_first_chunk(&e);
        let mut out = Vec::new();
        // First batch runs with RowContainer in memory (0 disk bytes).
        e.next(&ctx, &mut chk).await.unwrap();
        assert!(
            chk.num_rows() > 0,
            "jt={jt:?} outer_build={use_outer_to_build} naaj={is_null_aware}: expected first batch"
        );
        assert_eq!(
            stmt_disk.max_consumed(),
            0,
            "jt={jt:?} outer_build={use_outer_to_build} naaj={is_null_aware}: build must stay in memory"
        );
        row_strings(&chk, &types, &mut out);

        // Force ReadOnly background spill mid-probe and wait deterministically for it to finish.
        let parent_pressure = new_tracker(999, -1);
        parent_pressure.attach_to(&sess_tracker).unwrap();
        let push = (quota - sess_tracker.bytes_consumed() + (16 << 10)).max(quota / 2);
        parent_pressure.consume(push).unwrap();
        if let Some(action) = e.spill_action_for_test() {
            action.wait_for_in_flight_async().await;
        }

        // Drain remaining probe batches (and unmatched build scan if UseOuterToBuild) from disk.
        loop {
            e.next(&ctx, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            row_strings(&chk, &types, &mut out);
        }

        assert_eq!(
            sorted(out),
            expected,
            "jt={jt:?} outer_build={use_outer_to_build} naaj={is_null_aware}: mid-probe spill parity"
        );
        assert!(
            stmt_disk.max_consumed() > 0,
            "jt={jt:?} outer_build={use_outer_to_build} naaj={is_null_aware}: expected mid-probe disk > 0"
        );
        e.close().await.unwrap();
        let _ = parent_pressure.replace_bytes_used(0);
        let _ = parent_pressure.detach();
        drop(e);
        assert_eq!(stmt_disk.bytes_consumed(), 0, "jt={jt:?}");
        assert_eq!(stmt_mem.bytes_consumed(), 0, "jt={jt:?}");
        assert_eq!(sess_tracker.bytes_consumed(), 0, "jt={jt:?}");
    }
}
