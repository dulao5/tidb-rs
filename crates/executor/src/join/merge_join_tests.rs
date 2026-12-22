//! Tests of the merge join (spec `specs/D12.8-merge-join/spec.md` §5): the executor over mock
//! children whose rows are sorted on the join key, compared with nested loops in outer order
//! (the order the merge join produces): every join type the joiners support, ascending and
//! descending keys, duplicate keys on both sides, groups spanning chunk boundaries, NULL keys,
//! an outer filter, other conditions, small result chunks; the group iterator over the row
//! container and the child chunk; child errors, `Close` in the middle and a re-open, a drop
//! in the middle, the memory quota; and the builder.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeTiny};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_chunk::iterator::Iterator as _;
use tidb_chunk::row_container::new_row_container;
use tidb_expression::builtin_compare::CompareFunc;
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Constant, Expr, ExprRef, Schema};
use tidb_memory::action::PanicOnExceed;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_planner::PhysicalPlan as _;
use tidb_planner::core::physical_plans::{BasePhysicalJoin, PhysicalMergeJoin};
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_types::datum::new_int_datum;
use tidb_types::field_type::new_field_type;

use super::merge_join::MergeJoinExec;
use super::merge_join_core::{GroupRows, GroupRowsIter};
use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::new_executor_builder;
use crate::exec::ExecCtx;
use crate::glue::{Plan, SessionContext};
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};

type Rows = Vec<(Option<i64>, i64)>;

#[derive(Clone, Default)]
struct Flags {
    closed: Arc<AtomicUsize>,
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
        self.flags.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn session_with(max: i64) -> MockSession {
    let mut ctx = MockSession::new(1);
    let vars = &mut ctx.vars;
    vars.init_chunk_size = max.min(32);
    vars.max_chunk_size = max;
    vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, -1));
    vars.stmt_ctx_mut().disk_tracker = Some(new_tracker(-1, -1));
    ctx
}

fn exec_ctx(sctx: &MockSession) -> ExecCtx {
    ExecCtx::new(sctx.vars.stmt_ctx_arc())
}

/// The columns of both sides: `(k BIGINT, v BIGINT)`.
fn side_types() -> Vec<FieldType> {
    vec![new_field_type(TypeLonglong), new_field_type(TypeLonglong)]
}

fn col(index: isize) -> Arc<Column> {
    Arc::new(Column {
        unique_id: index as i64 + 1,
        index,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
}

fn schema_of(n: usize) -> Schema {
    new_schema((0..n).map(|i| col(i as isize)).collect())
}

/// `col(index) > v`.
fn gt(sctx: &MockSession, index: isize, v: i64) -> ExprRef {
    new_function(
        &*sctx.get_expr_ctx(),
        ast::GT,
        new_field_type(TypeLonglong),
        vec![
            Expr::Column((*col(index)).clone()).into_ref(),
            Expr::Constant(Constant::new(new_int_datum(v), new_field_type(TypeTiny))).into_ref(),
        ],
    )
    .unwrap()
}

/// Chunks of `sizes[i % len]` rows each.
fn chunks_of(rows: &[(Option<i64>, i64)], sizes: &[usize]) -> Vec<Chunk> {
    let mut out = Vec::new();
    let mut i = 0;
    let mut n = 0;
    while i < rows.len() {
        let size = sizes[n % sizes.len()].max(1);
        let end = (i + size).min(rows.len());
        let mut chk = new_chunk_with_capacity(&side_types(), end - i);
        for &(k, v) in &rows[i..end] {
            match k {
                Some(k) => chk.append_int64(0, k),
                None => chk.append_null(0),
            }
            chk.append_int64(1, v);
        }
        out.push(chk);
        i = end;
        n += 1;
    }
    out
}

fn source(sctx: &MockSession, batches: Vec<Chunk>, err_at: Option<usize>) -> (Source, Flags) {
    let flags = Flags::default();
    (
        Source {
            base: new_base_executor_v2(
                &sctx.vars,
                &sctx.sql_killer(),
                Some(schema_of(2)),
                1,
                Vec::new(),
            ),
            batches,
            ptr: 0,
            err_at,
            flags: flags.clone(),
        },
        flags,
    )
}

fn key_str(k: Option<i64>) -> String {
    k.map_or("NULL".to_string(), |k| k.to_string())
}

fn row_strings(chk: &Chunk, n_cols: usize, out: &mut Vec<String>) {
    let tp = new_field_type(TypeLonglong);
    for i in 0..chk.num_rows() {
        let row = chk.get_row(i);
        let cells: Vec<String> = (0..n_cols)
            .map(|c| {
                let d = row.get_datum(c, &tp);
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

/// A merge join of the left child with the right child on `l.k = r.k`; both sides sorted on
/// `k` (NULL first ascending, last descending), stable within a key.
#[derive(Clone, Debug)]
struct Case {
    join_type: JoinType,
    left: Rows,
    right: Rows,
    left_chunks: Vec<usize>,
    right_chunks: Vec<usize>,
    desc: bool,
    /// The outer side's filter `outer.v > x` (the left conditions, or the right ones for a
    /// right outer join).
    outer_filter_gt: Option<i64>,
    /// The other condition `col(c) > x` on the joined row `(l.k, l.v, r.k, r.v)`.
    other_gt: Option<(isize, i64)>,
    max_chunk_size: i64,
    left_err_at: Option<usize>,
    right_err_at: Option<usize>,
}

fn sort_rows(rows: &mut Rows, desc: bool) {
    // Option orders None first: ascending NULL first, descending NULL last.
    rows.sort_by(|a, b| if desc { b.0.cmp(&a.0) } else { a.0.cmp(&b.0) });
}

impl Case {
    fn new(join_type: JoinType, left: Rows, right: Rows) -> Case {
        let mut c = Case {
            join_type,
            left,
            right,
            left_chunks: vec![3],
            right_chunks: vec![2],
            desc: false,
            outer_filter_gt: None,
            other_gt: None,
            max_chunk_size: 1024,
            left_err_at: None,
            right_err_at: None,
        };
        c.sort();
        c
    }

    fn sort(&mut self) {
        sort_rows(&mut self.left, self.desc);
        sort_rows(&mut self.right, self.desc);
    }

    fn out_cols(&self) -> usize {
        match self.join_type {
            JoinType::SemiJoin | JoinType::AntiSemiJoin => 2,
            _ => 4,
        }
    }

    /// The result by nested loops in outer order.
    fn expected(&self) -> Vec<String> {
        let right_outer = self.join_type == JoinType::RightOuterJoin;
        let (outer, inner) = if right_outer {
            (&self.right, &self.left)
        } else {
            (&self.left, &self.right)
        };
        let mut out = Vec::new();
        for &(ok, ov) in outer {
            let passes = self.outer_filter_gt.is_none_or(|x| ov > x);
            let joined = |ik: Option<i64>, iv: i64| -> [Option<i64>; 4] {
                if right_outer {
                    [ik, Some(iv), ok, Some(ov)]
                } else {
                    [ok, Some(ov), ik, Some(iv)]
                }
            };
            let matches: Vec<[Option<i64>; 4]> = inner
                .iter()
                .filter(|(ik, _)| passes && ok.is_some() && *ik == ok)
                .map(|&(ik, iv)| joined(ik, iv))
                .filter(|r| {
                    self.other_gt
                        .is_none_or(|(c, x)| r[c as usize].is_some_and(|v| v > x))
                })
                .collect();
            let fmt =
                |r: &[Option<i64>]| r.iter().map(|v| key_str(*v)).collect::<Vec<_>>().join(",");
            let o = format!("{},{}", key_str(ok), ov);
            match self.join_type {
                JoinType::InnerJoin => out.extend(matches.iter().map(|r| fmt(r))),
                JoinType::LeftOuterJoin => {
                    if matches.is_empty() {
                        out.push(format!("{o},NULL,NULL"));
                    }
                    out.extend(matches.iter().map(|r| fmt(r)));
                }
                JoinType::RightOuterJoin => {
                    if matches.is_empty() {
                        out.push(format!("NULL,NULL,{o}"));
                    }
                    out.extend(matches.iter().map(|r| fmt(r)));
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
                _ => unreachable!(),
            }
        }
        out
    }
}

struct Built {
    e: MergeJoinExec,
    left: Flags,
    right: Flags,
    _spill: Option<crate::testutil::SpillGlobalsFixture>,
}

/// A mock child plan with the schema `(k, v)` (only its schema is read: the child executors
/// are passed to the builder).
fn child_plan() -> Plan {
    let (p, _) = crate::testutil::mock_plan(0);
    let mut mock = p
        .as_any()
        .downcast_ref::<crate::testutil::MockPhysicalPlan>()
        .unwrap()
        .clone();
    mock.set_schema(schema_of(2));
    Arc::new(mock)
}

/// The executor `buildMergeJoin` makes for the case's plan, over two mock children, holding a
/// shared [`crate::testutil::SpillGlobalsFixture`] read guard for its lifetime.
async fn build_exec(sctx: &mut MockSession, case: &Case) -> Built {
    let spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let mut built = build_exec_with_access(&spill, sctx, case);
    built._spill = Some(spill);
    built
}

/// Variant of [`build_exec`] for tests that already hold a [`crate::testutil::SpillGlobalsAccess`]
/// guard (such as [`crate::testutil::TmpStorageOomOffGuard`]).
fn build_exec_with_access(
    _access: &impl crate::testutil::SpillGlobalsAccess,
    sctx: &mut MockSession,
    case: &Case,
) -> Built {
    let (left, lf) = source(
        sctx,
        chunks_of(&case.left, &case.left_chunks),
        case.left_err_at,
    );
    let (right, rf) = source(
        sctx,
        chunks_of(&case.right, &case.right_chunks),
        case.right_err_at,
    );
    let right_outer = case.join_type == JoinType::RightOuterJoin;
    let other: Vec<ExprRef> = case.other_gt.iter().map(|&(c, x)| gt(sctx, c, x)).collect();
    // The outer filter on `v`: the left child's column 1, or the right child's (index 1 in
    // its own schema, as the planner resolves the side conditions).
    let filter: Vec<ExprRef> = case
        .outer_filter_gt
        .iter()
        .map(|&x| gt(sctx, 1, x))
        .collect();
    let (left_conditions, right_conditions) = if right_outer {
        (Vec::new(), filter)
    } else {
        (filter, Vec::new())
    };
    let mut mj = PhysicalMergeJoin {
        base_join: BasePhysicalJoin {
            join_type: case.join_type,
            left_join_keys: vec![col(0)],
            right_join_keys: vec![col(0)],
            left_conditions,
            right_conditions,
            other_conditions: other,
            ..Default::default()
        },
        compare_funcs: vec![CompareFunc::Int],
        desc: case.desc,
    };
    mj.set_children(vec![child_plan(), child_plan()]);
    mj.set_schema(schema_of(case.out_cols()));
    let mut b = new_executor_builder(sctx, None, Arc::new(TelemetryInfo::default()));
    let e = b
        .build_merge_join_from_child_execs(sctx, &mj, Box::new(left), Box::new(right))
        .unwrap_or_else(|| panic!("{:?}", b.err));
    Built {
        e,
        left: lf,
        right: rf,
        _spill: None,
    }
}

/// Runs to the end (or the first error); the rows and the number of `Next` calls.
async fn run(ctx: &ExecCtx, e: &mut dyn Executor, n_cols: usize) -> (Vec<String>, Option<Error>) {
    let mut out = Vec::new();
    let mut chk = exec::new_first_chunk(e);
    for _ in 0..100_000 {
        if let Err(err) = e.next(ctx, &mut chk).await {
            return (out, Some(err));
        }
        if chk.num_rows() == 0 {
            return (out, None);
        }
        assert!(
            chk.num_rows() <= e.max_chunk_size() as usize + 1,
            "{} rows in a chunk of {}",
            chk.num_rows(),
            e.max_chunk_size()
        );
        row_strings(&chk, n_cols, &mut out);
    }
    panic!("the merge join does not end");
}

async fn check(case: &Case) {
    let mut sctx = session_with(case.max_chunk_size);
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    let ctx = exec_ctx(&sctx);
    let mut b = build_exec(&mut sctx, case).await;
    b.e.open(&ctx).await.unwrap();
    let (rows, err) = run(&ctx, &mut b.e, case.out_cols()).await;
    assert!(err.is_none(), "{case:?}: {err:?}");
    assert_eq!(rows, case.expected(), "{case:?}");
    b.e.close().await.unwrap();
    assert!(b.e.mem_tracker_for_test().is_none());
    assert_eq!(stmt_tracker.bytes_consumed(), 0, "{case:?}");
    assert_eq!(b.left.closed.load(Ordering::SeqCst), 1);
    assert_eq!(b.right.closed.load(Ordering::SeqCst), 1);
}

const JOIN_TYPES: [JoinType; 5] = [
    JoinType::InnerJoin,
    JoinType::LeftOuterJoin,
    JoinType::RightOuterJoin,
    JoinType::SemiJoin,
    JoinType::AntiSemiJoin,
];

/// Duplicate keys on both sides; the inner groups of key 1 and 2 span chunk boundaries
/// (inner chunks of 2 rows), the outer group of key 1 too (outer chunks of 3 rows).
#[tokio::test]
async fn duplicate_keys_and_groups_spanning_chunks() {
    let left: Rows = vec![
        (Some(1), 10),
        (Some(1), 11),
        (Some(1), 12),
        (Some(1), 13),
        (Some(2), 20),
        (Some(4), 40),
        (Some(5), 50),
    ];
    let right: Rows = vec![
        (Some(0), 0),
        (Some(1), 100),
        (Some(1), 101),
        (Some(1), 102),
        (Some(2), 200),
        (Some(2), 201),
        (Some(2), 202),
        (Some(2), 203),
        (Some(2), 204),
        (Some(3), 300),
        (Some(5), 500),
    ];
    for jt in JOIN_TYPES {
        for (lc, rc) in [
            (vec![3], vec![2]),
            (vec![1], vec![1]),
            (vec![100], vec![100]),
        ] {
            for max in [1, 2, 3, 1024] {
                let mut case = Case::new(jt, left.clone(), right.clone());
                case.left_chunks = lc.clone();
                case.right_chunks = rc.clone();
                case.max_chunk_size = max;
                check(&case).await;
            }
        }
    }
}

/// NULL keys never match: NULL groups at the start of both sides, a NULL group spanning a
/// chunk boundary, an inner side of only NULL keys; ascending and descending.
#[tokio::test]
async fn null_keys() {
    let left: Rows = vec![(None, 1), (None, 2), (Some(1), 10), (Some(2), 20)];
    let right: Rows = vec![
        (None, 100),
        (None, 101),
        (None, 102),
        (Some(1), 110),
        (Some(2), 120),
    ];
    let all_null: Rows = vec![(None, 100), (None, 101), (None, 102)];
    for jt in JOIN_TYPES {
        for desc in [false, true] {
            for (l, r) in [
                (left.clone(), right.clone()),
                (left.clone(), all_null.clone()),
                (all_null.clone(), left.clone()),
            ] {
                for rc in [vec![1], vec![2], vec![4]] {
                    let mut case = Case::new(jt, l.clone(), r.clone());
                    case.desc = desc;
                    case.sort();
                    case.right_chunks = rc.clone();
                    case.left_chunks = rc;
                    check(&case).await;
                }
            }
        }
    }
}

/// An empty side.
#[tokio::test]
async fn empty_sides() {
    let rows: Rows = vec![(Some(1), 10), (Some(1), 11), (Some(2), 20)];
    for jt in JOIN_TYPES {
        for (l, r) in [
            (rows.clone(), Vec::new()),
            (Vec::new(), rows.clone()),
            (Vec::new(), Vec::new()),
        ] {
            check(&Case::new(jt, l, r)).await;
        }
    }
}

/// The outer filter (outer rows that fail it are unmatched) and the other conditions on the
/// joined row (some inner rows of a group pass, some do not; all fail).
#[tokio::test]
async fn outer_filter_and_other_conditions() {
    let left: Rows = vec![
        (Some(1), 10),
        (Some(1), 11),
        (Some(2), 20),
        (Some(2), 21),
        (Some(3), 30),
    ];
    let right: Rows = vec![
        (Some(1), 100),
        (Some(1), 101),
        (Some(2), 200),
        (Some(3), 300),
        (Some(3), 301),
    ];
    for jt in JOIN_TYPES {
        for filter in [None, Some(10), Some(20), Some(100)] {
            for other in [None, Some((1, 10)), Some((3, 100)), Some((3, 1000))] {
                let mut case = Case::new(jt, left.clone(), right.clone());
                case.outer_filter_gt = filter;
                case.other_gt = other;
                for max in [1, 1024] {
                    case.max_chunk_size = max;
                    check(&case).await;
                }
            }
        }
    }
}

/// A small deterministic generator (no extra dependency).
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }

    fn rows(&mut self, base: i64) -> Rows {
        let n = self.next(14);
        (0..n)
            .map(|i| {
                let k = self.next(7);
                ((k != 0).then(|| k as i64 - 1), base + i as i64 * 7 % 23)
            })
            .collect()
    }

    fn sizes(&mut self) -> Vec<usize> {
        (0..3).map(|_| self.next(5) as usize + 1).collect()
    }
}

/// Random sorted inputs: every join type, ascending and descending, random chunk splits on
/// both sides, small result chunks, outer filters and other conditions.
#[tokio::test]
async fn random_cases_match_nested_loops() {
    let mut g = Lcg(20261205);
    for _ in 0..1500 {
        let jt = JOIN_TYPES[g.next(5) as usize];
        let mut case = Case::new(jt, g.rows(0), g.rows(100));
        case.desc = g.next(2) == 1;
        case.sort();
        case.left_chunks = g.sizes();
        case.right_chunks = g.sizes();
        case.max_chunk_size = [1, 2, 3, 5, 1024][g.next(5) as usize];
        case.outer_filter_gt = match g.next(3) {
            0 => Some(if jt == JoinType::RightOuterJoin {
                110
            } else {
                10
            }),
            _ => None,
        };
        case.other_gt = match g.next(3) {
            0 => Some((1, 8)),
            1 => Some((3, 108)),
            _ => None,
        };
        check(&case).await;
    }
}

/// The group iterator: walks the current chunk with its `Sel`; `Begin` after `ReachEnd`
/// starts again; `Len`; and position survives the borrow of the rows. Multi-chunk row
/// containers (both in-memory and spilled) are stepped chunk-by-chunk by `MergeJoinTable`.
#[test]
fn group_rows_walk_the_row_container_then_the_child_chunk() {
    let rows: Rows = (0..7).map(|i| (Some(1), i)).collect();
    let mut chunks = chunks_of(&rows, &[2, 3, 2]).into_iter();
    let mut rc = new_row_container(side_types(), 4);
    rc.add(chunks.next().unwrap()).unwrap();
    let mut second = chunks.next().unwrap();
    second.set_sel(Some(vec![1, 2]));
    rc.add(second).unwrap();
    let mut child = chunks.next().unwrap();
    child.set_sel(Some(vec![1]));

    let values = |it: &mut GroupRows<'_, '_>| {
        let mut v = Vec::new();
        let mut row = it.begin();
        while row != it.end() {
            v.push(row.get_int64(1));
            row = it.next();
        }
        v
    };
    // Walk each chunk of the row container followed by the child chunk.
    let mut all = Vec::new();
    for c in 0..rc.num_chunks() {
        let chk = rc.get_chunk(c).unwrap();
        let mut pos = GroupRowsIter::new(0, true);
        let mut it = GroupRows::new(&chk, &mut pos);
        assert_eq!(it.current(), it.end(), "not begun");
        all.extend(values(&mut it));
        assert_eq!(it.current(), it.end());
    }
    let mut pos = GroupRowsIter::new(0, true);
    let mut it = GroupRows::new(&child, &mut pos);
    assert_eq!(it.len(), 1);
    all.extend(values(&mut it));
    assert_eq!(all, vec![0, 1, 3, 4, 6]);

    // Begin after ReachEnd starts again and position survives the borrow.
    let first = rc.get_chunk(0).unwrap();
    let mut pos = GroupRowsIter::new(0, true);
    let mut it = GroupRows::new(&first, &mut pos);
    assert_eq!(it.len(), 2);
    it.begin();
    it.next();
    assert_eq!(it.current().get_int64(1), 1);
    it.reach_end();
    assert_eq!(it.current(), it.end());
    assert_eq!(values(&mut it), vec![0, 1]);

    let mut pos = GroupRowsIter::new(0, true);
    GroupRows::new(&first, &mut pos).begin();
    GroupRows::new(&first, &mut pos).next();
    let it = GroupRows::new(&first, &mut pos);
    assert_eq!(it.current().get_int64(1), 1);
}

/// An error of either child reaches `Next`; `Close` then closes both children and gives the
/// memory back.
#[tokio::test]
async fn child_errors_reach_next() {
    let left: Rows = (0..10).map(|i| (Some(i / 2), i)).collect();
    let right: Rows = (0..10).map(|i| (Some(i / 3), 100 + i)).collect();
    for (le, re) in [
        (Some(0), None),
        (Some(2), None),
        (None, Some(0)),
        (None, Some(3)),
    ] {
        for jt in [JoinType::InnerJoin, JoinType::RightOuterJoin] {
            let mut sctx = session_with(4);
            let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
            let ctx = exec_ctx(&sctx);
            let mut case = Case::new(jt, left.clone(), right.clone());
            case.left_err_at = le;
            case.right_err_at = re;
            let mut b = build_exec(&mut sctx, &case).await;
            b.e.open(&ctx).await.unwrap();
            let (_, err) = run(&ctx, &mut b.e, 4).await;
            assert_eq!(
                err.expect("the child's error").to_string(),
                "mock child error"
            );
            b.e.close().await.unwrap();
            assert_eq!(stmt_tracker.bytes_consumed(), 0);
            assert_eq!(b.left.closed.load(Ordering::SeqCst), 1);
            assert_eq!(b.right.closed.load(Ordering::SeqCst), 1);
        }
    }
}

/// `Close` in the middle of a group, then `Open` again: the second run is complete.
#[tokio::test]
async fn close_in_the_middle_then_reopen() {
    let left: Rows = (0..20).map(|i| (Some(i / 4), i)).collect();
    let right: Rows = (0..20).map(|i| (Some(i / 5), 100 + i)).collect();
    let case = Case::new(JoinType::LeftOuterJoin, left, right);
    let mut sctx = session_with(3);
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    let ctx = exec_ctx(&sctx);
    let mut b = build_exec(&mut sctx, &case).await;
    b.e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&b.e);
    for _ in 0..3 {
        b.e.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 3);
    }
    b.e.close().await.unwrap();
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    b.e.open(&ctx).await.unwrap();
    let (rows, err) = run(&ctx, &mut b.e, 4).await;
    assert!(err.is_none());
    assert_eq!(rows, case.expected());
    b.e.close().await.unwrap();
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert_eq!(b.left.closed.load(Ordering::SeqCst), 2);
}

/// Dropped without `Close` while the inner group is in the row container: the statement's
/// tracker gets its memory back, the children are dropped.
#[tokio::test]
async fn drop_in_the_middle_releases_the_statement_memory() {
    let left: Rows = (0..4).map(|i| (Some(1), i)).collect();
    let right: Rows = (0..40).map(|i| (Some(1), 100 + i)).collect();
    let mut case = Case::new(JoinType::InnerJoin, left, right);
    case.right_chunks = vec![3];
    let mut sctx = session_with(5);
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    let ctx = exec_ctx(&sctx);
    let mut b = build_exec(&mut sctx, &case).await;
    b.e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(&b.e);
    b.e.next(&ctx, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 5);
    assert!(
        b.e.core
            .inner_table
            .row_container
            .as_ref()
            .unwrap()
            .num_chunks()
            > 1,
        "the inner group spans the row container's chunks"
    );
    assert!(stmt_tracker.bytes_consumed() > 0);
    let (lf, rf) = (b.left.clone(), b.right.clone());
    drop(b);
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert!(lf.dropped.load(Ordering::SeqCst) && rf.dropped.load(Ordering::SeqCst));
    assert_eq!(lf.closed.load(Ordering::SeqCst), 0);
}

/// A large inner group over the session quota with `EnableTmpStorageOnOOM = OFF`: no spill action
/// is registered, the quota's action cancels with 8175, and `Close` gives the memory back.
#[tokio::test]
async fn memory_quota_exceeded_without_spill() {
    let off = crate::testutil::TmpStorageOomOffGuard::acquire().await;
    let mut sctx = session_with(1024);
    let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, 32 << 10);
    sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(new_tracker(-1, -1));
    let ctx = exec_ctx(&sctx);
    let left: Rows = vec![(Some(1), 1)];
    let right: Rows = (0..20_000).map(|i| (Some(1), i)).collect();
    let mut case = Case::new(JoinType::InnerJoin, left, right);
    case.right_chunks = vec![1000];
    let mut b = build_exec_with_access(&off, &mut sctx, &case);
    b.e.open(&ctx).await.unwrap();
    let (_, err) = run(&ctx, &mut b.e, 4).await;
    let err = err.expect("the quota action's error");
    assert!(err.to_string().starts_with("[executor:8175]"), "{err}");
    assert!(stmt_tracker.max_consumed() > 32 << 10);
    b.e.close().await.unwrap();
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert_eq!(sess_tracker.bytes_consumed(), 0);
}

// ------------------------------------------------------------------ the builder

/// A `PhysicalMergeJoin` over two mock plans returning `0..left_rows` and `0..right_rows`
/// (one BIGINT column each), joined on that column.
fn merge_join_plan(join_type: JoinType, left_rows: i64, right_rows: i64) -> PhysicalMergeJoin {
    let (left, _) = crate::testutil::mock_plan(left_rows);
    let (right, _) = crate::testutil::mock_plan(right_rows);
    let mut mj = PhysicalMergeJoin {
        base_join: BasePhysicalJoin {
            join_type,
            left_join_keys: vec![col(0)],
            right_join_keys: vec![col(0)],
            ..Default::default()
        },
        compare_funcs: vec![CompareFunc::Int],
        desc: false,
    };
    mj.set_children(vec![left, right]);
    // Semi joins output the left column; the others both columns (LeftOuterSemi: the left
    // column and the match flag).
    let n = if matches!(join_type, JoinType::SemiJoin | JoinType::AntiSemiJoin) {
        1
    } else {
        2
    };
    mj.set_schema(schema_of(n));
    mj
}

/// `buildMergeJoin` over mock plans: the executor runs; a left outer join pads the left rows
/// without a match; a right outer join takes the right child as the outer side.
#[tokio::test]
async fn builder_builds_a_runnable_merge_join() {
    for (jt, want) in [
        (JoinType::InnerJoin, vec!["0,0", "1,1", "2,2"]),
        (
            JoinType::LeftOuterJoin,
            vec!["0,0", "1,1", "2,2", "3,NULL", "4,NULL"],
        ),
        (JoinType::RightOuterJoin, vec!["0,0", "1,1", "2,2"]),
        (JoinType::SemiJoin, vec!["0", "1", "2"]),
        (JoinType::AntiSemiJoin, vec!["3", "4"]),
        (
            JoinType::LeftOuterSemiJoin,
            vec!["0,1", "1,1", "2,1", "3,0", "4,0"],
        ),
        (
            JoinType::AntiLeftOuterSemiJoin,
            vec!["0,0", "1,0", "2,0", "3,1", "4,1"],
        ),
    ] {
        let mut sctx = session_with(1024);
        let ctx = exec_ctx(&sctx);
        let plan: Plan = Arc::new(merge_join_plan(jt, 5, 3));
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = b.build(&mut sctx, Some(&plan)).await.expect("built");
        assert!(b.err.is_none());
        e.open(&ctx).await.unwrap();
        let n = if matches!(jt, JoinType::SemiJoin | JoinType::AntiSemiJoin) {
            1
        } else {
            2
        };
        let (rows, err) = run(&ctx, e.as_mut(), n).await;
        assert!(err.is_none(), "{err:?}");
        assert_eq!(rows, want, "{jt:?}");
        e.close().await.unwrap();
    }
}

/// The builder's errors: a plan of the merge join kind that is not a `PhysicalMergeJoin`,
/// and conditions on the inner side (Go's `ErrBuildExecutor`). LeftOuterSemi /
/// AntiLeftOuterSemi joiners are now ported and build cleanly.
#[tokio::test]
async fn builder_errors() {
    let mut sctx = session_with(1024);
    let (mock, _) = crate::testutil::mock_plan_of_kind(1, tidb_planner::PhysicalKind::MergeJoin);
    let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    assert!(b.build(&mut sctx, Some(&mock)).await.is_none());
    assert_eq!(
        b.err.unwrap().to_string(),
        "a MergeJoin plan that is not a *core.PhysicalMergeJoin"
    );

    for (jt, left_cond) in [
        (JoinType::InnerJoin, false),
        (JoinType::RightOuterJoin, true),
    ] {
        let mut mj = merge_join_plan(jt, 1, 1);
        let cond = gt(&sctx, 0, 0);
        if left_cond {
            mj.base_join.left_conditions = vec![cond];
        } else {
            mj.base_join.right_conditions = vec![cond];
        }
        let plan: Plan = Arc::new(mj);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        assert!(b.build(&mut sctx, Some(&plan)).await.is_none());
        assert_eq!(
            b.err.unwrap().to_string(),
            "merge join's inner filter should be empty.: [executor:8118]Failed to build executor"
        );
    }

    for jt in [JoinType::LeftOuterSemiJoin, JoinType::AntiLeftOuterSemiJoin] {
        let plan: Plan = Arc::new(merge_join_plan(jt, 1, 1));
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let built = b.build(&mut sctx, Some(&plan)).await;
        assert!(built.is_some(), "{jt:?}: {:?}", b.err);
        assert!(b.err.is_none());
    }
}

/// D01.10 SP8: MergeJoin write-phase spill for large multi-chunk inner groups across join types,
/// verifying exact row parity, non-zero disk peak (retained for EXPLAIN ANALYZE after Close),
/// and zero memory/disk leaks.
#[tokio::test]
async fn d0110_sp8_merge_join_write_phase_spill_and_parity() {
    // Key 0 (small), key 1 (large 2500-row inner group spanning 25 chunks), key 2 (outer-only),
    // key 3 (matched small group).
    let left_rows: Rows = vec![
        (Some(0), 10),
        (Some(1), 20),
        (Some(1), 21),
        (Some(2), 30),
        (Some(3), 40),
    ];
    let mut right_rows: Rows = vec![(Some(0), 100)];
    right_rows.extend((0..2500).map(|i| (Some(1), 1000 + i)));
    right_rows.push((Some(3), 4000));

    for jt in [
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::RightOuterJoin,
        JoinType::SemiJoin,
        JoinType::AntiSemiJoin,
    ] {
        let (l, r) = if jt == JoinType::RightOuterJoin {
            // For RightOuterJoin, inner is the left child; put the large group on the left side.
            (right_rows.clone(), left_rows.clone())
        } else {
            (left_rows.clone(), right_rows.clone())
        };
        let mut case = Case::new(jt, l, r);
        case.left_chunks = vec![100];
        case.right_chunks = vec![100];
        let expected = case.expected();

        let mut sctx = session_with(128);
        let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, 16 << 10);
        sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
        let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        stmt_mem.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(-1, -1);
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let ctx = exec_ctx(&sctx);

        let mut b = build_exec(&mut sctx, &case).await;
        b.e.open(&ctx).await.unwrap();
        let (rows, err) = run(&ctx, &mut b.e, case.out_cols()).await;
        assert!(err.is_none(), "jt={jt:?}: {err:?}");
        assert_eq!(rows, expected, "jt={jt:?}");
        assert!(
            stmt_disk.max_consumed() > 0,
            "jt={jt:?}: expected inner group spill disk > 0"
        );
        b.e.close().await.unwrap();
        assert_eq!(stmt_mem.bytes_consumed(), 0, "jt={jt:?}");
        assert_eq!(sess_tracker.bytes_consumed(), 0, "jt={jt:?}");
        assert_eq!(stmt_disk.bytes_consumed(), 0, "jt={jt:?}");
        // Verify closed_child_max_consumed retains the operator's disk peak for EXPLAIN ANALYZE.
        assert!(
            stmt_disk.closed_child_max_consumed(b.e.base().meta.id()) > Some(0),
            "jt={jt:?}: EXPLAIN ANALYZE closed_child_max_consumed must preserve disk peak"
        );
    }
}

/// D01.10 SP8: MergeJoin (A) single large group ReadOnly external-pressure spill under both
/// `Topology::Steal` and `Topology::NoSteal`, and (B) rapid small-group `rc.reset()` vs
/// high-frequency external `action()` race stress test under `Topology::Steal` asserting zero
/// wrong rows and zero memory/disk tracker leaks.
#[test]
fn d0110_sp8_merge_join_readonly_spill_and_reset_race_stress() {
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};

    // Part A: Single large inner group enters ReadOnly below quota, then external memory pressure
    // spills it mid-iteration under both Steal and NoSteal topologies.
    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let pool = rt.pool().clone();

        rt.block_on(async move {
            let left: Rows = (0..12).map(|i| (Some(1), i)).collect();
            let right: Rows = (0..2500).map(|i| (Some(1), 1000 + i)).collect();
            let mut case = Case::new(JoinType::InnerJoin, left, right);
            case.left_chunks = vec![4];
            case.right_chunks = vec![250];
            let expected = case.expected();

            let quota: i64 = 512 << 10;
            let mut sctx = session_with(64);
            let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, quota);
            sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
            let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
            stmt_mem.attach_to(&sess_tracker).unwrap();
            let stmt_disk = new_tracker(-1, -1);
            sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
            let mut ctx = exec_ctx(&sctx);
            ctx.pool = Some(pool);

            let mut b = build_exec(&mut sctx, &case).await;
            b.e.open(&ctx).await.unwrap();
            let mut chk = exec::new_first_chunk(&b.e);
            let mut out = Vec::new();
            let types = b.e.base().meta.ret_field_types().to_vec();

            // First Next fetches the entire inner group and transitions it to ReadOnly below quota.
            b.e.next(&ctx, &mut chk).await.unwrap();
            assert!(chk.num_rows() > 0, "topology={topology:?}");
            assert_eq!(
                stmt_disk.max_consumed(),
                0,
                "topology={topology:?}: inner group must stay under quota before external pressure"
            );
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                let mut cells = Vec::with_capacity(types.len());
                for (c, tp) in types.iter().enumerate() {
                    let d = row.get_datum(c, tp);
                    cells.push(if d.is_null() {
                        "NULL".to_owned()
                    } else {
                        String::from_utf8(d.to_string().unwrap()).unwrap()
                    });
                }
                out.push(cells.join(","));
            }

            // Trigger ReadOnly background spill via external tracker and await its completion so
            // remaining Next calls deterministically read from disk.
            let ext = new_tracker(998, -1);
            ext.attach_to(&sess_tracker).unwrap();
            ext.consume(quota - (16 << 10)).unwrap();
            let spill_action = b.e.core.inner_table.spill_action.clone();
            if let Some(action) = spill_action {
                action.wait_for_in_flight_async().await;
            }

            loop {
                b.e.next(&ctx, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for i in 0..chk.num_rows() {
                    let row = chk.get_row(i);
                    let mut cells = Vec::with_capacity(types.len());
                    for (c, tp) in types.iter().enumerate() {
                        let d = row.get_datum(c, tp);
                        cells.push(if d.is_null() {
                            "NULL".to_owned()
                        } else {
                            String::from_utf8(d.to_string().unwrap()).unwrap()
                        });
                    }
                    out.push(cells.join(","));
                }
            }
            assert_eq!(out, expected, "topology={topology:?}");
            assert!(
                stmt_disk.max_consumed() > 0,
                "topology={topology:?}: expected ReadOnly spill disk > 0"
            );
            b.e.close().await.unwrap();
            let _ = ext.replace_bytes_used(0);
            let _ = ext.detach();
            assert_eq!(stmt_mem.bytes_consumed(), 0, "topology={topology:?}");
            assert_eq!(sess_tracker.bytes_consumed(), 0, "topology={topology:?}");
            assert_eq!(stmt_disk.bytes_consumed(), 0, "topology={topology:?}");
        });
    }

    // Part B: Rapid small-group `rc.reset()` vs concurrent external `action()` race stress test
    // under `Topology::Steal` (spec §4.2 SP8 item 2).
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 4,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();

    rt.block_on(async move {
        // 300 distinct keys, 25 inner rows per key with chunk_size=8 so every group spans
        // multiple chunks in `RowContainer` and calls `rc.reset()` 300 times.
        let left: Rows = (0..300).map(|k| (Some(k), k * 10)).collect();
        let mut right: Rows = Vec::with_capacity(300 * 25);
        for k in 0..300 {
            for j in 0..25 {
                right.push((Some(k), k * 100 + j));
            }
        }
        let mut case = Case::new(JoinType::InnerJoin, left, right);
        case.left_chunks = vec![16];
        case.right_chunks = vec![8];
        let expected = case.expected();

        let quota: i64 = 16 << 10;
        let mut sctx = session_with(32);
        let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, quota);
        // Attach no fatal fallback on the stress driver (only the spill action), so the external
        // hammer exercises generation-checked ReadOnly background spills concurrently with rapid
        // `rc.reset()` transitions without aborting the join.
        let stmt_mem = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
        stmt_mem.attach_to(&sess_tracker).unwrap();
        let stmt_disk = new_tracker(-1, -1);
        sctx.vars.stmt_ctx_mut().disk_tracker = Some(Arc::clone(&stmt_disk));
        let mut ctx = exec_ctx(&sctx);
        ctx.pool = Some(pool);

        let mut b = build_exec(&mut sctx, &case).await;
        b.e.open(&ctx).await.unwrap();

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let sess_bg = Arc::clone(&sess_tracker);
        let hammer = tokio::spawn(async move {
            let ext = new_tracker(997, -1);
            ext.attach_to(&sess_bg).unwrap();
            while !stop_bg.load(Ordering::Relaxed) {
                let _ = ext.consume(quota + 4096);
                let _ = ext.replace_bytes_used(0);
                tokio::task::yield_now().await;
            }
            let _ = ext.detach();
        });

        let (rows, err) = run(&ctx, &mut b.e, case.out_cols()).await;
        stop.store(true, Ordering::Relaxed);
        hammer.await.unwrap();

        assert!(err.is_none(), "reset vs action race failed: {err:?}");
        assert_eq!(rows, expected, "zero wrong rows allowed under reset race");
        b.e.close().await.unwrap();
        assert_eq!(stmt_mem.bytes_consumed(), 0);
        assert_eq!(sess_tracker.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Release micro-benchmark matching Lucky's #1284 review check: 300k unique keys on each side,
/// `InnerJoin`, chunk size 1024, best of 7 runs.
#[tokio::test]
#[ignore = "benchmark: run with --release --ignored --nocapture"]
async fn bench_merge_join_unique_keys_300k() {
    use std::time::{Duration, Instant};

    let n = 300_000i64;
    let left: Rows = (0..n).map(|i| (Some(i), i)).collect();
    let right: Rows = (0..n).map(|i| (Some(i), i)).collect();
    let mut case = Case::new(JoinType::InnerJoin, left, right);
    case.left_chunks = vec![1024];
    case.right_chunks = vec![1024];

    let mut best = Duration::MAX;
    for run_idx in 0..7 {
        let mut sctx = session_with(1024);
        let ctx = exec_ctx(&sctx);
        let mut b = build_exec(&mut sctx, &case).await;
        b.e.open(&ctx).await.unwrap();
        let mut chk = exec::new_first_chunk(&b.e);
        let t0 = Instant::now();
        let mut total_rows = 0usize;
        loop {
            b.e.next(&ctx, &mut chk).await.unwrap();
            let nr = chk.num_rows();
            if nr == 0 {
                break;
            }
            total_rows += nr;
        }
        let elapsed = t0.elapsed();
        b.e.close().await.unwrap();
        assert_eq!(total_rows, n as usize);
        eprintln!("run {run_idx}: {:.2} ms", elapsed.as_secs_f64() * 1000.0);
        if elapsed < best {
            best = elapsed;
        }
    }
    eprintln!(
        "best of 7 (300k unique keys, InnerJoin, chunk 1024): {:.2} ms",
        best.as_secs_f64() * 1000.0
    );
}
