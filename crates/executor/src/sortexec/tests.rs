//! The non-spill unit tests of Go's `sortexec`: `TestInterruptedDuringSort`
//! (sortexec_pkg_test.go), `onePartitionAndAllDataInMemoryCase` (sort_spill_test.go),
//! `topNNoSpillCase` (topn_spill_test.go), `TestParallelSort` and `TestFailpoint`
//! (parallel_sort_test.go, without failpoints) and `TestRankTopN` (rank_topn_test.go) with
//! Go's result checker, and the executor
//! paths they do not reach (unsupported sort keys, count 0, offsets past the end, compaction
//! of the top-n heap; the parallel sort's tasks ending on close, on an error, on an early
//! stop and on a drop, a kill signal, both runtime topologies).
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::gostd::sort::sort;
use tidb_base::mysql::{TypeGeometry, TypeLonglong, TypeVarString};
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::compare::{CompareFunc, get_compare_func};
use tidb_chunk::list::RowPtr;
use tidb_chunk::row::Row;
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Expr, ExprRef, Schema, new_one};
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_memory::tracker::{LabelForSQLText, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_planner::core::physical_plans::PhysicalLimit;
use tidb_planner::util::byitem::ByItems;
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use super::sort::{SortExec, new_sort_exec};
use super::sort_partition::new_sort_partition;
use super::topn::{TopNExec, new_top_n_exec};
use crate::exec::ExecCtx;
use crate::final_detach::testutil::{
    DropWatch, Gate, OpenOnDrop, is_attached, wait_last_owner_gone,
};
use crate::internal::exec::executor::{
    BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2, new_first_chunk,
};

struct NoGlobals;

impl GlobalVarAccessor for NoGlobals {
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

fn vars(chunk_size: i64) -> SessionVars {
    let mut vars = SessionVars::new(Box::new(NoGlobals));
    vars.init_chunk_size = chunk_size;
    vars.max_chunk_size = chunk_size;
    vars
}

/// Go's `testutil.MockDataSource`: returns its rows, at most the required rows per `Next`.
struct MockDataSource {
    base: BaseExecutorV2,
    data: Chunk,
    next_row: usize,
    nexts: Arc<AtomicUsize>,
    opened: Arc<AtomicBool>,
    /// `Next` fails once it has been called this many times.
    fail_after: Option<usize>,
    /// Dropped with the source (its strong count tells whether the source is alive).
    _alive: Arc<()>,
    /// The `Next` call (counted from 1) that blocks at the gate.
    gate: Option<(usize, Arc<Gate>)>,
    /// Told when the source is dropped.
    drop_watch: Option<Arc<DropWatch>>,
}

impl Drop for MockDataSource {
    fn drop(&mut self) {
        if let Some(w) = &self.drop_watch {
            w.record();
        }
    }
}

#[async_trait]
impl Executor for MockDataSource {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.MockDataSource"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.opened.store(true, Ordering::SeqCst);
        self.next_row = 0;
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        let n = self.nexts.fetch_add(1, Ordering::SeqCst);
        if let Some((at, gate)) = &self.gate
            && *at == n + 1
        {
            gate.pass();
            // One suspension: an aborted caller is dropped here, with the source inside it.
            tokio::task::yield_now().await;
        }
        if self.fail_after.is_some_and(|f| n >= f) {
            return Err(Error::plain("mock child failed"));
        }
        req.reset();
        while self.next_row < self.data.num_rows() && req.num_rows() < req.required_rows() {
            req.append_row(self.data.get_row(self.next_row));
            self.next_row += 1;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.opened.store(false, Ordering::SeqCst);
        Ok(())
    }
}

/// The columns of the test data: two BIGINT keys and a string payload (Go's `SortCase` has
/// BIGINT, DOUBLE, VARCHAR and DECIMAL columns; the govec vectors cover the other types).
fn field_types() -> Vec<FieldType> {
    vec![
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
        new_field_type(TypeVarString),
    ]
}

fn schema() -> Schema {
    let cols = field_types()
        .into_iter()
        .enumerate()
        .map(|(i, ft)| {
            Arc::new(Column {
                unique_id: i as i64 + 1,
                index: i as isize,
                ret_type: Arc::new(ft),
                ..Column::default()
            })
        })
        .collect();
    new_schema(cols)
}

/// `rows` rows of pseudo-random keys with some NULLs (a fixed linear congruential sequence).
fn gen_data(rows: usize, with_nulls: bool) -> Chunk {
    let fts = field_types();
    let mut chk = chunk::new(&fts, rows, rows.max(1));
    let mut x: u64 = 0x2545_f491_4f6c_dd1d;
    for i in 0..rows {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let a = ((x >> 33) % 50) as i64 - 25;
        let b = ((x >> 13) % 1_000_000) as i64;
        if with_nulls && (x >> 60) == 0 {
            chk.append_null(0);
        } else {
            chk.append_int64(0, a);
        }
        if with_nulls && (x >> 7).is_multiple_of(97) {
            chk.append_null(1);
        } else {
            chk.append_int64(1, b);
        }
        chk.append_string(2, format!("row{i}").as_bytes());
    }
    chk
}

struct Child {
    exec: Box<dyn Executor>,
    nexts: Arc<AtomicUsize>,
    opened: Arc<AtomicBool>,
    alive: Arc<()>,
}

fn data_source(vars: &SessionVars, data: Chunk) -> Child {
    failing_data_source(vars, data, None)
}

fn failing_data_source(vars: &SessionVars, data: Chunk, fail_after: Option<usize>) -> Child {
    let nexts = Arc::new(AtomicUsize::new(0));
    let opened = Arc::new(AtomicBool::new(false));
    let alive = Arc::new(());
    let exec = Box::new(MockDataSource {
        base: new_base_executor_v2(vars, &SqlKiller::new(), Some(schema()), 1, Vec::new()),
        data,
        next_row: 0,
        nexts: Arc::clone(&nexts),
        opened: Arc::clone(&opened),
        fail_after,
        _alive: Arc::clone(&alive),
        gate: None,
        drop_watch: None,
    });
    Child {
        exec,
        nexts,
        opened,
        alive,
    }
}

/// A source whose `block_at`-th `Next` (if any) blocks at the returned gate, and which tells
/// the returned watch when it is dropped.
fn watched_data_source(
    vars: &SessionVars,
    data: Chunk,
    block_at: Option<usize>,
) -> (Child, Arc<Gate>, Arc<DropWatch>) {
    let gate = Arc::new(Gate::default());
    let watch = Arc::new(DropWatch::default());
    let nexts = Arc::new(AtomicUsize::new(0));
    let opened = Arc::new(AtomicBool::new(false));
    let alive = Arc::new(());
    let exec = Box::new(MockDataSource {
        base: new_base_executor_v2(vars, &SqlKiller::new(), Some(schema()), 1, Vec::new()),
        data,
        next_row: 0,
        nexts: Arc::clone(&nexts),
        opened: Arc::clone(&opened),
        fail_after: None,
        _alive: Arc::clone(&alive),
        gate: block_at.map(|at| (at, Arc::clone(&gate))),
        drop_watch: Some(Arc::clone(&watch)),
    });
    let child = Child {
        exec,
        nexts,
        opened,
        alive,
    };
    (child, gate, watch)
}

fn col(i: usize) -> ExprRef {
    let s = schema();
    Expr::Column((*s.columns[i]).clone()).into_ref()
}

fn by_items(items: &[(ExprRef, bool)]) -> Vec<ByItems> {
    items
        .iter()
        .map(|(expr, desc)| ByItems {
            expr: Arc::clone(expr),
            desc: *desc,
        })
        .collect()
}

fn build_sort_exec(vars: &SessionVars, child: Box<dyn Executor>, items: Vec<ByItems>) -> SortExec {
    build_sort_exec_with_killer(vars, child, items, &SqlKiller::new())
}

fn build_sort_exec_with_killer(
    vars: &SessionVars,
    child: Box<dyn Executor>,
    items: Vec<ByItems>,
    killer: &Arc<SqlKiller>,
) -> SortExec {
    new_sort_exec(
        new_base_executor(vars, killer, Some(schema()), 2, vec![child]),
        items,
        schema(),
        tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
        1 << 30,
        vars.executor_concurrency,
    )
}

fn build_top_n_exec(
    vars: &SessionVars,
    child: Box<dyn Executor>,
    items: Vec<ByItems>,
    offset: u64,
    count: u64,
) -> TopNExec {
    new_top_n_exec(
        build_sort_exec(vars, child, items),
        PhysicalLimit {
            offset,
            count,
            ..PhysicalLimit::default()
        },
        4,
    )
}

/// An execution context whose statement tracker hangs under a session tracker (as Go's
/// tests set `StmtCtx.MemTracker` under `MemTracker`).
fn exec_ctx() -> (ExecCtx, Arc<Tracker>) {
    exec_ctx_with_killer(&SqlKiller::new())
}

fn exec_ctx_with_killer(killer: &Arc<SqlKiller>) -> (ExecCtx, Arc<Tracker>) {
    let session = new_tracker(LabelForSQLText, -1);
    let mut stmt = new_stmt_ctx();
    let stmt_tracker = new_tracker(LabelForSQLText, -1);
    stmt_tracker.attach_to(&session).unwrap();
    stmt.mem_tracker = Some(Arc::clone(&stmt_tracker));
    let cancel = tidb_runtime::cancel::KillCancel::new(killer.signal_handle());
    (
        ExecCtx::with_killer(Arc::new(stmt), Arc::clone(killer), cancel),
        stmt_tracker,
    )
}

async fn execute(exe: &mut dyn Executor, ctx: &ExecCtx) -> Result<Vec<Chunk>, Error> {
    let mut res = Vec::new();
    let mut chk = new_first_chunk(exe);
    loop {
        exe.next(ctx, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        res.push(chk.copy_construct());
    }
    Ok(res)
}

/// Go's `resultChecker`: sorts the source rows with the executor's sort keys (the same
/// `sort.Slice`), takes `[offset, offset+count)`, and compares the result rows with them.
fn check(
    data: &Chunk,
    key_columns: &[usize],
    key_cmp_funcs: &[CompareFunc],
    descs: &[bool],
    result: &[Chunk],
    offset: i64,
    count: i64,
) -> bool {
    let less_row = |row_i: Row<'_>, row_j: Row<'_>| {
        for (i, &col_idx) in key_columns.iter().enumerate() {
            let mut cmp = key_cmp_funcs[i](row_i, col_idx, row_j, col_idx);
            if descs[i] {
                cmp = -cmp;
            }
            if cmp < 0 {
                return true;
            } else if cmp > 0 {
                return false;
            }
        }
        false
    };
    let mut ptrs: Vec<RowPtr> = (0..data.num_rows())
        .map(|i| RowPtr {
            chk_idx: 0,
            row_idx: i as u32,
        })
        .collect();
    sort(&mut ptrs, |a, b| {
        less_row(
            data.get_row(a.row_idx as usize),
            data.get_row(b.row_idx as usize),
        )
    });
    let offset = offset.max(0);
    let count = if count < 0 {
        ptrs.len() as i64 - offset
    } else {
        count
    };
    let start = (ptrs.len() as i64).min(offset) as usize;
    let end = (ptrs.len() as i64).min(offset + count) as usize;
    let ptrs = &ptrs[start..end];

    let total: usize = result.iter().map(|c| c.num_rows()).sum();
    if total != ptrs.len() {
        return false;
    }
    let mut cursor = 0;
    for chk in result {
        for i in 0..chk.num_rows() {
            if row_string(chk.get_row(i)) != row_string(data.get_row(ptrs[cursor].row_idx as usize))
            {
                return false;
            }
            cursor += 1;
        }
    }
    true
}

fn row_string(row: Row<'_>) -> String {
    let int = |c| {
        if row.is_null(c) {
            "<nil>".to_string()
        } else {
            row.get_int64(c).to_string()
        }
    };
    format!(
        "{}, {}, {}",
        int(0),
        int(1),
        String::from_utf8_lossy(row.get_string(2))
    )
}

fn cmp_funcs(n: usize) -> Vec<CompareFunc> {
    (0..n)
        .map(|_| get_compare_func(&new_field_type(TypeLonglong)).unwrap())
        .collect()
}

/// `onePartitionAndAllDataInMemoryCase`: 2048 rows, max chunk size 32, unparallel mode.
#[tokio::test]
async fn one_partition_and_all_data_in_memory() {
    let vars = vars(32);
    let data = gen_data(2048, true);
    let child = data_source(&vars, data.clone());
    let mut exe = build_sort_exec(
        &vars,
        child.exec,
        by_items(&[(col(0), false), (col(1), true)]),
    );
    exe.set_unparallel_for_test();
    let (ctx, stmt_tracker) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    assert!(child.opened.load(Ordering::SeqCst));
    exe.init_unparallel_mode_for_test();
    let result = execute(&mut exe, &ctx).await.unwrap();

    assert_eq!(exe.get_sort_partition_list_len_for_test(), 1);
    assert!(!exe.is_spill_triggered_in_one_partition_for_test(0));
    assert_eq!(exe.get_row_num_in_one_partition_memory_for_test(0), 2048);
    assert!(result.iter().all(|c| c.num_rows() <= 32));
    assert!(stmt_tracker.bytes_consumed() > 0);
    exe.close().await.unwrap();
    assert!(!child.opened.load(Ordering::SeqCst));
    assert_eq!(stmt_tracker.bytes_consumed(), 0);

    let keys = exe.sort_keys();
    assert!(check(
        &data,
        &keys.key_columns,
        &keys.key_cmp_funcs,
        &keys.descs,
        &result,
        -1,
        -1
    ));
}

/// An empty child: no partition rows, no result.
#[tokio::test]
async fn sort_of_no_rows() {
    let vars = vars(32);
    let child = data_source(&vars, gen_data(0, false));
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    exe.set_unparallel_for_test();
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    assert!(execute(&mut exe, &ctx).await.unwrap().is_empty());
    assert_eq!(exe.get_row_num_in_one_partition_memory_for_test(0), 0);
    exe.close().await.unwrap();
}

/// A constant by-item is skipped (`buildKeyColumns`); another expression is an error, and so
/// is a key type without a compare function (`initCompareFuncs`).
#[tokio::test]
async fn key_columns_and_compare_funcs() {
    let vars = vars(32);
    let data = gen_data(100, false);
    let child = data_source(&vars, data.clone());
    let constant = Expr::Constant(new_one()).into_ref();
    let mut exe = build_sort_exec(
        &vars,
        child.exec,
        by_items(&[(col(1), true), (constant, false)]),
    );
    exe.set_unparallel_for_test();
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let result = execute(&mut exe, &ctx).await.unwrap();
    let keys = exe.sort_keys();
    assert_eq!(&*keys.key_columns, &[1]);
    assert_eq!(keys.key_cmp_funcs.len(), 2);
    assert!(check(
        &data,
        &keys.key_columns,
        &keys.key_cmp_funcs,
        &keys.descs,
        &result,
        -1,
        -1
    ));
    exe.close().await.unwrap();

    let child = data_source(&vars, data.clone());
    let corr = Expr::CorrelatedColumn(tidb_expression::CorrelatedColumn {
        column: (*schema().columns[0]).clone(),
        slot: tidb_expression::CorrSlot(1),
    })
    .into_ref();
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(corr, false)]));
    exe.set_unparallel_for_test();
    exe.open(&ctx).await.unwrap();
    let mut chk = new_first_chunk(&exe);
    let err = exe.next(&ctx, &mut chk).await.unwrap_err();
    assert_eq!(err.to_string(), "Get unexpected expression");
    exe.close().await.unwrap();

    let child = data_source(&vars, data);
    let mut geo = (*schema().columns[0]).clone();
    geo.ret_type = Arc::new(new_field_type(TypeGeometry));
    let mut exe = build_sort_exec(
        &vars,
        child.exec,
        by_items(&[(Expr::Column(geo).into_ref(), false)]),
    );
    exe.set_unparallel_for_test();
    exe.open(&ctx).await.unwrap();
    let err = exe.next(&ctx, &mut chk).await.unwrap_err();
    assert_eq!(err.to_string(), "Sort executor not supports type geometry");
    exe.close().await.unwrap();
}

/// `TestInterruptedDuringSort`, without the timer: the kill signal is sent before the sort,
/// and the check every `signalCheckpointForSort` comparisons returns it.
#[test]
fn interrupted_during_sort() {
    let root_tracker = new_tracker(-1, -1);
    root_tracker
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    let killer = SqlKiller::new();
    killer.conn_id.store(1, Ordering::SeqCst);
    root_tracker.set_killer(Some(Arc::clone(&killer)));

    let fts: Vec<Arc<FieldType>> = field_types().into_iter().map(Arc::new).collect();
    let mut sp = new_sort_partition(
        fts,
        Arc::from(vec![false]),
        Arc::from(vec![0usize]),
        Arc::from(cmp_funcs(1)),
        1, // always can spill
        String::new(),
    );
    sp.get_mem_tracker().attach_to(&root_tracker).unwrap();
    let chk = Arc::new(gen_data(1024, false));
    for _ in 0..16 {
        assert!(sp.add(&chk).unwrap());
    }
    killer.send_kill_signal(QueryInterrupted);
    let err = sp.sort().unwrap_err();
    assert!(
        tidb_base::dbterror::exeerrors::ErrQueryInterrupted.equal(&err),
        "{err}"
    );
    sp.close().unwrap();
    assert_eq!(root_tracker.bytes_consumed(), 0);
}

/// `topNNoSpillCase` with Go's offsets (`totalRowNum / 10`, `totalRowNum / 3`) and offset 0.
#[tokio::test]
async fn top_n_no_spill() {
    let total_row_num = 2048u64;
    for (offset, count) in [
        (0, total_row_num / 3),
        (total_row_num / 10, total_row_num / 3),
        (total_row_num - 5, 100),
        (0, total_row_num + 7),
        (3, 1),
    ] {
        let vars = vars(32);
        let data = gen_data(total_row_num as usize, true);
        let child = data_source(&vars, data.clone());
        let mut exe = build_top_n_exec(
            &vars,
            child.exec,
            by_items(&[(col(0), true), (col(1), false)]),
            offset,
            count,
        );
        let (ctx, stmt_tracker) = exec_ctx();
        exe.open(&ctx).await.unwrap();
        let result = execute(&mut exe, &ctx).await.unwrap();
        assert!(!exe.is_spill_triggered_for_test());
        assert!(!exe.get_is_spill_triggered_in_stage1_for_test());
        assert!(!exe.get_is_spill_triggered_in_stage2_for_test());
        exe.close().await.unwrap();
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        let keys = exe.sort.sort_keys();
        assert!(
            check(
                &data,
                &keys.key_columns,
                &keys.key_cmp_funcs,
                &keys.descs,
                &result,
                offset as i64,
                count as i64
            ),
            "offset {offset} count {count}"
        );
    }
}

/// Count 0: no row and the child is never read; an offset past the end: no row.
#[tokio::test]
async fn top_n_count_zero_and_offset_past_the_end() {
    let vars = vars(32);
    let child = data_source(&vars, gen_data(100, false));
    let nexts = Arc::clone(&child.nexts);
    let mut exe = build_top_n_exec(&vars, child.exec, by_items(&[(col(0), false)]), 0, 0);
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    assert!(execute(&mut exe, &ctx).await.unwrap().is_empty());
    assert_eq!(nexts.load(Ordering::SeqCst), 0);
    exe.close().await.unwrap();

    let child = data_source(&vars, gen_data(100, false));
    let mut exe = build_top_n_exec(&vars, child.exec, by_items(&[(col(0), false)]), 100, 10);
    exe.open(&ctx).await.unwrap();
    assert!(execute(&mut exe, &ctx).await.unwrap().is_empty());
    exe.close().await.unwrap();
}

/// The data of a rank top-n case (Go's `rankTopNCase`): the columns, the by-items (column
/// indexes) and the prefix keys with their char counts (-1: the whole value).
struct RankTopNCase {
    row_count: usize,
    cols: Vec<FieldType>,
    order_by_idx: Vec<usize>,
    truncate_key_prefix_char_counts: Vec<isize>,
}

fn rank_col(cols: &[FieldType], i: usize) -> ExprRef {
    Expr::Column(Column {
        unique_id: i as i64 + 1,
        index: i as isize,
        ret_type: Arc::new(cols[i].clone()),
        ..Column::default()
    })
    .into_ref()
}

fn rank_schema(cols: &[FieldType]) -> Schema {
    new_schema(
        (0..cols.len())
            .map(|i| match rank_col(cols, i).as_ref() {
                Expr::Column(c) => Arc::new(c.clone()),
                _ => unreachable!(),
            })
            .collect(),
    )
}

/// A fixed pseudo-random sequence (the tests are deterministic; Go's use `math/rand`).
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn intn(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// `buildRankTopNDataSource`: rows ordered by the prefix keys. Each prefix key column holds
/// `prefix前缀_<group>_<random suffix>` (upper-case `PREFIX` for half the rows of a
/// case-insensitive collation), groups of 1 to 200 rows; a key compared as a whole (-1)
/// gets no suffix. The last column is a random BIGINT.
fn build_rank_top_n_data(case: &RankTopNCase, rng: &mut Lcg) -> Chunk {
    let n_keys = case.truncate_key_prefix_char_counts.len();
    let mut keys: Vec<Vec<String>> = Vec::with_capacity(n_keys);
    for (k, &char_count) in case.truncate_key_prefix_char_counts.iter().enumerate() {
        let is_ci = match case.cols[k].get_collate() {
            "utf8mb4_bin" => false,
            "utf8mb4_general_ci" => true,
            c => panic!("Unconsidered collator {c}"),
        };
        let mut data = Vec::with_capacity(case.row_count);
        let mut group_idx = 0;
        while data.len() < case.row_count {
            let group_size = rng.intn(200) + 1;
            for _ in 0..group_size {
                if data.len() == case.row_count {
                    break;
                }
                let suffix: String = if char_count == -1 {
                    String::new()
                } else {
                    const B64: &[u8] =
                        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
                    (0..7).map(|_| B64[rng.intn(64) as usize] as char).collect()
                };
                let head = if is_ci && rng.intn(10) < 5 {
                    "PREFIX"
                } else {
                    "prefix"
                };
                data.push(format!("{head}前缀_{group_idx:05}_{suffix}"));
            }
            group_idx += 1;
        }
        keys.push(data);
    }
    let mut chk = chunk::new(&case.cols, case.row_count, case.row_count);
    for i in 0..case.row_count {
        for (k, key) in keys.iter().enumerate() {
            chk.append_string(k, key[i].as_bytes());
        }
        chk.append_int64(n_keys, rng.next() as i64 - (1 << 30));
    }
    chk
}

fn rank_data_source(vars: &SessionVars, cols: &[FieldType], data: Chunk) -> Child {
    let nexts = Arc::new(AtomicUsize::new(0));
    let opened = Arc::new(AtomicBool::new(false));
    let alive = Arc::new(());
    let exec = Box::new(MockDataSource {
        base: new_base_executor_v2(
            vars,
            &SqlKiller::new(),
            Some(rank_schema(cols)),
            1,
            Vec::new(),
        ),
        data,
        next_row: 0,
        nexts: Arc::clone(&nexts),
        opened: Arc::clone(&opened),
        fail_after: None,
        _alive: Arc::clone(&alive),
        gate: None,
        drop_watch: None,
    });
    Child {
        exec,
        nexts,
        opened,
        alive,
    }
}

/// `buildRankTopNExec`.
fn build_rank_top_n_exec(
    vars: &SessionVars,
    case: &RankTopNCase,
    child: Box<dyn Executor>,
    offset: u64,
    count: u64,
) -> TopNExec {
    let items: Vec<ByItems> = case
        .order_by_idx
        .iter()
        .map(|&i| ByItems {
            expr: rank_col(&case.cols, i),
            desc: false,
        })
        .collect();
    let sort = new_sort_exec(
        new_base_executor(
            vars,
            &SqlKiller::new(),
            Some(rank_schema(&case.cols)),
            2,
            vec![child],
        ),
        items,
        rank_schema(&case.cols),
        tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
        1 << 30,
        vars.executor_concurrency,
    );
    let mut exe = new_top_n_exec(
        sort,
        PhysicalLimit {
            offset,
            count,
            ..PhysicalLimit::default()
        },
        5,
    );
    let truncate_key_exprs = (0..case.truncate_key_prefix_char_counts.len())
        .map(|i| rank_col(&case.cols, i))
        .collect();
    exe.set_truncate_key_metas_for_test(
        truncate_key_exprs,
        case.truncate_key_prefix_char_counts.clone(),
    );
    exe
}

/// Go's `resultChecker` on whole rows (`checkRankTopNCorrectness`): the source rows sorted
/// with the executor's sort keys, `[offset, offset+count)`.
fn check_rank_top_n(exe: &TopNExec, data: &Chunk, result: &[Chunk], offset: u64, count: u64) {
    let (key_columns, key_cmp_funcs, descs) = exe.sort.get_sort_meta_for_test();
    let mut ptrs: Vec<usize> = (0..data.num_rows()).collect();
    sort(&mut ptrs, |&a, &b| {
        for (i, &col_idx) in key_columns.iter().enumerate() {
            let mut cmp = key_cmp_funcs[i](data.get_row(a), col_idx, data.get_row(b), col_idx);
            if descs[i] {
                cmp = -cmp;
            }
            if cmp != 0 {
                return cmp < 0;
            }
        }
        false
    });
    let start = (offset as usize).min(ptrs.len());
    let end = (offset.saturating_add(count) as usize).min(ptrs.len());
    let raw = |row: Row<'_>| -> Vec<Option<Vec<u8>>> {
        (0..data.num_cols())
            .map(|c| (!row.is_null(c)).then(|| row.get_raw(c).to_vec()))
            .collect()
    };
    let want: Vec<_> = ptrs[start..end]
        .iter()
        .map(|&i| raw(data.get_row(i)))
        .collect();
    let got: Vec<_> = result
        .iter()
        .flat_map(|c| (0..c.num_rows()).map(move |i| raw(c.get_row(i))))
        .collect();
    assert_eq!(got.len(), want.len(), "offset {offset} count {count}");
    assert!(got == want, "offset {offset} count {count}");
}

/// `rankTopNBasicCase`.
async fn rank_top_n_basic_case(
    vars: &SessionVars,
    case: &RankTopNCase,
    data: &Chunk,
    offset: u64,
    count: u64,
) {
    let child = rank_data_source(vars, &case.cols, data.clone());
    let mut exe = build_rank_top_n_exec(vars, case, child.exec, offset, count);
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let result = execute(&mut exe, &ctx).await.unwrap();
    exe.close().await.unwrap();
    check_rank_top_n(&exe, data, &result, offset, count);
}

/// `TestRankTopN`: for `utf8mb4_bin` and `utf8mb4_general_ci`, one prefix key of 14 chars
/// (ordered by it), and a whole key (-1) followed by a prefix key of 12 chars (ordered by
/// both); Go draws one offset / count per case at random, here a fixed set of them is run
/// (offset 0, count 0, within the data and past it).
#[tokio::test]
async fn rank_top_n() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let mut rng = Lcg(0x9e37_79b9_7f4a_7c15);
    let vars = vars(32);
    for collation_name in ["utf8mb4_bin", "utf8mb4_general_ci"] {
        let truncate_key_field = tidb_types::field_type::new_field_type_with_collation(
            TypeVarString,
            collation_name,
            255,
        );
        let cases = [
            RankTopNCase {
                row_count: rng.intn(9000) as usize + 1000,
                cols: vec![truncate_key_field.clone(), new_field_type(TypeLonglong)],
                order_by_idx: vec![0],
                truncate_key_prefix_char_counts: vec![14],
            },
            RankTopNCase {
                row_count: rng.intn(9000) as usize + 1000,
                cols: vec![
                    truncate_key_field.clone(),
                    truncate_key_field.clone(),
                    new_field_type(TypeLonglong),
                ],
                order_by_idx: vec![0, 1],
                truncate_key_prefix_char_counts: vec![-1, 12],
            },
        ];
        for case in &cases {
            let data = build_rank_top_n_data(case, &mut rng);
            let mut limits = vec![(0, 0), (0, 1), (0, 10), (5, 0), (0, 20000), (20000, 10)];
            for _ in 0..6 {
                limits.push((rng.intn(3000), rng.intn(10000)));
            }
            for (offset, count) in limits {
                rank_top_n_basic_case(&vars, case, &data, offset, count).await;
            }
        }
    }
}

/// The rank top-n stops reading its child once the prefix of the last needed row ends
/// (`findEndIdx` truncates the chunk), and NULL prefix keys form a group of their own.
#[tokio::test]
async fn rank_top_n_stops_at_the_end_of_the_prefix() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let vars = vars(4);
    let case = RankTopNCase {
        row_count: 0,
        cols: vec![
            tidb_types::field_type::new_field_type_with_collation(
                TypeVarString,
                "utf8mb4_bin",
                255,
            ),
            new_field_type(TypeLonglong),
        ],
        order_by_idx: vec![0, 1],
        truncate_key_prefix_char_counts: vec![2],
    };
    // Groups by the first 2 chars: NULL x3, "aa" x5, "ab" x3, "bb" x6; the second column
    // descends, so the NULL rows (equal first keys) come out reordered.
    let mut data = chunk::new(&case.cols, 17, 17);
    let mut n = 0;
    for (key, rows) in [(None, 3), (Some("aa"), 5), (Some("ab"), 3), (Some("bb"), 6)] {
        for i in 0..rows {
            match key {
                None => data.append_null(0),
                Some(k) => data.append_string(0, format!("{k}{i}").as_bytes()),
            }
            data.append_int64(1, 100 - n);
            n += 1;
        }
    }
    let ints = |result: &[Chunk]| -> Vec<i64> {
        result
            .iter()
            .flat_map(|c| (0..c.num_rows()).map(move |i| c.get_row(i).get_int64(1)))
            .collect()
    };
    let (ctx, _) = exec_ctx();
    // Offset 1, count 4: the 5th row is in the "aa" group; the 3rd chunk of 4 rows (rows
    // 8..12) starts with "ab", so it is cut to nothing and the 4th chunk is never read.
    let child = rank_data_source(&vars, &case.cols, data.clone());
    let nexts = Arc::clone(&child.nexts);
    let mut exe = build_rank_top_n_exec(&vars, &case, child.exec, 1, 4);
    exe.open(&ctx).await.unwrap();
    let result = execute(&mut exe, &ctx).await.unwrap();
    exe.close().await.unwrap();
    check_rank_top_n(&exe, &data, &result, 1, 4);
    assert_eq!(ints(&result), vec![99, 100, 97, 96]);
    assert_eq!(nexts.load(Ordering::SeqCst), 3);
    // Count 2: the NULL group ends in the first chunk.
    let child = rank_data_source(&vars, &case.cols, data.clone());
    let nexts = Arc::clone(&child.nexts);
    let mut exe = build_rank_top_n_exec(&vars, &case, child.exec, 0, 2);
    exe.open(&ctx).await.unwrap();
    let result = execute(&mut exe, &ctx).await.unwrap();
    exe.close().await.unwrap();
    assert_eq!(ints(&result), vec![98, 99]);
    assert_eq!(nexts.load(Ordering::SeqCst), 1);
}

/// A one-column-key rank top-n case: a `utf8mb4_bin` key with a prefix of `prefix_len`
/// chars and a BIGINT, ordered by both.
fn one_key_rank_case(prefix_len: isize) -> RankTopNCase {
    RankTopNCase {
        row_count: 0,
        cols: vec![
            tidb_types::field_type::new_field_type_with_collation(
                TypeVarString,
                "utf8mb4_bin",
                255,
            ),
            new_field_type(TypeLonglong),
        ],
        order_by_idx: vec![0, 1],
        truncate_key_prefix_char_counts: vec![prefix_len],
    }
}

fn rank_rows(case: &RankTopNCase, keys: &[&str]) -> Chunk {
    let mut data = chunk::new(&case.cols, keys.len(), keys.len());
    for (i, k) in keys.iter().enumerate() {
        data.append_string(0, k.as_bytes());
        data.append_int64(1, i as i64);
    }
    data
}

async fn run_rank_top_n(
    vars: &SessionVars,
    case: &RankTopNCase,
    data: &Chunk,
    offset: u64,
    count: u64,
) -> (Vec<String>, usize) {
    let child = rank_data_source(vars, &case.cols, data.clone());
    let nexts = Arc::clone(&child.nexts);
    let mut exe = build_rank_top_n_exec(vars, case, child.exec, offset, count);
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let result = execute(&mut exe, &ctx).await.unwrap();
    exe.close().await.unwrap();
    let keys = result
        .iter()
        .flat_map(|c| {
            (0..c.num_rows())
                .map(move |i| String::from_utf8_lossy(c.get_row(i).get_string(0)).into_owned())
        })
        .collect();
    (keys, nexts.load(Ordering::SeqCst))
}

/// `findEndIdx`'s exact fit: the first chunk ends at the limit row (`Offset+Count` = 4), so
/// its prefix key is kept (`prevTruncateKeys`) and the next chunk is cut after that prefix
/// group, whose rows sort before the limit row.
#[tokio::test]
async fn rank_top_n_exact_fit_keeps_the_group_of_the_next_chunk() {
    let vars = vars(4);
    let case = one_key_rank_case(2);
    let data = rank_rows(
        &case,
        &[
            "aa1", "aa2", "ab9", "ab8", "ab1", "ab2", "ac0", "ac1", "ad0",
        ],
    );
    let (keys, nexts) = run_rank_top_n(&vars, &case, &data, 0, 4).await;
    assert_eq!(keys, vec!["aa1", "aa2", "ab1", "ab2"]);
    // The second chunk is cut after "ab2"; the third is never read.
    assert_eq!(nexts, 2);
}

/// `findEndIdx`'s binary search starts at the row after the limit row (`idx`): with the
/// prefix groups `a a a b c` in one chunk and `Offset+Count` = 4, the chunk is cut after
/// the `b` group.
#[tokio::test]
async fn rank_top_n_binary_search_starts_after_the_limit_row() {
    let vars = vars(8);
    let case = one_key_rank_case(1);
    let data = rank_rows(&case, &["a3", "a1", "a2", "b1", "c1"]);
    let (keys, nexts) = run_rank_top_n(&vars, &case, &data, 0, 4).await;
    assert_eq!(keys, vec!["a1", "a2", "a3", "b1"]);
    assert_eq!(nexts, 1);
}

/// `n` rows of one prefix group (prefix of 1 char, all `p...`) with distinct keys in a
/// scrambled order.
fn one_group_rows(case: &RankTopNCase, n: usize) -> Chunk {
    let keys: Vec<String> = (0..n)
        .map(|i| format!("p{:07}", (i * 7919) % 1_000_003))
        .collect();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    rank_rows(case, &refs)
}

/// More rows than one batch (`RANK_TOP_N_ROWS_PER_BATCH`) in the limit row's prefix group:
/// the batches are sorted and merged, and the result is Go's (the keys are distinct, so the
/// order is fixed).
#[tokio::test]
async fn rank_top_n_merges_the_sorted_batches() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let vars = vars(1024);
    let case = one_key_rank_case(1);
    let data = one_group_rows(&case, 3 * super::topn::RANK_TOP_N_ROWS_PER_BATCH + 17);
    for (offset, count) in [
        (0, 5),
        (100, 20_000),
        (7000, 1000),
        (0, 30_000),
        (23_000, 100),
    ] {
        let child = rank_data_source(&vars, &case.cols, data.clone());
        let mut exe = build_rank_top_n_exec(&vars, &case, child.exec, offset, count);
        let (ctx, _) = exec_ctx();
        exe.open(&ctx).await.unwrap();
        let result = execute(&mut exe, &ctx).await.unwrap();
        exe.close().await.unwrap();
        check_rank_top_n(&exe, &data, &result, offset, count);
    }
}

/// Records the longest poll and the total polling time of the future it wraps.
struct PollTimes<F> {
    inner: std::pin::Pin<Box<F>>,
    times: Arc<parking_lot::Mutex<(std::time::Duration, std::time::Duration, usize)>>,
}

impl<F: std::future::Future> std::future::Future for PollTimes<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let start = std::time::Instant::now();
        let out = self.inner.as_mut().poll(cx);
        let elapsed = start.elapsed();
        let mut t = self.times.lock();
        t.0 = t.0.max(elapsed);
        t.1 += elapsed;
        t.2 += 1;
        out
    }
}

/// The sort of a large prefix group yields (N3-A1 §3.1 item 5): 200k rows of one group and
/// `LIMIT 5` (the case where Go sorts the whole table) in an instrumented task with a
/// 200 µs time slice. The task is unconstrained (no tokio budget). Sorted at once, the sort
/// is one poll that takes most of the task's time; sorted in batches with a checkpoint after
/// each (26 batches), no poll takes more than a fifth of it.
#[test]
fn rank_top_n_sort_of_a_large_group_yields() {
    use super::sort_util::yield_test::runtime;
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let rt = runtime();
    let pool = rt.pool().clone();
    let vars = vars(1024);
    let case = one_key_rank_case(1);
    let data = one_group_rows(&case, 200_000);
    let child = rank_data_source(&vars, &case.cols, data.clone());
    let mut exe = build_rank_top_n_exec(&vars, &case, child.exec, 0, 5);
    let times = Arc::new(parking_lot::Mutex::new(Default::default()));
    let recorded = Arc::clone(&times);
    let (exe, result) = rt.block_on(async move {
        pool.spawn(
            "test-rank-top-n",
            tokio::task::unconstrained(PollTimes {
                inner: Box::pin(async move {
                    let (ctx, _) = exec_ctx();
                    exe.open(&ctx).await.unwrap();
                    let result = execute(&mut exe, &ctx).await.unwrap();
                    exe.close().await.unwrap();
                    (exe, result)
                }),
                times: recorded,
            }),
        )
        .await
        .unwrap()
    });
    check_rank_top_n(&exe, &data, &result, 0, 5);
    let (longest, total, polls) = *times.lock();
    assert!(
        longest * 5 < total,
        "the longest poll took {longest:?} of {total:?} ({polls} polls)"
    );
}

/// A prefix key that is not a column fails as Go's (`Get unexpected expression`), and a
/// prefix of a non-string key has no collator (`Get nil collator at idx 0`).
#[tokio::test]
async fn rank_top_n_errors() {
    let vars = vars(32);
    let (ctx, _) = exec_ctx();
    let child = data_source(&vars, gen_data(10, false));
    let mut exe = build_top_n_exec(&vars, child.exec, by_items(&[(col(1), false)]), 0, 3);
    exe.set_truncate_key_metas_for_test(vec![Expr::Constant(new_one()).into_ref()], vec![2]);
    exe.open(&ctx).await.unwrap();
    let err = execute(&mut exe, &ctx).await.unwrap_err();
    assert_eq!(err.to_string(), "Get unexpected expression");
    exe.close().await.unwrap();

    let child = data_source(&vars, gen_data(10, false));
    let mut exe = build_top_n_exec(&vars, child.exec, by_items(&[(col(1), false)]), 0, 3);
    exe.set_truncate_key_metas_for_test(vec![col(1)], vec![2]);
    exe.open(&ctx).await.unwrap();
    let err = execute(&mut exe, &ctx).await.unwrap_err();
    assert_eq!(err.to_string(), "Get nil collator at idx 0");
    exe.close().await.unwrap();
}

/// Ascending data and a descending top-n: every row replaces the heap's max, so the list
/// grows past four times the heap and is compacted (`doCompaction`).
#[tokio::test]
async fn top_n_compaction() {
    let vars = vars(32);
    let fts = field_types();
    let mut data = chunk::new(&fts, 1000, 1000);
    for i in 0..1000 {
        data.append_int64(0, i);
        data.append_int64(1, -i);
        data.append_string(2, format!("row{i}").as_bytes());
    }
    let child = data_source(&vars, data.clone());
    let mut exe = build_top_n_exec(&vars, child.exec, by_items(&[(col(0), true)]), 2, 10);
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let result = execute(&mut exe, &ctx).await.unwrap();
    let got: Vec<i64> = result
        .iter()
        .flat_map(|c| (0..c.num_rows()).map(move |i| c.get_row(i).get_int64(0)))
        .collect();
    assert_eq!(got, (988..=997).rev().collect::<Vec<_>>());
    exe.close().await.unwrap();
}

/// The required rows of the parent's chunk bound each `Next` of the top-n.
#[tokio::test]
async fn top_n_respects_required_rows() {
    let vars = vars(32);
    let child = data_source(&vars, gen_data(200, false));
    let mut exe = build_top_n_exec(&vars, child.exec, by_items(&[(col(1), false)]), 0, 50);
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let mut chk = new_first_chunk(&exe);
    chk.set_required_rows(7, 32);
    exe.next(&ctx, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 7);
    exe.close().await.unwrap();
}

/// Go's `resultChecker` for the parallel sort, which compares whole rows; the rows here have
/// a payload column that is not a sort key, so rows with equal keys come in the order the
/// workers were scheduled (as in Go). The check is: the same rows (as a multiset), in
/// non-decreasing key order.
fn check_parallel(data: &Chunk, exe: &SortExec, result: &[Chunk]) -> bool {
    let (key_columns, key_cmp_funcs, descs) = exe.get_sort_meta_for_test();
    let keys = super::sort::SortKeys {
        key_columns,
        key_cmp_funcs,
        descs: Arc::from(descs),
    };
    let mut got = Vec::new();
    let mut prev: Option<(usize, usize)> = None;
    for (c, chk) in result.iter().enumerate() {
        for i in 0..chk.num_rows() {
            if let Some((pc, pi)) = prev
                && keys.compare_row(result[pc].get_row(pi), chk.get_row(i)) > 0
            {
                return false;
            }
            prev = Some((c, i));
            got.push(row_string(chk.get_row(i)));
        }
    }
    let mut want: Vec<String> = (0..data.num_rows())
        .map(|i| row_string(data.get_row(i)))
        .collect();
    got.sort();
    want.sort();
    got == want
}

/// Go's `parallelSortTest`: open, read every row, close, check.
async fn parallel_sort_round(
    exe: &mut SortExec,
    ctx: &ExecCtx,
    data: &Chunk,
    stmt_tracker: &Tracker,
) {
    exe.open(ctx).await.unwrap();
    assert!(!exe.is_unparallel);
    let result = execute(exe, ctx).await.unwrap();
    assert!(result.iter().all(|c| c.num_rows() <= 32));
    exe.close().await.unwrap();
    assert!(check_parallel(data, exe, &result));
    assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
    assert!(!exe.is_spill_triggered_in_parallel_sort_for_test());
    assert_eq!(exe.get_spilled_row_num_in_parallel_sort_for_test(), 0);
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
}

/// `TestParallelSort` without its failpoints (slow workers, a kill check every few
/// comparisons): 30000 rows, max chunk size 32, a new executor and a reused one per round,
/// with several worker counts (`tidb_executor_concurrency`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort() {
    let data = gen_data(30000, true);
    for concurrency in [5, 1, 2, 8] {
        let mut vars = vars(32);
        vars.executor_concurrency = concurrency;
        let items = by_items(&[(col(0), false), (col(1), true)]);
        let reused_child = data_source(&vars, data.clone());
        let mut reused = build_sort_exec(&vars, reused_child.exec, items.clone());
        let (ctx, stmt_tracker) = exec_ctx();
        for _ in 0..3 {
            let child = data_source(&vars, data.clone());
            let mut exe = build_sort_exec(&vars, child.exec, items.clone());
            parallel_sort_round(&mut exe, &ctx, &data, &stmt_tracker).await;
            assert!(!child.opened.load(Ordering::SeqCst));
            parallel_sort_round(&mut reused, &ctx, &data, &stmt_tracker).await;
            assert!(!reused_child.opened.load(Ordering::SeqCst));
        }
    }
}

/// The sorted rows arrive in chunks of the maximum size, but a reader that wants fewer rows
/// (`SetRequiredRows`), a different number each time, gets
/// at most those, and no row is lost or repeated; also after a round that was closed early.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_respects_required_rows() {
    let data = gen_data(5000, true);
    let mut vars = vars(32);
    vars.executor_concurrency = 3;
    let child = data_source(&vars, data.clone());
    let items = by_items(&[(col(0), false), (col(1), true)]);
    let mut exe = build_sort_exec(&vars, child.exec, items);
    let (ctx, stmt_tracker) = exec_ctx();
    for limit in [100, usize::MAX] {
        exe.open(&ctx).await.unwrap();
        let mut result = Vec::new();
        let mut rows = 0;
        for want in [7, 32, 1, 31, 20].into_iter().cycle() {
            let mut req = chunk::new(&field_types(), 32, 32);
            req.set_required_rows(want, 32);
            exe.next(&ctx, &mut req).await.unwrap();
            assert!(req.num_rows() <= want as usize);
            if req.num_rows() == 0 {
                break;
            }
            rows += req.num_rows();
            result.push(req);
            if rows >= limit {
                break;
            }
        }
        assert!(!exe.is_unparallel);
        exe.close().await.unwrap();
        if limit == usize::MAX {
            assert_eq!(rows, data.num_rows());
            assert!(check_parallel(&data, &exe, &result));
        }
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
    }
}

/// `TestFailpoint` without its failpoints (random errors, slow workers, kill checks): 20
/// workers (more than the result channel holds) over 65536 rows, a new executor and a
/// reused one per round; also with a single key column, so that many rows tie.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_many_workers() {
    let data = gen_data(65536, false);
    let mut vars = vars(32);
    vars.executor_concurrency = 20;
    for items in [
        by_items(&[(col(0), false), (col(1), false)]),
        by_items(&[(col(0), true)]),
    ] {
        let reused_child = data_source(&vars, data.clone());
        let mut reused = build_sort_exec(&vars, reused_child.exec, items.clone());
        let (ctx, stmt_tracker) = exec_ctx();
        for _ in 0..2 {
            let child = data_source(&vars, data.clone());
            let mut exe = build_sort_exec(&vars, child.exec, items.clone());
            parallel_sort_round(&mut exe, &ctx, &data, &stmt_tracker).await;
            parallel_sort_round(&mut reused, &ctx, &data, &stmt_tracker).await;
        }
    }
}

/// The parallel sort on the N3 runtime's ExecPool, in both topologies (the tasks of a
/// NoSteal runtime stay on the connection's thread).
#[test]
fn parallel_sort_on_the_exec_pool() {
    for topology in [
        tidb_runtime::pool::Topology::Steal,
        tidb_runtime::pool::Topology::NoSteal,
    ] {
        let rt = tidb_runtime::pool::Runtime::new(tidb_runtime::pool::RuntimeConfig {
            topology,
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap();
        let pool = rt.pool().clone();
        rt.block_on(async move {
            let data = gen_data(5000, true);
            let mut vars = vars(32);
            vars.executor_concurrency = 3;
            let child = data_source(&vars, data.clone());
            let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(1), false)]));
            let (mut ctx, stmt_tracker) = exec_ctx();
            ctx.pool = Some(pool);
            parallel_sort_round(&mut exe, &ctx, &data, &stmt_tracker).await;
        });
    }
}

/// An empty child, and `Close` right after `Open` (no task was started).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_sort_of_no_rows_and_close_without_next() {
    let vars = vars(32);
    let child = data_source(&vars, gen_data(0, false));
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    assert!(execute(&mut exe, &ctx).await.unwrap().is_empty());
    exe.close().await.unwrap();
    assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));

    exe.open(&ctx).await.unwrap();
    assert!(child.opened.load(Ordering::SeqCst));
    let nexts = child.nexts.load(Ordering::SeqCst);
    exe.close().await.unwrap();
    assert!(!child.opened.load(Ordering::SeqCst));
    assert_eq!(child.nexts.load(Ordering::SeqCst), nexts);
    assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
}

/// An early stop: the reader takes one chunk and closes. `Close` stops the fetcher, the
/// workers and the generator through `finishCh`, drains the channels, awaits every task
/// (none is left), gets the child back and closes it, and the memory goes back to 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_early_stop_ends_the_tasks() {
    for concurrency in [1, 4, 20] {
        let data = gen_data(20000, true);
        let mut vars = vars(32);
        vars.executor_concurrency = concurrency;
        let child = data_source(&vars, data.clone());
        let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(1), false)]));
        let (ctx, stmt_tracker) = exec_ctx();
        exe.open(&ctx).await.unwrap();
        let mut chk = new_first_chunk(&exe);
        exe.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 32);
        exe.close().await.unwrap();
        assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
        assert!(!child.opened.load(Ordering::SeqCst));
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        // The child is back in the executor and can run again.
        parallel_sort_round(&mut exe, &ctx, &data, &stmt_tracker).await;
    }
}

/// The child fails in the middle of the stream: `Next` returns its error (the fetcher sends
/// it before the generator starts), and `Close` still ends every task and closes the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_child_error() {
    let vars = vars(32);
    let child = failing_data_source(&vars, gen_data(5000, false), Some(20));
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    let (ctx, stmt_tracker) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let mut chk = new_first_chunk(&exe);
    let err = exe.next(&ctx, &mut chk).await.unwrap_err();
    assert_eq!(err.to_string(), "mock child failed");
    exe.close().await.unwrap();
    assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
    assert!(!child.opened.load(Ordering::SeqCst));
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
}

/// A kill signal: the workers check it when they merge their sorted runs, and `Next` returns
/// the kill error; `Close` ends every task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_killed() {
    let mut vars = vars(32);
    vars.executor_concurrency = 4;
    let killer = SqlKiller::new();
    let child = data_source(&vars, gen_data(5000, false));
    let mut exe =
        build_sort_exec_with_killer(&vars, child.exec, by_items(&[(col(0), false)]), &killer);
    let (ctx, _) = exec_ctx_with_killer(&killer);
    exe.open(&ctx).await.unwrap();
    killer.send_kill_signal(QueryInterrupted);
    let mut chk = new_first_chunk(&exe);
    let err = exe.next(&ctx, &mut chk).await.unwrap_err();
    assert!(
        tidb_base::dbterror::exeerrors::ErrQueryInterrupted.equal(&err),
        "{err}"
    );
    exe.close().await.unwrap();
    assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
    assert!(!child.opened.load(Ordering::SeqCst));
}

/// Polls `fut` until either it completes (`Some(out)`) or it has suspended `max_polls` times,
/// dropping it in place at that exact `.await` boundary.
async fn poll_until_suspension<F: std::future::Future + Unpin>(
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

/// Drop-at-every-`.await` safety net for `SortExec`: dropping `SortExec` mid-execution at any
/// suspension point aborts background workers, zeroes `stmt_tracker`, and preserves an
/// in-flight `SqlKiller` signal without calling `SqlKiller::reset`. The checks run once the
/// last of the executor and its tasks is gone (their futures dropped) and the final
/// zero-and-detach has run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_drop_at_every_await_zeroes_memory_and_preserves_killer() {
    let mut vars = vars(32);
    vars.executor_concurrency = 4;
    let data = gen_data(4096, false);

    let mut completed = false;
    for max_polls in 1..=256 {
        let killer = SqlKiller::new();
        let (ctx, stmt_tracker) = exec_ctx_with_killer(&killer);
        let child = data_source(&vars, data.copy_construct());
        let alive = child.alive;
        let mut exe =
            build_sort_exec_with_killer(&vars, child.exec, by_items(&[(col(0), false)]), &killer);
        let gone = exe.last_owner_gone();
        let sort_tracker = Arc::new(parking_lot::Mutex::new(None));
        let sort_tracker_ref = Arc::clone(&sort_tracker);
        let killer_ref = Arc::clone(&killer);
        let ctx_ref = ctx.clone();
        let fut = Box::pin(async move {
            exe.open(&ctx_ref).await?;
            *sort_tracker_ref.lock() = exe.mem_tracker().cloned();
            let mut chk = new_first_chunk(&exe);
            let mut rows = 0usize;
            loop {
                if rows > 0 {
                    killer_ref.send_kill_signal(QueryInterrupted);
                }
                exe.next(&ctx_ref, &mut chk).await?;
                if chk.num_rows() == 0 {
                    break;
                }
                rows += chk.num_rows();
            }
            exe.close().await
        });

        let finished = poll_until_suspension(fut, max_polls).await;
        // The executor is gone; wait until the last of its tasks is too (its future dropped)
        // and the final zero-and-detach has run.
        wait_last_owner_gone(gone).await;
        assert_eq!(
            Arc::strong_count(&alive),
            1,
            "child leaked at max_polls={max_polls}"
        );
        assert_eq!(
            stmt_tracker.bytes_consumed(),
            0,
            "memory leaked at max_polls={max_polls}"
        );
        if let Some(t) = sort_tracker.lock().take() {
            assert_eq!(
                t.bytes_consumed(),
                0,
                "sort tracker not zeroed at max_polls={max_polls}"
            );
            assert!(
                !is_attached(&stmt_tracker, &t),
                "sort tracker still attached at max_polls={max_polls}"
            );
        }
        if max_polls > 2 && killer.get_kill_signal() != 0 {
            assert_eq!(killer.get_kill_signal(), QueryInterrupted);
        }
        if let Some(res) = finished {
            assert!(
                tidb_base::dbterror::exeerrors::ErrQueryInterrupted
                    .equal(res.as_ref().unwrap_err())
                    || res.is_ok()
            );
            completed = true;
            break;
        }
    }
    assert!(
        completed,
        "expected sort future to finish within 256 suspensions"
    );
}

/// Dropping the executor without `Close` (the safety net of N3 3.5): its tasks are aborted
/// and the child the fetcher owns is dropped with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_drop_aborts_the_tasks() {
    let mut vars = vars(32);
    vars.executor_concurrency = 4;
    let child = data_source(&vars, gen_data(20000, false));
    let alive = child.alive;
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    let (ctx, _) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let mut chk = new_first_chunk(&exe);
    exe.next(&ctx, &mut chk).await.unwrap();
    assert!(Arc::strong_count(&alive) > 1);
    drop(exe);
    for _ in 0..1000 {
        if Arc::strong_count(&alive) == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(Arc::strong_count(&alive), 1);
}

/// The sort's own memory tracker (made by `Open`).
fn sort_tracker(exe: &SortExec) -> Arc<Tracker> {
    Arc::clone(exe.mem_tracker().expect("an opened sort"))
}

/// The final zero-and-detach has run: nothing is left on the statement tracker or the
/// sort's tracker, and the sort's tracker is no longer a child of the statement tracker.
fn assert_zeroed_and_detached(stmt_tracker: &Arc<Tracker>, sort: &Arc<Tracker>) {
    assert_eq!(
        stmt_tracker.bytes_consumed(),
        0,
        "bytes left on the statement tracker"
    );
    assert_eq!(sort.bytes_consumed(), 0, "bytes left on the sort tracker");
    assert!(
        !is_attached(stmt_tracker, sort),
        "the sort tracker is still attached to the statement tracker"
    );
}

/// A cancelled statement while the fetcher is in the middle of a poll on another thread (it
/// is inside the child's `Next`, which `abort()` cannot stop): the trackers stay attached
/// until that task's future is dropped, and what the task consumes after the executor is
/// gone is zeroed before the detach. The child, dropped with the fetcher's future, still sees
/// the tracker attached: the task's share goes after its future.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_dropped_while_a_task_is_inside_a_poll_detaches_after_it() {
    let mut vars = vars(32);
    vars.executor_concurrency = 4;
    let (child, gate, watch) = watched_data_source(&vars, gen_data(4096, false), Some(3));
    let alive = child.alive;
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    let (ctx, stmt_tracker) = exec_ctx();
    let gone = exe.last_owner_gone();
    exe.open(&ctx).await.unwrap();
    let sort = sort_tracker(&exe);
    watch.watch(&stmt_tracker, &sort);
    let _open_gate = OpenOnDrop(Arc::clone(&gate));
    // `Next` starts the tasks and waits for the result; the fetcher blocks in the child's
    // first `Next`. The statement is cancelled there: its future, with the executor, is
    // dropped.
    let stmt = tokio::spawn(async move {
        let mut chk = new_first_chunk(&exe);
        let _ = exe.next(&ctx, &mut chk).await;
        exe
    });
    gate.wait_entered().await;
    stmt.abort();
    let Err(err) = stmt.await else {
        panic!("the statement ended by itself");
    };
    assert!(err.is_cancelled());
    assert!(
        is_attached(&stmt_tracker, &sort),
        "detached while the fetcher is inside a poll"
    );
    gate.open();
    wait_last_owner_gone(gone).await;
    assert_eq!(Arc::strong_count(&alive), 1, "the fetcher kept the child");
    assert_eq!(
        watch.attached_at_drop(),
        Some(true),
        "the fetcher's share went before its future"
    );
    assert_zeroed_and_detached(&stmt_tracker, &sort);
}

/// Dropped after `Open`, before any task starts: the child goes with the executor's other
/// fields, before the executor's share (its last field), so it still sees the tracker
/// attached; then the guard zeroes and detaches the trackers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_dropped_before_its_tasks_start_detaches_after_its_fields() {
    let mut vars = vars(32);
    vars.executor_concurrency = 4;
    let (child, _gate, watch) = watched_data_source(&vars, gen_data(100, false), None);
    let alive = child.alive;
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    let (ctx, stmt_tracker) = exec_ctx();
    let gone = exe.last_owner_gone();
    exe.open(&ctx).await.unwrap();
    let sort = sort_tracker(&exe);
    sort.consume(100).unwrap();
    watch.watch(&stmt_tracker, &sort);
    drop(exe);
    wait_last_owner_gone(gone).await;
    assert_eq!(Arc::strong_count(&alive), 1);
    assert_eq!(
        watch.attached_at_drop(),
        Some(true),
        "the executor's share went before its child"
    );
    assert_zeroed_and_detached(&stmt_tracker, &sort);
}

/// A statement that returns early, without `Close`, while the tasks run: after an error of
/// the child (returned with `?`), and after the first chunk. The guard runs once the last
/// task is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_dropped_on_an_error_or_early_return_detaches_after_its_last_task() {
    for fail_after in [Some(20), None] {
        let mut vars = vars(32);
        vars.executor_concurrency = 4;
        let child = failing_data_source(&vars, gen_data(20000, false), fail_after);
        let alive = child.alive;
        let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
        let (ctx, stmt_tracker) = exec_ctx();
        let gone = exe.last_owner_gone();
        exe.open(&ctx).await.unwrap();
        let sort = sort_tracker(&exe);
        // The statement's future: it returns on the first error or after the first chunk,
        // dropping the executor without `Close`.
        let res: Result<usize, Error> = async move {
            let mut chk = new_first_chunk(&exe);
            exe.next(&ctx, &mut chk).await?;
            Ok(chk.num_rows())
        }
        .await;
        match fail_after {
            Some(_) => assert_eq!(res.unwrap_err().to_string(), "mock child failed"),
            None => assert_eq!(res.unwrap(), 32),
        }
        wait_last_owner_gone(gone).await;
        assert_eq!(Arc::strong_count(&alive), 1);
        assert_zeroed_and_detached(&stmt_tracker, &sort);
    }
}

/// `Close` joins the tasks first, so the executor is the last owner and the zero-and-detach
/// has run when `Close` returns (on success and after a child's error); the drop runs a guard
/// of its own, which finds nothing left to do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_close_runs_the_final_detach() {
    for fail_after in [None, Some(20)] {
        let mut vars = vars(32);
        vars.executor_concurrency = 4;
        let child = failing_data_source(&vars, gen_data(5000, false), fail_after);
        let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
        let (ctx, stmt_tracker) = exec_ctx();
        exe.open(&ctx).await.unwrap();
        let sort = sort_tracker(&exe);
        let read = execute(&mut exe, &ctx).await;
        assert_eq!(read.is_err(), fail_after.is_some());
        exe.close().await.unwrap();
        assert_eq!(exe.parallel_state_for_test().0, 0);
        assert_zeroed_and_detached(&stmt_tracker, &sort);
        let gone = exe.last_owner_gone();
        drop(exe);
        wait_last_owner_gone(gone).await;
        assert_zeroed_and_detached(&stmt_tracker, &sort);
    }
}

/// Every task of the parallel sort (each worker, the fetcher and the result generator) holds a
/// share of the guard of the final zero-and-detach from its spawn until `Close` takes its
/// value back (a task that has ended keeps its share in its value): after the first `Next`
/// and after the last, the shares are counted exactly, so a task kind that did not take its
/// share is caught.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_sort_every_task_holds_a_share_of_the_final_detach() {
    const WORKERS: usize = 4;
    let mut vars = vars(32);
    vars.executor_concurrency = WORKERS as i64;
    let child = data_source(&vars, gen_data(5000, false));
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    let (ctx, stmt_tracker) = exec_ctx();
    exe.open(&ctx).await.unwrap();
    let sort = sort_tracker(&exe);
    assert_eq!(
        exe.final_detach_shares_for_test(),
        1,
        "shares before `Next`"
    );
    let executor = 1;
    let fetcher = 1;
    let generator = 1;
    let mut chk = new_first_chunk(&exe);
    exe.next(&ctx, &mut chk).await.unwrap();
    assert!(chk.num_rows() > 0);
    assert_eq!(
        exe.parallel_state_for_test().0,
        WORKERS + fetcher + generator
    );
    assert_eq!(
        exe.final_detach_shares_for_test(),
        executor + WORKERS + fetcher + generator,
        "after the first `Next`: a task kind does not hold its share"
    );
    loop {
        exe.next(&ctx, &mut chk).await.unwrap();
        if chk.num_rows() == 0 {
            break;
        }
    }
    assert_eq!(
        exe.final_detach_shares_for_test(),
        executor + WORKERS + fetcher + generator,
        "after the last `Next`: a task kind does not hold its share"
    );
    exe.close().await.unwrap();
    assert_eq!(
        exe.final_detach_shares_for_test(),
        0,
        "shares after `Close`"
    );
    assert_zeroed_and_detached(&stmt_tracker, &sort);
}

/// Outside a tokio runtime and without a pool the tasks cannot start: `Next` returns an
/// error and `Close` still closes the child.
#[test]
fn parallel_sort_without_a_runtime() {
    let vars = vars(32);
    // >1 chunk (64 rows / max_chunk_size 32 = 2 chunks) promotes to parallel sort, which
    // requires a tokio runtime or ExecPool.
    let child = data_source(&vars, gen_data(64, false));
    let mut exe = build_sort_exec(&vars, child.exec, by_items(&[(col(0), false)]));
    let (ctx, _) = exec_ctx();
    futures::executor::block_on(async {
        exe.open(&ctx).await.unwrap();
        let mut chk = new_first_chunk(&exe);
        let err = exe.next(&ctx, &mut chk).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "the parallel sort needs a tokio runtime to run its tasks"
        );
        exe.close().await.unwrap();
    });
    assert!(!child.opened.load(Ordering::SeqCst));
}

/// The runtime's stall metrics (prometheus text) as numbers: the stalled polls by task and
/// cause, and the stall-duration histogram's buckets, sum and count.
fn stall_metrics() -> std::collections::BTreeMap<String, f64> {
    tidb_metrics::gather_text()
        .lines()
        .filter(|l| {
            l.starts_with("tidb_rs_runtime_poll_stalls_total")
                || l.starts_with("tidb_rs_runtime_poll_stall_seconds")
        })
        .filter_map(|l| {
            let (k, v) = l.rsplit_once(' ')?;
            Some((k.to_owned(), v.parse().ok()?))
        })
        .collect()
}

/// What the stall metrics gained from `before` to `after`, in one line each: the stalls by
/// task and cause, their mean duration, and how many fell in each histogram bucket (the
/// buckets double from 1 ms; the threshold is 10 ms, so stalls start in the 16 ms bucket).
fn stall_report(
    before: &std::collections::BTreeMap<String, f64>,
    after: &std::collections::BTreeMap<String, f64>,
) -> String {
    let delta =
        |k: &str| after.get(k).copied().unwrap_or(0.0) - before.get(k).copied().unwrap_or(0.0);
    let by_task: Vec<String> = after
        .keys()
        .filter(|k| k.starts_with("tidb_rs_runtime_poll_stalls_total{"))
        .filter_map(|k| {
            let d = delta(k);
            (d != 0.0).then(|| format!("{} {d}", &k["tidb_rs_runtime_poll_stalls_total".len()..]))
        })
        .collect();
    let count = delta("tidb_rs_runtime_poll_stall_seconds_count");
    let sum = delta("tidb_rs_runtime_poll_stall_seconds_sum");
    let mut buckets = Vec::new();
    let mut prev = 0.0;
    for le in ["0.016", "0.032", "0.064", "0.128", "+Inf"] {
        let n = delta(&format!(
            "tidb_rs_runtime_poll_stall_seconds_bucket{{le=\"{le}\"}}"
        ));
        if n - prev != 0.0 {
            buckets.push(format!("<= {le} s: {}", n - prev));
        }
        prev = n;
    }
    format!(
        "  by task and cause: {}\n  mean {:.1} ms; {}",
        by_task.join(", "),
        if count > 0.0 {
            sum / count * 1000.0
        } else {
            0.0
        },
        buckets.join(", ")
    )
}

/// A measurement for spec D12.5 §7.8 item 9 (#363), run by hand in a release build:
/// `cargo test --release -p tidb-executor --lib string_key_sort_under_the_stall_check --
/// --ignored --nocapture`.
///
/// `ORDER BY` one `utf8mb4_general_ci` VARCHAR key (new collations on), 300000 rows, in two
/// shapes (sysbench's `c`; mixed-case words), on the parallel sort whose tasks run on an
/// instrumented ExecPool (Steal, one worker thread per CPU) with the default time slice and
/// stall threshold (1 ms, 10 ms) and stalls classified by cause; 5 workers (the default
/// `tidb_executor_concurrency`). Max chunk size 1024 (the default `tidb_max_chunk_size`;
/// one batch is 7680 rows, capped by `MAX_SORTED_ROWS_PER_BATCH`, #371, where Go's would be
/// 30720), then 512 and 256 (smaller chunks; batches of 7680 rows at both). Prints, per round, the wall time and the stalls the round added: by task and cause,
/// and the stalled polls' durations (the stall histogram).
#[test]
#[ignore]
fn string_key_sort_under_the_stall_check() {
    use super::sort_util::yield_test::{mixed_case_word, sysbench_c};

    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let ft = tidb_types::field_type::new_field_type_with_collation(
        tidb_base::mysql::TypeVarchar,
        "utf8mb4_general_ci",
        120,
    );
    let col = Arc::new(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(ft.clone()),
        ..Column::default()
    });
    let schema = new_schema(vec![Arc::clone(&col)]);
    let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig {
        slice: tidb_runtime::SliceConfig {
            classify_stalls: true,
            ..tidb_runtime::SliceConfig::default()
        },
        ..tidb_runtime::RuntimeConfig::default()
    })
    .unwrap();
    let rows = 300_000usize;
    type RowGen = fn(u64) -> String;
    let shapes: [(&str, RowGen); 2] = [
        ("sysbench c", sysbench_c),
        ("mixed-case words", mixed_case_word),
    ];
    for (shape, gen_row) in shapes {
        let mut data = chunk::new(&[&ft], rows, rows);
        let mut x: u64 = 0x2545_f491_4f6c_dd1d;
        for _ in 0..rows {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            data.append_string(0, gen_row(x).as_bytes());
        }
        for (max_chunk_size, round) in [1024, 512, 256].into_iter().flat_map(|m| [(m, 0), (m, 1)]) {
            let mut vars = vars(max_chunk_size);
            vars.executor_concurrency = 5;
            let child = Box::new(MockDataSource {
                base: new_base_executor_v2(
                    &vars,
                    &SqlKiller::new(),
                    Some(schema.clone()),
                    1,
                    Vec::new(),
                ),
                data: data.clone(),
                next_row: 0,
                nexts: Arc::new(AtomicUsize::new(0)),
                opened: Arc::new(AtomicBool::new(false)),
                fail_after: None,
                _alive: Arc::new(()),
                gate: None,
                drop_watch: None,
            });
            let mut exe = new_sort_exec(
                new_base_executor(
                    &vars,
                    &SqlKiller::new(),
                    Some(schema.clone()),
                    2,
                    vec![child],
                ),
                vec![ByItems {
                    expr: Expr::Column((*col).clone()).into_ref(),
                    desc: false,
                }],
                schema.clone(),
                tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
                1 << 30,
                vars.executor_concurrency,
            );
            let (mut ctx, _) = exec_ctx();
            ctx.pool = Some(rt.pool().clone());
            let before = stall_metrics();
            let check = tidb_runtime::slice::StallCheck::start();
            let (n, wall) = rt.block_on(async move {
                let start = std::time::Instant::now();
                exe.open(&ctx).await.unwrap();
                assert!(!exe.is_unparallel);
                let n: usize = execute(&mut exe, &ctx)
                    .await
                    .unwrap()
                    .iter()
                    .map(|c| c.num_rows())
                    .sum();
                exe.close().await.unwrap();
                (n, start.elapsed())
            });
            assert_eq!(n, rows);
            let after = stall_metrics();
            eprintln!(
                "{shape}, max chunk size {max_chunk_size} (batches of {} rows), round {round}: {rows} rows sorted in {wall:?}, {} stall(s)\n{}",
                (30 * max_chunk_size)
                    .min(super::parallel_sort_worker::MAX_SORTED_ROWS_PER_BATCH as i64),
                check.stalls(),
                stall_report(&before, &after)
            );
        }
    }
}
