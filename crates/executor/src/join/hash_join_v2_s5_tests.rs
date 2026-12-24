//! Probe-side spill, multi-round restore, `Exceed max spill round`, fallback action,
//! cancellation/drop cleanup, and `Topology::NoSteal` tests for Hash Join v2 Slice S5
//! (spec `specs/D12.6-hash-join/v2-spec.md` §4.8, §6 S5, §7.1).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeTiny, TypeVarchar};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity, new_empty_chunk};
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Expr, ExprRef, Schema};
use tidb_memory::action::PanicOnExceed;
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_runtime::cancel::KillCancel;
use tidb_types::field_type::new_field_type;

use super::base_join_probe::BaseJoinProbe;
use super::hash_join_spill_helper::{HashJoinSpillHelper, exceedMaxSpillRoundErrInfo};
use super::hash_join_v2::{HashJoinV2Config, HashJoinV2Exec, new_hash_join_v2_exec};
use super::hash_join_v2_core::{
    HashJoinCtxV2Core, HashTableContext, get_probe_spill_chunk_field_types, rehash,
    setup_partition_info,
};
use super::hash_table_v2::HashTableV2;
use super::join_table_meta::new_table_meta;
use super::row_table_builder::create_row_table_builder;
use super::tagged_ptr::TagPtrHelper;
use crate::adapter::tests::MockSession;
use crate::exec::ExecCtx;
use crate::final_detach::testutil::wait_last_owner_gone;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};
use crate::testutil::SpillGlobalsFixture;

static TEMP_DIR_SEQ_S5: AtomicU64 = AtomicU64::new(0);

struct TestTempDir(PathBuf);

impl TestTempDir {
    fn new(tag: &str) -> Self {
        let seq = TEMP_DIR_SEQ_S5.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "tidb_rs_hjv2_s5_{tag}_{}_{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestTempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn count_files_in_dir(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .filter(|e| e.file_type().map(|t| t.is_file()).unwrap_or(false))
        .count()
}

struct MockBatchExec {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    err_at: Option<usize>,
    kill_at: Option<(usize, Arc<SqlKiller>)>,
    opened: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
}

impl MockBatchExec {
    fn new(sctx: &MockSession, schema: Schema, batches: Vec<Chunk>, err_at: Option<usize>) -> Self {
        let base =
            new_base_executor_v2(&sctx.vars, &sctx.sql_killer(), Some(schema), 0, Vec::new());
        Self {
            base,
            batches,
            ptr: 0,
            err_at,
            kill_at: None,
            opened: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    fn with_kill_at(mut self, batch_idx: usize, killer: Arc<SqlKiller>) -> Self {
        self.kill_at = Some((batch_idx, killer));
        self
    }
}

#[async_trait]
impl Executor for MockBatchExec {
    fn go_type_name(&self) -> &'static str {
        "*test.MockBatchExec"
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
        if let Some((at, killer)) = &self.kill_at
            && self.ptr == *at
        {
            killer.send_kill_signal(QueryInterrupted);
        }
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

fn make_session_with_quota(max_chunk_size: usize, mem_quota: i64) -> (MockSession, Arc<Tracker>) {
    let mut sctx = MockSession::new(1);
    sctx.vars.init_chunk_size = max_chunk_size.min(32) as i64;
    sctx.vars.max_chunk_size = max_chunk_size as i64;
    let sess_tracker = new_tracker(-1, mem_quota);
    let mut panic_act = PanicOnExceed::default();
    panic_act.reset(Some(sctx.sql_killer()), 0);
    sess_tracker.set_action_on_exceed(Some(Arc::new(panic_act)));
    let stmt_tracker = new_tracker(-1, -1);
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    sctx.vars.stmt_ctx_mut().mem_tracker = Some(stmt_tracker);
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(new_tracker(-1, -1));
    (sctx, sess_tracker)
}

fn make_exec_ctx(sctx: &MockSession) -> ExecCtx {
    let killer = sctx.sql_killer();
    let cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
    ExecCtx::with_killer(sctx.vars.stmt_ctx_arc(), killer, cancel)
}

fn make_three_col_schema(unique_id_start: i64) -> Schema {
    new_schema(vec![
        Arc::new(Column {
            unique_id: unique_id_start,
            index: 0,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        }),
        Arc::new(Column {
            unique_id: unique_id_start + 1,
            index: 1,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        }),
        Arc::new(Column {
            unique_id: unique_id_start + 2,
            index: 2,
            ret_type: Arc::new(new_field_type(TypeVarchar)),
            ..Column::default()
        }),
    ])
}

/// Builds `(key: Option<i64>, val: i64, pad: String)` chunks for testing spill + restore with
/// optional NULL keys, duplicate keys, and payload padding to trigger tight memory quotas.
fn make_rows_chunks(
    rows: &[(Option<i64>, i64)],
    chunk_rows: usize,
    pad_bytes: usize,
) -> Vec<Chunk> {
    let fts = vec![
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
        new_field_type(TypeVarchar),
    ];
    let pad = "p".repeat(pad_bytes);
    let mut out = Vec::new();
    for slice in rows.chunks(chunk_rows.max(1)) {
        let mut chk = new_chunk_with_capacity(&fts, slice.len());
        for &(k, v) in slice {
            match k {
                Some(kv) => chk.append_int64(0, kv),
                None => chk.append_null(0),
            }
            chk.append_int64(1, v);
            chk.append_string(2, format!("{v:06}_{pad}").as_bytes());
        }
        out.push(chk);
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn build_v2_exec(
    sctx: &MockSession,
    join_type: JoinType,
    right_as_build: bool,
    concurrency: usize,
    left_chunks: Vec<Chunk>,
    right_chunks: Vec<Chunk>,
    build_filter: Vec<ExprRef>,
    probe_filter: Vec<ExprRef>,
    other_condition: Vec<ExprRef>,
    temp_dir: &Path,
    left_err: Option<usize>,
    right_err: Option<usize>,
) -> HashJoinV2Exec {
    let l_schema = make_three_col_schema(1);
    let r_schema = make_three_col_schema(10);
    let mut out_cols = Vec::with_capacity(6);
    for (idx, col) in l_schema.columns.iter().chain(&r_schema.columns).enumerate() {
        out_cols.push(Arc::new(Column {
            unique_id: col.unique_id,
            index: idx as isize,
            ret_type: Arc::clone(&col.ret_type),
            ..Column::default()
        }));
    }
    let out_schema = new_schema(out_cols);
    let l_exec = Box::new(MockBatchExec::new(sctx, l_schema, left_chunks, left_err));
    let r_exec = Box::new(MockBatchExec::new(sctx, r_schema, right_chunks, right_err));

    let side_types = vec![
        new_field_type(TypeLonglong),
        new_field_type(TypeLonglong),
        new_field_type(TypeVarchar),
    ];
    let mut joined_types = side_types.clone();
    joined_types.extend(side_types.clone());

    let cfg = HashJoinV2Config {
        eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: sctx.vars.enable_vectorized_expression,
        init_chunk_size: sctx.vars.init_chunk_size as usize,
        max_chunk_size: sctx.vars.max_chunk_size as usize,
        join_type,
        concurrency,
        right_as_build_side: right_as_build,
        build_side_child: usize::from(right_as_build),
        build_filter,
        probe_filter,
        other_condition,
        l_used: vec![0, 1, 2],
        r_used: vec![0, 1, 2],
        l_used_in_other_condition: if cfg_has_other(false) {
            vec![1]
        } else {
            vec![0, 1]
        },
        r_used_in_other_condition: vec![0, 1],
        build_key_col_idx: vec![0],
        build_types: side_types,
        build_key_types: vec![new_field_type(TypeLonglong)],
        probe_key_col_idx: vec![0],
        probe_key_types: vec![new_field_type(TypeLonglong)],
        joined_types,
    };
    let base = new_base_executor(
        &sctx.vars,
        &sctx.sql_killer(),
        Some(out_schema),
        42,
        vec![l_exec, r_exec],
    );
    let mut exec = new_hash_join_v2_exec(base, cfg);
    exec.set_temp_dir_for_test(temp_dir.to_path_buf());
    exec
}

fn cfg_has_other(v: bool) -> bool {
    v
}

type OutRow = (Option<i64>, Option<i64>, Option<i64>, Option<i64>);

async fn drain_sorted_rows(ctx: &ExecCtx, exec: &mut HashJoinV2Exec) -> Result<Vec<OutRow>, Error> {
    let mut out = exec::new_first_chunk(exec);
    let mut rows = Vec::new();
    loop {
        exec.next(ctx, &mut out).await?;
        if out.num_rows() == 0 {
            break;
        }
        for r in 0..out.num_rows() {
            let row = out.get_row(r);
            let lk = (!row.is_null(0)).then(|| row.get_int64(0));
            let lv = (!row.is_null(1)).then(|| row.get_int64(1));
            let rk = (!row.is_null(3)).then(|| row.get_int64(3));
            let rv = (!row.is_null(4)).then(|| row.get_int64(4));
            // Also verify varchar payload survived spill/restore intact when non-NULL.
            if let Some(v) = lv {
                assert!(
                    row.get_string(2).starts_with(format!("{v:06}_").as_bytes()),
                    "left varchar payload corrupted for val {v}: {:?}",
                    row.get_string(2)
                );
            }
            if let Some(v) = rv {
                assert!(
                    row.get_string(5).starts_with(format!("{v:06}_").as_bytes()),
                    "right varchar payload corrupted for val {v}: {:?}",
                    row.get_string(5)
                );
            }
            rows.push((lk, lv, rk, rv));
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

/// Ports Go `TestInnerJoinSpillBasic` (Case1 single-round, Case4 multi-round re-spill + skip
/// probe in restore, Case5 `Exceed max spill round`) and `TestInnerJoinSpillWithOtherCondition`
/// + `probe_filter` + `build_filter` + NULL & duplicate keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_s5_inner_join_spill_restore_respill_and_max_round() {
    let _guard = SpillGlobalsFixture::acquire().await;

    // 1. Build skewed dataset with duplicate keys, unmatched keys, and NULL keys.
    let mut build_rows = Vec::new();
    for i in 0..900i64 {
        let key = if i % 25 == 0 { None } else { Some(i % 180) };
        build_rows.push((key, i));
    }
    let mut probe_rows = Vec::new();
    for i in 0..700i64 {
        let key = if i % 20 == 0 { None } else { Some(i % 200) };
        probe_rows.push((key, i + 10_000));
    }

    let build_chunks = make_rows_chunks(&build_rows, 64, 512);
    let probe_chunks = make_rows_chunks(&probe_rows, 64, 128);

    // Non-spilling oracle (quota = -1) with other_condition `l.val > r.val` (selective filter
    // combined with probe_filter `l.val > 10_050`).
    let (sctx_oracle, _sess_oracle) = make_session_with_quota(64, -1);
    let expr_ctx = sctx_oracle.get_expr_ctx();
    let other_cond = vec![
        new_function(
            &*expr_ctx,
            ast::GT,
            new_field_type(TypeTiny),
            vec![
                Expr::Column(Column {
                    unique_id: 2,
                    index: 1,
                    ret_type: Arc::new(new_field_type(TypeLonglong)),
                    ..Column::default()
                })
                .into_ref(),
                Expr::Column(Column {
                    unique_id: 11,
                    index: 4,
                    ret_type: Arc::new(new_field_type(TypeLonglong)),
                    ..Column::default()
                })
                .into_ref(),
            ],
        )
        .unwrap(),
    ];
    let probe_filter = vec![
        new_function(
            &*expr_ctx,
            ast::GT,
            new_field_type(TypeTiny),
            vec![
                Expr::Column(Column {
                    unique_id: 2,
                    index: 1,
                    ret_type: Arc::new(new_field_type(TypeLonglong)),
                    ..Column::default()
                })
                .into_ref(),
                Expr::Constant(tidb_expression::Constant::new(
                    tidb_types::datum::new_int_datum(10_050),
                    new_field_type(TypeLonglong),
                ))
                .into_ref(),
            ],
        )
        .unwrap(),
    ];

    let tmp_oracle = TestTempDir::new("inner_oracle");
    let ctx_oracle = make_exec_ctx(&sctx_oracle);
    let mut oracle_exec = build_v2_exec(
        &sctx_oracle,
        JoinType::InnerJoin,
        true,
        4,
        probe_chunks.clone(),
        build_chunks.clone(),
        Vec::new(),
        probe_filter.clone(),
        other_cond.clone(),
        tmp_oracle.path(),
        None,
        None,
    );
    oracle_exec.open(&ctx_oracle).await.unwrap();
    let expected = drain_sorted_rows(&ctx_oracle, &mut oracle_exec)
        .await
        .unwrap();
    assert!(
        !oracle_exec
            .spill_helper_for_test()
            .unwrap()
            .is_spill_triggered_for_test(),
        "oracle must not spill"
    );
    oracle_exec.close().await.unwrap();
    assert!(!expected.is_empty(), "oracle must produce matched rows");

    // Case A: Single-round spill & restore (quota = 220 KiB -> spills partial partitions, restores once).
    {
        let tmp = TestTempDir::new("inner_single_round");
        let (sctx, _sess) = make_session_with_quota(64, 220 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let mut exec = build_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks.clone(),
            build_chunks.clone(),
            Vec::new(),
            probe_filter.clone(),
            other_cond.clone(),
            tmp.path(),
            None,
            None,
        );
        exec.open(&ctx).await.unwrap();
        let helper = exec.spill_helper_for_test().unwrap();
        let got = drain_sorted_rows(&ctx, &mut exec).await.unwrap();
        assert_eq!(
            got, expected,
            "single-round spill/restore output must match oracle"
        );
        assert!(helper.is_spill_triggered_for_test());
        assert!(exec.is_all_memory_cleared_for_test());
        assert!(exec.disk_tracker_for_test().unwrap().max_consumed() > 0);
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // Case B: Multi-round re-spill & restore (quota = 90 KiB with concurrency = 2 -> P = 2,
    // max_spill_round = 10 -> forces round >= 2 and skip_probe_in_restore when all partitions spill).
    {
        let tmp = TestTempDir::new("inner_multi_round");
        let (sctx, _sess) = make_session_with_quota(64, 90 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let mut exec = build_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            2,
            probe_chunks.clone(),
            build_chunks.clone(),
            Vec::new(),
            probe_filter.clone(),
            other_cond.clone(),
            tmp.path(),
            None,
            None,
        );
        exec.open(&ctx).await.unwrap();
        let helper = exec.spill_helper_for_test().unwrap();
        let got = drain_sorted_rows(&ctx, &mut exec).await.unwrap();
        assert_eq!(
            got, expected,
            "multi-round re-spill/restore output must match oracle"
        );
        assert!(helper.is_spill_triggered_for_test());
        assert!(
            helper.is_respill_triggered_for_test(),
            "tight quota with P=2 must trigger multi-round re-spill (round > 1)"
        );
        assert!(exec.is_all_memory_cleared_for_test());
        assert!(exec.disk_tracker_for_test().unwrap().max_consumed() > 0);
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // Case C: `Exceed max spill round` (all identical keys so rehash maps every row into the
    // SAME single partition every round until `last_round + 1 > max_spill_round`).
    {
        let tmp = TestTempDir::new("inner_max_round");
        let skewed_build: Vec<(Option<i64>, i64)> = (0..512).map(|i| (Some(777), i)).collect();
        let skewed_probe: Vec<(Option<i64>, i64)> = (0..16).map(|i| (Some(777), i)).collect();
        let b_chks = make_rows_chunks(&skewed_build, 64, 512);
        let p_chks = make_rows_chunks(&skewed_probe, 16, 64);

        let (sctx, _sess) = make_session_with_quota(64, 64 * 1024);
        let ctx = make_exec_ctx(&sctx);
        // concurrency = 8 -> P = 8 -> max_spill_round = 3; single skewed key never splits!
        let mut exec = build_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            8,
            p_chks,
            b_chks,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        exec.open(&ctx).await.unwrap();
        let err = drain_sorted_rows(&ctx, &mut exec)
            .await
            .expect_err("skewed single key under tight quota must exceed max spill round");
        assert!(
            err.to_string().contains(exceedMaxSpillRoundErrInfo),
            "expected '{exceedMaxSpillRoundErrInfo}', got: {err}"
        );
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }
}

/// Tests all 4 Outer Join spill & restore combinations (LeftOuter/RightOuter × inner-build/
/// outer-build), including NULL keys, unmatched build rows (`need_scan_row_table` + fresh zeroed
/// `used` bitmaps across restore rounds), unmatched probe rows, `probe_filter`, and
/// `other_condition` — plus ALL-partitions-spilled in Round 0 with NULL/filtered outer probe rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_s5_outer_join_spill_restore_all_four_variants_and_all_spilled_null_probe() {
    let _guard = SpillGlobalsFixture::acquire().await;

    let mut left_rows = Vec::new();
    for i in 0..700i64 {
        let key = if i % 15 == 0 { None } else { Some(i % 160) };
        left_rows.push((key, i));
    }
    let mut right_rows = Vec::new();
    for i in 0..700i64 {
        let key = if i % 17 == 0 {
            None
        } else {
            Some((i + 40) % 160)
        };
        right_rows.push((key, i + 5_000));
    }
    let left_chunks = make_rows_chunks(&left_rows, 64, 512);
    let right_chunks = make_rows_chunks(&right_rows, 64, 512);

    let variants = [
        (JoinType::LeftOuterJoin, true),   // inner-build LeftOuter
        (JoinType::LeftOuterJoin, false),  // outer-build LeftOuter (scan_row_table + used bitmap)
        (JoinType::RightOuterJoin, false), // inner-build RightOuter
        (JoinType::RightOuterJoin, true),  // outer-build RightOuter (scan_row_table + used bitmap)
    ];

    for &(join_type, right_as_build) in &variants {
        // 1. Non-spilling oracle
        let (sctx_o, _so) = make_session_with_quota(64, -1);
        let expr_ctx = sctx_o.get_expr_ctx();
        // Selective other_condition: left.val + right.val > 5200 (exercises both matched &
        // filtered-out outer rows under spill/restore).
        let other_cond = vec![
            new_function(
                &*expr_ctx,
                ast::GT,
                new_field_type(TypeTiny),
                vec![
                    Expr::Column(Column {
                        unique_id: 2,
                        index: 1,
                        ret_type: Arc::new(new_field_type(TypeLonglong)),
                        ..Column::default()
                    })
                    .into_ref(),
                    Expr::Constant(tidb_expression::Constant::new(
                        tidb_types::datum::new_int_datum(100),
                        new_field_type(TypeLonglong),
                    ))
                    .into_ref(),
                ],
            )
            .unwrap(),
        ];
        // Outer filter: for inner-build, probe_filter runs on outer side; for outer-build,
        // build_filter runs on outer side (matching Go's outer-filter placement).
        let is_outer_build = (join_type == JoinType::LeftOuterJoin && !right_as_build)
            || (join_type == JoinType::RightOuterJoin && right_as_build);
        let outer_filter_col = if join_type == JoinType::LeftOuterJoin {
            Column {
                unique_id: 2,
                index: 1,
                ret_type: Arc::new(new_field_type(TypeLonglong)),
                ..Column::default()
            }
        } else {
            Column {
                unique_id: 11,
                index: 1,
                ret_type: Arc::new(new_field_type(TypeLonglong)),
                ..Column::default()
            }
        };
        let outer_filter = vec![
            new_function(
                &*expr_ctx,
                ast::GT,
                new_field_type(TypeTiny),
                vec![
                    Expr::Column(outer_filter_col).into_ref(),
                    Expr::Constant(tidb_expression::Constant::new(
                        tidb_types::datum::new_int_datum(50),
                        new_field_type(TypeLonglong),
                    ))
                    .into_ref(),
                ],
            )
            .unwrap(),
        ];
        let (build_filter, probe_filter) = if is_outer_build {
            (outer_filter, Vec::new())
        } else {
            (Vec::new(), outer_filter)
        };

        let tmp_o = TestTempDir::new("outer_oracle");
        let ctx_o = make_exec_ctx(&sctx_o);
        let mut oracle = build_v2_exec(
            &sctx_o,
            join_type,
            right_as_build,
            4,
            left_chunks.clone(),
            right_chunks.clone(),
            build_filter.clone(),
            probe_filter.clone(),
            other_cond.clone(),
            tmp_o.path(),
            None,
            None,
        );
        oracle.open(&ctx_o).await.unwrap();
        let expected = drain_sorted_rows(&ctx_o, &mut oracle).await.unwrap();
        oracle.close().await.unwrap();

        // 2. Tight-quota spill & restore (120 KiB -> forces spill + restore, often all partitions).
        let tmp = TestTempDir::new("outer_spill");
        let (sctx, _s) = make_session_with_quota(64, 120 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let mut exec = build_v2_exec(
            &sctx,
            join_type,
            right_as_build,
            4,
            left_chunks.clone(),
            right_chunks.clone(),
            build_filter,
            probe_filter,
            other_cond,
            tmp.path(),
            None,
            None,
        );
        exec.open(&ctx).await.unwrap();
        let helper = exec.spill_helper_for_test().unwrap();
        let got = drain_sorted_rows(&ctx, &mut exec).await.unwrap();
        assert_eq!(
            got, expected,
            "{join_type:?} (right_as_build={right_as_build}): spill/restore mismatch vs oracle"
        );
        assert!(
            helper.is_spill_triggered_for_test(),
            "{join_type:?} (right_as_build={right_as_build}): expected spill to trigger"
        );
        assert!(exec.is_all_memory_cleared_for_test());
        assert!(exec.disk_tracker_for_test().unwrap().max_consumed() > 0);
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // 3. Explicit regression test: inner-build LeftOuterJoin where ALL partitions spill in Round 0
    //    AND probe chunks contain NULL join keys + probe-filtered rows -> must emit every NULL /
    //    filtered outer probe row with NULL build columns without dropping any!
    {
        let tmp = TestTempDir::new("outer_all_spilled_nulls");
        let build_all: Vec<(Option<i64>, i64)> = (0..1024).map(|i| (Some(i % 256), i)).collect();
        let mut probe_with_nulls: Vec<(Option<i64>, i64)> = Vec::new();
        for i in 0..100i64 {
            probe_with_nulls.push((None, i)); // NULL join key
            probe_with_nulls.push((Some(i), i + 1000)); // matched key
            probe_with_nulls.push((Some(9999 + i), i + 2000)); // unmatched non-NULL key
        }
        let b_chks = make_rows_chunks(&build_all, 64, 512);
        let p_chks = make_rows_chunks(&probe_with_nulls, 64, 64);

        let (sctx_o, _so) = make_session_with_quota(64, -1);
        let ctx_o = make_exec_ctx(&sctx_o);
        let mut oracle = build_v2_exec(
            &sctx_o,
            JoinType::LeftOuterJoin,
            true,
            2,
            p_chks.clone(),
            b_chks.clone(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        oracle.open(&ctx_o).await.unwrap();
        let expected = drain_sorted_rows(&ctx_o, &mut oracle).await.unwrap();
        oracle.close().await.unwrap();

        // Quota = 80 KiB with P=2 forces ALL partitions to spill in Round 0.
        let (sctx, _s) = make_session_with_quota(64, 80 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let mut exec = build_v2_exec(
            &sctx,
            JoinType::LeftOuterJoin,
            true,
            2,
            p_chks,
            b_chks,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        exec.open(&ctx).await.unwrap();
        let helper = exec.spill_helper_for_test().unwrap();
        let got = drain_sorted_rows(&ctx, &mut exec).await.unwrap();
        assert!(
            helper.are_all_partitions_spilled_for_test(),
            "expected all partitions to spill in Round 0"
        );
        assert_eq!(
            got, expected,
            "inner-build LeftOuterJoin must preserve NULL probe keys even when all partitions spill in Round 0"
        );
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }
}

/// Ports Go `TestFallBackAction`, `TestIssue59377`, KILL cancellation, early `Drop` mid-restore,
/// and re-`Open` with full spill/restore (verifying 0 leaked temp files and zeroed trackers).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_s5_fallback_action_kill_drop_and_reopen_cleanup() {
    let _guard = SpillGlobalsFixture::acquire().await;

    let build_rows: Vec<(Option<i64>, i64)> = (0..768).map(|i| (Some(i % 128), i)).collect();
    let probe_rows: Vec<(Option<i64>, i64)> = (0..512).map(|i| (Some(i % 128), i + 1000)).collect();
    let build_chunks = make_rows_chunks(&build_rows, 64, 512);
    let probe_chunks = make_rows_chunks(&probe_rows, 64, 128);

    // 1. TestFallBackAction: pre-consume > 99% of a 10 MiB session quota in a sibling tracker so
    //    hash join holds < 5% (512 KiB) when quota trips -> must escalate to 8175 without leaking files.
    {
        let tmp = TestTempDir::new("fallback_8175");
        let quota = 10 * 1024 * 1024;
        let sibling_bytes = quota - 4 * 1024;
        let (sctx, sess_tracker) = make_session_with_quota(64, quota);
        let sibling = new_tracker(999, -1);
        sibling.attach_to(&sess_tracker).unwrap();
        sibling.consume(sibling_bytes).unwrap();

        let ctx = make_exec_ctx(&sctx);
        let mut exec = build_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks.clone(),
            build_chunks.clone(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        exec.open(&ctx).await.unwrap();
        let err = drain_sorted_rows(&ctx, &mut exec)
            .await
            .expect_err("sibling consuming >99% must escalate to OOM 8175");
        assert_eq!(err.code(), 8175, "expected OOM 8175, got: {err}");
        exec.close().await.unwrap();
        let _ = sibling.consume(-sibling_bytes);
        sibling.detach().unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // 2. Mid-execution KILL signal under spill/restore -> clean cancellation, 0 leaked files.
    {
        let tmp = TestTempDir::new("kill_mid_spill");
        let (sctx, _sess) = make_session_with_quota(64, 150 * 1024);
        let killer = sctx.sql_killer();
        let l_schema = make_three_col_schema(1);
        let r_schema = make_three_col_schema(10);
        let mut out_cols = Vec::with_capacity(6);
        for (idx, col) in l_schema.columns.iter().chain(&r_schema.columns).enumerate() {
            out_cols.push(Arc::new(Column {
                unique_id: col.unique_id,
                index: idx as isize,
                ret_type: Arc::clone(&col.ret_type),
                ..Column::default()
            }));
        }
        let l_exec = Box::new(
            MockBatchExec::new(&sctx, l_schema, probe_chunks.clone(), None)
                .with_kill_at(3, Arc::clone(&killer)),
        );
        let r_exec = Box::new(MockBatchExec::new(
            &sctx,
            r_schema,
            build_chunks.clone(),
            None,
        ));
        let side_types = vec![
            new_field_type(TypeLonglong),
            new_field_type(TypeLonglong),
            new_field_type(TypeVarchar),
        ];
        let mut joined_types = side_types.clone();
        joined_types.extend(side_types.clone());
        let cfg = HashJoinV2Config {
            eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
            enable_vectorized_expression: true,
            init_chunk_size: 32,
            max_chunk_size: 64,
            join_type: JoinType::InnerJoin,
            concurrency: 4,
            right_as_build_side: true,
            build_side_child: 1,
            build_filter: Vec::new(),
            probe_filter: Vec::new(),
            other_condition: Vec::new(),
            l_used: vec![0, 1, 2],
            r_used: vec![0, 1, 2],
            l_used_in_other_condition: Vec::new(),
            r_used_in_other_condition: Vec::new(),
            build_key_col_idx: vec![0],
            build_types: side_types,
            build_key_types: vec![new_field_type(TypeLonglong)],
            probe_key_col_idx: vec![0],
            probe_key_types: vec![new_field_type(TypeLonglong)],
            joined_types,
        };
        let base = new_base_executor(
            &sctx.vars,
            &sctx.sql_killer(),
            Some(new_schema(out_cols)),
            43,
            vec![l_exec, r_exec],
        );
        let mut exec = new_hash_join_v2_exec(base, cfg);
        exec.set_temp_dir_for_test(tmp.path().to_path_buf());
        let ctx = make_exec_ctx(&sctx);
        exec.open(&ctx).await.unwrap();
        let err = drain_sorted_rows(&ctx, &mut exec)
            .await
            .expect_err("KILL during spill/restore must return QueryInterrupted");
        assert_eq!(err.code(), 1317, "expected KILL 1317, got: {err}");
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // 3. Early Drop without Close mid-restore (after 1 Next chunk) -> RestoreDiskGuard +
    //    FinalDetach clean up every file and zero every tracker.
    {
        let tmp = TestTempDir::new("drop_mid_restore");
        let (sctx, _sess) = make_session_with_quota(64, 140 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let mut exec = build_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks.clone(),
            build_chunks.clone(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        let done_rx = exec.last_owner_gone();
        exec.open(&ctx).await.unwrap();
        let mem_t = Arc::clone(exec.mem_tracker_for_test().unwrap());
        let disk_t = Arc::clone(exec.disk_tracker_for_test().unwrap());
        let mut out = exec::new_first_chunk(&exec);
        let _ = exec.next(&ctx, &mut out).await;
        // Drop WITHOUT calling close()!
        drop(exec);
        wait_last_owner_gone(done_rx).await;
        assert_eq!(mem_t.bytes_consumed(), 0);
        assert_eq!(disk_t.bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // 4. Re-Open 3 rounds with spill/restore -> identical complete output every round.
    {
        let tmp = TestTempDir::new("reopen_3_rounds");
        let (sctx_o, _so) = make_session_with_quota(64, -1);
        let ctx_o = make_exec_ctx(&sctx_o);
        let mut oracle = build_v2_exec(
            &sctx_o,
            JoinType::LeftOuterJoin,
            false,
            4,
            build_chunks.clone(),
            probe_chunks.clone(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        oracle.open(&ctx_o).await.unwrap();
        let expected = drain_sorted_rows(&ctx_o, &mut oracle).await.unwrap();
        oracle.close().await.unwrap();

        let (sctx, _s) = make_session_with_quota(64, 160 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let mut exec = build_v2_exec(
            &sctx,
            JoinType::LeftOuterJoin,
            false,
            4,
            build_chunks,
            probe_chunks,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        for round in 0..3 {
            exec.open(&ctx).await.unwrap();
            let got = drain_sorted_rows(&ctx, &mut exec).await.unwrap();
            assert_eq!(
                got, expected,
                "re-Open round {round} spill/restore mismatch"
            );
            assert!(
                exec.spill_helper_for_test()
                    .unwrap()
                    .is_spill_triggered_for_test()
            );
            assert!(exec.is_all_memory_cleared_for_test());
            exec.close().await.unwrap();
            assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
            assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
            assert_eq!(count_files_in_dir(tmp.path()), 0);
        }
    }
}

/// Verifies multi-round build + probe spill & restore under single-threaded `current_thread`
/// (`Topology::NoSteal`): zero deadlocks, exact oracle output, and 0 leaked temp files.
#[tokio::test(flavor = "current_thread")]
async fn test_s5_multi_round_restore_under_no_steal_current_thread() {
    let _guard = SpillGlobalsFixture::acquire().await;
    let tmp = TestTempDir::new("no_steal_restore");

    let build_rows: Vec<(Option<i64>, i64)> = (0..640).map(|i| (Some(i % 120), i)).collect();
    let probe_rows: Vec<(Option<i64>, i64)> = (0..480).map(|i| (Some(i % 120), i + 2000)).collect();
    let b_chks = make_rows_chunks(&build_rows, 64, 512);
    let p_chks = make_rows_chunks(&probe_rows, 64, 128);

    let (sctx_o, _so) = make_session_with_quota(64, -1);
    let ctx_o = make_exec_ctx(&sctx_o);
    let mut oracle = build_v2_exec(
        &sctx_o,
        JoinType::InnerJoin,
        true,
        2,
        p_chks.clone(),
        b_chks.clone(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        tmp.path(),
        None,
        None,
    );
    oracle.open(&ctx_o).await.unwrap();
    let expected = drain_sorted_rows(&ctx_o, &mut oracle).await.unwrap();
    oracle.close().await.unwrap();

    let (sctx, _s) = make_session_with_quota(64, 90 * 1024);
    let ctx = make_exec_ctx(&sctx);
    let mut exec = build_v2_exec(
        &sctx,
        JoinType::InnerJoin,
        true,
        2,
        p_chks,
        b_chks,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        tmp.path(),
        None,
        None,
    );
    exec.open(&ctx).await.unwrap();
    let helper = exec.spill_helper_for_test().unwrap();
    let got = drain_sorted_rows(&ctx, &mut exec).await.unwrap();
    assert_eq!(
        got, expected,
        "NoSteal multi-round restore output must match oracle"
    );
    assert!(helper.is_spill_triggered_for_test());
    assert!(helper.is_respill_triggered_for_test());
    assert!(exec.is_all_memory_cleared_for_test());
    exec.close().await.unwrap();
    assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
    assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
    assert_eq!(count_files_in_dir(tmp.path()), 0);
}

/// Verifies Go `base_join_probe.go:352-354`: `SetRestoredChunkForProbe` panics if `chk.sel().is_some()`.
#[test]
#[should_panic(expected = "chk.Sel() != nil")]
fn test_s5_set_restored_chunk_for_probe_sel_not_nil_panics() {
    let ft = new_field_type(TypeLonglong);
    let (p_num, p_off) = setup_partition_info(2);
    let meta = new_table_meta(
        &[0],
        std::slice::from_ref(&ft),
        std::slice::from_ref(&ft),
        std::slice::from_ref(&ft),
        &[],
        Some(&[0]),
        false,
    );
    let core = HashJoinCtxV2Core {
        hash_table_meta: meta,
        join_type: JoinType::InnerJoin,
        right_as_build_side: true,
        concurrency: 2,
        partition_number: p_num,
        partition_mask_offset: p_off,
        max_chunk_size: 32,
        enable_vectorized_expression: true,
        build_filter: Vec::new(),
        probe_filter: Vec::new(),
        other_condition: Vec::new(),
        l_used: vec![0],
        r_used: vec![0],
        l_used_in_other_condition: Vec::new(),
        r_used_in_other_condition: Vec::new(),
    };
    let mut probe = BaseJoinProbe::new(
        &core,
        0,
        vec![0],
        &[ft.clone(), ft.clone()],
        vec![ft.clone()],
        true,
    );
    let spill_types = get_probe_spill_chunk_field_types(std::slice::from_ref(&ft));
    let mut chk = new_empty_chunk(&spill_types);
    chk.append_uint64(0, 123);
    chk.append_bytes(1, b"k");
    chk.append_int64(2, 1);
    chk.set_sel(Some(vec![0]));

    let ht = HashTableV2::new(p_num);
    let tag_helper = TagPtrHelper::new_default();
    let _ = probe.set_restored_chunk_for_probe(&chk, &core, &ht, &tag_helper, &[]);
}

/// Unit tests for S5 Core restore primitives: `rehash` determinism, `RowTableBuilder::process_one_restored_chunk_in`
/// rebuilding independent zeroed `used` bitmaps & preserving invalid/NULL rows, and LIFO `prepare_for_restoring`.
#[test]
fn test_s5_rehash_row_table_builder_restore_and_lifo_stack() {
    // 1. rehash matches Go FNV-1 64-bit over native-endian u64 bytes and changes the value.
    let h0 = 0x1234_5678_9abc_def0u64;
    let h1 = rehash(h0);
    assert_ne!(h0, h1);
    let mut go_fnv = tidb_base::gostd::fnv::new64();
    std::hash::Hasher::write(&mut go_fnv, &h0.to_ne_bytes());
    assert_eq!(h1, std::hash::Hasher::finish(&go_fnv));

    // 2. process_one_restored_chunk_in rebuilds fresh zeroed `used` bitmaps & keeps invalid rows.
    let tmp = TestTempDir::new("unit_restore");
    let mem = new_tracker(1, -1);
    let disk = new_tracker(1, -1);
    let helper = HashJoinSpillHelper::new_for_test_in_dir(
        1,
        4,
        &[new_field_type(TypeLonglong)],
        Arc::clone(&mem),
        Arc::clone(&disk),
        "unit".to_owned(),
        tmp.path().to_path_buf(),
    );
    let mut chk = new_empty_chunk(helper.build_spill_chk_field_types());
    // Row 0: valid key; Row 1: invalid/NULL key (fake_part_index round-robin)
    chk.append_uint64(0, h0);
    chk.append_bytes(1, &[1u8]);
    chk.append_bytes(2, &[0u8; 24]);
    chk.append_uint64(0, 0);
    chk.append_bytes(1, &[0u8]);
    chk.append_bytes(2, &[0u8; 24]);

    let mut ht_ctx = HashTableContext::new(1, 4);
    ht_ctx.memory_tracker.attach_to(&mem).unwrap();
    let alloc = ht_ctx.worker_alloc();
    let mut builder = create_row_table_builder(
        vec![0],
        vec![new_field_type(TypeLonglong)],
        4,
        true,
        false,
        true,
    );
    let (_p_num, p_off) = setup_partition_info(4);
    let killer = SqlKiller::default();
    builder
        .process_one_restored_chunk_in(
            &chk,
            p_off,
            4,
            true,
            &mut ht_ctx.row_tables[0],
            &alloc,
            &killer,
        )
        .unwrap();
    builder
        .append_remaining_row_locations_in(&mut ht_ctx.row_tables[0], true)
        .unwrap();

    let mut total_rows = 0usize;
    let mut total_valid = 0usize;
    for rt in ht_ctx.row_tables[0].iter().flatten() {
        for seg in &rt.segments {
            assert!(seg.finalized);
            assert!(
                seg.used.is_some(),
                "restored outer-build segment must allocate fresh zeroed used bitmap"
            );
            for r in 0..seg.get_row_num() {
                assert!(!seg.is_row_used(r));
            }
            total_rows += seg.get_row_num();
            total_valid += seg.valid_join_key_pos.len();
        }
    }
    assert_eq!(total_rows, 2);
    assert_eq!(total_valid, 1);

    // 3. prepare_for_restoring checks `last_round + 1 > max_spill_round` unconditionally BEFORE
    //    checking `build_rows_in_disk.is_empty()` (Go hash_join_spill_helper.go:510-516 L1), so
    //    even a clean round at `last_round == max_spill_round` returns `Exceed max spill round`.
    assert!(
        helper.prepare_for_restoring(0, 3).is_ok(),
        "round 0 with no spill must succeed cleanly"
    );
    let max_err = helper.prepare_for_restoring(3, 3).expect_err(
        "last_round == max_spill_round must raise Exceed max spill round even without re-spill",
    );
    assert!(
        max_err.to_string().contains(exceedMaxSpillRoundErrInfo),
        "expected '{exceedMaxSpillRoundErrInfo}', got: {max_err}"
    );

    // reset_for_restore clears memory while keeping memory_tracker attached.
    ht_ctx.reset_for_restore();
    assert_eq!(mem.bytes_consumed(), 0);
    ht_ctx.reset();
    helper.close();
}

/// Regression test for Ruling R115 (#1566): a build-side error during a restore round must
/// propagate to `Next` (client) instead of being swallowed by `startProbeJoinWorkers` (Go
/// `pkg/executor/join/hash_join_v2.go:821-828`), across both inner-build and outer-build joins,
/// leaving zero leaked temp files and zero tracker bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_s5_restore_build_error_propagates_to_client_no_silent_row_loss() {
    let _guard = SpillGlobalsFixture::acquire().await;

    let build_rows: Vec<(Option<i64>, i64)> = (0..768).map(|i| (Some(i % 128), i)).collect();
    let probe_rows: Vec<(Option<i64>, i64)> = (0..512).map(|i| (Some(i % 128), i + 1000)).collect();
    let build_chunks = make_rows_chunks(&build_rows, 64, 512);
    let probe_chunks = make_rows_chunks(&probe_rows, 64, 128);

    // Cover both InnerJoin (need_scan_row_table = false) and outer-build LeftOuterJoin
    // (need_scan_row_table = true) so wait_join_workers also skips scan_row_table_after_probe_done.
    for &(join_type, right_as_build) in &[
        (JoinType::InnerJoin, true),
        (JoinType::LeftOuterJoin, false),
    ] {
        let tmp = TestTempDir::new("restore_build_err");
        let (sctx, _sess) = make_session_with_quota(64, 140 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let (left_chks, right_chks) = if right_as_build {
            (probe_chunks.clone(), build_chunks.clone())
        } else {
            (build_chunks.clone(), probe_chunks.clone())
        };
        let mut exec = build_v2_exec(
            &sctx,
            join_type,
            right_as_build,
            4,
            left_chks,
            right_chks,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            tmp.path(),
            None,
            None,
        );
        exec.set_inject_restore_build_error_for_test(true);
        exec.open(&ctx).await.unwrap();
        let err = drain_sorted_rows(&ctx, &mut exec).await.expect_err(
            "restore-round build error must propagate to client without silent row loss",
        );
        assert!(
            err.to_string().contains("injected restore build error"),
            "expected injected restore build error for {join_type:?}, got: {err}"
        );
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }
}
