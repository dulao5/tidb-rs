//! Shell, builder, runtime-stats, lifecycle, and B1 operator benchmark tests for Hash Join v2
//! Slice S3 (`hash_join_v2.rs`, `hash_join_v2_core.rs`, `builder.rs`; spec
//! `specs/D12.6-hash-join/v2-spec.md` §4.5–§4.7, §5.3, §6 S3, §7.1, §9.1).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::{self, TypeDouble, TypeLonglong, TypeTiny, TypeVarchar};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_execdetails::execdetails::{RuntimeStats, TpHashJoinRuntimeStats};
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Constant, CorrelatedColumn, Expr, ExprRef, Schema};
use tidb_memory::action::PanicOnExceed;
use tidb_memory::sqlkiller::QueryInterrupted;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_planner::PhysicalPlan as _;
use tidb_planner::core::physical_plans::PhysicalHashJoin;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_runtime::cancel::KillCancel;
use tidb_types::datum::new_int_datum;
use tidb_types::field_type::new_field_type;

use super::hash_join_v1::new_hash_join_v1_exec;
use super::hash_join_v1_core::{BuildWorkerV1, HashJoinCtxV1, ProbeWorkerV1};
use super::hash_join_v2::{HashJoinV2Config, HashJoinV2Exec, new_hash_join_v2_exec};
use super::hash_join_v2_core::HashJoinRuntimeStatsV2;
use super::joiner::{JoinerCtx, new_joiner};
use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::{
    collect_column_index_from_expr, extract_used_columns_in_join_other_condition,
    new_executor_builder,
};
use crate::exec::ExecCtx;
use crate::final_detach::testutil::wait_last_owner_gone;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};
use crate::testutil::{SpillGlobalsFixture, TmpStorageOomOffGuard};

/// Simple child executor yielding prebuilt chunks, optionally failing at chunk `err_at`.
struct MockBatchExec {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    err_at: Option<usize>,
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
            opened: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
        }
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

fn make_session(max_chunk_size: usize) -> MockSession {
    let mut sctx = MockSession::new(1);
    sctx.vars.init_chunk_size = max_chunk_size.min(32) as i64;
    sctx.vars.max_chunk_size = max_chunk_size as i64;
    sctx.vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, -1));
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(new_tracker(-1, -1));
    sctx
}

fn make_exec_ctx(sctx: &MockSession) -> ExecCtx {
    let killer = sctx.sql_killer();
    let cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
    ExecCtx::with_killer(sctx.vars.stmt_ctx_arc(), killer, cancel)
}

fn make_int_schema(cols: usize, unique_id_start: i64) -> Schema {
    let mut list = Vec::with_capacity(cols);
    for i in 0..cols {
        list.push(Arc::new(Column {
            unique_id: unique_id_start + i as i64,
            index: i as isize,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        }));
    }
    new_schema(list)
}

fn int_pair_chunks(rows: &[(Option<i64>, i64)], batch_size: usize) -> Vec<Chunk> {
    let types = vec![new_field_type(TypeLonglong), new_field_type(TypeLonglong)];
    rows.chunks(batch_size.max(1))
        .map(|slice| {
            let mut chk = new_chunk_with_capacity(&types, slice.len().max(1));
            for &(k, v) in slice {
                match k {
                    Some(x) => chk.append_int64(0, x),
                    None => chk.append_null(0),
                }
                chk.append_int64(1, v);
            }
            chk
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn build_v2_shell(
    sctx: &MockSession,
    join_type: JoinType,
    right_as_build_side: bool,
    concurrency: usize,
    left_batches: Vec<Chunk>,
    right_batches: Vec<Chunk>,
    left_err: Option<usize>,
    right_err: Option<usize>,
    other_condition: Vec<ExprRef>,
    l_used_other: Vec<usize>,
    r_used_other: Vec<usize>,
    build_filter: Vec<ExprRef>,
    probe_filter: Vec<ExprRef>,
) -> HashJoinV2Exec {
    let l_schema = make_int_schema(2, 1);
    let r_schema = make_int_schema(2, 10);
    let out_schema = make_int_schema(4, 100);
    let left_exec = Box::new(MockBatchExec::new(sctx, l_schema, left_batches, left_err));
    let right_exec = Box::new(MockBatchExec::new(sctx, r_schema, right_batches, right_err));

    let ft = new_field_type(TypeLonglong);
    let build_types = vec![ft.clone(), ft.clone()];
    let joined_types = vec![ft.clone(), ft.clone(), ft.clone(), ft.clone()];
    let cfg = HashJoinV2Config {
        eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: true,
        enable_tmp_storage_on_oom: false,
        init_chunk_size: sctx.vars.init_chunk_size as usize,
        max_chunk_size: sctx.vars.max_chunk_size as usize,
        join_type,
        right_as_build_side,
        concurrency,
        build_side_child: usize::from(right_as_build_side),
        build_filter,
        probe_filter,
        other_condition,
        l_used: vec![0, 1],
        r_used: vec![0, 1],
        l_used_in_other_condition: l_used_other,
        r_used_in_other_condition: r_used_other,
        build_key_col_idx: vec![0],
        build_types,
        build_key_types: vec![ft.clone()],
        probe_key_col_idx: vec![0],
        probe_key_types: vec![ft],
        joined_types,
    };
    let base = new_base_executor(
        &sctx.vars,
        &sctx.sql_killer(),
        Some(out_schema),
        42,
        vec![left_exec, right_exec],
    );
    new_hash_join_v2_exec(base, cfg)
}

async fn drain_int4(
    ctx: &ExecCtx,
    e: &mut dyn Executor,
) -> Result<Vec<(Option<i64>, Option<i64>, Option<i64>, Option<i64>)>, Error> {
    let mut rows = Vec::new();
    let mut req = exec::new_first_chunk(e);
    loop {
        exec::next(ctx, e, &mut req).await?;
        if req.num_rows() == 0 {
            break;
        }
        for r in 0..req.num_rows() {
            let row = req.get_row(r);
            let get = |c: usize| {
                if row.is_null(c) {
                    None
                } else {
                    Some(row.get_int64(c))
                }
            };
            rows.push((get(0), get(1), get(2), get(3)));
        }
    }
    Ok(rows)
}

type Int4Row = (Option<i64>, Option<i64>, Option<i64>, Option<i64>);

fn expected_int4(
    join_type: JoinType,
    left: &[(Option<i64>, i64)],
    right: &[(Option<i64>, i64)],
    other_gt: bool,
) -> Vec<Int4Row> {
    let mut out = Vec::new();
    match join_type {
        JoinType::InnerJoin => {
            for &(lk, lv) in left {
                for &(rk, rv) in right {
                    if lk.is_some() && lk == rk && (!other_gt || lv > rv) {
                        out.push((lk, Some(lv), rk, Some(rv)));
                    }
                }
            }
        }
        JoinType::LeftOuterJoin => {
            for &(lk, lv) in left {
                let mut matched = false;
                for &(rk, rv) in right {
                    if lk.is_some() && lk == rk && (!other_gt || lv > rv) {
                        matched = true;
                        out.push((lk, Some(lv), rk, Some(rv)));
                    }
                }
                if !matched {
                    out.push((lk, Some(lv), None, None));
                }
            }
        }
        JoinType::RightOuterJoin => {
            for &(rk, rv) in right {
                let mut matched = false;
                for &(lk, lv) in left {
                    if lk.is_some() && lk == rk && (!other_gt || lv > rv) {
                        matched = true;
                        out.push((lk, Some(lv), rk, Some(rv)));
                    }
                }
                if !matched {
                    out.push((None, None, rk, Some(rv)));
                }
            }
        }
        other => panic!("unsupported {other:?}"),
    }
    out.sort();
    out
}

/// Verifies `HashJoinV2Exec` across all 3 join types × both build sides × with/without
/// `other_condition` × concurrency=4, plus empty-side and all-NULL-build edge cases.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_v2_shell_multi_worker_matches_oracle() {
    let sctx = make_session(16);
    let ctx = make_exec_ctx(&sctx);

    let left_rows: Vec<(Option<i64>, i64)> = (0..120)
        .map(|i| {
            if i % 11 == 0 {
                (None, i)
            } else {
                (Some(i % 25), i % 30)
            }
        })
        .collect();
    let right_rows: Vec<(Option<i64>, i64)> = (0..95)
        .map(|i| {
            if i % 13 == 0 {
                (None, i)
            } else {
                (Some((i * 2) % 35), i % 20)
            }
        })
        .collect();

    let ft = new_field_type(TypeLonglong);
    let other_cond = vec![
        new_function(
            &*sctx.get_expr_ctx(),
            ast::GT,
            new_field_type(TypeTiny),
            vec![
                Expr::Column(Column {
                    index: 1,
                    ret_type: Arc::new(ft.clone()),
                    ..Column::default()
                })
                .into_ref(),
                Expr::Column(Column {
                    index: 3,
                    ret_type: Arc::new(ft.clone()),
                    ..Column::default()
                })
                .into_ref(),
            ],
        )
        .unwrap(),
    ];

    for &jt in &[
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::RightOuterJoin,
    ] {
        for &right_as_build in &[true, false] {
            for &use_other in &[false, true] {
                let mut e = build_v2_shell(
                    &sctx,
                    jt,
                    right_as_build,
                    4,
                    int_pair_chunks(&left_rows, 17),
                    int_pair_chunks(&right_rows, 13),
                    None,
                    None,
                    if use_other {
                        other_cond.clone()
                    } else {
                        Vec::new()
                    },
                    if use_other { vec![1] } else { Vec::new() },
                    if use_other { vec![1] } else { Vec::new() },
                    Vec::new(),
                    Vec::new(),
                );
                e.open(&ctx).await.unwrap();
                let mut actual = drain_int4(&ctx, &mut e).await.unwrap();
                e.close().await.unwrap();
                actual.sort();
                let expected = expected_int4(jt, &left_rows, &right_rows, use_other);
                assert_eq!(
                    actual, expected,
                    "mismatch jt={jt:?} right_build={right_as_build} other={use_other}"
                );
                assert_eq!(
                    sctx.vars
                        .stmt_ctx()
                        .mem_tracker
                        .as_ref()
                        .unwrap()
                        .bytes_consumed(),
                    0
                );
            }
        }
    }

    // All-NULL outer-build side (hash table has 0 valid keys, row table has 5 unmatched rows):
    // probe is skipped via `canSkipProbeIfHashTableIsEmpty`, yet `scanRowTableAfterProbeDone`
    // MUST still emit all 5 NULL-key outer rows!
    let all_null_left: Vec<(Option<i64>, i64)> = (0..5).map(|i| (None, i)).collect();
    let mut e = build_v2_shell(
        &sctx,
        JoinType::LeftOuterJoin,
        false,
        2,
        int_pair_chunks(&all_null_left, 3),
        int_pair_chunks(&right_rows, 10),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    e.open(&ctx).await.unwrap();
    let mut actual = drain_int4(&ctx, &mut e).await.unwrap();
    e.close().await.unwrap();
    actual.sort();
    assert_eq!(
        actual,
        expected_int4(JoinType::LeftOuterJoin, &all_null_left, &right_rows, false)
    );
}

/// Verifies concurrency=1 exact row-by-row output order matches Go `probeForInnerSideBuild`
/// (`v2-spec.md` §4.6).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_shell_concurrency1_exact_row_order() {
    let sctx = make_session(4);
    let ctx = make_exec_ctx(&sctx);
    let probe_rows = vec![
        (Some(0), 0),
        (Some(1), 10),
        (Some(2), 20),
        (Some(3), 30),
        (Some(4), 40),
    ];
    let build_rows = vec![(Some(1), 100), (Some(3), 300)];
    let mut e = build_v2_shell(
        &sctx,
        JoinType::LeftOuterJoin,
        true,
        1,
        int_pair_chunks(&probe_rows, 5),
        int_pair_chunks(&build_rows, 2),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    e.open(&ctx).await.unwrap();
    let actual = drain_int4(&ctx, &mut e).await.unwrap();
    e.close().await.unwrap();
    assert_eq!(
        actual,
        vec![
            (Some(1), Some(10), Some(1), Some(100)),
            (Some(0), Some(0), None, None),
            (Some(2), Some(20), None, None),
            (Some(3), Some(30), Some(3), Some(300)),
            (Some(4), Some(40), None, None),
        ]
    );
}

/// Verifies child errors on either build or probe side propagate cleanly and leave 0 leaked bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_shell_child_errors_build_and_probe() {
    let sctx = make_session(16);
    let ctx = make_exec_ctx(&sctx);
    let rows: Vec<(Option<i64>, i64)> = (0..40).map(|i| (Some(i), i)).collect();

    // Build child fails on batch 1.
    let mut e_build = build_v2_shell(
        &sctx,
        JoinType::InnerJoin,
        true,
        2,
        int_pair_chunks(&rows, 10),
        int_pair_chunks(&rows, 10),
        None,
        Some(1),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    e_build.open(&ctx).await.unwrap();
    let err = drain_int4(&ctx, &mut e_build).await.unwrap_err();
    assert!(err.to_string().contains("mock child error"), "{err}");
    e_build.close().await.unwrap();
    assert_eq!(
        sctx.vars
            .stmt_ctx()
            .mem_tracker
            .as_ref()
            .unwrap()
            .bytes_consumed(),
        0
    );

    // Probe child fails on batch 1.
    let mut e_probe = build_v2_shell(
        &sctx,
        JoinType::InnerJoin,
        true,
        2,
        int_pair_chunks(&rows, 10),
        int_pair_chunks(&rows, 10),
        Some(1),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    e_probe.open(&ctx).await.unwrap();
    let err = drain_int4(&ctx, &mut e_probe).await.unwrap_err();
    assert!(err.to_string().contains("mock child error"), "{err}");
    e_probe.close().await.unwrap();
    assert_eq!(
        sctx.vars
            .stmt_ctx()
            .mem_tracker
            .as_ref()
            .unwrap()
            .bytes_consumed(),
        0
    );
}

/// Verifies mid-stream `Close` followed by a fresh `Open` + full drain returns complete results
/// and zeroes memory trackers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_shell_mid_stream_close_and_reopen() {
    let sctx = make_session(8);
    let ctx = make_exec_ctx(&sctx);
    let left_rows: Vec<(Option<i64>, i64)> = (0..64).map(|i| (Some(i % 16), i)).collect();
    let right_rows: Vec<(Option<i64>, i64)> = (0..32).map(|i| (Some(i % 16), i * 10)).collect();

    let mut e = build_v2_shell(
        &sctx,
        JoinType::LeftOuterJoin,
        false,
        2,
        int_pair_chunks(&left_rows, 8),
        int_pair_chunks(&right_rows, 8),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );

    // Run 1: pull only 1 chunk then Close early.
    e.open(&ctx).await.unwrap();
    let mut req = exec::new_first_chunk(&e);
    exec::next(&ctx, &mut e, &mut req).await.unwrap();
    assert!(req.num_rows() > 0);
    e.close().await.unwrap();
    assert_eq!(
        sctx.vars
            .stmt_ctx()
            .mem_tracker
            .as_ref()
            .unwrap()
            .bytes_consumed(),
        0
    );

    // Run 2: re-Open and drain completely.
    e.open(&ctx).await.unwrap();
    let mut actual = drain_int4(&ctx, &mut e).await.unwrap();
    e.close().await.unwrap();
    actual.sort();
    assert_eq!(
        actual,
        expected_int4(JoinType::LeftOuterJoin, &left_rows, &right_rows, false)
    );
    assert_eq!(
        sctx.vars
            .stmt_ctx()
            .mem_tracker
            .as_ref()
            .unwrap()
            .bytes_consumed(),
        0
    );
}

/// Verifies dropping `HashJoinV2Exec` mid-stream without calling `Close` aborts background tasks
/// and runs `FinalDetach` to zero both memory and disk trackers (N3 §3.5).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_shell_early_drop_zeroes_trackers() {
    let sctx = make_session(8);
    let ctx = make_exec_ctx(&sctx);
    let rows: Vec<(Option<i64>, i64)> = (0..200).map(|i| (Some(i % 32), i)).collect();
    let mut e = build_v2_shell(
        &sctx,
        JoinType::InnerJoin,
        true,
        3,
        int_pair_chunks(&rows, 16),
        int_pair_chunks(&rows, 16),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    let gone = e.last_owner_gone();
    e.open(&ctx).await.unwrap();
    assert!(e.mem_tracker_for_test().is_some());
    assert!(e.disk_tracker_for_test().is_some());

    let mut req = exec::new_first_chunk(&e);
    exec::next(&ctx, &mut e, &mut req).await.unwrap();
    assert!(req.num_rows() > 0);

    // Drop without Close.
    drop(e);
    wait_last_owner_gone(gone).await;
    assert_eq!(
        sctx.vars
            .stmt_ctx()
            .mem_tracker
            .as_ref()
            .unwrap()
            .bytes_consumed(),
        0
    );
    assert_eq!(
        sctx.vars
            .stmt_ctx()
            .disk_tracker
            .as_ref()
            .unwrap()
            .bytes_consumed(),
        0
    );
}

/// Verifies `SqlKiller` query cancellation interrupts build/probe with error 1317.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_shell_sql_killer_interrupts() {
    let sctx = make_session(16);
    let ctx = make_exec_ctx(&sctx);
    let rows: Vec<(Option<i64>, i64)> = (0..500).map(|i| (Some(i), i)).collect();
    let mut e = build_v2_shell(
        &sctx,
        JoinType::InnerJoin,
        true,
        2,
        int_pair_chunks(&rows, 32),
        int_pair_chunks(&rows, 32),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    e.open(&ctx).await.unwrap();
    ctx.killer.send_kill_signal(QueryInterrupted);
    let err = drain_int4(&ctx, &mut e).await.unwrap_err();
    assert!(err.to_string().contains("1317"), "{err}");
    e.close().await.unwrap();
    assert_eq!(
        sctx.vars
            .stmt_ctx()
            .mem_tracker
            .as_ref()
            .unwrap()
            .bytes_consumed(),
        0
    );
}

/// Verifies hard memory quota triggers `[executor:8175]` when `EnableTmpStorageOnOOM` is OFF
/// and cleanly zeroes all trackers on `Close`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_shell_oom_quota_8175() {
    let _off = TmpStorageOomOffGuard::acquire().await;
    let sctx = make_session(1024);
    let sess_tracker = new_tracker(tidb_memory::tracker::LabelForSession, 32 << 10);
    sess_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
    let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    let ctx = make_exec_ctx(&sctx);

    let build_rows: Vec<(Option<i64>, i64)> = (0..20_000).map(|i| (Some(i), i)).collect();
    let probe_rows: Vec<(Option<i64>, i64)> = (0..100).map(|i| (Some(i), i)).collect();
    let mut e = build_v2_shell(
        &sctx,
        JoinType::InnerJoin,
        true,
        2,
        int_pair_chunks(&probe_rows, 100),
        int_pair_chunks(&build_rows, 1000),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    e.open(&ctx).await.unwrap();
    let err = drain_int4(&ctx, &mut e).await.unwrap_err();
    assert!(err.to_string().starts_with("[executor:8175]"), "{err}");
    assert!(stmt_tracker.max_consumed() > 32 << 10);
    e.close().await.unwrap();
    assert_eq!(stmt_tracker.bytes_consumed(), 0);
    assert_eq!(sess_tracker.bytes_consumed(), 0);
}

/// Verifies `HashJoinRuntimeStatsV2::{Tp, String, Clone, Merge}` parity with Go v8.5.8
/// (`hash_join_v2.go:1482-1557`).
#[test]
fn test_hash_join_runtime_stats_v2_string_clone_merge() {
    let s1 = HashJoinRuntimeStatsV2::new(4);
    s1.base
        .fetch_and_build_hash_table
        .store(10_000_000, Ordering::SeqCst);
    s1.partition_data.store(3_000_000, Ordering::SeqCst);
    s1.max_partition_data.store(2_000_000, Ordering::SeqCst);
    s1.build_hash_table.store(4_000_000, Ordering::SeqCst);
    s1.max_build_hash_table.store(3_000_000, Ordering::SeqCst);
    s1.base.probe.store(6_000_000, Ordering::SeqCst);
    s1.base.fetch_and_probe.store(9_000_000, Ordering::SeqCst);
    s1.base
        .max_fetch_and_probe
        .store(5_000_000, Ordering::SeqCst);
    s1.probe_collision.store(7, Ordering::SeqCst);

    assert_eq!(s1.tp(), TpHashJoinRuntimeStats);
    let rendered = s1.string();
    assert_eq!(
        rendered,
        "build_hash_table:{total:10ms, fetch:5ms, build:4ms}, probe:{concurrency:4, total:9ms, max:5ms, probe:6ms, fetch and wait:3ms, probe_collision:7}"
    );

    let cloned = s1.clone_stats();
    assert_eq!(cloned.string(), rendered);

    let mut merged = s1.snapshot();
    let s2 = HashJoinRuntimeStatsV2::new(4);
    s2.base
        .fetch_and_build_hash_table
        .store(20_000_000, Ordering::SeqCst);
    s2.partition_data.store(5_000_000, Ordering::SeqCst);
    s2.max_partition_data.store(4_000_000, Ordering::SeqCst);
    s2.build_hash_table.store(6_000_000, Ordering::SeqCst);
    s2.max_build_hash_table.store(2_000_000, Ordering::SeqCst);
    s2.base.probe.store(4_000_000, Ordering::SeqCst);
    s2.base.fetch_and_probe.store(8_000_000, Ordering::SeqCst);
    s2.base
        .max_fetch_and_probe
        .store(8_000_000, Ordering::SeqCst);
    s2.probe_collision.store(3, Ordering::SeqCst);
    merged.merge(&s2);

    assert_eq!(
        merged.string(),
        "build_hash_table:{total:30ms, fetch:23ms, build:10ms}, probe:{concurrency:4, total:17ms, max:8ms, probe:10ms, fetch and wait:7ms, probe_collision:10}"
    );
}

/// Verifies `collect_column_index_from_expr`, `extract_used_columns_in_join_other_condition`,
/// and `ExecutorBuilder::build_hash_join` temporary §9.1 spill-gate routing.
#[tokio::test]
async fn test_builder_extract_used_cols_and_v2_spill_gate() {
    let mut sctx = make_session(1024);
    let ft = new_field_type(TypeLonglong);

    // 1. collect_column_index_from_expr + extract_used_columns_in_join_other_condition.
    let col_l = Expr::Column(Column {
        index: 1,
        ret_type: Arc::new(ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let col_r = Expr::Column(Column {
        index: 5,
        ret_type: Arc::new(ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let cnst = Expr::Constant(Constant::new(new_int_datum(42), ft.clone())).into_ref();
    let cor = Expr::CorrelatedColumn(CorrelatedColumn::new(Column {
        index: 0,
        ret_type: Arc::new(ft.clone()),
        ..Column::default()
    }))
    .into_ref();
    let add_expr = new_function(
        &*sctx.get_expr_ctx(),
        ast::Plus,
        ft.clone(),
        vec![col_l, cnst],
    )
    .unwrap();
    let gt_expr = new_function(
        &*sctx.get_expr_ctx(),
        ast::GT,
        new_field_type(TypeTiny),
        vec![add_expr, col_r],
    )
    .unwrap();
    let mut l_cols = Vec::new();
    let mut r_cols = Vec::new();
    collect_column_index_from_expr(&cor, 3, &mut l_cols, &mut r_cols);
    assert!(l_cols.is_empty() && r_cols.is_empty());

    let (lu, ru) = extract_used_columns_in_join_other_condition(&[gt_expr], 3);
    assert_eq!(lu, vec![1]);
    assert_eq!(ru, vec![2]);

    // 2. Build a valid PhysicalHashJoin (InnerJoin, 1 eq key, no <=> / NA keys) over two mock plans.
    let expr_ctx = sctx.get_expr_ctx();
    let make_hj = |concurrency: usize| -> PhysicalHashJoin {
        let l_col = Arc::new(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(ft.clone()),
            ..Column::default()
        });
        let r_col = Arc::new(Column {
            unique_id: 2,
            index: 0,
            ret_type: Arc::new(ft.clone()),
            ..Column::default()
        });
        let (l_plan, _) = crate::testutil::mock_plan_with_column(4, Arc::clone(&l_col));
        let (r_plan, _) = crate::testutil::mock_plan_with_column(4, Arc::clone(&r_col));

        let eq = new_function(
            &*expr_ctx,
            ast::EQ,
            new_field_type(TypeTiny),
            vec![
                Expr::Column((*l_col).clone()).into_ref(),
                Expr::Column(Column {
                    index: 1,
                    ..(*r_col).clone()
                })
                .into_ref(),
            ],
        )
        .unwrap();
        let mut hj = PhysicalHashJoin {
            concurrency,
            equal_conditions: vec![eq],
            ..PhysicalHashJoin::default()
        };
        hj.join_type = JoinType::InnerJoin;
        hj.inner_child_idx = 1;
        hj.left_join_keys = vec![Arc::clone(&l_col)];
        hj.right_join_keys = vec![Arc::clone(&r_col)];
        hj.is_null_eq = vec![false];
        hj.set_schema(new_schema(vec![
            l_col,
            Arc::new(Column {
                index: 1,
                ..(*r_col).clone()
            }),
        ]));
        hj.base_join.sp.base.children = vec![l_plan, r_plan];
        hj
    };

    // Case A: legacy (`use_hash_join_v2 = false`) -> V1
    {
        let _read = SpillGlobalsFixture::acquire().await;
        sctx.vars.use_hash_join_v2 = false;
        let hj = make_hj(4);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let exec = b.build_hash_join(&mut sctx, &hj).await.unwrap();
        assert_eq!(exec.go_type_name(), "*join.HashJoinV1Exec");
    }

    // Case B: optimized + EnableTmpStorageOnOOM=ON + concurrency=4 (P=4 > 1) -> V1 (S3/S4 gate)
    {
        let _read = SpillGlobalsFixture::acquire().await;
        sctx.vars.use_hash_join_v2 = true;
        let hj = make_hj(4);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let exec = b.build_hash_join(&mut sctx, &hj).await.unwrap();
        assert_eq!(exec.go_type_name(), "*join.HashJoinV1Exec");
    }

    // Case C: optimized + EnableTmpStorageOnOOM=ON + concurrency=1 (P=1) -> V2
    {
        let _read = SpillGlobalsFixture::acquire().await;
        sctx.vars.use_hash_join_v2 = true;
        let hj = make_hj(1);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let exec = b.build_hash_join(&mut sctx, &hj).await.unwrap();
        assert_eq!(exec.go_type_name(), "*join.HashJoinV2Exec");
    }

    // Case D: optimized + EnableTmpStorageOnOOM=OFF + concurrency=4 -> V2
    {
        let _off = TmpStorageOomOffGuard::acquire().await;
        sctx.vars.use_hash_join_v2 = true;
        let hj = make_hj(4);
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let exec = b.build_hash_join(&mut sctx, &hj).await.unwrap();
        assert_eq!(exec.go_type_name(), "*join.HashJoinV2Exec");
    }
}

/// Regression test for M1 + S3: cancelling (`finished = true`) inside build Phase 2 must exit
/// cleanly without panicking in segment reassembly, must still record `build_hash_table` stats
/// via `BuildTimeGuard`, and must zero `mem_tracker` on `Close`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_v2_shell_cancel_during_phase2_no_panic() {
    let _off = TmpStorageOomOffGuard::acquire().await;
    let mut sctx = make_session(16);
    let coll = tidb_execdetails::execdetails::RuntimeStatsColl::new(None);
    sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
    let ctx = make_exec_ctx(&sctx);

    let left_rows: Vec<(Option<i64>, i64)> = (0..128).map(|i| (Some(i % 17), i)).collect();
    let right_rows: Vec<(Option<i64>, i64)> = (0..128).map(|i| (Some(i % 17), i * 2)).collect();
    let mut exec = build_v2_shell(
        &sctx,
        JoinType::InnerJoin,
        true,
        4,
        int_pair_chunks(&left_rows, 16),
        int_pair_chunks(&right_rows, 16),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    exec.set_cancel_before_phase2_for_test(true);

    exec.open(&ctx).await.unwrap();
    let mut out = exec::new_first_chunk(&exec);
    exec.next(&ctx, &mut out).await.unwrap();
    assert_eq!(out.num_rows(), 0, "cancelled Phase 2 must not emit rows");
    exec.close().await.unwrap();

    // S3: BuildTimeGuard recorded fetch_and_build_hash_table even on early-finished return.
    let rendered = coll.get_root_stats(exec.base().meta.id() as i64).string();
    assert!(
        rendered.contains("build_hash_table:{"),
        "expected build_hash_table stats on early Phase-2 cancel, got: {rendered}"
    );
    assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
}

/// S2 Go v8.5.8 parity test: `HashJoinV2Exec` creates `self.stats` once on first `Open`, reuses
/// the same shared `Arc` across re-`Open`s (as under `ApplyExec`), and registers a pointer-style
/// handle (`SharedHashJoinRuntimeStatsV2`) on every `Close` — matching Go's `RegisterStats(id, e.stats)`
/// where the 2nd execution accumulates in-place (`2*c1`) and the 2nd `Close` self-merges (`4*c1`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_shell_reopen_reuses_runtime_stats_go_parity() {
    let _off = TmpStorageOomOffGuard::acquire().await;
    let mut sctx = make_session(32);
    let coll = tidb_execdetails::execdetails::RuntimeStatsColl::new(None);
    sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
    let ctx = make_exec_ctx(&sctx);

    // 300 distinct keys guarantee deterministic non-zero `probe_collision` at concurrency = 1.
    let left_rows: Vec<(Option<i64>, i64)> = (0..300).map(|i| (Some(i), i)).collect();
    let right_rows: Vec<(Option<i64>, i64)> = (0..300).map(|i| (Some(i), i * 3)).collect();
    let mut exec = build_v2_shell(
        &sctx,
        JoinType::InnerJoin,
        true,
        1,
        int_pair_chunks(&left_rows, 16),
        int_pair_chunks(&right_rows, 16),
        None,
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    let plan_id = exec.base().meta.id() as i64;

    // 1st execution
    exec.open(&ctx).await.unwrap();
    let r1 = drain_int4(&ctx, &mut exec).await.unwrap();
    exec.close().await.unwrap();
    assert!(!r1.is_empty());
    let s1 = coll.get_root_stats(plan_id).string();
    let parse_collision = |s: &str| -> i64 {
        let idx = s
            .find("probe_collision:")
            .unwrap_or_else(|| panic!("missing probe_collision in {s}"));
        let rest = &s[idx + "probe_collision:".len()..];
        let end = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        rest[..end].parse::<i64>().unwrap()
    };
    let c1 = parse_collision(&s1);
    assert!(c1 > 0, "expected non-zero probe_collision, got {s1}");

    // 2nd execution (re-Open without recreating exec): Go's RegisterStats stores the same e.stats
    // pointer, so the 2nd run updates it in-place to 2*c1 and the 2nd Close self-merges -> 4*c1.
    exec.open(&ctx).await.unwrap();
    let r2 = drain_int4(&ctx, &mut exec).await.unwrap();
    exec.close().await.unwrap();
    assert_eq!(r1, r2);
    let s2 = coll.get_root_stats(plan_id).string();
    let c2 = parse_collision(&s2);
    assert_eq!(
        c2,
        c1 * 4,
        "Go v8.5.8 shared pointer stats + self-merge on re-Open must yield 4*c1 (s1={s1}, s2={s2})"
    );
}

/// B1 Operator-level benchmark comparing Rust Hash Join v2 vs Rust Hash Join v1 across
/// INT+VARCHAR, INT+DOUBLE, duplicate keys, Inner/LeftOuter, and 147-column wide-table scaling
/// (`t = 1, 4, 8`; spec `v2-spec.md` §4.5.2 & §5.3).
///
/// Run with:
/// `cargo test -p tidb-executor --release --lib hashjoin_v2_bench -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn hashjoin_v2_bench() {
    let _off = TmpStorageOomOffGuard::acquire().await;

    fn make_bench_chunks(
        types: &[FieldType],
        total_rows: usize,
        key_mod: i64,
        seed: u64,
    ) -> Vec<Chunk> {
        let mut state = seed.max(1);
        let mut next_u64 = || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_f491_4f6c_dd1d)
        };
        let mut chunks = Vec::new();
        let mut rem = total_rows;
        while rem > 0 {
            let n = rem.min(1024);
            let mut chk = new_chunk_with_capacity(types, n);
            for r in 0..n {
                for (c, tp) in types.iter().enumerate() {
                    if c == 0 {
                        chk.append_int64(0, (next_u64() as i64).abs() % key_mod);
                    } else {
                        let ty = tp.get_type();
                        if ty == TypeLonglong {
                            chk.append_int64(c, (r as i64) * 3 + c as i64);
                        } else if ty == TypeDouble {
                            chk.append_float64(c, (r as f64) * 1.25 + c as f64);
                        } else if ty == TypeVarchar {
                            let s = format!("val_{:04}_{:02}", r % 1000, c % 100);
                            chk.append_string(c, s.as_bytes());
                        } else {
                            chk.append_int64(c, r as i64);
                        }
                    }
                }
            }
            chunks.push(chk);
            rem -= n;
        }
        chunks
    }

    fn schema_for_types(types: &[FieldType], uid_start: i64) -> Schema {
        new_schema(
            types
                .iter()
                .enumerate()
                .map(|(i, tp)| {
                    Arc::new(Column {
                        unique_id: uid_start + i as i64,
                        index: i as isize,
                        ret_type: Arc::new(tp.clone()),
                        ..Column::default()
                    })
                })
                .collect(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_one(
        use_v2: bool,
        join_type: JoinType,
        right_as_build: bool,
        concurrency: usize,
        left_types: &[FieldType],
        right_types: &[FieldType],
        left_chunks: &[Chunk],
        right_chunks: &[Chunk],
    ) -> (f64, usize) {
        let sctx = make_session(1024);
        let ctx = make_exec_ctx(&sctx);
        let l_schema = schema_for_types(left_types, 1);
        let r_schema = schema_for_types(right_types, 10_000);
        let mut out_types = Vec::with_capacity(left_types.len() + right_types.len());
        out_types.extend_from_slice(left_types);
        out_types.extend_from_slice(right_types);
        let out_schema = schema_for_types(&out_types, 100_000);

        let left_exec = Box::new(MockBatchExec::new(
            &sctx,
            l_schema,
            left_chunks.to_vec(),
            None,
        ));
        let right_exec = Box::new(MockBatchExec::new(
            &sctx,
            r_schema,
            right_chunks.to_vec(),
            None,
        ));

        let l_used: Vec<usize> = (0..left_types.len()).collect();
        let r_used: Vec<usize> = (0..right_types.len()).collect();
        let mut exec_box: Box<dyn Executor> = if use_v2 {
            let build_types = if right_as_build {
                right_types.to_vec()
            } else {
                left_types.to_vec()
            };
            let cfg = HashJoinV2Config {
                eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
                enable_vectorized_expression: true,
                enable_tmp_storage_on_oom: false,
                init_chunk_size: 1024,
                max_chunk_size: 1024,
                join_type,
                right_as_build_side: right_as_build,
                concurrency,
                build_side_child: usize::from(right_as_build),
                build_filter: Vec::new(),
                probe_filter: Vec::new(),
                other_condition: Vec::new(),
                l_used,
                r_used,
                l_used_in_other_condition: Vec::new(),
                r_used_in_other_condition: Vec::new(),
                build_key_col_idx: vec![0],
                build_types,
                build_key_types: vec![left_types[0].clone()],
                probe_key_col_idx: vec![0],
                probe_key_types: vec![left_types[0].clone()],
                joined_types: out_types,
            };
            let base = new_base_executor(
                &sctx.vars,
                &sctx.sql_killer(),
                Some(out_schema),
                1,
                vec![left_exec, right_exec],
            );
            Box::new(new_hash_join_v2_exec(base, cfg))
        } else {
            let joiner_ctx = JoinerCtx {
                eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
                enable_vectorized_expression: true,
                init_chunk_size: 1024,
                max_chunk_size: 1024,
            };
            let use_outer_to_build = join_type == JoinType::LeftOuterJoin && !right_as_build;
            let outer_is_right = match join_type {
                JoinType::InnerJoin => !right_as_build,
                JoinType::LeftOuterJoin => false,
                JoinType::RightOuterJoin => true,
                _ => false,
            };
            let default_inner = vec![tidb_types::datum::Datum::default(); right_types.len()];
            let children_used = [l_used, r_used];
            let mut probe_workers = Vec::with_capacity(concurrency);
            for i in 0..concurrency {
                let joiner = new_joiner(
                    &joiner_ctx,
                    join_type,
                    outer_is_right,
                    &default_inner,
                    Vec::new(),
                    left_types,
                    right_types,
                    Some(&children_used),
                    false,
                )
                .unwrap();
                probe_workers.push(ProbeWorkerV1::new(i, vec![0], Vec::new(), joiner));
            }
            let ctx_v1 = HashJoinCtxV1 {
                sess_ctx: joiner_ctx,
                concurrency,
                is_null_eq: vec![false],
                join_type,
                is_null_aware: false,
                use_outer_to_build,
                is_outer_join: join_type != JoinType::InnerJoin,
                probe_types: vec![left_types[0].clone()],
                build_types: vec![right_types[0].clone()],
                outer_filter: Vec::new(),
            };
            let base = new_base_executor(
                &sctx.vars,
                &sctx.sql_killer(),
                Some(out_schema),
                1,
                vec![left_exec, right_exec],
            );
            Box::new(new_hash_join_v1_exec(
                base,
                ctx_v1,
                usize::from(right_as_build),
                BuildWorkerV1::new(vec![0], Vec::new()),
                probe_workers,
            ))
        };

        let start = Instant::now();
        exec_box.open(&ctx).await.unwrap();
        let mut req = exec::new_first_chunk(exec_box.as_ref());
        let mut total_rows = 0usize;
        loop {
            exec::next(&ctx, exec_box.as_mut(), &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            total_rows += req.num_rows();
        }
        exec_box.close().await.unwrap();
        (start.elapsed().as_secs_f64() * 1000.0, total_rows)
    }

    let mut int_nn = new_field_type(TypeLonglong);
    int_nn.add_flag(mysql::NotNullFlag);
    let mut str_nn = new_field_type(TypeVarchar);
    str_nn.add_flag(mysql::NotNullFlag);
    let mut dbl_nn = new_field_type(TypeDouble);
    dbl_nn.add_flag(mysql::NotNullFlag);

    let int_str = vec![int_nn.clone(), str_nn.clone()];
    let int_dbl = vec![int_nn.clone(), dbl_nn.clone()];

    // 147-column wide-table schema (neutral identifiers per Rule 16).
    let mut wide_types = Vec::with_capacity(147);
    wide_types.push(int_nn.clone());
    for i in 1..147 {
        match i % 3 {
            0 => wide_types.push(int_nn.clone()),
            1 => wide_types.push(dbl_nn.clone()),
            _ => wide_types.push(str_nn.clone()),
        }
    }

    eprintln!("\n=== B1 Operator Benchmark (Rust v2 vs Rust v1) ===");
    eprintln!(
        "| Workload | JoinType | Conc | Rust v2 (ms) | Rust v1 (ms) | v1/v2 Speedup | Rows |"
    );
    eprintln!("|---|---|--:|--:|--:|--:|--:|");

    // 1. INT+VARCHAR dup=1 (100k build x 200k probe)
    let b1_build = make_bench_chunks(&int_str, 100_000, 100_000, 11);
    let b1_probe = make_bench_chunks(&int_str, 200_000, 100_000, 22);
    for &conc in &[1usize, 5, 8] {
        for &jt in &[JoinType::InnerJoin, JoinType::LeftOuterJoin] {
            let (ms_v2, rows_v2) = run_one(
                true, jt, true, conc, &int_str, &int_str, &b1_probe, &b1_build,
            )
            .await;
            let (ms_v1, rows_v1) = run_one(
                false, jt, true, conc, &int_str, &int_str, &b1_probe, &b1_build,
            )
            .await;
            assert_eq!(rows_v2, rows_v1);
            eprintln!(
                "| INT+VARCHAR 100k x 200k (dup~1) | {jt:?} | {conc} | {ms_v2:.2} | {ms_v1:.2} | {:.2}x | {rows_v2} |",
                ms_v1 / ms_v2
            );
        }
    }

    // 2. INT+VARCHAR dup=10 (100k build x 100k probe)
    let b2_build = make_bench_chunks(&int_str, 100_000, 10_000, 33);
    let b2_probe = make_bench_chunks(&int_str, 100_000, 10_000, 44);
    for &conc in &[1usize, 5, 8] {
        let (ms_v2, rows_v2) = run_one(
            true,
            JoinType::InnerJoin,
            true,
            conc,
            &int_str,
            &int_str,
            &b2_probe,
            &b2_build,
        )
        .await;
        let (ms_v1, rows_v1) = run_one(
            false,
            JoinType::InnerJoin,
            true,
            conc,
            &int_str,
            &int_str,
            &b2_probe,
            &b2_build,
        )
        .await;
        assert_eq!(rows_v2, rows_v1);
        eprintln!(
            "| INT+VARCHAR 100k x 100k (dup~10) | InnerJoin | {conc} | {ms_v2:.2} | {ms_v1:.2} | {:.2}x | {rows_v2} |",
            ms_v1 / ms_v2
        );
    }

    // 3. INT+DOUBLE (100k build x 200k probe)
    let b3_build = make_bench_chunks(&int_dbl, 100_000, 100_000, 55);
    let b3_probe = make_bench_chunks(&int_dbl, 200_000, 100_000, 66);
    for &conc in &[1usize, 5, 8] {
        let (ms_v2, rows_v2) = run_one(
            true,
            JoinType::InnerJoin,
            true,
            conc,
            &int_dbl,
            &int_dbl,
            &b3_probe,
            &b3_build,
        )
        .await;
        let (ms_v1, rows_v1) = run_one(
            false,
            JoinType::InnerJoin,
            true,
            conc,
            &int_dbl,
            &int_dbl,
            &b3_probe,
            &b3_build,
        )
        .await;
        assert_eq!(rows_v2, rows_v1);
        eprintln!(
            "| INT+DOUBLE 100k x 200k | InnerJoin | {conc} | {ms_v2:.2} | {ms_v1:.2} | {:.2}x | {rows_v2} |",
            ms_v1 / ms_v2
        );
    }

    // 4. 147-column wide-table scaling (t = 1, 4, 8; 30k build x 60k probe)
    let w_build = make_bench_chunks(&wide_types, 30_000, 30_000, 77);
    let w_probe = make_bench_chunks(&wide_types, 60_000, 30_000, 88);
    let mut t1_v2 = 0.0;
    for &conc in &[1usize, 4, 8] {
        let (ms_v2, rows_v2) = run_one(
            true,
            JoinType::InnerJoin,
            true,
            conc,
            &wide_types,
            &wide_types,
            &w_probe,
            &w_build,
        )
        .await;
        let (ms_v1, rows_v1) = run_one(
            false,
            JoinType::InnerJoin,
            true,
            conc,
            &wide_types,
            &wide_types,
            &w_probe,
            &w_build,
        )
        .await;
        assert_eq!(rows_v2, rows_v1);
        if conc == 1 {
            t1_v2 = ms_v2;
        }
        eprintln!(
            "| 147-col wide 30k x 60k | InnerJoin | {conc} | {ms_v2:.2} ({:.2}x vs t=1) | {ms_v1:.2} | {:.2}x | {rows_v2} |",
            t1_v2 / ms_v2,
            ms_v1 / ms_v2
        );
    }
}
