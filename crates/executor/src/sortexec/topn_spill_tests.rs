//! Comprehensive SP5b unit and concurrency tests for `TopNExec` spill (`specs/D01.10-spill/spec.md` §4 Part 5b):
//! - Stage 1 (`load_chunks_until_total_limit`) spill
//! - Stage 2 (heap update + concurrent `TopNWorker`s) spill
//! - Mid-output spill (`inMemoryThenSpillFlag = true`) with equal-key boundary preservation
//! - Single-spill direct read (`GenerateTopNResultsWhenSpillOnlyOnce` + `InitTopNExecForTest` + `GetResultForTest`)
//! - Multi-way merge + `Offset`/`Count` boundaries (`DESC`, NULLs, equal keys)
//! - `Topology::Steal` and `Topology::NoSteal` peak-memory backpressure acceptance tests
//! - `TestKillSignalInTopN` (`1317` `QueryInterrupted`)
//! - `<= 10%` threshold fallback to `8175` and `tidb_enable_tmp_storage_on_oom = OFF -> 8175`
//! - `Drop` without `Close` and dropped `next()` future (`interrupted` guard) cleanup

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeVarchar};
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::chunk_in_disk::new_data_in_disk_by_chunks;
use tidb_expression::{Column, Expr, Schema, new_schema};
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, LogOnExceed, PanicOnExceed};
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_memory::tracker::{LabelForSQLText, LabelForSession, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_planner::core::physical_plans::PhysicalLimit;
use tidb_planner::util::byitem::ByItems;
use tidb_runtime::pool::{ExecPool, Runtime, RuntimeConfig, Topology};
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use super::sort::new_sort_exec;
use super::topn::{TopNExec, get_result_for_test, init_top_n_exec_for_test, new_top_n_exec};
use super::topn_chunk_heap::test_kill_signal_in_top_n;
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{
    BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2, new_first_chunk,
};

struct VecChunkSource {
    base: BaseExecutorV2,
    chunks: Vec<Chunk>,
    idx: usize,
}

#[async_trait::async_trait]
impl Executor for VecChunkSource {
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.idx = 0;
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.idx >= self.chunks.len() {
            return Ok(());
        }
        let src = &self.chunks[self.idx];
        self.idx += 1;
        req.append(src, 0, src.num_rows());
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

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

fn two_col_schema() -> (Vec<FieldType>, Schema) {
    let fts = vec![new_field_type(TypeLonglong), new_field_type(TypeVarchar)];
    let cols = vec![
        Arc::new(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(fts[0].clone()),
            ..Column::default()
        }),
        Arc::new(Column {
            unique_id: 2,
            index: 1,
            ret_type: Arc::new(fts[1].clone()),
            ..Column::default()
        }),
    ];
    (fts, new_schema(cols))
}

fn gen_chunks_and_expected(
    fts: &[FieldType],
    num_chunks: usize,
    rows_per_chunk: usize,
    payload_len: usize,
) -> (Vec<Chunk>, Vec<(Option<i64>, String)>) {
    let mut chunks = Vec::with_capacity(num_chunks);
    let mut all_rows: Vec<(Option<i64>, String)> = Vec::with_capacity(num_chunks * rows_per_chunk);
    let mut state: u64 = 0x517c_c1b7_2722_0a95;
    let pad = "p".repeat(payload_len);
    for c in 0..num_chunks {
        let mut chk = chunk::new(fts, rows_per_chunk, rows_per_chunk);
        for r in 0..rows_per_chunk {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let k = if (c * rows_per_chunk + r).is_multiple_of(17) {
                None
            } else {
                Some(((state >> 20) % 400) as i64 - 200)
            };
            let s = format!(
                "v-{:05}-{:06}-{pad}",
                (state >> 12) % 9973,
                c * rows_per_chunk + r
            );
            match k {
                Some(v) => chk.append_int64(0, v),
                None => chk.append_null(0),
            }
            chk.append_string(1, s.as_bytes());
            all_rows.push((k, s));
        }
        chunks.push(chk);
    }
    // col0 ASC (NULLs first), col1 DESC (unique tie-breaker).
    all_rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    (chunks, all_rows)
}

#[allow(clippy::too_many_arguments)]
fn build_topn_with_quota(
    chunks: Vec<Chunk>,
    schema: &Schema,
    offset: u64,
    count: u64,
    concurrency: isize,
    max_chunk_size: isize,
    quota_bytes: i64,
    pool: Option<ExecPool>,
) -> (TopNExec, ExecCtx, Arc<Tracker>, Arc<Tracker>, Arc<Tracker>) {
    let mut vars = SessionVars::new(Box::new(NoGlobals));
    vars.init_chunk_size = max_chunk_size as i64;
    vars.max_chunk_size = max_chunk_size as i64;
    vars.executor_concurrency = concurrency as i64;
    let killer = SqlKiller::new();
    killer.conn_id.store(77, Ordering::SeqCst);

    let sess_root = new_tracker(LabelForSession, quota_bytes);
    sess_root
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    sess_root.session_id.store(77, Ordering::SeqCst);
    sess_root.set_killer(Some(Arc::clone(&killer)));
    sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 77)));

    let stmt_mem = new_tracker(LabelForSQLText, -1);
    stmt_mem.attach_to(&sess_root).unwrap();
    let stmt_disk = new_tracker(LabelForSQLText, -1);

    let mut stmt_ctx = new_stmt_ctx();
    stmt_ctx.mem_tracker = Some(Arc::clone(&stmt_mem));
    stmt_ctx.disk_tracker = Some(Arc::clone(&stmt_disk));
    let cancel = tidb_runtime::cancel::KillCancel::with_conn_id(
        killer.signal_handle(),
        killer.conn_id_handle(),
    );
    let mut ctx = ExecCtx::with_killer(Arc::new(stmt_ctx), Arc::clone(&killer), cancel);
    ctx.pool = pool;

    let src = Box::new(VecChunkSource {
        base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 1, Vec::new()),
        chunks,
        idx: 0,
    });
    let by_items = vec![
        ByItems {
            expr: Expr::Column((*schema.columns[0]).clone()).into_ref(),
            desc: false,
        },
        ByItems {
            expr: Expr::Column((*schema.columns[1]).clone()).into_ref(),
            desc: true,
        },
    ];
    let sort = new_sort_exec(
        new_base_executor(&vars, &killer, Some(schema.clone()), 2, vec![src]),
        by_items,
        schema.clone(),
        tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
        quota_bytes,
        concurrency as i64,
    );
    let limit = PhysicalLimit {
        offset,
        count,
        ..PhysicalLimit::default()
    };
    let topn = new_top_n_exec(sort, limit, concurrency);
    (topn, ctx, sess_root, stmt_mem, stmt_disk)
}

async fn drain_topn(
    ctx: &ExecCtx,
    topn: &mut TopNExec,
) -> Result<Vec<(Option<i64>, String)>, Error> {
    let mut out = Vec::new();
    let mut req = new_first_chunk(topn);
    loop {
        topn.next(ctx, &mut req).await?;
        if req.num_rows() == 0 {
            break;
        }
        for i in 0..req.num_rows() {
            let row = req.get_row(i);
            let k = if row.is_null(0) {
                None
            } else {
                Some(row.get_int64(0))
            };
            let s = String::from_utf8(row.get_bytes(1).to_vec()).unwrap();
            out.push((k, s));
        }
    }
    Ok(out)
}

/// Tests Stage 1 (`loadChunksUntilTotalLimit`) spill + multi-way merge + `Offset`/`Count` parity.
#[test]
fn topn_stage1_spill_and_offset_count_parity() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    // 60 chunks * 32 rows = 1,920 rows, wide payload (~220B/row) -> ~420 KB total.
    let (chunks, expected_all) = gen_chunks_and_expected(&fts, 60, 32, 180);

    rt.block_on(async move {
        // Offset=50, Count=400 (totalLimit=450) -> Stage 1 loads ~450 rows (~100 KB), exceeding 32 KB quota.
        let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
            build_topn_with_quota(chunks, &schema, 50, 400, 4, 32, 32 << 10, Some(pool));
        topn.open(&ctx).await.unwrap();
        let got = drain_topn(&ctx, &mut topn).await.unwrap();

        assert!(
            topn.get_is_spill_triggered_in_stage1_for_test(),
            "expected spill to trigger in Stage 1"
        );
        assert!(topn.is_spill_triggered_for_test());
        assert!(
            topn.spill_file_count_for_test() > 1,
            "expected multiple spill files for multi-way merge"
        );
        assert!(!topn.get_in_memory_then_spill_flag_for_test());
        assert_eq!(got, expected_all[50..450]);
        assert!(stmt_disk.max_consumed() > 0);

        topn.close().await.unwrap();
        assert_eq!(sess_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Tests Stage 2 (heap replacement) spill where Stage 1 fits in memory and Stage 2 exceeds quota
/// (`in_memory_then_spill_flag = false`, retaining offset-skip logic).
#[test]
fn topn_stage2_spill_preserves_offset_and_results() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    // Build descending-ordered chunks so Stage 2 evicts and appends nearly every row, growing
    // rowChunks in Stage 2 until quota triggers before compaction.
    let mut chunks = Vec::new();
    let mut all_rows = Vec::new();
    let pad = "q".repeat(180);
    let total_rows = 2400i64;
    for c in 0..75usize {
        let mut chk = chunk::new(&fts, 32, 32);
        for r in 0..32usize {
            let idx = (c * 32 + r) as i64;
            let key = total_rows - idx; // strictly decreasing -> every row beats heap max!
            let s = format!("row-{key:06}-{pad}");
            chk.append_int64(0, key);
            chk.append_string(1, s.as_bytes());
            all_rows.push((Some(key), s));
        }
        chunks.push(chk);
    }
    all_rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));

    rt.block_on(async move {
        // totalLimit = 10 + 50 = 60 rows (~16 KB fits in 40 KB quota during Stage 1);
        // Stage 2 appends ~3*60 = 180+ rows (~55 KB) before compaction -> triggers spill in Stage 2!
        let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
            build_topn_with_quota(chunks, &schema, 10, 50, 2, 32, 40 << 10, Some(pool));
        topn.open(&ctx).await.unwrap();
        let got = drain_topn(&ctx, &mut topn).await.unwrap();

        assert!(
            !topn.get_is_spill_triggered_in_stage1_for_test(),
            "Stage 1 must fit in memory"
        );
        assert!(
            topn.get_is_spill_triggered_in_stage2_for_test(),
            "Stage 2 must trigger spill"
        );
        assert!(topn.is_spill_triggered_for_test());
        assert!(!topn.get_in_memory_then_spill_flag_for_test());
        assert_eq!(got, all_rows[10..60]);
        assert!(stmt_disk.max_consumed() > 0);

        topn.close().await.unwrap();
        assert_eq!(sess_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Tests mid-output spill (`inMemoryThenSpillFlag = true`): heap is built completely in memory,
/// caller reads the first chunk, an external parent operator pushes session memory past quota,
/// and subsequent `next()` spills the remaining unsent rows and streams them seamlessly from disk
/// WITHOUT re-skipping `offset` or losing/duplicating equal keys across the boundary.
#[test]
fn topn_mid_output_spill_sets_in_memory_then_spill_flag_and_preserves_equal_keys() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();

    // Generate 200 rows with repeated keys (only 5 distinct keys) + unique payloads.
    let mut chunks = Vec::new();
    let mut all_rows = Vec::new();
    let pad = "e".repeat(160);
    for c in 0..10usize {
        let mut chk = chunk::new(&fts, 20, 20);
        for r in 0..20usize {
            let id = c * 20 + r;
            let key = (id % 5) as i64;
            let s = format!("eq-{id:04}-{pad}");
            chk.append_int64(0, key);
            chk.append_string(1, s.as_bytes());
            all_rows.push((Some(key), s));
        }
        chunks.push(chk);
    }
    all_rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));

    rt.block_on(async move {
        // Quota 128 KB: full 200 rows (~45 KB) easily fit in memory during Stage 1 & 2.
        let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
            build_topn_with_quota(chunks, &schema, 15, 120, 2, 20, 128 << 10, Some(pool));
        topn.open(&ctx).await.unwrap();

        let mut got = Vec::new();
        let mut req = new_first_chunk(&topn);
        req.set_required_rows(20, 20);

        // Pull first 20 rows completely from memory.
        topn.next(&ctx, &mut req).await.unwrap();
        assert_eq!(req.num_rows(), 20);
        assert!(!topn.is_spill_triggered_for_test());
        for i in 0..req.num_rows() {
            let row = req.get_row(i);
            got.push((
                Some(row.get_int64(0)),
                String::from_utf8(row.get_bytes(1).to_vec()).unwrap(),
            ));
        }

        // Parent operator pushes session memory above 128 KB (while TopN holds > 10% = 12.8 KB).
        let ext = new_tracker(701, -1);
        ext.attach_to(&sess_mem).unwrap();
        ext.consume(115 << 10).unwrap();

        // Drain remaining 100 rows: TopN must spill remaining rows mid-output and stream them cleanly.
        loop {
            topn.next(&ctx, &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            for i in 0..req.num_rows() {
                let row = req.get_row(i);
                got.push((
                    Some(row.get_int64(0)),
                    String::from_utf8(row.get_bytes(1).to_vec()).unwrap(),
                ));
            }
        }

        assert!(
            topn.get_in_memory_then_spill_flag_for_test(),
            "mid-output spill must set in_memory_then_spill_flag"
        );
        assert!(topn.is_spill_triggered_for_test());
        assert_eq!(topn.spill_file_count_for_test(), 1);
        assert_eq!(got, all_rows[15..135]);
        assert!(stmt_disk.max_consumed() > 0);

        let _ = ext.replace_bytes_used(0);
        let _ = ext.detach();
        topn.close().await.unwrap();
        assert_eq!(sess_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Tests `InitTopNExecForTest` + `GenerateTopNResultsWhenSpillOnlyOnce` + `GetResultForTest`
/// across offset boundaries (0, mid-chunk, multi-chunk skip, past-end).
#[test]
fn topn_generate_results_when_spill_only_once_offset_boundaries() {
    let fts = vec![new_field_type(TypeLonglong)];
    let col = Arc::new(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(fts[0].clone()),
        ..Column::default()
    });
    let schema = new_schema(vec![col]);

    let vars = SessionVars::new(Box::new(NoGlobals));
    let killer = SqlKiller::new();
    for offset in [0u64, 5, 10, 23, 40, 100] {
        // 4 chunks * 10 rows = 40 sorted rows (0..40) per iteration (TopNExec::drop closes in_disk).
        let in_disk = Arc::new(new_data_in_disk_by_chunks(&fts, "topn_once_test".into()));
        for c in 0..4usize {
            let mut chk = chunk::new(&fts, 10, 10);
            for r in 0..10usize {
                chk.append_int64(0, (c * 10 + r) as i64);
            }
            in_disk.add(&chk).unwrap();
        }
        let src = Box::new(VecChunkSource {
            base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 1, Vec::new()),
            chunks: Vec::new(),
            idx: 0,
        });
        let by_items = vec![ByItems {
            expr: Expr::Column((*schema.columns[0]).clone()).into_ref(),
            desc: false,
        }];
        let sort = new_sort_exec(
            new_base_executor(&vars, &killer, Some(schema.clone()), 2, vec![src]),
            by_items,
            schema.clone(),
            tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
            -1,
            2,
        );
        let limit = PhysicalLimit {
            offset,
            count: 40,
            ..PhysicalLimit::default()
        };
        let mut topn = new_top_n_exec(sort, limit, 2);
        init_top_n_exec_for_test(&mut topn, offset, Arc::clone(&in_disk));
        topn.generate_top_n_results_when_spill_only_once().unwrap();
        let got = get_result_for_test(&mut topn);
        let expected: Vec<i64> = (offset.min(40) as i64..40).collect();
        assert_eq!(got, expected, "offset={offset}");
    }
}

/// D01.10 §4 Part 5b acceptance test: dual-topology (`Topology::Steal` AND `Topology::NoSteal`)
/// peak-memory backpressure test for `fetch_chunks_from_child` + `TopNWorker`.
///
/// Verifies `InSpilling` never triggers `8175` on stale bytes, workers park at
/// `wait_for_spill_done().await` without deadlocking on `NoSteal`, output matches the in-memory
/// reference row-for-row, and trackers zero cleanly after `close()`.
#[test]
fn topn_spill_peak_memory_backpressure_steal_and_no_steal() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let (fts, schema) = two_col_schema();
    // 120 chunks * 32 rows = 3,840 rows (~850 KB total); quota = 48 KB -> many spill rounds.
    let (chunks, expected_all) = gen_chunks_and_expected(&fts, 120, 32, 180);

    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 4,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let pool = rt.pool().clone();
        let chunks_copy: Vec<Chunk> = chunks
            .iter()
            .map(|c| {
                let mut cloned = chunk::new(&fts, c.num_rows(), c.num_rows());
                cloned.append(c, 0, c.num_rows());
                cloned
            })
            .collect();
        let schema_clone = schema.clone();
        let expected: Vec<(Option<i64>, String)> = expected_all[25..225].to_vec();

        rt.block_on(async move {
            let quota = 48 << 10;
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) = build_topn_with_quota(
                chunks_copy,
                &schema_clone,
                25,
                200,
                4,
                32,
                quota,
                Some(pool),
            );
            topn.open(&ctx).await.unwrap();
            let got = drain_topn(&ctx, &mut topn).await.unwrap();

            assert!(
                topn.is_spill_triggered_for_test(),
                "topology={topology:?}: expected spill"
            );
            assert!(
                topn.spill_file_count_for_test() >= 2,
                "topology={topology:?}: expected multi-round spill"
            );
            assert_eq!(got, expected, "topology={topology:?}: output mismatch");
            assert!(
                stmt_disk.max_consumed() > 0,
                "topology={topology:?}: expected non-zero disk usage"
            );
            // Peak memory must stay well below total input size (~850 KB) thanks to backpressure.
            assert!(
                sess_mem.max_consumed() < 256 << 10,
                "topology={topology:?}: peak memory {} exceeded backpressure bound",
                sess_mem.max_consumed()
            );

            topn.close().await.unwrap();
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        });
    }
}

/// Tests Go's `TestKillSignalInTopN` (`topn_chunk_heap.go:163`): kill signal during `spill_heap`
/// aborts with `ErrQueryInterrupted` (`1317`).
#[test]
fn topn_kill_signal_during_spill_heap_returns_1317() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    let (chunks, _) = gen_chunks_and_expected(&fts, 2, 32, 64);

    rt.block_on(async move {
        let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
            build_topn_with_quota(chunks, &schema, 0, 32, 2, 32, 1 << 20, Some(pool));
        let err = test_kill_signal_in_top_n(&ctx, &mut topn)
            .await
            .expect_err("TestKillSignalInTopN must return ErrQueryInterrupted");
        assert_eq!(
            err.code(),
            1317,
            "expected 1317 QueryInterrupted, got: {err}"
        );
        assert_eq!(sess_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Tests `< 10%` threshold fallback to `8175` AND `tidb_enable_tmp_storage_on_oom = OFF -> 8175`.
#[test]
fn topn_below_10pct_and_oom_off_return_8175() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    let (chunks_a, _) = gen_chunks_and_expected(&fts, 10, 16, 64);
    let (chunks_b, _) = gen_chunks_and_expected(&fts, 40, 32, 180);

    rt.block_on(async move {
        // Subcase 1: external tracker holds 96% of 100 KB quota, TopN holds < 10% -> fallback 8175.
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) = build_topn_with_quota(
                chunks_a,
                &schema,
                0,
                100,
                2,
                16,
                100 << 10,
                Some(pool.clone()),
            );
            let ext = new_tracker(702, -1);
            ext.attach_to(&sess_mem).unwrap();
            ext.consume(96 << 10).unwrap();

            topn.open(&ctx).await.unwrap();
            let err = drain_topn(&ctx, &mut topn)
                .await
                .expect_err("TopN < 10% of quota must fall back to 8175");
            assert_eq!(err.code(), 8175, "expected 8175, got: {err}");
            assert!(!topn.is_spill_triggered_for_test());

            let _ = ext.replace_bytes_used(0);
            let _ = ext.detach();
            let _ = topn.close().await;
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 2: tidb_enable_tmp_storage_on_oom = OFF -> 8175 without spilling.
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
                build_topn_with_quota(chunks_b, &schema, 0, 200, 2, 32, 32 << 10, Some(pool));
            topn.set_enable_tmp_storage_on_oom_for_test(false);
            topn.open(&ctx).await.unwrap();
            let err = drain_topn(&ctx, &mut topn)
                .await
                .expect_err("OOM spill OFF must return 8175");
            assert_eq!(err.code(), 8175, "expected 8175, got: {err}");
            assert!(!topn.is_spill_triggered_for_test());

            let _ = topn.close().await;
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }
    });
}

/// Tests dropping `TopNExec` without `Close` after spilling (zero tracker / disk leak) and
/// dropping a `next()` future mid-execution (subsequent `next()` errors rather than replaying).
#[test]
fn topn_drop_without_close_and_dropped_next_future_guard() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    let (chunks_a, _) = gen_chunks_and_expected(&fts, 40, 32, 180);
    let (chunks_b, _) = gen_chunks_and_expected(&fts, 40, 32, 180);

    rt.block_on(async move {
        // Subcase 1: drop without Close after pulling 1 chunk from spilled TopN.
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) = build_topn_with_quota(
                chunks_a,
                &schema,
                0,
                200,
                2,
                32,
                32 << 10,
                Some(pool.clone()),
            );
            {
                topn.open(&ctx).await.unwrap();
                let mut req = new_first_chunk(&topn);
                topn.next(&ctx, &mut req).await.unwrap();
                assert!(req.num_rows() > 0);
                assert!(topn.is_spill_triggered_for_test());
                drop(topn);
            }
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 2: drop a `next()` future mid-await -> subsequent `next()` returns interrupted error.
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
                build_topn_with_quota(chunks_b, &schema, 0, 200, 2, 32, 32 << 10, Some(pool));
            topn.open(&ctx).await.unwrap();
            let mut req = new_first_chunk(&topn);

            // Poll `next()` once so it enters `fetch_chunks` and suspends at an `.await` point,
            // then drop the future immediately!
            {
                let fut = topn.next(&ctx, &mut req);
                tokio::pin!(fut);
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let poll_res = fut.as_mut().poll(&mut cx);
                assert!(
                    poll_res.is_pending(),
                    "expected first poll of spilled TopN::next to suspend on blocking offload"
                );
            }

            let err = topn
                .next(&ctx, &mut req)
                .await
                .expect_err("subsequent next() after dropped future must error");
            assert!(
                err.to_string().contains("interrupted"),
                "unexpected error: {err}"
            );

            topn.close().await.unwrap();
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }
    });
}

/// Tests `TopNOutputState::SpillOnlyOnce` end-to-end through `TopNExec::next()` when
/// `in_memory_then_spill_flag == false` and `offset > 0` (spill triggers on the final chunk of
/// Stage 1 so only 1 disk file exists and `fill_from_spill_only_once` must skip `offset` rows).
#[test]
fn topn_spill_only_once_via_next_with_offset() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    // 10 chunks * 32 rows = 320 rows (~70 KB). With offset=45, count=300 (total_limit=345) and
    // quota=55 KB, Stage 1 reads chunks until memory crosses 55 KB on chunk ~8-9; make it exact
    // with 6 chunks (~45 KB) and quota 40 KB so Stage 1 spills on the last chunk and Stage 2 has
    // 0 remaining chunks -> exactly 1 spilled disk file (`SpillOnlyOnce`).
    let (chunks, expected_all) = gen_chunks_and_expected(&fts, 6, 32, 180);

    rt.block_on(async move {
        let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
            build_topn_with_quota(chunks, &schema, 45, 200, 2, 32, 36 << 10, Some(pool));
        topn.open(&ctx).await.unwrap();
        let got = drain_topn(&ctx, &mut topn).await.unwrap();

        assert!(topn.is_spill_triggered_for_test());
        assert!(!topn.get_in_memory_then_spill_flag_for_test());
        assert_eq!(
            topn.spill_file_count_for_test(),
            1,
            "expected exactly 1 spilled file to exercise SpillOnlyOnce via next()"
        );
        assert_eq!(got, expected_all[45..]);

        topn.close().await.unwrap();
        assert_eq!(sess_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Tests true tied full sort keys, primary `DESC` with NULLs last, `Offset > total_rows` under
/// spill, and huge `Offset = u64::MAX - 5` (no `u64`/`isize` overflow panic or wrap).
#[test]
fn topn_spill_true_tied_keys_primary_desc_nulls_and_offset_past_end() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();

    // Build 40 chunks * 32 rows = 1,280 rows with only 6 distinct col0 values (incl. NULL),
    // sorting ONLY on `col0 DESC` (NULLs last in MySQL/TiDB DESC).
    let mut chunks = Vec::new();
    let mut all_keys: Vec<Option<i64>> = Vec::new();
    let pad = "t".repeat(180);
    for c in 0..40usize {
        let mut chk = chunk::new(&fts, 32, 32);
        for r in 0..32usize {
            let id = c * 32 + r;
            let k = if id % 6 == 0 {
                None
            } else {
                Some((id % 6) as i64)
            };
            let s = format!("tie-{id:05}-{pad}");
            match k {
                Some(v) => chk.append_int64(0, v),
                None => chk.append_null(0),
            }
            chk.append_string(1, s.as_bytes());
            all_keys.push(k);
        }
        chunks.push(chk);
    }
    // DESC order: Some(5) > Some(4) > ... > Some(1) > None (NULLs last).
    all_keys.sort_by(|a, b| match (a, b) {
        (Some(x), Some(y)) => y.cmp(x),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    });

    rt.block_on(async move {
        // Subcase 1: primary DESC with true full-key ties + NULLs last under multi-file spill.
        {
            let chunks_copy: Vec<Chunk> = chunks
                .iter()
                .map(|c| {
                    let mut cloned = chunk::new(&fts, c.num_rows(), c.num_rows());
                    cloned.append(c, 0, c.num_rows());
                    cloned
                })
                .collect();
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) = build_topn_with_quota(
                chunks_copy,
                &schema,
                50,
                1150,
                4,
                32,
                32 << 10,
                Some(pool.clone()),
            );
            // Override by_items to single key `col0 DESC` so ties are true full-key ties.
            topn.sort.by_items = vec![ByItems {
                expr: Expr::Column((*schema.columns[0]).clone()).into_ref(),
                desc: true,
            }];
            topn.open(&ctx).await.unwrap();
            let got = drain_topn(&ctx, &mut topn).await.unwrap();
            assert!(topn.is_spill_triggered_for_test());
            let got_keys: Vec<Option<i64>> = got.iter().map(|(k, _)| *k).collect();
            assert_eq!(got_keys, all_keys[50..1200]);
            // Verify NULLs appear strictly at the end of the DESC stream.
            assert!(got_keys.last().unwrap().is_none());

            topn.close().await.unwrap();
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 2: Offset > total_rows under spill returns 0 rows cleanly.
        {
            let chunks_copy: Vec<Chunk> = chunks
                .iter()
                .map(|c| {
                    let mut cloned = chunk::new(&fts, c.num_rows(), c.num_rows());
                    cloned.append(c, 0, c.num_rows());
                    cloned
                })
                .collect();
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) = build_topn_with_quota(
                chunks_copy,
                &schema,
                5000,
                100,
                2,
                32,
                32 << 10,
                Some(pool.clone()),
            );
            topn.open(&ctx).await.unwrap();
            let got = drain_topn(&ctx, &mut topn).await.unwrap();
            assert!(topn.is_spill_triggered_for_test());
            assert!(got.is_empty());

            topn.close().await.unwrap();
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 3: Huge `Offset = u64::MAX - 5, Count = 10` does not overflow or panic.
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) = build_topn_with_quota(
                chunks,
                &schema,
                u64::MAX - 5,
                10,
                2,
                32,
                32 << 10,
                Some(pool),
            );
            topn.open(&ctx).await.unwrap();
            let got = drain_topn(&ctx, &mut topn).await.unwrap();
            assert!(got.is_empty());

            topn.close().await.unwrap();
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }
    });
}

/// Tests `Apply` reopen (`open -> drain -> close -> open -> drain -> close`) AND reopen-without-
/// `close` (`open -> partial next -> open -> drain -> close`) under spill, verifying clean action
/// unbinding, tracker zeroing, and identical results across runs.
#[test]
fn topn_apply_reopen_and_reopen_without_close_under_spill() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    let (chunks, expected_all) = gen_chunks_and_expected(&fts, 45, 32, 180);

    rt.block_on(async move {
        let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
            build_topn_with_quota(chunks, &schema, 20, 200, 2, 32, 32 << 10, Some(pool));

        // Run 1: open -> drain -> close
        topn.open(&ctx).await.unwrap();
        let got1 = drain_topn(&ctx, &mut topn).await.unwrap();
        assert!(topn.is_spill_triggered_for_test());
        assert_eq!(got1, expected_all[20..220]);
        topn.close().await.unwrap();
        assert_eq!(sess_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);

        // Run 2 (Apply reopen): open -> partial next -> reopen WITHOUT close -> drain -> close
        topn.open(&ctx).await.unwrap();
        let mut req = new_first_chunk(&topn);
        topn.next(&ctx, &mut req).await.unwrap();
        assert!(req.num_rows() > 0);
        assert!(topn.is_spill_triggered_for_test());

        // Reopen immediately without calling close() first.
        topn.open(&ctx).await.unwrap();
        let got2 = drain_topn(&ctx, &mut topn).await.unwrap();
        assert!(topn.is_spill_triggered_for_test());
        assert_eq!(got2, expected_all[20..220]);
        topn.close().await.unwrap();
        assert_eq!(sess_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Regression test for audit finding H4: once `TopNExec` reaches `Done`, `SpillOnlyOnce`, or
/// `MultiWayMerge` (or when `Count == 0` under a tiny quota `< 10` bytes), its `TopNSpillAction`
/// is retired and unbound so a parent operator exceeding quota receives `8175` instead of being
/// silently suppressed.
#[test]
fn topn_retired_action_does_not_suppress_parent_8175_and_count_zero() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    let (chunks_a, _) = gen_chunks_and_expected(&fts, 4, 16, 64);
    let (chunks_b, _) = gen_chunks_and_expected(&fts, 40, 32, 180);

    rt.block_on(async move {
        // Subcase 1: Count == 0 under tiny quota (8 bytes, where quota / 10 == 0).
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
                build_topn_with_quota(chunks_a, &schema, 0, 0, 2, 16, 8, Some(pool.clone()));
            topn.open(&ctx).await.unwrap();
            let got = drain_topn(&ctx, &mut topn).await.unwrap();
            assert!(got.is_empty());

            // Parent operator exceeds quota -> MUST get 8175, never swallowed by retired TopNSpillAction.
            let parent = new_tracker(705, -1);
            parent.attach_to(&sess_mem).unwrap();
            let err = parent
                .consume(64)
                .expect_err("parent OOM after Count==0 TopN must trigger 8175");
            assert_eq!(err.code(), 8175, "expected 8175, got: {err}");

            let _ = parent.replace_bytes_used(0);
            let _ = parent.detach_without_resetting_killer();
            let _ = topn.close().await;
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 2: Spilled TopN enters MultiWayMerge -> parent operator exceeding quota gets 8175.
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
                build_topn_with_quota(chunks_b, &schema, 10, 200, 2, 32, 32 << 10, Some(pool));
            topn.open(&ctx).await.unwrap();
            let mut req = new_first_chunk(&topn);
            topn.next(&ctx, &mut req).await.unwrap();
            assert!(req.num_rows() > 0);
            assert!(topn.is_spill_triggered_for_test());

            // TopN is now streaming from disk; its spill action must already be retired so a
            // parent operator exceeding quota hits 8175 immediately.
            let parent = new_tracker(706, -1);
            parent.attach_to(&sess_mem).unwrap();
            let err = parent
                .consume(64 << 10)
                .expect_err("parent OOM while TopN streams from disk must trigger 8175");
            assert_eq!(err.code(), 8175, "expected 8175, got: {err}");

            let _ = parent.replace_bytes_used(0);
            let _ = parent.detach_without_resetting_killer();
            let _ = topn.close().await;
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }
    });
}

/// Tests disk quota exceeded (`"Out Of Quota For Local Temporary Space!"`) AND
/// `tidb_mem_oom_action = LOG` (`LogOnExceed` -> logs `8001` without aborting when TopN is below
/// the 10% spill threshold).
#[test]
fn topn_disk_quota_exceeded_and_oom_log_action_8001() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    struct QuotaErrAction {
        base: BaseOOMAction,
    }
    impl ActionOnExceed for QuotaErrAction {
        fn action(&self, _t: &Arc<Tracker>) -> Result<(), Error> {
            Err(Error::plain("Out Of Quota For Local Temporary Space!"))
        }
        fn set_fallback(&self, a: Option<ActionRef>) {
            self.base.set_fallback(a);
        }
        fn get_fallback(&self) -> Option<ActionRef> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            0
        }
        fn set_finished(&self) {
            self.base.set_finished();
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();
    let (chunks_a, _) = gen_chunks_and_expected(&fts, 40, 32, 180);
    let (chunks_b, expected_b) = gen_chunks_and_expected(&fts, 10, 16, 64);

    rt.block_on(async move {
        // Subcase 1: tiny 512 B disk quota -> returns "Out Of Quota For Local Temporary Space!".
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) = build_topn_with_quota(
                chunks_a,
                &schema,
                0,
                300,
                2,
                32,
                32 << 10,
                Some(pool.clone()),
            );
            stmt_disk.set_bytes_limit(512);
            stmt_disk.set_action_on_exceed(Some(Arc::new(QuotaErrAction {
                base: BaseOOMAction::default(),
            })));

            topn.open(&ctx).await.unwrap();
            let err = drain_topn(&ctx, &mut topn)
                .await
                .expect_err("must fail when disk quota is exceeded");
            assert!(
                err.to_string()
                    .contains("Out Of Quota For Local Temporary Space!"),
                "unexpected error: {err}"
            );
            topn.close().await.unwrap();
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 2: `LogOnExceed` (tidb_mem_oom_action = LOG) when TopN is < 10% of quota logs
        // and succeeds without returning 8175.
        {
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
                build_topn_with_quota(chunks_b, &schema, 0, 100, 2, 16, 100 << 10, Some(pool));
            let logged = Arc::new(AtomicBool::new(false));
            let logged_hook = Arc::clone(&logged);
            let log_action = LogOnExceed::new(77);
            log_action.set_log_hook(Some(Arc::new(move |_conn_id| {
                logged_hook.store(true, Ordering::SeqCst);
            })));
            sess_mem.set_action_on_exceed(Some(log_action));

            let ext = new_tracker(707, -1);
            ext.attach_to(&sess_mem).unwrap();
            ext.consume(96 << 10).unwrap();

            topn.open(&ctx).await.unwrap();
            let got = drain_topn(&ctx, &mut topn).await.unwrap();
            assert_eq!(got, expected_b[..100]);
            assert!(
                logged.load(Ordering::SeqCst),
                "expected LogOnExceed fallback hook to fire"
            );

            let _ = ext.replace_bytes_used(0);
            let _ = ext.detach();
            topn.close().await.unwrap();
            assert_eq!(sess_mem.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }
    });
}

/// Regression tests for audit findings H1/H2/H3:
/// 1. Stage-2 worker hitting `8175` (with `concurrency = 1` AND `concurrency = 4`) returns cleanly
///    with zero deadlock on `tx.send` / `syncer.wait()`.
/// 2. `KILL QUERY` (`1317`) arriving mid-Stage-2 workers terminates promptly and cleans up.
/// 3. Dropping `next()` mid-`BlockingPool` spill and immediately calling `close()` awaits
///    `wait_for_in_spilling_finish()` before detaching trackers.
#[test]
fn topn_stage2_worker_error_kill_and_concurrent_close_while_spilling() {
    let _oom_on = crate::testutil::TMP_STORAGE_OOM_LOCK.blocking_read();
    struct HookedChunkSource {
        base: BaseExecutorV2,
        chunks: Vec<Chunk>,
        idx: usize,
        when: Box<dyn Fn(usize) -> bool + Send + Sync>,
        hook: Option<Box<dyn Fn() + Send + Sync>>,
    }

    #[async_trait::async_trait]
    impl Executor for HookedChunkSource {
        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
            self.idx = 0;
            Ok(())
        }
        async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
            req.reset();
            if (self.when)(self.idx)
                && let Some(h) = self.hook.take()
            {
                h();
            }
            if self.idx >= self.chunks.len() {
                return Ok(());
            }
            let src = &self.chunks[self.idx];
            self.idx += 1;
            req.append(src, 0, src.num_rows());
            Ok(())
        }
        async fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 4,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let (fts, schema) = two_col_schema();

    rt.block_on(async move {
        // Subcase 1: Stage-2 worker OOM (`8175`) with concurrency = 1 AND concurrency = 4.
        for concurrency in [1isize, 4] {
            let (chunks, _) = gen_chunks_and_expected(&fts, 60, 32, 180);
            let mut vars = SessionVars::new(Box::new(NoGlobals));
            vars.init_chunk_size = 32;
            vars.max_chunk_size = 32;
            vars.executor_concurrency = concurrency as i64;
            let killer = SqlKiller::new();
            killer.conn_id.store(88, Ordering::SeqCst);

            let quota = 128 << 10;
            let sess_root = new_tracker(LabelForSession, quota);
            sess_root
                .is_root_tracker_of_sess
                .store(true, Ordering::SeqCst);
            sess_root.session_id.store(88, Ordering::SeqCst);
            sess_root.set_killer(Some(Arc::clone(&killer)));
            sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 88)));

            let stmt_mem = new_tracker(LabelForSQLText, -1);
            stmt_mem.attach_to(&sess_root).unwrap();
            let stmt_disk = new_tracker(LabelForSQLText, -1);
            let mut stmt_ctx = new_stmt_ctx();
            stmt_ctx.mem_tracker = Some(Arc::clone(&stmt_mem));
            stmt_ctx.disk_tracker = Some(Arc::clone(&stmt_disk));
            let cancel = tidb_runtime::cancel::KillCancel::with_conn_id(
                killer.signal_handle(),
                killer.conn_id_handle(),
            );
            let mut ctx = ExecCtx::with_killer(Arc::new(stmt_ctx), Arc::clone(&killer), cancel);
            ctx.pool = Some(pool.clone());

            // External tracker waits until Stage 1's main-heap spill finishes (`stmt_disk > 0`,
            // TopN memory freed back to 0), then consumes 124 KB of the 128 KB quota so the very
            // next Stage-2 worker `chunks_mut().add(chk)` (~7 KB < 12.8 KB = 10%) hits `8175`.
            let ext = new_tracker(708, -1);
            ext.attach_to(&sess_root).unwrap();
            let ext_hook = Arc::clone(&ext);
            let disk_check = Arc::clone(&stmt_disk);
            let src = Box::new(HookedChunkSource {
                base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 1, Vec::new()),
                chunks,
                idx: 0,
                when: Box::new(move |_| disk_check.max_consumed() > 0),
                hook: Some(Box::new(move || {
                    let _ = ext_hook.consume(124 << 10);
                })),
            });
            let by_items = vec![ByItems {
                expr: Expr::Column((*schema.columns[0]).clone()).into_ref(),
                desc: false,
            }];
            let sort = new_sort_exec(
                new_base_executor(&vars, &killer, Some(schema.clone()), 2, vec![src]),
                by_items,
                schema.clone(),
                tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
                quota,
                concurrency as i64,
            );
            let limit = PhysicalLimit {
                offset: 0,
                count: 1000,
                ..PhysicalLimit::default()
            };
            let mut topn = new_top_n_exec(sort, limit, concurrency);
            topn.open(&ctx).await.unwrap();

            let err = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                drain_topn(&ctx, &mut topn),
            )
            .await
            .expect("Stage-2 worker error must not deadlock")
            .expect_err("Stage-2 worker OOM must return 8175");
            assert_eq!(
                err.code(),
                8175,
                "concurrency={concurrency}: expected 8175, got: {err}"
            );

            let _ = ext.replace_bytes_used(0);
            let _ = ext.detach_without_resetting_killer();
            let _ = topn.close().await;
            assert_eq!(sess_root.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 2: `KILL QUERY` (1317) mid-Stage-2 workers terminates promptly without deadlock.
        {
            let (chunks, _) = gen_chunks_and_expected(&fts, 60, 32, 180);
            let mut vars = SessionVars::new(Box::new(NoGlobals));
            vars.init_chunk_size = 32;
            vars.max_chunk_size = 32;
            vars.executor_concurrency = 4;
            let killer = SqlKiller::new();
            killer.conn_id.store(89, Ordering::SeqCst);

            let quota = 32 << 10;
            let sess_root = new_tracker(LabelForSession, quota);
            sess_root
                .is_root_tracker_of_sess
                .store(true, Ordering::SeqCst);
            sess_root.session_id.store(89, Ordering::SeqCst);
            sess_root.set_killer(Some(Arc::clone(&killer)));
            sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 89)));

            let stmt_mem = new_tracker(LabelForSQLText, -1);
            stmt_mem.attach_to(&sess_root).unwrap();
            let stmt_disk = new_tracker(LabelForSQLText, -1);
            let mut stmt_ctx = new_stmt_ctx();
            stmt_ctx.mem_tracker = Some(Arc::clone(&stmt_mem));
            stmt_ctx.disk_tracker = Some(Arc::clone(&stmt_disk));
            let cancel = tidb_runtime::cancel::KillCancel::with_conn_id(
                killer.signal_handle(),
                killer.conn_id_handle(),
            );
            let mut ctx = ExecCtx::with_killer(Arc::new(stmt_ctx), Arc::clone(&killer), cancel);
            ctx.pool = Some(pool.clone());

            let killer_hook = Arc::clone(&killer);
            let src = Box::new(HookedChunkSource {
                base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 1, Vec::new()),
                chunks,
                idx: 0,
                when: Box::new(|idx| idx == 20),
                hook: Some(Box::new(move || {
                    killer_hook.send_kill_signal(QueryInterrupted);
                })),
            });
            let by_items = vec![ByItems {
                expr: Expr::Column((*schema.columns[0]).clone()).into_ref(),
                desc: false,
            }];
            let sort = new_sort_exec(
                new_base_executor(&vars, &killer, Some(schema.clone()), 2, vec![src]),
                by_items,
                schema.clone(),
                tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
                quota,
                4,
            );
            let limit = PhysicalLimit {
                offset: 0,
                count: 500,
                ..PhysicalLimit::default()
            };
            let mut topn = new_top_n_exec(sort, limit, 4);
            topn.open(&ctx).await.unwrap();

            let err = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                drain_topn(&ctx, &mut topn),
            )
            .await
            .expect("KILL QUERY mid-Stage-2 must not deadlock")
            .expect_err("KILL QUERY must return 1317");
            assert_eq!(err.code(), 1317, "expected 1317, got: {err}");

            let _ = topn.close().await;
            assert_eq!(sess_root.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }

        // Subcase 3: Concurrent `close()` and `drop()` immediately after dropping a `next()` future
        // that spawned an active `BlockingPool` spill (`wait_for_in_spilling_finish` + shared `FinalDetach`).
        let closed_ok = AtomicUsize::new(0);
        for use_close in [true, false] {
            let (chunks, _) = gen_chunks_and_expected(&fts, 60, 32, 180);
            let (mut topn, ctx, sess_mem, _stmt_mem, stmt_disk) =
                build_topn_with_quota(chunks, &schema, 0, 500, 4, 32, 32 << 10, Some(pool.clone()));
            topn.open(&ctx).await.unwrap();
            let mut req = new_first_chunk(&topn);
            {
                let fut = topn.next(&ctx, &mut req);
                tokio::pin!(fut);
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let _ = fut.as_mut().poll(&mut cx);
            }
            if use_close {
                topn.close().await.unwrap();
                assert_eq!(sess_mem.bytes_consumed(), 0);
                assert_eq!(stmt_disk.bytes_consumed(), 0);
            } else {
                drop(topn);
                // Yield briefly so any in-flight BlockingPool spill job drops its FinalDetach share.
                for _ in 0..50 {
                    if sess_mem.bytes_consumed() == 0 && stmt_disk.bytes_consumed() == 0 {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                assert_eq!(sess_mem.bytes_consumed(), 0);
                assert_eq!(stmt_disk.bytes_consumed(), 0);
            }
            closed_ok.fetch_add(1, Ordering::SeqCst);
        }
        assert_eq!(closed_ok.load(Ordering::SeqCst), 2);
    });
}
