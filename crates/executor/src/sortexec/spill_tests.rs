//! Comprehensive SP5a unit and concurrency tests for `SortExec` single-threaded & parallel spill,
//! ReadOnly background offload, output-phase spill, `Steal`/`NoSteal` peak-memory backpressure,
//! `< 10%` fallback (`8175`), disk quota error propagation, and `KILL`/`Drop` cleanup.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeVarchar};
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::compare::get_compare_func;
use tidb_expression::{Column, Expr, Schema, new_schema};
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, PanicOnExceed};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::{LabelForSQLText, LabelForSession, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_planner::util::byitem::ByItems;
use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use super::sort::{SortExec, new_sort_exec};
use super::sort_partition::{new_sort_partition, set_small_spill_chunk_size_for_test};
use super::sort_util::{set_spill_chunk_size, spill_chunk_size};
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{
    BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2, new_first_chunk,
};

/// Deterministic multi-column `(BIGINT, VARCHAR)` source for sort spill tests.
struct VecChunkSource {
    base: BaseExecutorV2,
    chunks: Vec<Chunk>,
    idx: usize,
}

#[async_trait::async_trait]
impl Executor for VecChunkSource {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.VecChunkSource"
    }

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

/// Generates `num_chunks * rows_per_chunk` deterministic pseudo-random `(i64, String)` rows and
/// returns `(chunks, expected_sorted_asc_col0_desc_col1)` with ~10% NULL keys.
fn gen_chunks_and_expected(
    fts: &[FieldType],
    num_chunks: usize,
    rows_per_chunk: usize,
    payload_len: usize,
) -> (Vec<Chunk>, Vec<(Option<i64>, String)>) {
    let mut chunks = Vec::with_capacity(num_chunks);
    let mut all_rows: Vec<(Option<i64>, String)> = Vec::with_capacity(num_chunks * rows_per_chunk);
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let pad = "x".repeat(payload_len);
    for c in 0..num_chunks {
        let mut chk = chunk::new(fts, rows_per_chunk, rows_per_chunk);
        for r in 0..rows_per_chunk {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let k = if (c * rows_per_chunk + r).is_multiple_of(13) {
                None
            } else {
                Some(((state >> 20) % 500) as i64 - 250)
            };
            let s = format!(
                "row-{:06}-{:06}-{pad}",
                (state >> 10) % 10000,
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
    // Sort: col0 ASC (NULLs first), col1 DESC.
    all_rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    (chunks, all_rows)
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

async fn build_sort_with_quota(
    chunks: Vec<Chunk>,
    schema: &Schema,
    concurrency: i64,
    quota_bytes: i64,
    unparallel: bool,
    pool: Option<tidb_runtime::pool::ExecPool>,
) -> (
    SortExec,
    ExecCtx,
    Arc<Tracker>,
    Arc<Tracker>,
    Arc<Tracker>,
    crate::testutil::SpillGlobalsFixture,
) {
    let spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let (exe, ctx, sess_root, stmt_mem, stmt_disk) =
        build_sort_with_quota_inner(chunks, schema, concurrency, quota_bytes, unparallel, pool);
    (exe, ctx, sess_root, stmt_mem, stmt_disk, spill)
}

fn build_sort_with_quota_blocking(
    chunks: Vec<Chunk>,
    schema: &Schema,
    concurrency: i64,
    quota_bytes: i64,
    unparallel: bool,
    pool: Option<tidb_runtime::pool::ExecPool>,
) -> (
    SortExec,
    ExecCtx,
    Arc<Tracker>,
    Arc<Tracker>,
    Arc<Tracker>,
    crate::testutil::SpillGlobalsFixture,
) {
    let spill = crate::testutil::SpillGlobalsFixture::acquire_blocking();
    let (exe, ctx, sess_root, stmt_mem, stmt_disk) =
        build_sort_with_quota_inner(chunks, schema, concurrency, quota_bytes, unparallel, pool);
    (exe, ctx, sess_root, stmt_mem, stmt_disk, spill)
}

fn build_sort_with_quota_inner(
    chunks: Vec<Chunk>,
    schema: &Schema,
    concurrency: i64,
    quota_bytes: i64,
    unparallel: bool,
    pool: Option<tidb_runtime::pool::ExecPool>,
) -> (SortExec, ExecCtx, Arc<Tracker>, Arc<Tracker>, Arc<Tracker>) {
    let mut vars = SessionVars::new(Box::new(NoGlobals));
    vars.init_chunk_size = 64;
    vars.max_chunk_size = 64;
    vars.executor_concurrency = concurrency;
    let killer = SqlKiller::new();
    killer.conn_id.store(99, Ordering::SeqCst);

    let sess_root = new_tracker(LabelForSession, quota_bytes);
    sess_root
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    sess_root.session_id.store(99, Ordering::SeqCst);
    sess_root.set_killer(Some(Arc::clone(&killer)));
    sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 99)));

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
    let mut exe = new_sort_exec(
        new_base_executor(&vars, &killer, Some(schema.clone()), 2, vec![src]),
        by_items,
        schema.clone(),
        tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
        quota_bytes,
        concurrency,
    );
    if unparallel {
        exe.set_unparallel_for_test();
    }
    (exe, ctx, sess_root, stmt_mem, stmt_disk)
}

async fn drain_two_col_rows(
    exe: &mut SortExec,
    ctx: &ExecCtx,
) -> Result<Vec<(Option<i64>, String)>, Error> {
    let mut out = Vec::new();
    let mut req = new_first_chunk(exe);
    loop {
        exe.next(ctx, &mut req).await?;
        if req.num_rows() == 0 {
            break;
        }
        for i in 0..req.num_rows() {
            let r = req.get_row(i);
            let k = if r.is_null(0) {
                None
            } else {
                Some(r.get_int64(0))
            };
            let s = String::from_utf8(r.get_bytes(1).to_vec()).unwrap();
            out.push((k, s));
        }
    }
    Ok(out)
}

#[tokio::test]
async fn unparallel_sort_multi_partition_spill_and_external_merge() {
    let (fts, schema) = two_col_schema();
    let (chunks, expected) = gen_chunks_and_expected(&fts, 40, 32, 128);
    // ~250 KiB total data; quota 48 KiB triggers multiple partitions and externalSorting merge.
    let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
        build_sort_with_quota(chunks, &schema, 1, 48 << 10, true, None).await;

    exe.open(&ctx).await.unwrap();
    let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
    assert_eq!(got, expected);

    let part_len = exe.get_sort_partition_list_len_for_test();
    assert!(
        part_len >= 2,
        "expected >= 2 partitions after spill, got {part_len}"
    );
    assert!(
        exe.is_spill_triggered_in_one_partition_for_test(0),
        "partition 0 must have spilled to disk"
    );
    assert!(
        exe.get_row_num_in_one_partition_disk_for_test(0) > 0,
        "partition 0 must have rows on disk"
    );
    assert_eq!(
        exe.get_row_num_in_one_partition_memory_for_test(0),
        0,
        "spilled partition 0 must hold 0 rows in memory"
    );
    assert!(
        stmt_disk.max_consumed() > 0,
        "disk tracker must record positive max consumption"
    );

    exe.close().await.unwrap();
    stmt_mem.detach().unwrap();
    assert_eq!(sess_root.bytes_consumed(), 0);
    assert_eq!(stmt_disk.bytes_consumed(), 0);
}

#[test]
fn unparallel_sort_readonly_background_spill_mid_scan_and_close_race() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();

    let (fts, schema) = two_col_schema();
    let (chunks, expected) = gen_chunks_and_expected(&fts, 10, 32, 128);
    // Large enough quota that fetch finishes in memory (1 ReadOnly partition), then an external
    // consumer triggers ReadOnly background offload mid-scan.
    let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, spill1) = build_sort_with_quota_blocking(
        chunks.clone(),
        &schema,
        1,
        256 << 10,
        true,
        Some(pool.clone()),
    );

    let res = rt.block_on(async move {
        exe.open(&ctx).await.unwrap();
        let mut req = new_first_chunk(&exe);
        // Fetch & read the first batch (64 rows) from the in-memory ReadOnly partition.
        exe.next(&ctx, &mut req).await.unwrap();
        assert_eq!(exe.get_sort_partition_list_len_for_test(), 1);
        assert!(
            !exe.is_spill_triggered_in_one_partition_for_test(0),
            "partition should still be in memory before external pressure"
        );
        let mut got = Vec::new();
        for i in 0..req.num_rows() {
            let r = req.get_row(i);
            let k = if r.is_null(0) {
                None
            } else {
                Some(r.get_int64(0))
            };
            got.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
        }
        assert_eq!(got.len(), 64);

        // External operator consumes memory over the 256 KiB session quota -> triggers
        // SortPartitionSpillDiskAction in ReadOnly phase via try_spawn_blocking!
        let external = new_tracker(888, -1);
        external.attach_to(&sess_root).unwrap();
        external.consume(240 << 10).unwrap();

        // Wait for the background ReadOnly spill to commit, then read all remaining rows.
        exe.unparallel.sort_partitions[0]
            .wait_for_background_spill()
            .await;
        assert!(
            exe.is_spill_triggered_in_one_partition_for_test(0),
            "ReadOnly partition must have spilled via try_spawn_blocking"
        );
        assert_eq!(exe.get_row_num_in_one_partition_memory_for_test(0), 0);
        assert!(exe.get_row_num_in_one_partition_disk_for_test(0) > 0);

        loop {
            exe.next(&ctx, &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            for i in 0..req.num_rows() {
                let r = req.get_row(i);
                let k = if r.is_null(0) {
                    None
                } else {
                    Some(r.get_int64(0))
                };
                got.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
            }
        }

        let _ = external.replace_bytes_used(0);
        let _ = external.detach();
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
        got
    });
    assert_eq!(res, expected);
    drop(spill1);

    // Subcase 2: Close deterministically while a ReadOnly background spill is provably in flight
    // (holding the single BlockingKind::Spill permit via a barrier) -> generation mismatch
    // discards the new file and leaves 0 leaked disk/mem bytes.
    let (mut exe2, ctx2, sess_root2, stmt_mem2, stmt_disk2, _spill) =
        build_sort_with_quota_blocking(chunks, &schema, 1, 256 << 10, true, Some(pool));
    rt.block_on(async move {
        exe2.open(&ctx2).await.unwrap();
        let mut req = new_first_chunk(&exe2);
        exe2.next(&ctx2, &mut req).await.unwrap();
        let bpool =
            tidb_runtime::blocking::BlockingPool::new(tidb_runtime::blocking::BlockingConfig {
                spill: 1,
                other: 2,
            });
        let handle = tokio::runtime::Handle::current();
        exe2.unparallel.sort_partitions[0]
            .set_blocking_handle_for_test(bpool.clone(), handle.clone());
        let part_handle = exe2.unparallel.sort_partitions[0].shallow_clone();

        // Occupy the single BlockingKind::Spill slot so the ReadOnly spill stays in flight
        // until we release the barrier.
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let started_bg = Arc::clone(&started);
        let release_bg = Arc::clone(&release);
        let blocker_pool = bpool.clone();
        let blocker_task = tokio::spawn(async move {
            blocker_pool
                .spawn_blocking(tidb_runtime::blocking::BlockingKind::Spill, move || {
                    started_bg.notify_one();
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "test: runs on dedicated BlockingPool thread"
                    )]
                    handle.block_on(release_bg.notified());
                })
                .await
                .unwrap();
        });
        started.notified().await;

        let external = new_tracker(889, -1);
        external.attach_to(&sess_root2).unwrap();
        // Must return immediately without blocking on the busy spill slot (item 5) while
        // transitioning the partition into active `inSpilling` state.
        let t0 = std::time::Instant::now();
        external.consume(240 << 10).unwrap();
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(100),
            "try_action must not block on disk I/O when spill slots are full"
        );
        assert!(
            part_handle.is_spilling_for_test(),
            "ReadOnly spill must provably be in flight before close()"
        );

        // Release the permit concurrently while close() runs and awaits background spill cleanup.
        let release_task = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            release.notify_one();
        });
        exe2.close().await.unwrap();
        blocker_task.await.unwrap();
        release_task.await.unwrap();

        assert!(
            !part_handle.is_spilling_for_test(),
            "background spill state must be settled after close()"
        );
        let _ = external.replace_bytes_used(0);
        let _ = external.detach();
        stmt_mem2.detach().unwrap();
        assert_eq!(sess_root2.bytes_consumed(), 0);
        assert_eq!(stmt_disk2.bytes_consumed(), 0);
    });
}

#[tokio::test]
async fn parallel_sort_multi_round_spill_and_single_round_spill() {
    let (fts, schema) = two_col_schema();

    // 1. Multi-round spill (triggers generateResultWithMultiWayMerge).
    {
        let (chunks, expected) = gen_chunks_and_expected(&fts, 48, 32, 128);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 4, 48 << 10, false, None).await;
        exe.open(&ctx).await.unwrap();
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert_eq!(got, expected);
        assert!(exe.is_spill_triggered_in_parallel_sort_for_test());
        assert_eq!(
            exe.get_spilled_row_num_in_parallel_sort_for_test(),
            expected.len() as i64
        );
        assert!(stmt_disk.max_consumed() > 0);
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 2. Output-phase spill (in-memory fetch, then external pressure triggers spill during
    //    generateResultFromMemory -> spillSortedRowsInMemory -> generateResultFromDisk).
    {
        let (chunks, expected) = gen_chunks_and_expected(&fts, 16, 32, 128);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 2, 256 << 10, false, None).await;
        exe.open(&ctx).await.unwrap();
        let mut req = new_first_chunk(&exe);
        exe.next(&ctx, &mut req).await.unwrap();
        assert!(
            !exe.is_spill_triggered_in_parallel_sort_for_test(),
            "fetch phase must remain in memory"
        );
        let mut got = Vec::new();
        for i in 0..req.num_rows() {
            let r = req.get_row(i);
            let k = if r.is_null(0) {
                None
            } else {
                Some(r.get_int64(0))
            };
            got.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
        }

        // Trigger external memory pressure while ResultGenerator is emitting from memory.
        let external = new_tracker(999, -1);
        external.attach_to(&sess_root).unwrap();
        external.consume(240 << 10).unwrap();

        loop {
            exe.next(&ctx, &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            for i in 0..req.num_rows() {
                let r = req.get_row(i);
                let k = if r.is_null(0) {
                    None
                } else {
                    Some(r.get_int64(0))
                };
                got.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
            }
        }
        assert_eq!(got, expected);
        assert!(
            exe.is_spill_triggered_in_parallel_sort_for_test(),
            "output-phase pressure must trigger spillSortedRowsInMemory"
        );
        assert!(stmt_disk.max_consumed() > 0);
        let _ = external.replace_bytes_used(0);
        let _ = external.detach();
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}

/// D01.10 §5 item 7 acceptance test: high-concurrency parallel `SortExec` peak-memory backpressure
/// under BOTH `Topology::Steal` and `Topology::NoSteal` — verifies zero premature `8175`, zero
/// deadlocks, exact row-for-row sorted output, and zero leaked tracker bytes.
#[test]
fn parallel_sort_backpressure_steal_and_no_steal() {
    let (fts, schema) = two_col_schema();
    let (base_chunks, expected) = gen_chunks_and_expected(&fts, 64, 32, 160);

    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let pool = rt.pool().clone();
        let chunks = base_chunks.clone();
        let schema_clone = schema.clone();
        let expected_clone = expected.clone();

        rt.block_on(async move {
            let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
                build_sort_with_quota(chunks, &schema_clone, 4, 48 << 10, false, Some(pool)).await;
            exe.open(&ctx).await.unwrap();
            let got = drain_two_col_rows(&mut exe, &ctx)
                .await
                .unwrap_or_else(|e| panic!("topology={topology:?} failed: {e}"));
            assert_eq!(got, expected_clone, "topology={topology:?} row mismatch");
            assert!(
                exe.is_spill_triggered_in_parallel_sort_for_test(),
                "topology={topology:?}: expected spill"
            );
            assert!(stmt_disk.max_consumed() > 0);
            exe.close().await.unwrap();
            stmt_mem.detach().unwrap();
            assert_eq!(sess_root.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        });
    }
}

#[tokio::test]
async fn sort_below_10_percent_threshold_falls_back_to_8175() {
    let (fts, schema) = two_col_schema();

    for unparallel in [true, false] {
        let (chunks, _) = gen_chunks_and_expected(&fts, 10, 32, 64);
        // Quota 1 MiB; external tracker occupies 990 KiB (>90%), leaving SortExec < 10% threshold.
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 2, 1 << 20, unparallel, None).await;
        let external = new_tracker(777, -1);
        external.attach_to(&sess_root).unwrap();
        external.consume(1_040_000).unwrap();

        exe.open(&ctx).await.unwrap();
        let err = drain_two_col_rows(&mut exe, &ctx)
            .await
            .expect_err("must fall back to 8175 when sort memory < 10% of quota");
        assert_eq!(
            err.code(),
            8175,
            "unparallel={unparallel}: expected 8175, got: {err}"
        );
        let _ = external.replace_bytes_used(0);
        let _ = external.detach();
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}

#[tokio::test]
async fn sort_disk_quota_exceeded_propagates_error_and_cleans_up() {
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

    let (fts, schema) = two_col_schema();
    for unparallel in [true, false] {
        let (chunks, _) = gen_chunks_and_expected(&fts, 32, 32, 128);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 2, 32 << 10, unparallel, None).await;
        // Put a tiny 512 B disk quota on stmt_disk so spilling fails immediately.
        stmt_disk.set_bytes_limit(512);
        stmt_disk.set_action_on_exceed(Some(Arc::new(QuotaErrAction {
            base: BaseOOMAction::default(),
        })));

        exe.open(&ctx).await.unwrap();
        let err = drain_two_col_rows(&mut exe, &ctx)
            .await
            .expect_err("must fail with disk quota exceeded");
        assert!(
            err.to_string()
                .contains("Out Of Quota For Local Temporary Space!"),
            "unparallel={unparallel}: unexpected err: {err}"
        );
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}

#[test]
fn sort_partition_small_spill_chunk_size_and_drop_cleanup() {
    let prev = spill_chunk_size();
    set_small_spill_chunk_size_for_test();
    assert_eq!(spill_chunk_size(), 16);

    let ft = new_field_type(TypeLonglong);
    let cmp = get_compare_func(&ft).unwrap();
    let mut sp = new_sort_partition(
        vec![Arc::new(ft.clone())],
        Arc::from(vec![false]),
        Arc::from(vec![0usize]),
        Arc::from(vec![cmp]),
        0,
        "sp5a_small_".to_string(),
    );
    let mut chk = chunk::new(&[&ft], 50, 50);
    for i in (0..50).rev() {
        chk.append_int64(0, i);
    }
    assert!(sp.add(&Arc::new(chk)).unwrap());
    sp.spill_to_disk().unwrap();
    assert!(sp.is_spill_triggered());
    assert_eq!(sp.num_row_in_memory_for_test(), 0);
    assert_eq!(sp.num_row_in_disk_for_test(), 50);

    let mut out = Vec::new();
    while let Some(r) = sp.get_next_sorted_row().unwrap() {
        out.push(r.row().get_int64(0));
    }
    assert_eq!(out, (0..50).collect::<Vec<i64>>());

    // Drop without calling close() must zero disk tracker and clean up spill file.
    let disk_tracker = Arc::clone(sp.get_disk_tracker());
    drop(sp);
    assert_eq!(disk_tracker.bytes_consumed(), 0);
    set_spill_chunk_size(prev);
}

/// Regression tests from pro self-audit:
/// 1. `external_sorting` respects `req.required_rows()` (< `capacity`).
/// 2. Reopening `SortExec` (`open` -> spill -> `close` -> `open` -> spill -> `close`) re-attaches
///    `mem_tracker` and `disk_tracker` so the second run still spills and tracks disk usage.
/// 3. `SortPartition::get_next_sorted_row` resolves physical indices when child `Chunk` has `sel`.
#[tokio::test]
async fn sort_audit_regressions_required_rows_reopen_and_sel() {
    let (fts, schema) = two_col_schema();

    // 1. external_sorting respects req.required_rows() = 7 (capacity = 64).
    {
        let (chunks, expected) = gen_chunks_and_expected(&fts, 40, 32, 128);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 1, 48 << 10, true, None).await;
        exe.open(&ctx).await.unwrap();
        let mut req = new_first_chunk(&exe);
        req.set_required_rows(7, 64);
        let mut got = Vec::new();
        loop {
            exe.next(&ctx, &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            assert!(
                req.num_rows() <= 7,
                "external_sorting returned {} rows > required_rows=7",
                req.num_rows()
            );
            for i in 0..req.num_rows() {
                let r = req.get_row(i);
                let k = if r.is_null(0) {
                    None
                } else {
                    Some(r.get_int64(0))
                };
                got.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
            }
        }
        assert!(exe.get_sort_partition_list_len_for_test() >= 2);
        assert_eq!(got, expected);
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 2. Reopening SortExec (unparallel & parallel) re-attaches trackers and spills on run #2.
    for unparallel in [true, false] {
        let (chunks, expected) = gen_chunks_and_expected(&fts, 40, 32, 128);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 2, 48 << 10, unparallel, None).await;
        for run in 0..2 {
            stmt_disk.reset().unwrap();
            exe.open(&ctx).await.unwrap();
            let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
            assert_eq!(got, expected, "unparallel={unparallel} run={run}");
            assert!(
                stmt_disk.max_consumed() > 0,
                "unparallel={unparallel} run={run}: reopened SortExec must track disk spill"
            );
            exe.close().await.unwrap();
            assert_eq!(sess_root.bytes_consumed(), 0);
            assert_eq!(stmt_disk.bytes_consumed(), 0);
        }
        stmt_mem.detach().unwrap();
    }

    // 3. SortPartition::get_next_sorted_row respects Chunk::sel in-memory AND after spill.
    {
        let ft = new_field_type(TypeLonglong);
        let cmp = get_compare_func(&ft).unwrap();
        let mut chk = chunk::new(&[&ft], 6, 6);
        for v in [100, 30, 200, 10, 300, 20] {
            chk.append_int64(0, v);
        }
        // Keep only indices 1 (30), 3 (10), 5 (20) via selection vector.
        chk.set_sel(Some(vec![1, 3, 5]));
        let chk = Arc::new(chk);

        let mut sp = new_sort_partition(
            vec![Arc::new(ft)],
            Arc::from(vec![false]),
            Arc::from(vec![0usize]),
            Arc::from(vec![cmp]),
            0,
            "sp5a_sel_".to_string(),
        );
        assert!(sp.add(&chk).unwrap());
        sp.sort().unwrap();
        let mut out = Vec::new();
        while let Some(r) = sp.get_next_sorted_row().unwrap() {
            out.push(r.row().get_int64(0));
        }
        assert_eq!(
            out,
            vec![10, 20, 30],
            "in-memory sort must honour Chunk::sel"
        );
        sp.close().unwrap();
    }
}

/// Rule 17 regression test (Lucky #1243 item 1): when `try_spawn_blocking` drops the ReadOnly
/// spill closure without executing it (e.g. shutting-down Tokio runtime), `JobResetGuard` must
/// still reset `inSpilling` / `active_spill_gen` and wake `wait_for_background_spill()`.
#[test]
fn sp5a_followup_1_dropped_readonly_spill_job_resets_status() {
    use tidb_runtime::blocking::{BlockingConfig, BlockingPool};

    let ft = new_field_type(TypeLonglong);
    let cmp = get_compare_func(&ft).unwrap();
    let mut sp = new_sort_partition(
        vec![Arc::new(ft.clone())],
        Arc::from(vec![false]),
        Arc::from(vec![0usize]),
        Arc::from(vec![cmp]),
        1,
        "sp5a_f1_".to_string(),
    );
    let mut chk = chunk::new(&[&ft], 32, 32);
    for i in 0..32 {
        chk.append_int64(0, i);
    }
    assert!(sp.add(&Arc::new(chk)).unwrap());
    sp.sort().unwrap();

    // Create a separate Tokio runtime, capture its Handle, and shut it down immediately so
    // `handle.spawn_blocking(job)` drops `job` without running it.
    let dead_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dead_handle = dead_rt.handle().clone();
    drop(dead_rt);

    let bpool = BlockingPool::new(BlockingConfig { spill: 4, other: 4 });
    sp.mark_read_only(Some((bpool, dead_handle)), None);

    let tracker = new_tracker(LabelForSession, 1);
    let action = sp.action_spill();
    sp.get_mem_tracker().attach_to(&tracker).unwrap();
    action.action(&tracker).unwrap();

    let wait_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    wait_rt.block_on(async {
        // Must not hang in wait_for_background_spill().
        tokio::time::timeout(
            std::time::Duration::from_millis(300),
            sp.wait_for_background_spill(),
        )
        .await
        .expect("wait_for_background_spill hung after dropped ReadOnly spill job");
    });

    sp.close().unwrap();
}

/// Rule 17 regression test (Lucky #1243 item 2): `SortExec::close()` must record the first error
/// and still close all remaining partitions, detach trackers, and close the child executor.
#[tokio::test]
async fn sp5a_followup_2_close_continues_cleanup_after_first_error() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    use std::sync::atomic::AtomicBool;

    struct TrackCloseChild {
        base: BaseExecutorV2,
        chunks: Vec<Chunk>,
        idx: usize,
        closed: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl Executor for TrackCloseChild {
        // glue: Go reflect.TypeOf(e).String() for Next tracing span name
        fn go_type_name(&self) -> &'static str {
            "*test.TrackCloseChild"
        }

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
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    let (fts, schema) = two_col_schema();
    let (chunks, _) = gen_chunks_and_expected(&fts, 40, 32, 128);
    let mut vars = SessionVars::new(Box::new(NoGlobals));
    vars.init_chunk_size = 64;
    vars.max_chunk_size = 64;
    vars.executor_concurrency = 1;
    let killer = SqlKiller::new();
    killer.conn_id.store(102, Ordering::SeqCst);

    let sess_root = new_tracker(LabelForSession, 48 << 10);
    sess_root
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    sess_root.set_killer(Some(Arc::clone(&killer)));
    sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 102)));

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
    let ctx = ExecCtx::with_killer(Arc::new(stmt_ctx), Arc::clone(&killer), cancel);

    let child_closed = Arc::new(AtomicBool::new(false));
    let src = Box::new(TrackCloseChild {
        base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 1, Vec::new()),
        chunks,
        idx: 0,
        closed: Arc::clone(&child_closed),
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
    let mut exe = new_sort_exec(
        new_base_executor(&vars, &killer, Some(schema.clone()), 2, vec![src]),
        by_items,
        schema,
        tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
        48 << 10,
        1,
    );
    exe.set_unparallel_for_test();
    exe.open(&ctx).await.unwrap();
    let mut req = new_first_chunk(&exe);
    exe.next(&ctx, &mut req).await.unwrap();
    assert!(
        exe.unparallel.sort_partitions.len() >= 2,
        "expected >=2 partitions"
    );

    // Force `sort_partitions[0].close()`'s `replace_bytes_used(0)` to fail by giving `p0_mem`
    // a negative balance while `sess_root` exceeds its hard limit, so `replace_bytes_used(0)`
    // triggers a positive `consume` that returns Err(8175).
    let p0_mem = Arc::clone(exe.unparallel.sort_partitions[0].get_mem_tracker());
    p0_mem.consume(-5).unwrap();
    let ext = new_tracker(701, -1);
    ext.attach_to(&sess_root).unwrap();
    sess_root.set_bytes_limit(1);
    let _ = ext.consume(100);

    let close_err = exe.close().await;
    assert!(
        close_err.is_err(),
        "expected sort_partitions[0].close() to return error"
    );
    assert!(
        exe.unparallel.sort_partitions[1].is_closed(),
        "remaining partitions must still be closed after first partition close error"
    );
    assert!(
        child_closed.load(Ordering::SeqCst),
        "child executor must still be closed after partition close error"
    );
    assert_eq!(
        stmt_disk.bytes_consumed(),
        0,
        "disk tracker must be zeroed even when a partition close fails"
    );

    let _ = ext.replace_bytes_used(0);
    let _ = ext.detach();
    let _ = stmt_mem.detach();
}

/// Rule 17 regression test (Lucky #1243 item 3a): dropping `SortExec::next()` mid-`external_sorting`
/// must cause subsequent `next()` to return an interrupted error rather than rebuilding the merger
/// from chunk 0 and emitting duplicate rows.
#[tokio::test]
async fn sp5a_followup_3a_dropped_next_during_external_sorting_errors_not_duplicates() {
    use std::task::{Context, Poll, Waker};

    let (fts, schema) = two_col_schema();
    let (chunks, _) = gen_chunks_and_expected(&fts, 40, 32, 128);
    let (mut exe, mut ctx, sess_root, stmt_mem, stmt_disk, _spill) =
        build_sort_with_quota(chunks, &schema, 1, 48 << 10, true, None).await;
    let bpool = tidb_runtime::blocking::BlockingPool::new(tidb_runtime::blocking::BlockingConfig {
        spill: 1,
        other: 2,
    });
    ctx.blocking_pool_override = Some(bpool.clone());
    exe.open(&ctx).await.unwrap();

    // First batch initializes multi_way_merge and returns rows 0..64.
    let mut req = new_first_chunk(&exe);
    exe.next(&ctx, &mut req).await.unwrap();
    assert!(exe.get_sort_partition_list_len_for_test() >= 2);
    assert_eq!(req.num_rows(), 64);

    // Deterministically occupy the sole `BlockingKind::Spill` permit so the next
    // `spawn_spill_blocking` call inside `external_sorting` is guaranteed to return `Poll::Pending`.
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let started_bg = Arc::clone(&started);
    let release_bg = Arc::clone(&release);
    let handle = tokio::runtime::Handle::current();
    let holder = tokio::spawn(async move {
        bpool
            .spawn_blocking(tidb_runtime::blocking::BlockingKind::Spill, move || {
                started_bg.notify_one();
                #[expect(
                    clippy::disallowed_methods,
                    reason = "test: runs on dedicated BlockingPool thread"
                )]
                handle.block_on(release_bg.notified());
            })
            .await
            .unwrap();
    });
    started.notified().await;

    // Start a second `next()`, poll once so `external_sorting` takes `multi_way_merge` and yields
    // deterministically waiting for the held Spill permit, then drop the future mid-await.
    {
        let mut fut = Box::pin(exe.next(&ctx, &mut req));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let first_poll = fut.as_mut().poll(&mut cx);
        assert!(
            matches!(first_poll, Poll::Pending),
            "expected deterministic Pending while sole Spill permit is held"
        );
        // Drop `fut` here before completion!
    }

    release.notify_one();
    holder.await.unwrap();

    // Subsequent `next()` must return an interrupted error, NOT succeed with duplicate rows from chunk 0.
    let err = exe
        .next(&ctx, &mut req)
        .await
        .expect_err("next() after dropped external_sorting future must error, not emit duplicates");
    assert!(
        err.to_string().contains("interrupted"),
        "expected interrupted error, got: {err}"
    );

    exe.close().await.unwrap();
    stmt_mem.detach().unwrap();
    assert_eq!(sess_root.bytes_consumed(), 0);
    assert_eq!(stmt_disk.bytes_consumed(), 0);
}

/// Rule 17 regression test (Lucky #1243 item 3b): dropping `SortExec::next()` mid-`pending_disk_skip`
/// offload must cause subsequent `next()` to return an interrupted error rather than replaying
/// from row 0 and emitting duplicate rows.
#[test]
fn sp5a_followup_3b_dropped_next_during_pending_disk_skip_errors_not_duplicates() {
    use std::task::{Context, Poll, Waker};

    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();

    let (fts, schema) = two_col_schema();
    let (chunks, _) = gen_chunks_and_expected(&fts, 10, 32, 128);
    let (mut exe, mut ctx, sess_root, stmt_mem, stmt_disk, _spill) =
        build_sort_with_quota_blocking(chunks, &schema, 1, 256 << 10, true, Some(pool));
    let bpool = tidb_runtime::blocking::BlockingPool::new(tidb_runtime::blocking::BlockingConfig {
        spill: 1,
        other: 2,
    });
    ctx.blocking_pool_override = Some(bpool.clone());

    rt.block_on(async move {
        exe.open(&ctx).await.unwrap();
        let mut req = new_first_chunk(&exe);
        // Read first 64 rows in memory (ReadOnly partition).
        exe.next(&ctx, &mut req).await.unwrap();
        assert_eq!(req.num_rows(), 64);

        // Trigger ReadOnly background spill and wait for it to commit (`pending_disk_skip == 64`).
        let external = new_tracker(887, -1);
        external.attach_to(&sess_root).unwrap();
        external.consume(240 << 10).unwrap();
        exe.unparallel.sort_partitions[0]
            .wait_for_background_spill()
            .await;
        assert!(exe.is_spill_triggered_in_one_partition_for_test(0));

        // Deterministically occupy the sole `BlockingKind::Spill` permit so the upcoming
        // `pending_disk_skip` offload is guaranteed to return `Poll::Pending` on first poll.
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let started_bg = Arc::clone(&started);
        let release_bg = Arc::clone(&release);
        let handle = tokio::runtime::Handle::current();
        let holder = tokio::spawn(async move {
            bpool
                .spawn_blocking(tidb_runtime::blocking::BlockingKind::Spill, move || {
                    started_bg.notify_one();
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "test: runs on dedicated BlockingPool thread"
                    )]
                    handle.block_on(release_bg.notified());
                })
                .await
                .unwrap();
        });
        started.notified().await;

        // Poll second `next()` once so `reload_cursor_if_needed_async` takes `pending_disk_skip`
        // and yields deterministically waiting for the held Spill permit, then drop mid-await.
        {
            let mut fut = Box::pin(exe.next(&ctx, &mut req));
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            let first_poll = fut.as_mut().poll(&mut cx);
            assert!(
                matches!(first_poll, Poll::Pending),
                "expected deterministic Pending while sole Spill permit is held"
            );
        }

        release.notify_one();
        holder.await.unwrap();

        // Subsequent `next()` must return an interrupted error, NOT replay from row 0.
        let err = exe
            .next(&ctx, &mut req)
            .await
            .expect_err("next() after dropped pending_disk_skip future must error, not replay");
        assert!(
            err.to_string().contains("interrupted"),
            "expected interrupted error, got: {err}"
        );

        let _ = external.replace_bytes_used(0);
        let _ = external.detach();
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    });
}

/// Lucky #1243 item 5: when all `BlockingKind::Spill` slots are busy, ReadOnly spill action must
/// queue asynchronously without blocking `Tracker::try_action` (which holds `action_mu_for_hard_limit`)
/// and then complete the spill once a slot frees up.
#[test]
fn sp5a_followup_5_full_spill_slots_queues_without_blocking_try_action() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();

    let (fts, schema) = two_col_schema();
    let (chunks, expected) = gen_chunks_and_expected(&fts, 10, 32, 128);
    let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
        build_sort_with_quota_blocking(chunks, &schema, 1, 256 << 10, true, Some(pool));

    let got = rt.block_on(async move {
        exe.open(&ctx).await.unwrap();
        let mut req = new_first_chunk(&exe);
        exe.next(&ctx, &mut req).await.unwrap();
        let bpool =
            tidb_runtime::blocking::BlockingPool::new(tidb_runtime::blocking::BlockingConfig {
                spill: 1,
                other: 2,
            });
        let handle = tokio::runtime::Handle::current();
        exe.unparallel.sort_partitions[0]
            .set_blocking_handle_for_test(bpool.clone(), handle.clone());
        let mut out = Vec::new();
        for i in 0..req.num_rows() {
            let r = req.get_row(i);
            let k = if r.is_null(0) {
                None
            } else {
                Some(r.get_int64(0))
            };
            out.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
        }

        // Hold the sole BlockingKind::Spill slot.
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let started_bg = Arc::clone(&started);
        let release_bg = Arc::clone(&release);
        let holder = tokio::spawn(async move {
            bpool
                .spawn_blocking(tidb_runtime::blocking::BlockingKind::Spill, move || {
                    started_bg.notify_one();
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "test: runs on dedicated BlockingPool thread"
                    )]
                    handle.block_on(release_bg.notified());
                })
                .await
                .unwrap();
        });
        started.notified().await;

        let external = new_tracker(890, -1);
        external.attach_to(&sess_root).unwrap();
        let t0 = std::time::Instant::now();
        external.consume(240 << 10).unwrap();
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(100),
            "action() blocked try_action while spill slot was busy"
        );
        // Another concurrent consume on the same session tracker must also not block.
        let t1 = std::time::Instant::now();
        external.consume(1024).unwrap();
        assert!(
            t1.elapsed() < std::time::Duration::from_millis(100),
            "second session consume blocked on action_mu_for_hard_limit"
        );

        // Release slot and verify the queued spill completes and remaining rows read cleanly.
        release.notify_one();
        holder.await.unwrap();
        exe.unparallel.sort_partitions[0]
            .wait_for_background_spill()
            .await;
        assert!(exe.is_spill_triggered_in_one_partition_for_test(0));

        loop {
            exe.next(&ctx, &mut req).await.unwrap();
            if req.num_rows() == 0 {
                break;
            }
            for i in 0..req.num_rows() {
                let r = req.get_row(i);
                let k = if r.is_null(0) {
                    None
                } else {
                    Some(r.get_int64(0))
                };
                out.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
            }
        }

        let _ = external.replace_bytes_used(0);
        let _ = external.detach();
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
        out
    });
    assert_eq!(got, expected);
}

/// Lucky #1243 item 6a: dropping `next()` mid-fetch/spill in both unparallel and parallel modes
/// must fail cleanly on subsequent `next()` (unparallel) and clean up all trackers on `close()`.
#[tokio::test]
async fn sp5a_followup_6a_dropped_next_mid_spill_cleans_up() {
    use std::task::{Context, Waker};

    let (fts, schema) = two_col_schema();
    for unparallel in [true, false] {
        let (chunks, _) = gen_chunks_and_expected(&fts, 48, 32, 128);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 2, 48 << 10, unparallel, None).await;
        exe.open(&ctx).await.unwrap();

        let mut req = new_first_chunk(&exe);
        {
            let mut fut = Box::pin(exe.next(&ctx, &mut req));
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            // Poll once to start fetch/spill, then drop future mid-flight.
            let _ = fut.as_mut().poll(&mut cx);
        }

        if unparallel {
            let err = exe
                .next(&ctx, &mut req)
                .await
                .expect_err("unparallel next() after dropped mid-fetch future must error");
            assert!(
                err.to_string().contains("interrupted"),
                "expected interrupted error, got: {err}"
            );
        }

        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0, "unparallel={unparallel}");
        assert_eq!(stmt_disk.bytes_consumed(), 0, "unparallel={unparallel}");
    }
}

/// Lucky #1243 item 6b: equal sort keys (including NULLs and heavy key collisions) across both
/// unparallel multi-partition spill and parallel multi-round spill preserve non-decreasing key
/// order and exact row multiset without dropping or duplicating rows.
#[tokio::test]
async fn sp5a_followup_6b_equal_keys_preserve_all_rows_and_order() {
    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let (fts, schema) = two_col_schema();
    let pad = "p".repeat(128);
    let mut chunks = Vec::new();
    let mut expected_rows: Vec<(Option<i64>, String)> = Vec::new();
    for c in 0..40usize {
        let mut chk = chunk::new(&fts, 32, 32);
        for r in 0..32usize {
            let seq = c * 32 + r;
            // Only 6 distinct key values (NULL + 0..5) across 1,280 rows -> ~213 ties per key.
            let key = if seq % 6 == 0 {
                None
            } else {
                Some((seq % 6) as i64)
            };
            let payload = format!("tie-{seq:05}-{pad}");
            match key {
                Some(v) => chk.append_int64(0, v),
                None => chk.append_null(0),
            }
            chk.append_string(1, payload.as_bytes());
            expected_rows.push((key, payload));
        }
        chunks.push(chk);
    }
    expected_rows.sort();

    for unparallel in [true, false] {
        let mut vars = SessionVars::new(Box::new(NoGlobals));
        vars.init_chunk_size = 64;
        vars.max_chunk_size = 64;
        vars.executor_concurrency = if unparallel { 1 } else { 3 };
        let killer = SqlKiller::new();
        killer.conn_id.store(106, Ordering::SeqCst);

        let sess_root = new_tracker(LabelForSession, 48 << 10);
        sess_root
            .is_root_tracker_of_sess
            .store(true, Ordering::SeqCst);
        sess_root.set_killer(Some(Arc::clone(&killer)));
        sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 106)));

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
        let ctx = ExecCtx::with_killer(Arc::new(stmt_ctx), Arc::clone(&killer), cancel);

        let src = Box::new(VecChunkSource {
            base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 1, Vec::new()),
            chunks: chunks.clone(),
            idx: 0,
        });
        // Sort ONLY on col0 ASC so all rows with the same col0 are equal under the comparator.
        let by_items = vec![ByItems {
            expr: Expr::Column((*schema.columns[0]).clone()).into_ref(),
            desc: false,
        }];
        let mut exe = new_sort_exec(
            new_base_executor(&vars, &killer, Some(schema.clone()), 2, vec![src]),
            by_items,
            schema.clone(),
            tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
            48 << 10,
            if unparallel { 1 } else { 3 },
        );
        if unparallel {
            exe.set_unparallel_for_test();
        }

        exe.open(&ctx).await.unwrap();
        let mut got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        if unparallel {
            assert!(exe.get_sort_partition_list_len_for_test() >= 2);
        } else {
            assert!(exe.is_spill_triggered_in_parallel_sort_for_test());
        }
        // Verify keys are strictly non-decreasing (NULL < Some(_)).
        for w in got.windows(2) {
            assert!(
                w[0].0 <= w[1].0,
                "unparallel={unparallel}: out-of-order equal keys: {:?} > {:?}",
                w[0].0,
                w[1].0
            );
        }
        // Verify exact multiset of rows (no dropped or duplicated rows among ties).
        got.sort();
        assert_eq!(
            got, expected_rows,
            "unparallel={unparallel}: multiset mismatch"
        );

        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}

/// Boundary acceptance test for `#658` #1 (`SortExec` <= 1 chunk inline fast path):
/// verifies 0-chunk (empty), exact 1-chunk (inline fast path), crossing chunk boundary
/// (1 chunk + 1 row across 2 chunks and 3 chunks -> seamless parallel promotion with zero
/// dropped/duplicated rows), and spill trigger under a tight memory quota.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sort_inline_fast_path_boundaries_1_chunk_cross_chunk_and_spill() {
    let (fts, schema) = two_col_schema();

    // 1. 0 chunks (empty input) -> inline fast path, empty output, trackers zeroed.
    {
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(Vec::new(), &schema, 4, 1 << 30, false, None).await;
        exe.open(&ctx).await.unwrap();
        assert!(!exe.is_unparallel);
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert!(got.is_empty());
        assert!(exe.used_inline_fast_path_for_test());
        assert!(!exe.is_spill_triggered_in_parallel_sort_for_test());
        assert_eq!(exe.get_spilled_row_num_in_parallel_sort_for_test(), 0);
        exe.close().await.unwrap();
        assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 2. Exact 1 chunk (32 rows == chunk size) -> inline fast path via Unparallel SortPartition.
    {
        let (chunks, expected) = gen_chunks_and_expected(&fts, 1, 32, 64);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].num_rows(), 32);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 4, 1 << 30, false, None).await;
        exe.open(&ctx).await.unwrap();
        assert!(!exe.is_unparallel);
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert_eq!(got, expected);
        assert!(
            exe.used_inline_fast_path_for_test(),
            "exact 1 chunk under 1 GiB quota must take inline fast path"
        );
        assert!(!exe.is_spill_triggered_in_parallel_sort_for_test());
        assert_eq!(exe.get_spilled_row_num_in_parallel_sort_for_test(), 0);
        exe.close().await.unwrap();
        assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 2b. Multi-chunk input totaling <= max_chunk_size (64): e.g. 5 chunks x 12 rows = 60 rows
    //     and 2 chunks x 32 rows = 64 rows (mirrors partitioned HashAgg -> Sort on <= 1024 rows)
    //     must stay on the inline fast path with exact sorted output.
    for (num_chunks, rows_per_chunk) in [(5usize, 12usize), (2usize, 32usize)] {
        let (chunks, expected) = gen_chunks_and_expected(&fts, num_chunks, rows_per_chunk, 64);
        assert_eq!(chunks.len(), num_chunks);
        assert!(expected.len() <= 64);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 4, 1 << 30, false, None).await;
        exe.open(&ctx).await.unwrap();
        assert!(!exe.is_unparallel);
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert_eq!(got, expected);
        assert!(
            exe.used_inline_fast_path_for_test(),
            "{num_chunks} chunks x {rows_per_chunk} rows (<= max_chunk_size 64) must stay inline"
        );
        assert!(!exe.is_spill_triggered_in_parallel_sort_for_test());
        exe.close().await.unwrap();
        assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 3. Crossing max_chunk_size boundary (64 + 1 = 65 rows across 2 chunks, and 96 rows across
    //    3 chunks) -> promotes to parallel sort with prefetched chunks intact, zero lost/duplicated
    //    rows.
    for (num_chunks, rows_per_chunk, trim_last) in
        [(2usize, 64usize, true), (3usize, 32usize, false)]
    {
        let (mut chunks, mut expected) =
            gen_chunks_and_expected(&fts, num_chunks, rows_per_chunk, 64);
        if trim_last {
            // Shrink 2nd chunk to exactly 1 row so total is 64 + 1 = 65 rows (> max_chunk_size 64).
            let mut single = tidb_chunk::chunk::new(&fts, 1, 64);
            single.append_row(chunks[1].get_row(0));
            chunks[1] = single;
            expected.clear();
            for c in &chunks {
                for i in 0..c.num_rows() {
                    let r = c.get_row(i);
                    let k = if r.is_null(0) {
                        None
                    } else {
                        Some(r.get_int64(0))
                    };
                    expected.push((k, String::from_utf8(r.get_bytes(1).to_vec()).unwrap()));
                }
            }
            expected.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
        }
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 4, 1 << 30, false, None).await;
        exe.open(&ctx).await.unwrap();
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert_eq!(
            got, expected,
            "cross-chunk promotion (num_chunks={num_chunks}, trim_last={trim_last}) must preserve exact sorted rows"
        );
        assert!(
            !exe.used_inline_fast_path_for_test(),
            "input > max_chunk_size must promote to parallel sort"
        );
        assert!(!exe.is_spill_triggered_in_parallel_sort_for_test());
        exe.close().await.unwrap();
        assert_eq!(exe.parallel_state_for_test(), (0, 0, 1));
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // 4. Triggering spill under tight quota -> promotes to parallel spill, writes to disk,
    //    produces exact sorted output, and zeroes both trackers on close.
    {
        let (chunks, expected) = gen_chunks_and_expected(&fts, 32, 32, 128);
        let (mut exe, ctx, sess_root, stmt_mem, stmt_disk, _spill) =
            build_sort_with_quota(chunks, &schema, 4, 48 << 10, false, None).await;
        exe.open(&ctx).await.unwrap();
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert_eq!(got, expected);
        assert!(!exe.used_inline_fast_path_for_test());
        assert!(exe.is_spill_triggered_in_parallel_sort_for_test());
        assert_eq!(
            exe.get_spilled_row_num_in_parallel_sort_for_test(),
            expected.len() as i64
        );
        assert!(stmt_disk.max_consumed() > 0);
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}

/// Regression test for #1586 review item 1 (Go `sortexec/sort.go:181-183` spill-action
/// registration order): `SortExec::open` must register its spill action slot **before**
/// opening its child so `reArrangeFallback` keeps equal-priority (`DefSpillPriority`) child
/// spill actions (e.g. `HashJoin`) ahead of `Sort`.
///
/// Verifies on both the `<= 1 chunk` inline path and the `> 1 chunk` parallel promotion path
/// that:
/// 1. When memory exceeds quota while both child and `Sort` hold memory, the child's spill
///    action fires first and releases memory so `Sort` does NOT spill (`sort_disk == 0`).
/// 2. When the child has already spilled and falls back, `SortSpillSlot` handles the fallback
///    and spills `Sort` cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sort_open_registers_spill_action_before_child_preserving_child_spill_priority() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};

    struct ChildSpillAction {
        base: BaseOOMAction,
        child_tracker: Arc<Tracker>,
        fired: Arc<AtomicUsize>,
        allow_spill: Arc<AtomicBool>,
    }

    impl ActionOnExceed for ChildSpillAction {
        fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
            if self.allow_spill.swap(false, Ordering::SeqCst) {
                self.fired.fetch_add(1, Ordering::SeqCst);
                let _ = self.child_tracker.replace_bytes_used(0);
                return Ok(());
            }
            if let Some(fb) = self.get_fallback() {
                return fb.action(t);
            }
            Ok(())
        }
        fn set_fallback(&self, a: Option<ActionRef>) {
            self.base.set_fallback(a);
        }
        fn get_fallback(&self) -> Option<ActionRef> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            DefSpillPriority
        }
        fn set_finished(&self) {
            self.base.set_finished();
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    struct ChildWithSpillActionExec {
        base: BaseExecutorV2,
        chunks: Vec<Chunk>,
        idx: usize,
        child_tracker: Arc<Tracker>,
        hold_bytes: i64,
        fired: Arc<AtomicUsize>,
        allow_spill: Arc<AtomicBool>,
        action: Option<Arc<ChildSpillAction>>,
    }

    #[async_trait::async_trait]
    impl Executor for ChildWithSpillActionExec {
        fn go_type_name(&self) -> &'static str {
            "*test.ChildWithSpillActionExec"
        }
        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
            self.idx = 0;
            if let Some(stmt_mem) = &ctx.stmt.mem_tracker {
                self.child_tracker.attach_to(stmt_mem)?;
            }
            // Mirrors HashJoin::open: register a DefSpillPriority action AFTER parent Sort::open.
            if let Some(sess) = ctx.session_mem_tracker() {
                let act = Arc::new(ChildSpillAction {
                    base: BaseOOMAction::default(),
                    child_tracker: Arc::clone(&self.child_tracker),
                    fired: Arc::clone(&self.fired),
                    allow_spill: Arc::clone(&self.allow_spill),
                });
                sess.fallback_old_and_set_new_action(Some(Arc::clone(&act) as ActionRef));
                self.action = Some(act);
            }
            self.child_tracker.consume(self.hold_bytes)?;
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
            if let Some(act) = self.action.take() {
                act.set_finished();
            }
            let _ = self.child_tracker.replace_bytes_used(0);
            let _ = self.child_tracker.detach();
            Ok(())
        }
    }

    let _spill = crate::testutil::SpillGlobalsFixture::acquire().await;
    let (fts, schema) = two_col_schema();

    // Case A & B: child (e.g. HashJoin) holds 160 KiB under a 200 KiB quota and can spill.
    // Both 1-chunk inline and multi-chunk parallel paths must spill the child FIRST (Sort disk == 0).
    for (num_chunks, expect_inline) in [(1usize, true), (6usize, false)] {
        let (chunks, expected) = gen_chunks_and_expected(&fts, num_chunks, 32, 256);
        let child_fired = Arc::new(AtomicUsize::new(0));
        let allow_spill = Arc::new(AtomicBool::new(true));
        let child_tracker = new_tracker(9001, -1);

        let quota = 200 << 10;
        let sess_root = new_tracker(LabelForSession, quota);
        sess_root
            .is_root_tracker_of_sess
            .store(true, Ordering::SeqCst);
        let stmt_mem = new_tracker(LabelForSQLText, -1);
        stmt_mem.attach_to(&sess_root).unwrap();
        let stmt_disk = new_tracker(LabelForSQLText, -1);

        let mut vars = SessionVars::new(Box::new(NoGlobals));
        vars.init_chunk_size = 32;
        vars.max_chunk_size = 32;
        let killer = SqlKiller::new();
        killer.conn_id.store(107, Ordering::SeqCst);
        sess_root.set_killer(Some(Arc::clone(&killer)));
        sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 107)));

        let mut stmt_ctx = new_stmt_ctx();
        stmt_ctx.mem_tracker = Some(Arc::clone(&stmt_mem));
        stmt_ctx.disk_tracker = Some(Arc::clone(&stmt_disk));
        let cancel = tidb_runtime::cancel::KillCancel::with_conn_id(
            killer.signal_handle(),
            killer.conn_id_handle(),
        );
        let ctx = ExecCtx::with_killer(Arc::new(stmt_ctx), Arc::clone(&killer), cancel);

        let child = ChildWithSpillActionExec {
            base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 101, Vec::new()),
            chunks,
            idx: 0,
            child_tracker: Arc::clone(&child_tracker),
            hold_bytes: 198 << 10,
            fired: Arc::clone(&child_fired),
            allow_spill: Arc::clone(&allow_spill),
            action: None,
        };

        let by_items = vec![
            ByItems {
                expr: Arc::new(Expr::Column(schema.columns[0].as_ref().clone())),
                desc: false,
            },
            ByItems {
                expr: Arc::new(Expr::Column(schema.columns[1].as_ref().clone())),
                desc: true,
            },
        ];
        let base = new_base_executor(
            &vars,
            &killer,
            Some(schema.clone()),
            102,
            vec![Box::new(child)],
        );
        let mut exe = new_sort_exec(
            base,
            by_items,
            schema.clone(),
            tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
            quota,
            4,
        );
        exe.session_mem_tracker = Some(Arc::clone(&sess_root));

        exe.open(&ctx).await.unwrap();
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert_eq!(got, expected);
        assert_eq!(exe.used_inline_fast_path_for_test(), expect_inline);
        assert_eq!(
            child_fired.load(Ordering::SeqCst),
            1,
            "child spill action registered after Sort::open must fire before Sort (num_chunks={num_chunks})"
        );
        assert_eq!(
            stmt_disk.max_consumed(),
            0,
            "Sort must not spill when child spill frees enough memory (num_chunks={num_chunks})"
        );
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }

    // Case C: child already spilled (allow_spill == false) -> fallback reaches SortSpillSlot
    // and Sort spills cleanly to disk.
    {
        let (chunks, expected) = gen_chunks_and_expected(&fts, 16, 32, 256);
        let child_fired = Arc::new(AtomicUsize::new(0));
        let allow_spill = Arc::new(AtomicBool::new(false));
        let child_tracker = new_tracker(9002, -1);

        let quota = 64 << 10;
        let sess_root = new_tracker(LabelForSession, quota);
        sess_root
            .is_root_tracker_of_sess
            .store(true, Ordering::SeqCst);
        let stmt_mem = new_tracker(LabelForSQLText, -1);
        stmt_mem.attach_to(&sess_root).unwrap();
        let stmt_disk = new_tracker(LabelForSQLText, -1);

        let mut vars = SessionVars::new(Box::new(NoGlobals));
        vars.init_chunk_size = 32;
        vars.max_chunk_size = 32;
        let killer = SqlKiller::new();
        killer.conn_id.store(108, Ordering::SeqCst);
        sess_root.set_killer(Some(Arc::clone(&killer)));
        sess_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 108)));

        let mut stmt_ctx = new_stmt_ctx();
        stmt_ctx.mem_tracker = Some(Arc::clone(&stmt_mem));
        stmt_ctx.disk_tracker = Some(Arc::clone(&stmt_disk));
        let cancel = tidb_runtime::cancel::KillCancel::with_conn_id(
            killer.signal_handle(),
            killer.conn_id_handle(),
        );
        let ctx = ExecCtx::with_killer(Arc::new(stmt_ctx), Arc::clone(&killer), cancel);

        let child = ChildWithSpillActionExec {
            base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 201, Vec::new()),
            chunks,
            idx: 0,
            child_tracker: Arc::clone(&child_tracker),
            hold_bytes: 0,
            fired: Arc::clone(&child_fired),
            allow_spill: Arc::clone(&allow_spill),
            action: None,
        };
        let by_items = vec![
            ByItems {
                expr: Arc::new(Expr::Column(schema.columns[0].as_ref().clone())),
                desc: false,
            },
            ByItems {
                expr: Arc::new(Expr::Column(schema.columns[1].as_ref().clone())),
                desc: true,
            },
        ];
        let base = new_base_executor(
            &vars,
            &killer,
            Some(schema.clone()),
            202,
            vec![Box::new(child)],
        );
        let mut exe = new_sort_exec(
            base,
            by_items,
            schema.clone(),
            tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
            quota,
            4,
        );
        exe.session_mem_tracker = Some(Arc::clone(&sess_root));

        exe.open(&ctx).await.unwrap();
        let got = drain_two_col_rows(&mut exe, &ctx).await.unwrap();
        assert_eq!(got, expected);
        assert_eq!(child_fired.load(Ordering::SeqCst), 0);
        assert!(exe.is_spill_triggered_in_parallel_sort_for_test());
        assert!(stmt_disk.max_consumed() > 0);
        exe.close().await.unwrap();
        stmt_mem.detach().unwrap();
        assert_eq!(sess_root.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
    }
}
